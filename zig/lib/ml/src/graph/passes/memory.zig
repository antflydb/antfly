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
const platform = @import("antfly_platform");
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
    // A holder node (`OpCode.holdsInputs`) lends its inputs' handles to
    // its consumers, so its inputs live as long as it does. Holders come
    // after their inputs, so a reverse sweep carries chains.
    var holder = count;
    while (holder > 0) {
        holder -= 1;
        if (options.reachable) |reachable| if (!reachable[holder]) continue;
        const node = graph.node(@intCast(holder));
        if (!node.op.holdsInputs() or last_use[holder] == std.math.maxInt(u32)) continue;
        for (node.getInputs()) |input| {
            if (input == null_node or input >= count) continue;
            if (last_use[input] == std.math.maxInt(u32) or last_use[holder] > last_use[input]) last_use[input] = last_use[holder];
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

    const Slot = Allocation(void, void, void);
    var pool: std.ArrayList(Slot) = .empty;
    defer pool.deinit(allocator);
    for (intervals) |*iv| {
        iv.buffer_slot = try Slot.reserve(allocator, &pool, .{
            .kind = {},
            .backend = {},
            .storage = {},
            .byte_size = iv.byte_size orelse 0,
            .first_use = iv.start,
            .last_use = iv.end,
            .reusable = graph.node(iv.node_id).op != .parameter and iv.end != std.math.maxInt(u32) and iv.byte_size != null,
        });
    }
    const sizes = try allocator.alloc(usize, pool.items.len);
    for (sizes, pool.items) |*size, slot| size.* = @intCast(slot.byte_size);
    return .{ .intervals = intervals, .num_slots = @intCast(sizes.len), .slot_sizes = sizes, .allocator = allocator };
}

/// A whole-allocation lifetime. Backends supply their own allocation
/// kinds and storage domains. Unpartitioned graphs use one domain.
/// Both endpoints are inclusive, including the final operand read.
pub fn Allocation(comptime Kind: type, comptime Backend: type, comptime Storage: type) type {
    return struct {
        id: u32 = undefined,
        kind: Kind,
        backend: Backend,
        storage: Storage,
        byte_size: u64,
        first_use: u32,
        last_use: u32,
        reusable: bool,
        alignment: u32 = 1,
        slot_count: u32 = 0,
        const Self = @This();

        pub fn reserve(a: std.mem.Allocator, pool: *std.ArrayList(Self), request: Self) !u32 {
            if (request.alignment == 0) return error.InvalidAlignment;
            if (request.first_use > request.last_use) return error.InvalidAllocationLifetime;
            if (request.reusable) {
                var fit = BestFit{ .required = request.byte_size };
                for (pool.items, 0..) |item, i| {
                    if (!item.reusable or item.kind != request.kind or item.backend != request.backend or item.storage != request.storage) continue;
                    if (item.alignment < request.alignment or item.alignment % request.alignment != 0) continue;
                    if (item.first_use <= request.last_use and request.first_use <= item.last_use) continue;
                    fit.consider(i, item.byte_size);
                }
                if (fit.index) |index| {
                    const item = &pool.items[index];
                    item.first_use = @min(item.first_use, request.first_use);
                    item.last_use = @max(item.last_use, request.last_use);
                    item.slot_count += 1;
                    return item.id;
                }
            }
            var item = request;
            item.id = @intCast(pool.items.len);
            item.slot_count = 1;
            try pool.append(a, item);
            return item.id;
        }
    };
}

test "physical slots honor storage, alignment, ownership and inclusive last use" {
    const Slot = Allocation(enum { tensor, transfer }, enum { cpu, cuda }, enum { host, device });
    const a = std.testing.allocator;
    var pool: std.ArrayList(Slot) = .empty;
    defer pool.deinit(a);
    var value = Slot{ .kind = .tensor, .backend = .cuda, .storage = .device, .byte_size = 64, .first_use = 1, .last_use = 3, .reusable = true, .alignment = 16 };
    try std.testing.expectEqual(0, try Slot.reserve(a, &pool, value));
    value.first_use = 3;
    value.last_use = 4;
    try std.testing.expectEqual(1, try Slot.reserve(a, &pool, value));
    value.first_use = 5;
    value.last_use = 6;
    value.byte_size = 32;
    inline for (.{ .{ "backend", .cpu }, .{ "storage", .host }, .{ "kind", .transfer }, .{ "alignment", 32 }, .{ "reusable", false } }) |change| {
        var other = value;
        @field(other, change[0]) = change[1];
        try std.testing.expect((try Slot.reserve(a, &pool, other)) >= 2);
    }
    try std.testing.expectEqual(0, try Slot.reserve(a, &pool, value));
    try std.testing.expectEqual(2, pool.items[0].slot_count);
    value.first_use = 7;
    try std.testing.expectError(error.InvalidAllocationLifetime, Slot.reserve(a, &pool, value));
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

test "MoE route and bank holders keep their inputs alive for the experts node" {
    const allocator = std.testing.allocator;
    var g = Graph.init(allocator);
    defer g.deinit();
    var b = Builder.init(&g);
    const x = try b.parameter("x", Shape.init(.f32, &.{ 2, 4 }));
    const logits = try b.parameter("logits", Shape.init(.f32, &.{ 2, 8 }));
    const scale = try b.parameter("scale", Shape.init(.f32, &.{8}));
    const w1 = try b.parameter("w1", Shape.init(.f32, &.{ 8 * 6, 4 }));
    const w3 = try b.parameter("w3", Shape.init(.f32, &.{ 8 * 6, 4 }));
    const w2 = try b.parameter("w2", Shape.init(.f32, &.{ 8 * 4, 6 }));
    const routes = try g.addNode(.{
        .op = .{ .fused_moe_select_routes_tensor = .{ .rows = 2, .num_experts = 8, .top_k = 2 } },
        .output_shape = Shape.init(.i32, &.{ 2, 2 }),
        .inputs = .{ logits, scale, null_node, null_node },
        .num_inputs = 2,
    });
    const bank = try g.addNode(.{
        .op = .{ .fused_moe_expert_bank = {} },
        .output_shape = Shape.init(.f32, &.{1}),
        .inputs = .{ w1, w3, w2, null_node },
        .num_inputs = 3,
    });
    const filler = try b.gelu(x);
    const experts = try g.addNode(.{
        .op = .{ .fused_moe_routed_experts = .{ .rows = 2, .hidden_size = 4, .inter_size = 6, .num_experts = 8, .top_k = 2, .activation = 0 } },
        .output_shape = Shape.init(.f32, &.{ 2, 4 }),
        .inputs = .{ filler, routes, bank, null_node },
        .num_inputs = 3,
    });
    try g.markOutput(experts);
    const last_use = try computeLastUse(allocator, &g, .{});
    defer allocator.free(last_use);
    for ([_]NodeId{ routes, bank, logits, scale, w1, w3, w2 }) |held| try std.testing.expectEqual(@as(u32, experts), last_use[held]);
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
        try platform.allocator.checkAllAllocationFailures(a, checkPlanningAllocationFailures, .{ &g, reachable });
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
    try platform.allocator.checkAllAllocationFailures(a, Case.run, .{});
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

/// Contiguous host and device arenas can split and coalesce free ranges.
/// Keep the event stream adapter separate from whole buffer reservations.
pub const Arena = struct {
    pub const Event = struct { id: u64, bytes: u64, produced: bool };

    pub const Placement = struct { id: u64, offset: u64, bytes: u64 };

    pub const Plan = struct {
        /// Tensors with a known size.
        values: u64 = 0,
        /// Sum of all tensor sizes: the cost with no reuse at all.
        total_bytes: u64 = 0,
        /// Most bytes alive at once: the lower bound for any allocator.
        peak_live_bytes: u64 = 0,
        /// Arena size the placements need.
        arena_bytes: u64 = 0,
    };

    const Block = struct { offset: u64, bytes: u64 };

    /// Place every produced tensor: best fit into a free block, else grow the
    /// arena. Freed blocks merge with their neighbors. `placements` receives
    /// one entry per sized tensor, in production order.
    pub fn place(allocator: std.mem.Allocator, events: []const Event, placements: *std.ArrayList(Placement)) !Plan {
        var result = Plan{};
        var free_blocks: std.ArrayList(Block) = .empty;
        defer free_blocks.deinit(allocator);
        var live: std.AutoHashMapUnmanaged(u64, Block) = .empty;
        defer live.deinit(allocator);
        var live_bytes: u64 = 0;
        for (events) |event| {
            if (event.produced) {
                if (event.bytes == 0 or live.contains(event.id)) continue;
                var fit = BestFit{ .required = event.bytes };
                for (free_blocks.items, 0..) |block, i| fit.consider(i, block.bytes);
                var offset: u64 = undefined;
                if (fit.index) |i| {
                    const block = &free_blocks.items[i];
                    offset = block.offset;
                    if (block.bytes == event.bytes) {
                        _ = free_blocks.orderedRemove(i);
                    } else {
                        block.offset += event.bytes;
                        block.bytes -= event.bytes;
                    }
                } else if (free_blocks.items.len != 0 and free_blocks.items[free_blocks.items.len - 1].offset + free_blocks.items[free_blocks.items.len - 1].bytes == result.arena_bytes) {
                    // Grow the arena from its trailing free block.
                    const tail = free_blocks.pop().?;
                    offset = tail.offset;
                    result.arena_bytes = try std.math.add(u64, offset, event.bytes);
                } else {
                    offset = result.arena_bytes;
                    result.arena_bytes = try std.math.add(u64, offset, event.bytes);
                }
                try live.put(allocator, event.id, .{ .offset = offset, .bytes = event.bytes });
                try placements.append(allocator, .{ .id = event.id, .offset = offset, .bytes = event.bytes });
                result.values += 1;
                result.total_bytes = try std.math.add(u64, result.total_bytes, event.bytes);
                live_bytes += event.bytes;
                result.peak_live_bytes = @max(result.peak_live_bytes, live_bytes);
            } else if (live.fetchRemove(event.id)) |entry| {
                live_bytes -= entry.value.bytes;
                // Insert sorted by offset and merge with adjacent free blocks.
                var at: usize = 0;
                while (at < free_blocks.items.len and free_blocks.items[at].offset < entry.value.offset) at += 1;
                try free_blocks.insert(allocator, at, entry.value);
                if (at + 1 < free_blocks.items.len and free_blocks.items[at].offset + free_blocks.items[at].bytes == free_blocks.items[at + 1].offset) {
                    free_blocks.items[at].bytes += free_blocks.items[at + 1].bytes;
                    _ = free_blocks.orderedRemove(at + 1);
                }
                if (at > 0 and free_blocks.items[at - 1].offset + free_blocks.items[at - 1].bytes == free_blocks.items[at].offset) {
                    free_blocks.items[at - 1].bytes += free_blocks.items[at].bytes;
                    _ = free_blocks.orderedRemove(at);
                }
            }
        }
        return result;
    }
};

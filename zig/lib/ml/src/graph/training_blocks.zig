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

//! Expand an adapter plan into resident block calls. Compilation never
//! captures an input, a device address or the mutable state of a lowering.
const std = @import("std");
const calls = @import("calls.zig");
const training = @import("training.zig");
const adapters = training.adapters;
const A = std.mem.Allocator;

pub const Op = enum { patches, vision, merge, embedding, decoder, final, readout };
pub const Block = struct {
    op: Op,
    image: usize = 0,
    layer: usize = 0,
};

pub const Layout = struct {
    key: u64,
    images: usize,
    vision_depth: usize,
    decoder_depth: usize,
    first_vision: usize = 0,
    joint_merge: bool = false,
    backward: bool,
    activations: training.ActivationPolicy = .retained,
};

pub const Instruction = struct {
    block: Block,
    /// Index of the corresponding primal for a pullback.
    primal: ?u32 = null,
    last_use: ?u32 = null,
};

const Source = struct {
    nodes: []const Instruction,
    pub fn len(s: Source) usize {
        return s.nodes.len;
    }
    pub fn opcode(s: Source, i: usize) u32 {
        const node = s.nodes[i];
        return @as(u32, @backingInt(node.block.op)) * 2 + @as(u32, @intFromBool(node.primal != null));
    }
    pub fn root(s: Source, i: usize) bool {
        return i + 1 == s.nodes.len;
    }
    pub fn count(s: Source, i: usize) usize {
        return if (s.nodes[i].primal != null) 2 else 1;
    }
    pub fn producer(s: Source, i: usize, j: usize) u32 {
        // The first edge orders updates of the resident residual and
        // gradient accumulators. The second keeps an activation live.
        if (j == 1) return s.nodes[i].primal.?;
        return if (i == 0) calls.external else @intCast(i - 1);
    }
};

pub const Program = struct {
    layout: Layout,
    targets: adapters.Targets,
    input: adapters.Input,
    nodes: []Instruction,
    forward_count: usize,

    pub fn deinit(p: Program, a: A) void {
        a.free(p.nodes);
    }

    pub fn compile(a: A, plan: *const adapters.Plan, layout: Layout) !Program {
        if (plan.input == .features or layout.first_vision > layout.vision_depth or
            (layout.images != 0 and plan.input != .multimodal) or
            (layout.backward and plan.targets.vision and layout.images == 0) or
            (layout.joint_merge and layout.images < 2)) return error.InvalidTrainingGraph;
        var arena = std.heap.ArenaAllocator.init(a);
        defer arena.deinit();
        const tmp = arena.allocator();
        var list: std.ArrayList(Instruction) = .empty;
        const stride = 1 + layout.vision_depth + @as(usize, @intFromBool(!layout.joint_merge));
        var forward_count: usize = 0;
        const reverse = struct {
            fn add(nodes: *std.ArrayList(Instruction), alloc: A, index: usize) !void {
                try nodes.append(alloc, .{ .block = nodes.items[index].block, .primal = @intCast(index) });
            }
        }.add;
        for (plan.execution(layout.backward)) |stage| switch (stage.op) {
            .vision => {
                for (0..layout.images) |image| {
                    try list.append(tmp, .{ .block = .{ .op = .patches, .image = image } });
                    for (0..layout.vision_depth) |layer| try list.append(tmp, .{ .block = .{ .op = .vision, .image = image, .layer = layer } });
                    if (!layout.joint_merge) try list.append(tmp, .{ .block = .{ .op = .merge, .image = image, .layer = layout.vision_depth } });
                }
                if (layout.joint_merge) try list.append(tmp, .{ .block = .{ .op = .merge, .layer = layout.vision_depth } });
            },
            .decoder => {
                try list.append(tmp, .{ .block = .{ .op = .embedding } });
                for (0..layout.decoder_depth) |layer| try list.append(tmp, .{ .block = .{ .op = .decoder, .layer = layer } });
                try list.append(tmp, .{ .block = .{ .op = .final } });
            },
            .readout_vjp => {
                try list.append(tmp, .{ .block = .{ .op = .readout } });
                forward_count = list.items.len;
            },
            .decoder_vjp => {
                var i = forward_count - 1;
                for (0..layout.decoder_depth + 2) |_| {
                    i -= 1;
                    try reverse(&list, tmp, i);
                }
            },
            .vision_vjp => {
                if (layout.joint_merge) try reverse(&list, tmp, layout.images * stride);
                // Independent branches accumulate into the same factors.
                // Preserve image order, reversing only within a branch.
                for (0..layout.images) |image| {
                    var i = (image + 1) * stride;
                    const start = image * stride + if (layout.first_vision == 0) @as(usize, 0) else 1 + layout.first_vision;
                    while (i > start) {
                        i -= 1;
                        try reverse(&list, tmp, i);
                    }
                }
            },
        };
        if (forward_count == 0) return error.InvalidTrainingGraph;
        const schedule = try calls.compile(tmp, tmp, Source{ .nodes = list.items });
        if (schedule.live != list.items.len) return error.InvalidTrainingGraph;
        for (schedule.entries, list.items) |entry, *node| {
            if (entry.consumer != calls.external) node.last_use = entry.consumer;
        }
        return .{ .layout = layout, .input = plan.input, .targets = plan.targets, .nodes = try a.dupe(Instruction, list.items), .forward_count = forward_count };
    }
};

/// Job-local, bounded shape cache. A program is borrowed through the
/// synchronous invocation. A new shape cannot replace an active program.
pub const Cache = struct {
    entries: [16]?Program = @splat(null),
    next: usize = 0,
    hits: usize = 0,
    misses: usize = 0,
    pub fn deinit(c: *Cache, a: A) void {
        for (c.entries) |entry| if (entry) |p| p.deinit(a);
        c.* = .{};
    }
    pub fn get(c: *Cache, a: A, plan: *const adapters.Plan, layout: Layout) !Program {
        for (c.entries) |entry| if (entry) |p| {
            if (p.input == plan.input and std.meta.eql(p.layout, layout) and std.meta.eql(p.targets, plan.targets)) {
                c.hits += 1;
                return p;
            }
        };
        const p = try Program.compile(a, plan, layout);
        if (c.entries[c.next]) |old| old.deinit(a);
        c.entries[c.next] = p;
        c.next = (c.next + 1) % c.entries.len;
        c.misses += 1;
        return p;
    }
};

/// One tape per invocation, partitioned by the compiled producer edges.
/// A lowering may record primitive operations, supply a fused pullback,
/// or do both. Its saved device handles stay in graph-owned slots.
pub fn Execution(comptime Binding: type) type {
    return struct {
        const Self = @This();
        const Slot = struct { live: bool = false, mark: usize = 0, end: usize = 0, value: Binding.Saved = .{} };
        program: Program,
        binding: *Binding,
        tape: *training.ReverseTape,
        slots: []Slot,
        cursor: usize = 0,

        pub fn init(a: A, program: Program, binding: *Binding, tape: *training.ReverseTape) !Self {
            if (tape.sealed or tape.calls.items.len != 0) return error.InvalidTrainingGraph;
            const slots = try a.alloc(Slot, program.forward_count);
            @memset(slots, .{});
            return .{ .program = program, .binding = binding, .slots = slots, .tape = tape };
        }
        fn release(exec: *Self, index: usize) void {
            const slot = &exec.slots[index];
            if (!slot.live) return;
            exec.binding.retire(exec.program.nodes[index].block, &slot.value);
            slot.live = false;
        }
        pub fn deinit(exec: *Self, a: A) void {
            var i = exec.slots.len;
            while (i > 0) {
                i -= 1;
                exec.release(i);
            }
            a.free(exec.slots);
        }
        pub fn step(exec: *Self, index: usize) !void {
            const p = exec.program;
            if (index != exec.cursor or index >= p.nodes.len) return error.InvalidTrainingGraph;
            const node = p.nodes[index];
            exec.cursor += 1;
            if (node.primal) |source| {
                const slot = &exec.slots[source];
                if (!slot.live or p.nodes[source].last_use != @as(u32, @intCast(index))) return error.InvalidTrainingGraph;
                try exec.tape.backwardRange(slot.mark, slot.end);
                if (comptime @hasDecl(Binding, "adjoint")) try exec.binding.adjoint(node.block, &slot.value);
                exec.release(source);
            } else {
                const slot = &exec.slots[index];
                slot.live = true;
                slot.mark = exec.tape.calls.items.len;
                const save = if (node.last_use) |last| last >= p.forward_count and p.nodes[last].primal == @as(u32, @intCast(index)) else false;
                try exec.binding.forward(node.block, &slot.value, p.layout.activations.schedule(save));
                slot.end = exec.tape.calls.items.len;
                if (!save) {
                    if (exec.tape.calls.items.len != slot.mark) return error.UnconsumedAdjoint;
                    exec.release(index);
                }
            }
        }
        pub fn finish(exec: *Self) !void {
            if (exec.cursor != exec.program.nodes.len) return error.InvalidTrainingGraph;
            for (exec.slots) |slot| if (slot.live) return error.UnconsumedAdjoint;
            exec.tape.calls.clearRetainingCapacity();
        }
        pub fn run(exec: *Self) !void {
            for (0..exec.program.nodes.len) |i| try exec.step(i);
            try exec.finish();
        }
    };
}

test "block plans reuse shape only, reverse each image independently and retire at its last use" {
    const a = std.testing.allocator;
    var cache: Cache = .{};
    defer cache.deinit(a);
    const plan = try adapters.Plan.compile(a, .multimodal, .{ .vision = true });
    var shape = Layout{ .key = 7, .images = 2, .vision_depth = 1, .decoder_depth = 1, .backward = true, .activations = .checkpointed };
    const first = try cache.get(a, &plan, shape);
    const same = try cache.get(a, &plan, shape);
    try std.testing.expectEqual(first.nodes.ptr, same.nodes.ptr);
    const Lowering = struct {
        const Self = @This();
        const Saved = struct { id: usize = 0, reversed: bool = false, retained: bool = false };
        const Call = struct {
            saved: *Saved,
            pub fn reverse(call: @This()) !void {
                try std.testing.expect(!call.saved.reversed);
                call.saved.reversed = true;
            }
        };
        arena: A,
        tape: training.ReverseTape = .{},
        allocated: usize = 0,
        retired: usize = 0,
        indices: [9]usize = undefined,
        len: usize = 0,
        fail_at: ?usize = null,

        pub fn forward(b: *Self, op: Block, slot: *Saved, mode: training.ActivationPolicy.Schedule) !void {
            slot.id = b.allocated;
            b.allocated += 1;
            if (slot.id == b.fail_at) return error.InjectedFailure;
            if (op.op == .readout) return std.testing.expectEqual(.discard, mode);
            try std.testing.expectEqual(.checkpoint, mode);
            slot.retained = true;
            try b.tape.save(b.arena, Call{ .saved = slot });
        }
        pub fn adjoint(b: *Self, _: Block, slot: *Saved) !void {
            try std.testing.expect(slot.retained and slot.reversed);
            try std.testing.expectEqual(b.len + 1, b.retired);
            b.indices[b.len] = slot.id;
            b.len += 1;
        }
        pub fn retire(b: *Self, _: Block, _: *Saved) void {
            b.retired += 1;
        }
    };
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var binding = Lowering{ .arena = arena.allocator() };
    var execution = try Execution(Lowering).init(a, same, &binding, &binding.tape);
    defer execution.deinit(a);
    try execution.run();
    try std.testing.expectEqualSlices(usize, &.{ 8, 7, 6, 2, 1, 0, 5, 4, 3 }, binding.indices[0..binding.len]);
    try std.testing.expectEqual(binding.allocated, binding.retired);
    try std.testing.expectError(error.InvalidTrainingGraph, execution.step(0));
    // An exception between recording and replay must retire every open slot.
    var broken = Lowering{ .arena = arena.allocator(), .fail_at = 4 };
    var failed = try Execution(Lowering).init(a, first, &broken, &broken.tape);
    try std.testing.expectError(error.InjectedFailure, failed.run());
    failed.deinit(a);
    try std.testing.expectEqual(5, broken.retired);

    shape.joint_merge = true;
    shape.first_vision = shape.vision_depth;
    const joined = try cache.get(a, &plan, shape);
    try std.testing.expectEqual(Op.merge, joined.nodes[joined.nodes.len - 1].block.op);
    try std.testing.expectEqual(4, joined.nodes.len - joined.forward_count);
    shape.backward = false;
    const evaluation = try cache.get(a, &plan, shape);
    try std.testing.expectEqual(evaluation.nodes.len, evaluation.forward_count);
    try std.testing.expectEqual(1, cache.hits);
    try std.testing.expectEqual(3, cache.misses);
}

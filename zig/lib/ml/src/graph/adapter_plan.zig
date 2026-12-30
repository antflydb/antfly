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

//! Compile supervised LoRA regions once, then bind fresh inputs and tapes.
//! Each forward region owns its tape until the matching reverse call. A
//! frozen downstream block may still be needed to propagate a cotangent.
const std = @import("std");
const calls = @import("calls.zig");
const regions = @import("training_regions.zig");

pub const Role = enum { vision, decoder, head };
pub const Targets = struct {
    vision: bool = false,
    decoder: bool = false,
    head: bool = false,

    pub fn includes(self: Targets, role: Role) bool {
        return switch (role) {
            .vision => self.vision,
            .decoder => self.decoder,
            .head => self.head,
        };
    }
};
pub const Projection = struct {
    module: []const u8,
    role: Role,
    inputs: u32,
    outputs: u32,
};
pub const Input = enum { features, text, multimodal };
pub const Op = enum(u32) { vision, decoder, readout_vjp, decoder_vjp, vision_vjp };

const Source = struct {
    input: Input,
    targets: Targets,

    pub fn len(_: Source) usize {
        return std.meta.tags(Op).len;
    }
    pub fn opcode(_: Source, i: usize) u32 {
        return @intCast(i);
    }
    pub fn root(s: Source, i: usize) bool {
        return switch (@as(Op, @fromBackingInt(@intCast(i)))) {
            .readout_vjp => s.targets.head,
            .decoder_vjp => s.targets.decoder,
            .vision_vjp => s.targets.vision,
            else => false,
        };
    }
    pub fn count(_: Source, i: usize) usize {
        return switch (@as(Op, @fromBackingInt(@intCast(i)))) {
            .vision, .decoder, .readout_vjp => 1,
            .decoder_vjp, .vision_vjp => 2,
        };
    }
    pub fn producer(s: Source, i: usize, j: usize) u32 {
        return switch (@as(Op, @fromBackingInt(@intCast(i)))) {
            .vision => calls.external,
            .decoder => if (s.input == .multimodal) @backingInt(Op.vision) else calls.external,
            .readout_vjp => if (s.input == .features) calls.external else @backingInt(Op.decoder),
            .decoder_vjp => @backingInt(if (j == 0) Op.readout_vjp else Op.decoder),
            .vision_vjp => @backingInt(if (j == 0) Op.decoder_vjp else Op.vision),
        };
    }
};

/// Compact dependency indices. A null source binds an external input.
/// The executor can retire a tape immediately after its final consumer.
pub const Node = struct {
    op: Op,
    src: [2]?u32 = .{ null, null },
    last_use: ?u32,
};

pub const Plan = struct {
    input: Input,
    targets: Targets,
    readout: regions.ReadoutMode,
    storage: [std.meta.tags(Op).len]Node = undefined,
    len: usize = 0,

    pub fn compile(a: std.mem.Allocator, input: Input, targets: Targets) !Plan {
        if (!targets.head and !targets.decoder and !targets.vision) return error.EmptyTrainingTargets;
        if (targets.vision and input != .multimodal) return error.MissingVisionInput;
        if (targets.decoder and input == .features) return error.DetachedTrainingInput;
        var schedule = try calls.compile(a, a, Source{ .input = input, .targets = targets });
        defer schedule.deinit(a);
        const propagate = schedule.entries[@backingInt(Op.decoder_vjp)].live;
        var plan = Plan{
            .input = input,
            .targets = targets,
            .readout = if (!propagate) .weights else if (targets.head) .joint else .features,
        };
        var compact: [std.meta.tags(Op).len]?u32 = @splat(null);
        var cursor: usize = 0;
        for (schedule.entries, 0..) |entry, slot| {
            const operands = schedule.edges[cursor..][0..entry.count];
            cursor += entry.count;
            if (!entry.live) continue;
            var node = Node{
                .op = @fromBackingInt(@intCast(entry.opcode)),
                .last_use = if (entry.consumer == calls.external) null else entry.consumer,
            };
            for (operands, 0..) |edge, j| {
                if (edge.call != calls.external) node.src[j] = compact[edge.call] orelse return error.InvalidExecutionSchedule;
            }
            compact[slot] = @intCast(plan.len);
            plan.storage[plan.len] = node;
            plan.len += 1;
        }
        return plan;
    }

    pub fn steps(self: *const Plan) []const Node {
        return self.storage[0..self.len];
    }

    /// Evaluation uses exactly the forward prefix of the training schedule.
    /// The readout owns score publication as well as the optional VJP seed.
    pub fn execution(self: *const Plan, backward: bool) []const Node {
        const nodes = self.steps();
        if (!backward) for (nodes, 0..) |node, i| {
            if (node.op == .readout_vjp) return nodes[0 .. i + 1];
        };
        return nodes;
    }

    /// Borrow the model adapter's validated names for serialization.
    pub fn exportPlan(self: *const Plan, a: std.mem.Allocator, rank: u32, projections: []const Projection) ![]u8 {
        try self.validateBindings(a, rank, projections);
        return std.json.Stringify.valueAlloc(a, .{
            .version = 1,
            .input = self.input,
            .targets = self.targets,
            .rank = rank,
            .steps = self.steps(),
            .readout = self.readout,
            .projections = projections,
        }, .{});
    }

    /// Specialize the shared differentiable readout graph. Caching logits
    /// across updates is only valid at a frozen input boundary.
    pub fn lowerReadout(self: Plan, a: std.mem.Allocator, cached: bool, rule: @import("training.zig").LowRank) !regions.Program(regions.Readout) {
        if (cached and self.input != .features) return error.DetachedTrainingInput;
        return regions.readout(a, self.readout, cached, rule);
    }

    pub fn validateBindings(self: Plan, a: std.mem.Allocator, rank: u32, projections: []const Projection) !void {
        var names: std.StringHashMapUnmanaged(void) = .empty;
        defer names.deinit(a);
        var seen: std.EnumSet(Role) = .empty;
        for (projections) |p| {
            if (!self.targets.includes(p.role) or p.module.len == 0 or p.inputs == 0 or p.outputs == 0 or rank == 0 or rank > p.inputs) return error.InvalidTrainingProjection;
            if ((try names.getOrPut(a, p.module)).found_existing) return error.DuplicateTrainingProjection;
            seen.insert(p.role);
        }
        for (std.meta.tags(Role)) |role| {
            if (self.targets.includes(role) and !seen.contains(role)) return error.UnboundTrainingRegion;
        }
    }
};

fn expectOps(plan: Plan, expected: []const Op) !void {
    try std.testing.expectEqual(expected.len, plan.len);
    for (plan.steps(), expected) |node, op| try std.testing.expectEqual(op, node.op);
}

test "adapter planner keeps every required upstream path" {
    const a = std.testing.allocator;
    const head = try Plan.compile(a, .features, .{ .head = true });
    try expectOps(head, &.{.readout_vjp});
    const text = try Plan.compile(a, .text, .{ .decoder = true });
    try expectOps(text, &.{ .decoder, .readout_vjp, .decoder_vjp });
    const vision = try Plan.compile(a, .multimodal, .{ .vision = true });
    try expectOps(vision, &.{ .vision, .decoder, .readout_vjp, .decoder_vjp, .vision_vjp });
    try std.testing.expectEqual(3, vision.execution(false).len);
    try std.testing.expectEqual(5, vision.execution(true).len);
    try std.testing.expect(!vision.targets.decoder);
    try std.testing.expectEqual(4, vision.steps()[0].last_use.?);
    try std.testing.expectEqual(3, vision.steps()[1].last_use.?);
    try std.testing.expectEqualDeep([2]?u32{ 2, 1 }, vision.steps()[3].src);
    try std.testing.expectEqualDeep([2]?u32{ 3, 0 }, vision.steps()[4].src);
    try std.testing.expectEqual(null, vision.steps()[4].last_use);
    try std.testing.expectEqual(.features, vision.readout);
    const combined = try Plan.compile(a, .multimodal, .{ .decoder = true, .head = true });
    try expectOps(combined, &.{ .vision, .decoder, .readout_vjp, .decoder_vjp });
    try std.testing.expectEqual(.joint, combined.readout);
    try std.testing.expectError(error.MissingVisionInput, Plan.compile(a, .text, .{ .vision = true }));
    try std.testing.expectError(error.EmptyTrainingTargets, Plan.compile(a, .features, .{}));
    try std.testing.expectError(error.DetachedTrainingInput, Plan.compile(a, .features, .{ .decoder = true }));
    try std.testing.expectError(error.DetachedTrainingInput, text.lowerReadout(a, true, .{ .linear = .{ .rows = 1, .inputs = 8, .outputs = 12 }, .rank = 2 }));
    const proj = Projection{ .role = .decoder, .module = "attention.out", .inputs = 8, .outputs = 8 };
    try text.validateBindings(a, 4, &.{proj});
    try std.testing.expectError(error.UnboundTrainingRegion, combined.validateBindings(a, 4, &.{proj}));
    try std.testing.expectError(error.DuplicateTrainingProjection, text.validateBindings(a, 4, &.{ proj, proj }));
    try std.testing.expectError(error.InvalidTrainingProjection, vision.validateBindings(a, 4, &.{proj}));
}

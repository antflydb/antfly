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

//! Resident training regions for fused operators with custom adjoints.
//! Specialize at comptime so the executor can keep device values opaque,
//! inline command encoding, and never allocate a graph per update.
//! A lowering owns the buffers and stream. Only scalars cross this boundary.
const std = @import("std");
pub const regions = @import("training_regions.zig");
/// A linear stack can lower its VJP without allocating a graph node per layer.
/// Layers in [first,train_end) own parameters. Later frozen layers still pass
/// the seed back. A suffix of saved activations replaces recomputation.
pub const LayerVjp = struct {
    first: usize,
    train_end: usize,
    saved_from: usize,
    pending: usize,

    pub const Step = struct { index: usize, update: bool, saved: ?usize, boundary: bool };

    pub fn compile(depth: usize, first: usize, train_end: usize, saved_tail: usize) !LayerVjp {
        if (first > train_end or train_end > depth or saved_tail > depth) return error.InvalidLayerSchedule;
        return .{ .first = first, .train_end = train_end, .pending = depth, .saved_from = depth - saved_tail };
    }

    pub fn next(self: *LayerVjp) ?Step {
        if (self.pending == self.first) return null;
        self.pending -= 1;
        const i = self.pending;
        return .{ .index = i, .update = i < self.train_end, .saved = if (i >= self.saved_from) i - self.saved_from else null, .boundary = i == self.first };
    }
};

test "layer VJP crosses frozen layers, replays the uncached prefix and stops at the target" {
    var stack = try LayerVjp.compile(5, 1, 3, 2);
    for ([_]usize{ 4, 3, 2, 1 }) |i| {
        const step = stack.next().?;
        try std.testing.expectEqual(i, step.index);
        try std.testing.expectEqual(i <= 2, step.update);
        try std.testing.expectEqual(i == 1, step.boundary);
        try std.testing.expectEqual(@as(?usize, if (i >= 3) i - 3 else null), step.saved);
    }
    try std.testing.expect(stack.next() == null);
    try std.testing.expectError(error.InvalidLayerSchedule, LayerVjp.compile(3, 2, 1, 1));
    try std.testing.expectError(error.InvalidLayerSchedule, LayerVjp.compile(3, 0, 3, 4));
}

/// A checkpoint carries one boundary value through a pure, shape-preserving
/// region. Its original forward does not record intermediates. Reverse
/// materializes them on a private tape after downstream adjoints arrive.
pub const ActivationPolicy = enum {
    retained,
    checkpointed,

    pub const Schedule = enum { capture, checkpoint, discard };

    pub fn schedule(policy: ActivationPolicy, training: bool) Schedule {
        if (!training) return .discard;
        return if (policy == .retained) .capture else .checkpoint;
    }
};

/// Per-invocation adjoints for dynamic operations inside a planned region.
/// Records and their captured views borrow the invocation arena. Consume each
/// tape once, after all downstream regions have supplied their cotangents.
pub const ReverseTape = struct {
    const Call = struct { data: *anyopaque, run: *const fn (*anyopaque) anyerror!void };
    calls: std.ArrayList(Call) = .empty,
    sealed: bool = false,

    pub fn save(self: *ReverseTape, arena: std.mem.Allocator, data: anytype) !void {
        if (self.sealed) return error.ReverseTapeConsumed;
        const D = @TypeOf(data);
        const saved = try arena.create(D);
        saved.* = data;
        try self.calls.append(arena, .{ .data = saved, .run = struct {
            fn apply(ptr: *anyopaque) anyerror!void {
                const d: *D = @ptrCast(@alignCast(ptr));
                try d.reverse();
            }
        }.apply });
    }
    /// A freshly produced result has one owner. All downstream users
    /// contribute before its producer runs in reverse. In-place operations
    /// and borrowed views use save() and leave retirement to that owner.
    pub fn saveResult(self: *ReverseTape, arena: std.mem.Allocator, result: anytype, data: anytype) !void {
        const Owned = struct {
            output: @TypeOf(result),
            op: @TypeOf(data),
            pub fn reverse(d: *@This()) !void {
                try d.op.reverse();
                try d.output.retireGradient();
            }
        };
        try self.save(arena, Owned{ .output = result, .op = data });
    }
    pub fn backward(self: *ReverseTape) !void {
        if (self.sealed) return error.ReverseTapeConsumed;
        try self.backwardRange(0, self.calls.items.len);
    }

    /// Independent branches may accumulate into a common parameter in
    /// forward image order. Their adjoints run in reverse within a range.
    /// The graph executor owns the ranges and consumes each exactly once.
    pub fn backwardRange(self: *ReverseTape, from: usize, to: usize) !void {
        if (from > to or to > self.calls.items.len) return error.InvalidTrainingGraph;
        self.sealed = true;
        const pending = self.calls.items[from..to];
        try replay(pending, {}, struct {
            fn run(c: *const Call, _: void) !void {
                try c.run(c.data);
            }
        }.run);
    }

    /// Statically typed device tapes can share reverse dispatch without
    /// allocating closures. A command captures the resources it needs.
    pub fn replay(calls: anytype, ctx: anytype, comptime run: anytype) !void {
        var i = calls.len;
        while (i != 0) {
            i -= 1;
            try run(&calls[i], ctx);
        }
    }
};

test "shared reverse tape retires a result after all sibling contributions and its producer" {
    const State = struct {
        value: usize = 0,
        retired: bool = false,
        pub fn retireGradient(state: *@This()) !void {
            try std.testing.expect(!state.retired);
            try std.testing.expectEqual(32, state.value);
            state.retired = true;
        }
    };
    const Op = struct {
        result: *State,
        digit: usize,
        pub fn reverse(op: @This()) !void {
            try std.testing.expect(!op.result.retired);
            op.result.value = op.result.value * 10 + op.digit;
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var state = State{};
    var tape = ReverseTape{};
    try tape.saveResult(arena.allocator(), &state, Op{ .result = &state, .digit = 2 });
    try tape.save(arena.allocator(), Op{ .result = &state, .digit = 3 });
    try tape.backward();
    try std.testing.expect(state.retired);
}

test "dynamic reverse tape runs in dependency order and rejects replay" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const Op = struct {
        value: *usize,
        id: usize,
        pub fn reverse(d: @This()) !void {
            d.value.* = d.value.* * 10 + d.id;
        }
    };
    var result: usize = 0;
    var tape = ReverseTape{};
    for (1..4) |id| try tape.save(arena.allocator(), Op{ .value = &result, .id = id });
    try tape.backward();
    try std.testing.expectEqual(321, result);
    try std.testing.expectError(error.ReverseTapeConsumed, tape.backward());
    try std.testing.expectError(error.ReverseTapeConsumed, tape.save(arena.allocator(), Op{ .value = &result, .id = 4 }));
}

pub const ReversePlan = @import("reverse_plan.zig").ReversePlan;
pub const blocks = @import("training_blocks.zig");
pub const adapters = @import("adapter_plan.zig");
test {
    _ = regions;
    _ = adapters;
    _ = blocks;
}

pub const Reduction = enum { sum, mean };

/// A shared objective consumes all partitions before it can seed any VJP.
/// Each rank replays only the rows it contributed. Normalization belongs
/// to the objective, so both the embedding and gradient joins are sums.
pub fn jointVjp(executor: anytype, partitions: usize) !f32 {
    if (partitions == 0) return error.EmptyTrainingBatch;
    for (0..partitions) |i| try executor.forward(i);
    try executor.join(.sum);
    const loss = try executor.loss();
    for (0..partitions) |i| try executor.vjp(i);
    try executor.reduce(.sum);
    return loss;
}

/// Forward and replay must use identical row ranges and owners. Each
/// partition starts at ordinal zero. Remote rows need a zero contribution
/// during capture and no work during replay. Idle ranks still join both sums.
pub const RowSchedule = struct {
    rows: usize,
    width: usize,
    next_row: usize = 0,

    pub const Span = struct { start: usize, end: usize, local: bool };

    pub fn init(rows: usize, width: usize) !RowSchedule {
        if (width == 0) return error.EmptyTrainingBatch;
        return .{ .rows = rows, .width = width };
    }

    pub fn next(self: *RowSchedule, world: anytype) ?Span {
        const start = self.next_row;
        if (start == self.rows) return null;
        self.next_row += @min(self.rows - start, self.width);
        return .{ .start = start, .end = self.next_row, .local = world.owns(start / self.width) };
    }
};

test "joint VJP partitions cover the tail once and replay on the same rank" {
    const World = struct {
        rank: usize,
        pub fn owns(w: @This(), index: usize) bool {
            return index % 4 == w.rank;
        }
    };
    try std.testing.expectError(error.EmptyTrainingBatch, RowSchedule.init(7, 0));
    var counts: [7]u8 = @splat(0);
    for (0..4) |rank| {
        const world = World{ .rank = rank };
        var capture = try RowSchedule.init(7, 3);
        var replay = capture;
        var owned: usize = 0;
        while (capture.next(world)) |span| {
            try std.testing.expectEqual(span, replay.next(world).?);
            if (!span.local) continue;
            for (counts[span.start..span.end]) |*count| count.* += 1;
            owned += span.end - span.start;
        }
        try std.testing.expectEqual(([_]usize{ 3, 3, 1, 0 })[rank], owned);
        try std.testing.expectEqual(null, replay.next(world));
    }
    try std.testing.expectEqualSlices(u8, &[_]u8{ 1, 1, 1, 1, 1, 1, 1 }, &counts);
}

/// A causal readout consumes the last supervised rows of a sequence.
/// Keep offsets in elements so BF16 feature and F32 adjoint views always
/// describe the same tokens. Publication rounds the complete seed once,
/// after both the frozen and trainable contributions have accumulated.
pub const SupervisedSuffix = struct {
    prefix: u32,
    supervised: u32,

    pub const Publication = enum { f32, bf16_values_f32 };

    pub fn init(rows: usize, labels: usize, width: u32) !SupervisedSuffix {
        if (labels == 0 or labels > rows or width == 0) return error.InvalidShape;
        const total = try std.math.mul(u32, std.math.cast(u32, rows) orelse return error.InvalidShape, width);
        const supervised = @as(u32, @intCast(labels)) * width;
        return .{ .prefix = total - supervised, .supervised = supervised };
    }

    pub fn view(self: SupervisedSuffix, comptime T: type, buffer: anytype) !@TypeOf(buffer) {
        return buffer.borrowRange(try std.math.mul(usize, self.prefix, @sizeOf(T)), try std.math.mul(usize, self.supervised, @sizeOf(T)));
    }

    /// Replay the reverse part of a compiled live plan on already recorded tapes.
    /// Validate the requested adjoints before publishing any gradients.
    pub fn backward(self: SupervisedSuffix, plan: *const adapters.Plan, publication: Publication, executor: anytype) !f64 {
        const has_vision = @hasDecl(@TypeOf(executor.*), "visionVjp");
        if (plan.readout != .features and plan.readout != .joint) return error.DetachedTrainingInput;
        if (plan.targets.vision and !has_vision) return error.MissingVisionAdjoint;
        var loss: ?f64 = null;
        for (plan.steps()) |node| switch (node.op) {
            .vision, .decoder => continue,
            .readout_vjp => {
                if (self.prefix != 0) try executor.zeroPrefix(self.prefix);
                loss = try executor.readoutVjp(self, plan.readout);
                if (publication == .bf16_values_f32) try executor.roundSeed(self.prefix + self.supervised);
            },
            .decoder_vjp => try executor.decoderVjp(),
            .vision_vjp => if (has_vision) try executor.visionVjp(),
        };
        return loss orelse error.InvalidExecutionSchedule;
    }
};

test "supervised suffix seeds the matching rows before decoder backward" {
    const Probe = struct {
        order: u32 = 0,
        fail: bool = false,
        pub fn zeroPrefix(self: *@This(), count: u32) !void {
            try std.testing.expectEqual(6, count);
            self.order = self.order * 10 + 1;
        }
        pub fn readoutVjp(self: *@This(), layout: SupervisedSuffix, mode: regions.ReadoutMode) !f64 {
            try std.testing.expectEqual(.joint, mode);
            try std.testing.expectEqual(4, layout.supervised);
            self.order = self.order * 10 + 2;
            if (self.fail) return error.Abort;
            return 0.75;
        }
        pub fn roundSeed(self: *@This(), count: u32) !void {
            try std.testing.expectEqual(10, count);
            self.order = self.order * 10 + 3;
        }
        pub fn decoderVjp(self: *@This()) !void {
            self.order = self.order * 10 + 4;
        }
    };
    const schedule = try adapters.Plan.compile(std.testing.allocator, .text, .{ .decoder = true, .head = true });
    const image = try adapters.Plan.compile(std.testing.allocator, .multimodal, .{ .vision = true });
    const plan = try SupervisedSuffix.init(5, 2, 2);
    var probe = Probe{};
    try std.testing.expectError(error.MissingVisionAdjoint, plan.backward(&image, .f32, &probe));
    try std.testing.expectEqual(@as(f64, 0.75), try plan.backward(&schedule, .bf16_values_f32, &probe));
    try std.testing.expectEqual(1234, probe.order);
    probe = .{};
    _ = try (try SupervisedSuffix.init(2, 2, 2)).backward(&schedule, .f32, &probe);
    try std.testing.expectEqual(24, probe.order);
    probe = .{ .fail = true };
    try std.testing.expectError(error.Abort, plan.backward(&schedule, .bf16_values_f32, &probe));
    try std.testing.expectEqual(12, probe.order);
    try std.testing.expectError(error.InvalidShape, SupervisedSuffix.init(1, 2, 1));
    try std.testing.expectError(error.InvalidShape, SupervisedSuffix.init(1, 0, 1));
    try std.testing.expectError(error.Overflow, SupervisedSuffix.init(std.math.maxInt(u32), 1, 2));
}

/// Independent per-example objectives. The VJP produces a fresh local
/// gradient. Fold the window locally, reduce once, then measure and clip
/// the *reduced* gradient before touching weights or optimizer state.
/// With one microbatch the gradient already occupies its destination.
pub const Update = struct {
    microbatches: u32 = 1,

    pub fn single(executor: anytype) !Result {
        return (Update{}).run(executor, false);
    }

    pub const Result = struct { loss: f64, gradient_norm: f64, scale: f32 };

    /// Single-batch device lowering. The validation token includes the
    /// decision to skip publication on nonfinite loss or gradient. No host
    /// result may be required by applyGuarded. Read metrics only afterwards.
    pub fn executeResident(plan: Update, executor: anytype) !Result {
        if (plan.microbatches != 1) return error.UnsupportedAccumulation;
        const losses = try executor.lossAndVjp(0);
        const token = try executor.reduceAndClip(.mean, losses);
        try executor.applyGuarded(token);
        const result = try executor.report(token);
        if (!std.math.isFinite(result.loss)) return error.NonFiniteTrainingLoss;
        if (!std.math.isFinite(result.gradient_norm) or result.gradient_norm < 0) return error.NonFiniteTrainingGradient;
        if (!(result.scale >= 0 and result.scale <= 1)) return error.InvalidOptimizerState;
        return result;
    }

    pub fn execute(plan: Update, executor: anytype) !Result {
        return plan.run(executor, true);
    }

    fn run(plan: Update, executor: anytype, comptime window: bool) !Result {
        if (plan.microbatches == 0) return error.EmptyTrainingBatch;
        var total: f64 = 0;
        for (0..plan.microbatches) |i| {
            total += try executor.lossAndVjp(i);
            if (window and plan.microbatches > 1) try executor.accumulate(i, plan.microbatches);
        }
        const loss = total / @as(f64, @floatFromInt(plan.microbatches));
        try executor.reduce(.mean);
        const norm = try executor.norm();
        if (!std.math.isFinite(loss)) return error.NonFiniteTrainingLoss;
        if (!std.math.isFinite(norm) or norm < 0) return error.NonFiniteTrainingGradient;
        const scale: f32 = if (window) try executor.clip(norm) else 1;
        try executor.apply();
        return .{ .loss = loss, .gradient_norm = norm, .scale = scale };
    }
};

test "resident graph folds before reducing, clips before applying and aborts on failure" {
    const Probe = struct {
        gradient: f64 = 0,
        sum: f64 = 0,
        updates: usize = 0,
        fail: bool = false,
        pub fn lossAndVjp(p: *@This(), i: usize) !f64 {
            p.gradient = if (i == 0) 2 else 6;
            return p.gradient;
        }
        pub fn accumulate(p: *@This(), _: usize, count: u32) !void {
            p.sum += p.gradient / @as(f64, @floatFromInt(count));
            p.gradient = p.sum;
        }
        pub fn reduce(p: *@This(), op: Reduction) !void {
            try std.testing.expectEqual(Reduction.mean, op);
            try std.testing.expectEqual(4, p.gradient);
            p.gradient = (p.gradient + 8) / 2;
        }
        pub fn norm(p: *@This()) !f64 {
            return p.gradient;
        }
        pub fn clip(p: *@This(), value: f64) !f32 {
            if (p.fail) return error.Abort;
            p.gradient = value / 2;
            return 0.5;
        }
        pub fn apply(p: *@This()) !void {
            try std.testing.expectEqual(3, p.gradient);
            p.updates += 1;
        }
    };
    const plan = Update{ .microbatches = 2 };
    var probe = Probe{};
    const result = try plan.execute(&probe);
    try std.testing.expectEqual(4, result.loss);
    try std.testing.expectEqual(6, result.gradient_norm);
    try std.testing.expectEqual(1, probe.updates);
    var aborted = Probe{ .fail = true };
    try std.testing.expectError(error.Abort, plan.execute(&aborted));
    try std.testing.expectEqual(0, aborted.updates);
}

test "resident graph joint objective seeds all VJPs before a single gradient SUM" {
    const Probe = struct {
        next: usize = 0,
        pub fn forward(p: *@This(), i: usize) !void {
            try std.testing.expectEqual(p.next, i);
            p.next += 1;
        }
        pub fn join(p: *@This(), op: Reduction) !void {
            try std.testing.expectEqual(2, p.next);
            try std.testing.expectEqual(Reduction.sum, op);
            p.next += 1;
        }
        pub fn loss(p: *@This()) !f32 {
            try std.testing.expectEqual(3, p.next);
            p.next += 1;
            return 0.5;
        }
        pub fn vjp(p: *@This(), i: usize) !void {
            try std.testing.expectEqual(4 + i, p.next);
            p.next += 1;
        }
        pub fn reduce(p: *@This(), op: Reduction) !void {
            try std.testing.expectEqual(6, p.next);
            try std.testing.expectEqual(Reduction.sum, op);
            p.next += 1;
        }
    };
    var probe = Probe{};
    try std.testing.expectError(error.EmptyTrainingBatch, jointVjp(&probe, 0));
    try std.testing.expectEqual(0.5, try jointVjp(&probe, 2));
    try std.testing.expectEqual(7, probe.next);
}

/// Reverse-mode traversal for a chain with tied parameters. A visit owns
/// its activation record. Several visits may contribute to one parameter
/// slot, so only the first reverse visit can overwrite its cotangent.
pub fn TiedVjp(comptime Visit: type, comptime slots: usize, comptime slotFor: fn (Visit) usize) type {
    return struct {
        pending: []const Visit,
        written: [slots]bool = @splat(false),

        const Instruction = struct { ordinal: usize, visit: Visit, accumulate: bool };

        pub fn next(self: *@This()) !?Instruction {
            if (self.pending.len == 0) return null;
            const index = self.pending.len - 1;
            const visit = self.pending[index];
            const slot = slotFor(visit);
            if (slot >= slots) return error.InvalidGradientSlot;
            const accumulate = self.written[slot];
            self.written[slot] = true;
            self.pending.len = index;
            return .{ .ordinal = index, .visit = visit, .accumulate = accumulate };
        }
    };
}

test "resident graph tied visits initialize each parameter gradient exactly once" {
    const Chain = TiedVjp(usize, 3, struct {
        fn slot(i: usize) usize {
            return i;
        }
    }.slot);
    var it = Chain{ .pending = &.{ 0, 1, 1, 2, 1 } };
    for ([_]bool{ false, false, true, true, false }, 0..) |expected, i| {
        const op = (try it.next()).?;
        try std.testing.expectEqual(4 - i, op.ordinal);
        try std.testing.expectEqual(expected, op.accumulate);
    }
    try std.testing.expectEqual(null, try it.next());
    var bad = Chain{ .pending = &.{3} };
    try std.testing.expectError(error.InvalidGradientSlot, bad.next());
}

/// Row-major Y = X W^T. Keep the reduction axis and transposition in
/// the graph. Device lowerings choose arithmetic and publication policy.
pub const Linear = struct {
    rows: usize,
    inputs: usize,
    outputs: usize,

    pub const Product = struct { m: usize, n: usize, k: usize, transpose_left: bool };

    pub fn inputGradient(s: Linear) Product {
        return .{ .m = s.rows, .n = s.inputs, .k = s.outputs, .transpose_left = false };
    }

    pub fn weightGradient(s: Linear) Product {
        return .{ .m = s.outputs, .n = s.inputs, .k = s.rows, .transpose_left = true };
    }
};

/// Z = X A^T, Y = Z B^T. Both consumers of dZ run after its producer.
/// The two independent products at the first layer of reverse execution
/// may be reordered to preserve the backend's existing scratch schedule.
pub const LowRank = struct {
    linear: Linear,
    rank: usize,

    pub const Order = enum { rank_first, weight_first };
    pub const Target = enum { dz, db, da, dx };

    /// Both the region recorder and resident executors consume this order.
    pub fn forward(s: LowRank, buffers: anytype, executor: anytype) !void {
        if (s.rank == 0 or s.linear.rows == 0 or s.linear.inputs == 0 or s.linear.outputs == 0) return error.InvalidShape;
        try executor.project(.{ .rows = s.linear.rows, .inputs = s.linear.inputs, .outputs = s.rank }, buffers.z, buffers.x, buffers.a);
        try executor.project(.{ .rows = s.linear.rows, .inputs = s.rank, .outputs = s.linear.outputs }, buffers.delta, buffers.z, buffers.b);
    }

    pub fn product(s: LowRank, comptime target: Target) Linear.Product {
        const outer = Linear{ .rows = s.linear.rows, .inputs = s.rank, .outputs = s.linear.outputs };
        const inner = Linear{ .rows = s.linear.rows, .inputs = s.linear.inputs, .outputs = s.rank };
        return switch (target) {
            .dz => outer.inputGradient(),
            .db => outer.weightGradient(),
            .da => inner.weightGradient(),
            .dx => inner.inputGradient(),
        };
    }

    pub fn backward(s: LowRank, comptime order: Order, buffers: anytype, executor: anytype) !void {
        if (s.rank == 0 or s.linear.rows == 0 or s.linear.inputs == 0 or s.linear.outputs == 0 or
            (buffers.weights == null and buffers.dx == null)) return error.InvalidShape;
        const sequence: [4]Target = if (order == .rank_first) .{ .dz, .db, .da, .dx } else .{ .db, .dz, .da, .dx };
        inline for (sequence) |target| {
            switch (target) {
                .dz => try executor.contract(target, s.product(target), buffers.dz, buffers.dy, buffers.b),
                .db => if (buffers.weights) |dw| try executor.contract(target, s.product(target), dw.b, buffers.dy, buffers.z),
                .da => if (buffers.weights) |dw| try executor.contract(target, s.product(target), dw.a, buffers.dz, buffers.x),
                .dx => if (buffers.dx) |dx| try executor.contract(target, s.product(target), dx, buffers.dz, buffers.a),
            }
        }
    }
};

test "resident graph low rank gradients respect shapes, ordering and requested outputs" {
    const Probe = struct {
        calls: usize = 0,
        pub fn contract(p: *@This(), comptime target: LowRank.Target, shape: Linear.Product, dst: []f64, lhs: []const f64, rhs: []const f64) !void {
            try std.testing.expectEqual(shape.m * shape.n, dst.len);
            try std.testing.expectEqual(shape.k * shape.n, rhs.len);
            try std.testing.expectEqual(shape.m * shape.k, lhs.len);
            try std.testing.expectEqual(target == .da or target == .db, shape.transpose_left);
            for (0..shape.m) |i| for (0..shape.n) |j| {
                var sum: f64 = 0;
                for (0..shape.k) |k| sum += lhs[if (shape.transpose_left) k * shape.m + i else i * shape.k + k] * rhs[k * shape.n + j];
                dst[i * shape.n + j] = sum;
            };
            p.calls += 1;
        }
    };
    const shape = LowRank{ .linear = .{ .rows = 2, .inputs = 3, .outputs = 2 }, .rank = 1 };
    const Weights = struct { a: []f64, b: []f64 };
    inline for (.{ LowRank.Order.rank_first, LowRank.Order.weight_first }) |order| {
        var dz: [2]f64 = undefined;
        var da: [3]f64 = undefined;
        var db: [2]f64 = undefined;
        var dx: [6]f64 = undefined;
        var inputs = .{
            .x = &[_]f64{ 1, 2, 3, 4, 5, 6 },
            .a = &[_]f64{ 1, 0, -1 },
            .b = &[_]f64{ 2, 3 },
            .z = &[_]f64{ -2, -2 },
            .dy = &[_]f64{ 1, 2, 3, 4 },
            .dz = &dz,
            .dx = @as(?[]f64, &dx),
            .weights = @as(?Weights, .{ .a = &da, .b = &db }),
        };
        var p = Probe{};
        try shape.backward(order, inputs, &p);
        try std.testing.expectEqualSlices(f64, &.{ 8, 18 }, &dz);
        try std.testing.expectEqualSlices(f64, &.{ 80, 106, 132 }, &da);
        try std.testing.expectEqualSlices(f64, &.{ -8, -12 }, &db);
        try std.testing.expectEqualSlices(f64, &.{ 8, 0, -8, 18, 0, -18 }, &dx);
        inputs.weights = null;
        try shape.backward(order, inputs, &p);
        try std.testing.expectEqual(6, p.calls);
        inputs.dx = null;
        try std.testing.expectError(error.InvalidShape, shape.backward(order, inputs, &p));
    }
}

/// Products for one head of S = Q Kᵀ, P = softmax(S), C = P V.
/// Layout transforms, scaling, masking and precision belong to the lowering.
/// The relative-position path recomputes S and fuses P with the softmax VJP.
pub const Attention = struct {
    rows: u32,
    width: u32,

    pub const Value = enum { q, k, v, score, p, dc, dp, ds, dq, dk, dv };

    pub fn Registers(comptime T: type) type {
        return std.EnumArray(Value, T);
    }
    pub const Schedule = enum { saved, reuse_query, replay_scores };

    /// One token-major sequence. A query head reads one KV head. The
    /// transposed products sum the query group into a single KV output.
    pub const Grouped = struct {
        shape: Attention,
        heads: u32,
        kv: u32,
        causal: bool,
        pub const Forward = enum { score, softmax, context };
        pub const forward = [_]Forward{ .score, .softmax, .context };

        pub fn init(q: usize, key: usize, value: usize, rows: usize, width: usize, causal: bool) !Grouped {
            if (rows == 0 or width == 0 or q == 0 or key == 0 or key != value or q % key != 0 or key % rows != 0 or (key / rows) % width != 0 or q > std.math.maxInt(u32) or q / width > std.math.maxInt(u32) / rows) return error.InvalidShape;
            return .{ .shape = .{ .rows = @intCast(rows), .width = @intCast(width) }, .heads = @intCast(q / rows / width), .kv = @intCast(key / rows / width), .causal = causal };
        }
        pub fn scores(p: Grouped) usize {
            return @as(usize, p.shape.rows) * p.heads * p.shape.rows;
        }
    };
    test "token major attention validates the KV group and score extent" {
        const p = try Grouped.init(5 * 4 * 72, 5 * 2 * 72, 5 * 2 * 72, 5, 72, true);
        try std.testing.expectEqual(100, p.scores());
        try std.testing.expectError(error.InvalidShape, Grouped.init(5 * 3 * 72, 5 * 2 * 72, 5 * 2 * 72, 5, 72, false));
        try std.testing.expectError(error.InvalidShape, Grouped.init(65536, 65536, 65536, 65536, 1, false));
    }
    pub const Product = struct {
        left: Value,
        right: Value,
        m: u32,
        n: u32,
        k: u32,
        transpose_left: bool = false,
        transpose_right: bool = false,
    };

    /// dS consumes dP before its buffer can be reused. The packed schedule
    /// publishes dK before dQ overwrites Q. Replay produces P alongside dS.
    pub fn backward(comptime schedule: Schedule) []const Value {
        return switch (schedule) {
            .saved => &.{ .dv, .dp, .ds, .dq, .dk },
            .reuse_query => &.{ .dv, .dp, .ds, .dk, .dq },
            .replay_scores => &.{ .score, .dp, .ds, .dq, .dk, .dv },
        };
    }

    pub fn product(a: Attention, comptime dst: Value) Product {
        return switch (dst) {
            .score, .dp => .{
                .left = if (dst == .score) .q else .dc,
                .right = if (dst == .score) .k else .v,
                .m = a.rows,
                .n = a.rows,
                .k = a.width,
                .transpose_right = true,
            },
            .dq, .dk, .dv => .{
                .left = if (dst == .dv) .p else .ds,
                .right = switch (dst) {
                    .dq => .k,
                    .dk => .q,
                    .dv => .dc,
                    else => unreachable,
                },
                .m = a.rows,
                .n = a.width,
                .k = a.rows,
                .transpose_left = dst != .dq,
            },
            else => @compileError("expected an attention contraction"),
        };
    }
};

/// Stable permutation for fixed top-k routes. Each token contributes at most
/// once to each expert. The inverse maps expert outputs back to token order.
pub fn groupRoutes(ids: []const u32, top_k: u32, starts: []u32, order: []u32, inverse: []u32) !void {
    if (top_k == 0 or starts.len <= top_k or ids.len % top_k != 0 or ids.len > std.math.maxInt(u32) or
        order.len != ids.len or inverse.len != ids.len) return error.InvalidTrainingRoute;
    @memset(starts, 0);
    var row: usize = 0;
    while (row < ids.len) : (row += top_k) {
        const selected = ids[row..][0..top_k];
        for (selected, 0..) |expert, i| {
            if (expert >= starts.len - 1 or std.mem.indexOfScalar(u32, selected[0..i], expert) != null) return error.InvalidTrainingRoute;
            starts[expert] += 1;
        }
    }
    for (1..starts.len) |i| starts[i] += starts[i - 1];
    // Fill from the end so the final cursors are the prefix offsets.
    var i = ids.len;
    while (i > 0) {
        i -= 1;
        const slot = &starts[ids[i]];
        slot.* -= 1;
        order[slot.*] = @intCast(i);
        inverse[i] = slot.*;
    }
}

/// Two projections with a pointwise (possibly gated) activation. The route
/// weight VJP consumes the projected output, even for frozen experts. Dense
/// blocks can elide that product during replay. Each binding keeps the exact
/// expanded weight used in forward alive until its last reverse consumer.
pub const FeedForward = struct {
    pub const Mode = enum { forward, backward, routed_backward };
    pub const Layer = enum { expand, project };

    pub fn run(comptime mode: Mode, op: anytype, x: anytype, dy: if (mode == .forward) void else @TypeOf(x)) !@TypeOf(x) {
        const first = try op.linear(.expand, x);
        const act = try op.activation(first);
        if (mode == .forward) return op.linear(.project, act);
        if (mode == .routed_backward) _ = try op.linear(.project, act);
        const da = try op.linearVjp(.project, act, dy);
        const dz = try op.activationVjp(first, da);
        return op.linearVjp(.expand, x, dz);
    }
};

test "resident graph attention schedules match directional differences for all three inputs" {
    const Ref = struct {
        const Vec = [6]f64;
        const Inputs = struct { q: Vec, k: Vec, v: Vec };
        const seed: Vec = .{ -0.6, 0.1, 0.4, 0.3, -0.2, 0.7 };

        // Direct evaluation of the two-key scalar objective, independent of
        // the matrix descriptors and their operand/transposition choices.
        fn loss(x: Inputs, p: *Vec) f64 {
            var result: f64 = 0;
            for (0..2) |i| {
                var diff: f64 = 0;
                for (0..3) |j| diff += x.q[3 * i + j] * (x.k[3 + j] - x.k[j]);
                const a = 1 / (1 + @exp(diff));
                p[2 * i] = a;
                p[2 * i + 1] = 1 - a;
                for (0..3) |j| result += seed[3 * i + j] * (a * x.v[j] + (1 - a) * x.v[3 + j]);
            }
            return result;
        }
    };
    const x = Ref.Inputs{
        .q = .{ 0.2, 0.3, 0.4, -0.2, 0.7, 0.6 },
        .k = .{ 0.1, -0.4, 0.6, 0.4, 0.2, 0.5 },
        .v = .{ 0.4, -0.2, 0.9, -0.7, 0.8, 0.1 },
    };
    const shape = Attention{ .rows = 2, .width = 3 };
    inline for (comptime std.meta.tags(Attention.Schedule)) |schedule| {
        var reg = Attention.Registers(Ref.Vec).initFill(@splat(std.math.nan(f64)));
        reg.set(.q, x.q);
        reg.set(.k, x.k);
        reg.set(.v, x.v);
        reg.set(.dc, Ref.seed);
        if (schedule != .replay_scores) _ = Ref.loss(x, reg.getPtr(.p));
        inline for (comptime Attention.backward(schedule)) |dst| {
            const out = reg.getPtr(dst);
            if (dst == .ds) {
                const p = reg.getPtr(.p);
                const dp = reg.get(.dp);
                for ([_]usize{ 0, 2 }) |i| {
                    if (schedule == .replay_scores) {
                        const s = reg.get(.score);
                        p[i] = @exp(s[i]) / (@exp(s[i]) + @exp(s[i + 1]));
                        p[i + 1] = 1 - p[i];
                    }
                    const dot = p[i] * dp[i] + p[i + 1] * dp[i + 1];
                    for (i..i + 2) |j| out[j] = p[j] * (dp[j] - dot);
                }
            } else {
                const op = shape.product(dst);
                const lhs = reg.get(op.left);
                const rhs = reg.get(op.right);
                for (0..op.m) |i| {
                    for (0..op.n) |j| {
                        var sum: f64 = 0;
                        for (0..op.k) |k| sum += lhs[if (op.transpose_left) k * op.m + i else i * op.k + k] *
                            rhs[if (op.transpose_right) j * op.k + k else k * op.n + j];
                        out[i * op.n + j] = sum;
                    }
                }
            }
        }
        inline for (.{ "q", "k", "v" }, .{ Attention.Value.dq, .dk, .dv }) |name, dst| {
            for (reg.get(dst), 0..) |grad, i| {
                var plus = x;
                var minus = x;
                const eps = 1e-5;
                @field(plus, name)[i] += eps;
                @field(minus, name)[i] -= eps;
                var p: Ref.Vec = undefined;
                const fd = (Ref.loss(plus, &p) - Ref.loss(minus, &p)) / (2 * eps);
                try std.testing.expectApproxEqAbs(fd, grad, 1e-9);
            }
        }
    }
}

test "resident graph stable route groups skip empty experts and invert every assignment" {
    var starts: [5]u32 = undefined;
    var order: [6]u32 = undefined;
    var inverse: [6]u32 = undefined;
    try groupRoutes(&.{ 3, 0, 2, 3, 0, 2 }, 2, &starts, &order, &inverse);
    try std.testing.expectEqualSlices(u32, &.{ 0, 2, 2, 4, 6 }, &starts);
    try std.testing.expectEqualSlices(u32, &.{ 1, 4, 2, 5, 0, 3 }, &order);
    for (order, 0..) |id, i| try std.testing.expectEqual(i, inverse[id]);
    try std.testing.expectError(error.InvalidTrainingRoute, groupRoutes(&.{ 3, 0, 2, 2, 0, 2 }, 2, &starts, &order, &inverse));
    try std.testing.expectError(error.InvalidTrainingRoute, groupRoutes(&.{ 3, 4, 2, 1, 0, 2 }, 2, &starts, &order, &inverse));
    try std.testing.expectError(error.InvalidTrainingRoute, groupRoutes(&.{ 3, 0, 2, 1, 0, 2 }, 0, &starts, &order, &inverse));
}

test "resident graph dense and routed feed-forward VJPs share derivatives and preserve router inputs" {
    const Op = struct {
        projected: ?f64 = null,
        d_expand: f64 = 0,
        d_project: f64 = 0,

        pub fn linear(o: *@This(), comptime layer: FeedForward.Layer, x: f64) !f64 {
            if (layer == .expand) return x * 2;
            o.projected = x * 3;
            return o.projected.?;
        }
        pub fn linearVjp(o: *@This(), comptime layer: FeedForward.Layer, x: f64, dy: f64) !f64 {
            if (layer == .expand) {
                o.d_expand = dy * x;
                return dy * 2;
            }
            o.d_project = dy * x;
            return dy * 3;
        }
        pub fn activation(_: *@This(), x: f64) !f64 {
            return x * x;
        }
        pub fn activationVjp(_: *@This(), x: f64, dy: f64) !f64 {
            return 2 * x * dy;
        }
    };
    const x: f64 = 0.5;
    var f = Op{};
    try std.testing.expectEqual(3, try FeedForward.run(.forward, &f, x, {}));
    inline for (.{ FeedForward.Mode.backward, .routed_backward }) |mode| {
        var op = Op{};
        try std.testing.expectEqual(-6, try FeedForward.run(mode, &op, x, -0.5));
        try std.testing.expectEqual(-1.5, op.d_expand);
        try std.testing.expectEqual(-0.5, op.d_project);
        try std.testing.expectEqual(if (mode == .backward) null else f.projected, op.projected);
    }
}

/// Logical tape for a tied residual stack. Each visit replaces the current
/// value or publishes it as a new prefix. A restore passes both completed
/// loop outputs to the next invocation. Physical tensors stay backend-owned.
pub const ResidualAction = enum { none, save, restore };
pub const ResidualVisit = struct { action: ResidualAction = .none, publish: bool };

pub fn ResidualPlan(comptime count: usize, comptime slots: usize) type {
    return struct {
        pub const Step = struct {
            action: ResidualAction,
            stack: [slots]usize,
            depth: usize,
            bank: [2]usize,
            bank_version: usize,
            bank_slot: usize,
            before: usize,
            after: usize,

            pub fn publishes(step: Step) bool {
                return step.before != step.after;
            }
        };
        steps: [count]Step = undefined,
        stack: [slots]usize = @splat(0),
        versions: usize = 1,

        pub fn compile(visits: *const [count]ResidualVisit) !@This() {
            var plan = @This(){};
            var depth: usize = 0;
            var version: usize = 0;
            var saved: ?struct { depth: usize, version: usize, stack: [slots]usize } = null;
            var bank: [2]usize = @splat(0);
            var bank_version: usize = 0;
            var bank_slot: usize = 0;
            for (visits, &plan.steps, 1..) |visit, *step, value| {
                switch (visit.action) {
                    .none => {},
                    .save => saved = .{ .depth = depth, .version = version, .stack = plan.stack },
                    .restore => {
                        const prefix = saved orelse return error.InvalidResidualSchedule;
                        if (depth != prefix.depth + 2) return error.InvalidResidualSchedule;
                        bank = .{ plan.stack[depth - 1], plan.stack[depth] };
                        bank_version = version;
                        bank_slot = depth - 1;
                        depth = prefix.depth;
                        version = prefix.version;
                        plan.stack = prefix.stack;
                    },
                }
                step.* = .{ .action = visit.action, .stack = plan.stack, .depth = depth, .bank = bank, .bank_version = bank_version, .bank_slot = bank_slot, .before = version, .after = version };
                if (visit.publish) {
                    depth += 1;
                    if (depth >= slots) return error.InvalidResidualSchedule;
                    version = plan.versions;
                    plan.versions += 1;
                    step.after = version;
                }
                plan.stack[depth] = value;
            }
            if (depth + 1 != slots) return error.InvalidResidualSchedule;
            return plan;
        }
    };
}

test "residual plan records repeated restores, message sources and distinct adjoint versions" {
    const save = ResidualVisit{ .action = .save, .publish = true };
    const next = ResidualVisit{ .publish = true };
    const restore = ResidualVisit{ .action = .restore, .publish = true };
    const replace = ResidualVisit{ .publish = false };
    const p = try ResidualPlan(8, 4).compile(&.{ next, save, next, replace, restore, next, restore, next });
    try std.testing.expectEqualDeep([2]usize{ 2, 4 }, p.steps[4].bank);
    try std.testing.expectEqualDeep([2]usize{ 5, 6 }, p.steps[6].bank);
    try std.testing.expectEqual(1, p.steps[6].before);
    try std.testing.expectEqual(5, p.steps[6].bank_version);
    try std.testing.expectEqual(2, p.steps[6].bank_slot);
    try std.testing.expectEqualDeep([4]usize{ 0, 1, 7, 8 }, p.stack);
    try std.testing.expectEqual(8, p.versions);
    try std.testing.expectError(error.InvalidResidualSchedule, ResidualPlan(1, 2).compile(&.{restore}));
    try std.testing.expectError(error.InvalidResidualSchedule, ResidualPlan(2, 2).compile(&.{ save, restore }));
    try std.testing.expectError(error.InvalidResidualSchedule, ResidualPlan(1, 1).compile(&.{next}));
    try std.testing.expectError(error.InvalidResidualSchedule, ResidualPlan(1, 2).compile(&.{replace}));
}

test "supervised suffix propagates through frozen decoder into vision" {
    const Tape = struct {
        order: u32 = 0,
        pub fn zeroPrefix(_: *@This(), _: u32) !void {
            return error.UnexpectedPrefix;
        }
        pub fn roundSeed(_: *@This(), _: u32) !void {
            return error.UnexpectedRounding;
        }
        pub fn readoutVjp(self: *@This(), _: SupervisedSuffix, mode: regions.ReadoutMode) !f64 {
            try std.testing.expectEqual(.features, mode);
            self.order = 1;
            return 1;
        }
        pub fn decoderVjp(self: *@This()) !void {
            self.order = self.order * 10 + 2;
        }
        pub fn visionVjp(self: *@This()) !void {
            self.order = self.order * 10 + 3;
        }
    };
    var tape = Tape{};
    const suffix = try SupervisedSuffix.init(1, 1, 1);
    const detached = try adapters.Plan.compile(std.testing.allocator, .features, .{ .head = true });
    try std.testing.expectError(error.DetachedTrainingInput, suffix.backward(&detached, .f32, &tape));
    const schedule = try adapters.Plan.compile(std.testing.allocator, .multimodal, .{ .vision = true });
    _ = try suffix.backward(&schedule, .f32, &tape);
    try std.testing.expectEqual(123, tape.order);
}

/// Frozen gated experts with trainable upstream routing. All matrices share
/// the same widths. A backend may batch the two elementwise phases across
/// groups. Save the preactivation pair and projected routes for the VJP.
/// The program and its compact permutation tables borrow the invocation arena.
pub const RoutedFeedForward = struct {
    /// Packed and grouped contractions can round differently. Resolve the
    /// schedule before binding weights or deriving an optimizer identity.
    pub const Schedule = enum {
        auto,
        grouped,
        packed_tiles,
        ordered_tiles,

        pub const Support = enum { grouped, packed_tiles, ordered_tiles };

        /// Legacy resident adapters predate the ordered schedule. Keep
        /// their serial K order when loading on a newer device.
        pub fn forAdapter(requested: Schedule, saved: Schedule, support: Support) !Schedule {
            if (requested != .auto) return requested.resolve(support);
            if (support == .grouped) return .grouped;
            return if (saved == .auto) .packed_tiles else saved.resolve(support);
        }

        pub fn resolve(requested: Schedule, support: Support) !Schedule {
            return switch (requested) {
                .auto => switch (support) {
                    .grouped => .grouped,
                    .packed_tiles => .packed_tiles,
                    .ordered_tiles => .ordered_tiles,
                },
                .grouped => .grouped,
                .packed_tiles => if (support != .grouped) .packed_tiles else error.UnsupportedExpertSchedule,
                .ordered_tiles => if (support == .ordered_tiles) .ordered_tiles else error.UnsupportedExpertSchedule,
            };
        }
    };

    pub const Group = struct { expert: u32, start: u32, count: u32 };
    rows: u32,
    top_k: u32,
    order: []const u32,
    slots: []const u32,
    groups: []const Group,

    pub fn compile(arena: std.mem.Allocator, ids: []const u32, top_k: u32, experts: u32) !RoutedFeedForward {
        if (ids.len == 0 or top_k == 0 or top_k > experts or ids.len % top_k != 0 or ids.len > std.math.maxInt(u32)) return error.InvalidTrainingRoute;
        const offsets = try arena.alloc(u32, @as(usize, experts) + 1);
        defer arena.free(offsets);
        const order = try arena.alloc(u32, ids.len);
        const slots = try arena.alloc(u32, ids.len);
        try groupRoutes(ids, top_k, offsets, order, slots);
        // Reduce by expert index, independent of the router's top-k ordering.
        var i: usize = 0;
        while (i < ids.len) : (i += top_k) std.mem.sort(u32, slots[i..][0..top_k], {}, std.sort.asc(u32));
        var groups: std.ArrayList(Group) = .empty;
        for (0..experts) |id| {
            const count = offsets[id + 1] - offsets[id];
            if (count != 0) try groups.append(arena, .{ .expert = @intCast(id), .start = offsets[id], .count = count });
        }
        return .{ .rows = @intCast(ids.len / top_k), .top_k = top_k, .order = order, .slots = slots, .groups = groups.items };
    }

    /// Validate indexing before a backend hands these arrays to device code.
    /// Each token visits strictly increasing grouped slots and each group
    /// contains at most one route per token.
    pub fn validate(plan: RoutedFeedForward) !void {
        const count = plan.order.len;
        if (plan.rows == 0 or plan.top_k == 0 or plan.slots.len != count or
            count != @as(u64, plan.rows) * plan.top_k or count > std.math.maxInt(u32)) return error.InvalidTrainingRoute;
        var cursor: usize = 0;
        for (plan.groups, 0..) |g, i| {
            if (g.start != cursor or g.count == 0 or g.count > count - cursor or
                (i > 0 and plan.groups[i - 1].expert >= g.expert)) return error.InvalidTrainingRoute;
            const end = cursor + g.count;
            for (plan.order[cursor..end], cursor..) |route, j| {
                if (route >= count or (j > cursor and route / plan.top_k <= plan.order[j - 1] / plan.top_k)) return error.InvalidTrainingRoute;
            }
            cursor = end;
        }
        if (cursor != count) return error.InvalidTrainingRoute;
        for (plan.slots, 0..) |slot, i| {
            if (slot >= count or plan.order[slot] / plan.top_k != i / plan.top_k or
                (i % plan.top_k != 0 and plan.slots[i - 1] >= slot)) return error.InvalidTrainingRoute;
        }
    }

    /// The device groups selected IDs into stable eight-route runs. Only
    /// the capacity is needed to schedule both projections and their VJPs.
    pub const Device = struct {
        rows: u32,
        top_k: u32,
        experts: u32,
        pub fn init(rows: usize, top_k: usize, experts: usize) !Device {
            if (rows == 0 or top_k == 0 or top_k > experts or experts > 256 or rows > 65535 / top_k) return error.InvalidTrainingRoute;
            return .{ .rows = @intCast(rows), .top_k = @intCast(top_k), .experts = @intCast(experts) };
        }
        pub fn routes(self: Device) u32 {
            return self.rows * self.top_k;
        }
        pub fn capacity(self: Device) u32 {
            return @min(self.routes(), self.experts + (self.routes() - 1) / 8);
        }
        pub fn execute(_: Device, op: anytype, comptime reverse: bool) !void {
            try schedule({}, op, reverse);
        }
    };

    fn schedule(groups: anytype, op: anytype, comptime reverse: bool) !void {
        const device = @TypeOf(groups) == void;
        if (reverse) try op.routeVjp();
        try op.gather(reverse);
        if (device) {
            try op.projectBank(if (reverse) .down else .expand, reverse);
        } else for (groups, 0..) |g, i| {
            if (reverse) try op.project(g, i, true) else try op.expand(g, i);
        }
        try op.activate(reverse);
        if (device) {
            try op.projectBank(if (reverse) .expand else .down, reverse);
        } else for (groups, 0..) |g, i| {
            if (reverse) try op.expandVjp(g, i) else try op.project(g, i, false);
        }
        try op.combine(reverse);
    }

    pub fn forward(plan: RoutedFeedForward, op: anytype) !void {
        try schedule(plan.groups, op, false);
    }
    pub fn backward(plan: RoutedFeedForward, op: anytype) !void {
        try schedule(plan.groups, op, true);
    }
};

test "device routing bounds eight-route runs including skewed tails" {
    const D = RoutedFeedForward.Device;
    try std.testing.expectEqual(8, (try D.init(1, 8, 256)).capacity());
    try std.testing.expectEqual(2, (try D.init(9, 1, 1)).capacity());
    try std.testing.expectError(error.InvalidTrainingRoute, D.init(1, 0, 256));
    try std.testing.expectError(error.InvalidTrainingRoute, D.init(1, 9, 8));
    try std.testing.expectError(error.InvalidTrainingRoute, D.init(1, 8, 257));
    try std.testing.expectError(error.InvalidTrainingRoute, D.init(8192, 8, 256));
}

test "routed FFN plan omits inactive experts and preserves the forward reduction order" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const p = try RoutedFeedForward.compile(arena.allocator(), &.{ 4, 1, 2, 4, 4, 2 }, 2, 6);
    try p.validate();
    var bad = p;
    bad.slots = &.{ 0, 3, 1, 4, 2, 6 };
    try std.testing.expectError(error.InvalidTrainingRoute, bad.validate());
    bad = p;
    bad.groups = p.groups[1..];
    try std.testing.expectError(error.InvalidTrainingRoute, bad.validate());
    bad = p;
    bad.order = &.{ 1, 2, 5, 0, 0, 4 };
    try std.testing.expectError(error.InvalidTrainingRoute, bad.validate());
    try std.testing.expectEqualSlices(u32, &.{ 1, 2, 5, 0, 3, 4 }, p.order);
    try std.testing.expectEqualSlices(u32, &.{ 0, 3, 1, 4, 2, 5 }, p.slots);
    try std.testing.expectEqual(3, p.groups.len);
    try std.testing.expectEqualDeep(RoutedFeedForward.Group{ .expert = 4, .start = 3, .count = 3 }, p.groups[2]);
    try std.testing.expectError(error.InvalidTrainingRoute, RoutedFeedForward.compile(arena.allocator(), &.{ 1, 1 }, 2, 3));
}

test "resident update reports only after guarded publication and rejects unsupported windows" {
    const Device = struct {
        stage: u8 = 0,
        pub fn lossAndVjp(d: *@This(), index: usize) !u32 {
            try std.testing.expectEqual(0, index);
            d.stage = 1;
            return 31;
        }
        pub fn reduceAndClip(d: *@This(), op: Reduction, values: u32) !u32 {
            try std.testing.expectEqual(Reduction.mean, op);
            try std.testing.expectEqual(31, values);
            try std.testing.expectEqual(1, d.stage);
            d.stage = 2;
            return 42;
        }
        pub fn applyGuarded(d: *@This(), token: u32) !void {
            try std.testing.expectEqual(42, token);
            try std.testing.expectEqual(2, d.stage);
            d.stage = 3;
        }
        pub fn report(d: *@This(), token: u32) !Update.Result {
            try std.testing.expectEqual(42, token);
            try std.testing.expectEqual(3, d.stage);
            return .{ .loss = 1, .gradient_norm = std.math.inf(f64), .scale = -1 };
        }
    };
    var d = Device{};
    try std.testing.expectError(error.UnsupportedAccumulation, (Update{ .microbatches = 2 }).executeResident(&d));
    try std.testing.expectEqual(0, d.stage);
    try std.testing.expectError(error.NonFiniteTrainingGradient, (Update{}).executeResident(&d));
}

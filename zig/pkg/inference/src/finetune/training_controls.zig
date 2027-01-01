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

//! Controls shared by native trainers. Steps count completed optimizer updates.
const std = @import("std");
const stopping = @import("early_stopping.zig");

pub const Config = struct {
    eval_every: u32 = 0,
    patience: u32 = 0,
    min_delta: f32 = 0,
    warmup_steps: u32 = 0,
    decay_end_step: u32 = 0,
    max_grad_norm: f32 = 0,
    accumulation_steps: u32 = 1,

    pub fn validate(self: Config, steps: u32, has_eval: bool) !void {
        if ((self.eval_every > 0 and (!has_eval or self.eval_every > steps)) or
            (self.patience > 0 and self.eval_every == 0) or
            (self.min_delta != 0 and self.patience == 0) or
            !std.math.isFinite(self.min_delta) or self.min_delta < 0 or
            !std.math.isFinite(self.max_grad_norm) or self.max_grad_norm < 0 or
            self.accumulation_steps == 0 or self.accumulation_steps > 16777216 or
            self.warmup_steps > 16777216 or self.decay_end_step > 16777216 or
            (self.decay_end_step != 0 and (self.decay_end_step <= @max(self.warmup_steps, 1) or steps > self.decay_end_step)))
            return error.InvalidTrainingControls;
    }

    /// Independent of the launch's stopping step so split jobs use the same rates.
    pub fn rate(self: Config, peak: f64, step: u32) f64 {
        std.debug.assert(step > 0);
        if (step < self.warmup_steps) return peak * @as(f64, @floatFromInt(step)) / @as(f64, @floatFromInt(self.warmup_steps));
        const start = @max(self.warmup_steps, 1);
        if (self.decay_end_step == 0 or step <= start) return peak;
        const t = @as(f64, @floatFromInt(step - start)) / @as(f64, @floatFromInt(self.decay_end_step - start));
        return peak * (1 - 0.9 * t);
    }

    pub fn due(self: Config, step: u32) bool {
        return self.eval_every != 0 and step % self.eval_every == 0;
    }

    pub fn row(self: Config, step_index: usize, micro: usize, world_size: usize, rank: usize, rows: usize) usize {
        const index = (@as(u128, step_index) * self.accumulation_steps + micro) * world_size + rank;
        return @intCast(index % rows);
    }

    pub fn clipScale(self: Config, norm: f64) !f32 {
        if (!std.math.isFinite(norm) or norm < 0) return error.NonFiniteTrainingGradient;
        return if (self.max_grad_norm > 0 and norm > self.max_grad_norm) @floatCast(self.max_grad_norm / norm) else 1;
    }
};

/// Keep the strict minimum separately from the patience threshold. A small
/// improvement can earn a checkpoint even when it does not reset patience.
pub const Monitor = struct {
    best_step: u32 = 0,
    best_nll: ?f64 = null,
    stop: stopping.EarlyStoppingState,

    pub fn init(config: Config) Monitor {
        return .{ .stop = .init(.{ .patience = config.patience, .min_delta = config.min_delta }) };
    }

    pub fn observe(self: *Monitor, step: u32, nll: f64) !bool {
        if (!std.math.isFinite(nll) or nll < 0 or !std.math.isFinite(@as(f32, @floatCast(nll)))) return error.InvalidValidationLoss;
        if (self.stop.config.patience != 0) _ = self.stop.observe(@floatCast(nll));
        if (self.best_nll == null or nll < self.best_nll.?) {
            self.best_nll = nll;
            self.best_step = step;
            return true;
        }
        return false;
    }

    // Portable bytes stored as exact, finite FP32 integers alongside the
    // checkpoint digest. Only needed when periodic evaluation is enabled.
    pub const Snapshot = [20]u8;
    pub fn snapshot(self: Monitor) Snapshot {
        var bytes: Snapshot = undefined;
        std.mem.writeInt(u32, bytes[0..4], self.best_step, .little);
        std.mem.writeInt(u64, bytes[4..12], @bitCast(self.best_nll.?), .little);
        std.mem.writeInt(u32, bytes[12..16], @bitCast(self.stop.best), .little);
        std.mem.writeInt(u32, bytes[16..20], self.stop.bad_count, .little);
        return bytes;
    }

    pub fn restore(self: *Monitor, bytes: Snapshot, config: Config, completed: u32) !void {
        self.best_step = std.mem.readInt(u32, bytes[0..4], .little);
        const nll: f64 = @bitCast(std.mem.readInt(u64, bytes[4..12], .little));
        self.best_nll = nll;
        self.stop.best = @bitCast(std.mem.readInt(u32, bytes[12..16], .little));
        self.stop.bad_count = std.mem.readInt(u32, bytes[16..20], .little);
        if (self.best_step == 0 or self.best_step > completed or !config.due(self.best_step) or
            !std.math.isFinite(nll) or nll < 0 or (config.patience > 0 and !std.math.isFinite(self.stop.best)))
            return error.InvalidValidationHistory;
        self.stop.steps = completed / config.eval_every;
        if (config.patience > 0 and self.stop.bad_count >= config.patience) return error.EarlyStoppingAlreadyReached;
    }
};

pub const Metrics = struct {
    file: ?std.Io.File = null,
    io: std.Io,

    pub fn open(a: std.mem.Allocator, io: std.Io, dir: ?[]const u8, rank: usize) !Metrics {
        const base = dir orelse return .{ .io = io };
        const path = try std.fmt.allocPrint(a, "{s}/rank-{d}.jsonl", .{ base, rank });
        defer a.free(path);
        return .{ .io = io, .file = try std.Io.Dir.cwd().createFile(io, path, .{ .exclusive = true }) };
    }

    pub fn log(self: Metrics, event: anytype) !void {
        const file = self.file orelse return;
        var w: std.Io.Writer.Allocating = .init(std.heap.c_allocator);
        defer w.deinit();
        try std.json.Stringify.value(event, .{}, &w.writer);
        try w.writer.writeByte('\n');
        try file.writeStreamingAll(self.io, w.written());
    }
};

test "periodic validation resumes patience and keeps the actual minimum" {
    const cfg = Config{ .eval_every = 3, .patience = 2, .min_delta = 0.1 };
    var first = Monitor.init(cfg);
    try std.testing.expect(try first.observe(3, 1));
    try std.testing.expect(try first.observe(6, 0.98));
    var next = Monitor.init(cfg);
    try next.restore(first.snapshot(), cfg, 7);
    try std.testing.expect(!try next.observe(9, 1.1));
    try std.testing.expect(next.stop.stopped);
    try std.testing.expectEqual(6, next.best_step);
    try std.testing.expectError(error.EarlyStoppingAlreadyReached, first.restore(next.snapshot(), cfg, 9));
}

test "stable rate horizon, clipping and cyclic global accumulation" {
    const cfg = Config{ .warmup_steps = 2, .decay_end_step = 6, .max_grad_norm = 2, .accumulation_steps = 2 };
    try cfg.validate(3, false);
    try cfg.validate(6, false);
    try std.testing.expectEqual(0.5, cfg.rate(1, 1));
    try std.testing.expectEqual(1, cfg.rate(1, 2));
    try std.testing.expectApproxEqAbs(0.1, cfg.rate(1, 6), 1e-12);
    try std.testing.expectEqual(0.5, try cfg.clipScale(4));
    try std.testing.expectEqual(1, try cfg.clipScale(0));
    try std.testing.expectError(error.NonFiniteTrainingGradient, cfg.clipScale(std.math.nan(f64)));
    for (0..4) |i| for (0..2) |micro| for (0..2) |rank| {
        try std.testing.expectEqual((i * 4 + micro * 2 + rank) % 7, cfg.row(i, micro, 2, rank, 7));
    };
    try std.testing.expectError(error.InvalidTrainingControls, cfg.validate(7, true));
    try std.testing.expectError(error.InvalidTrainingControls, (Config{ .eval_every = 1 }).validate(2, false));
    try std.testing.expectError(error.InvalidTrainingControls, (Config{ .patience = 2 }).validate(2, true));
    try std.testing.expectError(error.InvalidTrainingControls, (Config{ .accumulation_steps = 0 }).validate(2, true));
}

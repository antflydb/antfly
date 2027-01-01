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

//! The FP32 adapter and AdamW state used to continue an Inkling 2 CUDA run.
const std = @import("std");
const cuda = @import("../ops/cuda/buffer.zig");
const inkling = @import("inkling2_lora_cuda.zig");
const controls = @import("training_controls.zig");
pub const finish = state.finish;
const state = @import("cuda_lora_state.zig");

pub const file_name = state.file_name;
pub const Digest = state.Digest;
pub const Hasher = state.Hasher;
pub const hashInt = state.hashInt;

pub fn slots(trainer: *inkling.Trainer) [9]cuda.DeviceBuffer {
    return state.slot(trainer.parameters) ++ state.headSlots(trainer.head);
}

pub fn save(a: std.mem.Allocator, io: std.Io, output: []const u8, trainer: *inkling.Trainer, steps: u32, digest: Digest) !void {
    try state.save(a, io, output, trainer.model.ctx, slots(trainer), steps, digest);
}

pub fn restore(a: std.mem.Allocator, io: std.Io, path: []const u8, trainer: *inkling.Trainer, total_steps: u32, digest: Digest) !u32 {
    return state.restore(a, io, path, trainer.model.ctx, slots(trainer), total_steps, digest) catch |err| switch (err) {
        error.InvalidLoraTrainingState => error.InvalidInkling2TrainingState,
        error.LoraTrainingStateConfigurationMismatch => error.Inkling2TrainingStateConfigurationMismatch,
        else => err,
    };
}

/// Counts global token assignments and pre-clip gradients at optimizer boundaries.
/// A resumed legacy state has no evidence for steps before tracked_from_step.
pub const ExpertActivity = struct {
    tracked_from_step: u32 = 1,
    routed_tokens: u64 = 0,
    routed_updates: u32 = 0,
    active_updates: u32 = 0,
    max_gradient_norm: f64 = 0,

    pub fn observe(self: *ExpertActivity, routes: u64, norm: f64) !void {
        if (!std.math.isFinite(norm) or norm < 0 or (routes == 0 and norm > 0)) return error.InvalidExpertGradient;
        self.routed_tokens = try std.math.add(u64, self.routed_tokens, routes);
        if (routes != 0) self.routed_updates += 1;
        if (norm > 0) self.active_updates += 1;
        self.max_gradient_norm = @max(self.max_gradient_norm, norm);
    }

    pub fn check(self: ExpertActivity, strict: bool) !void {
        if (strict and (self.routed_updates == 0 or self.active_updates == 0)) return error.InactiveQatExpert;
    }

    pub const Snapshot = [28]u8;
    pub fn snapshot(self: ExpertActivity) Snapshot {
        var bytes: Snapshot = undefined;
        std.mem.writeInt(u32, bytes[0..4], self.tracked_from_step, .little);
        std.mem.writeInt(u64, bytes[4..12], self.routed_tokens, .little);
        std.mem.writeInt(u32, bytes[12..16], self.routed_updates, .little);
        std.mem.writeInt(u32, bytes[16..20], self.active_updates, .little);
        std.mem.writeInt(u64, bytes[20..28], @bitCast(self.max_gradient_norm), .little);
        return bytes;
    }

    fn decode(bytes: Snapshot, completed: u32) !ExpertActivity {
        const result = ExpertActivity{
            .tracked_from_step = std.mem.readInt(u32, bytes[0..4], .little),
            .routed_tokens = std.mem.readInt(u64, bytes[4..12], .little),
            .routed_updates = std.mem.readInt(u32, bytes[12..16], .little),
            .active_updates = std.mem.readInt(u32, bytes[16..20], .little),
            .max_gradient_norm = @bitCast(std.mem.readInt(u64, bytes[20..28], .little)),
        };
        if (result.tracked_from_step == 0 or result.tracked_from_step > completed or
            result.routed_updates > completed - result.tracked_from_step + 1 or
            result.routed_updates > result.routed_tokens or result.active_updates > result.routed_updates or
            (result.routed_tokens == 0) != (result.routed_updates == 0) or
            (result.active_updates == 0) != (result.max_gradient_norm == 0) or
            !std.math.isFinite(result.max_gradient_norm) or result.max_gradient_norm < 0)
            return error.InvalidExpertHistory;
        return result;
    }
};

test "QAT expert coverage survives idle updates and resume and rejects invalid history" {
    try built_architectures.skipUnless(.inkling2);
    var stats: ExpertActivity = .{};
    try stats.observe(0, 0);
    try stats.observe(15, 0);
    try stats.check(false);
    try std.testing.expectError(error.InactiveQatExpert, stats.check(true));
    try stats.observe(4, 0.5);
    var restored = try ExpertActivity.decode(stats.snapshot(), 3);
    try restored.observe(0, 0);
    try restored.check(true);
    try std.testing.expectEqualDeep(stats, restored);
    try std.testing.expectEqual(@as(u64, 19), restored.routed_tokens);
    try std.testing.expectError(error.InvalidExpertHistory, ExpertActivity.decode(stats.snapshot(), 1));
    try std.testing.expectError(error.InvalidExpertGradient, restored.observe(1, std.math.nan(f64)));
}

const monitor_bytes = @sizeOf(controls.Monitor.Snapshot);
const ExpertHistory = [monitor_bytes + @sizeOf(ExpertActivity.Snapshot)]u8;

pub fn saveState(a: std.mem.Allocator, io: std.Io, output: []const u8, trainer: *inkling.Trainer, step: u32, digest: state.Digest, monitor: controls.Monitor, activity: ?ExpertActivity) !void {
    if (activity) |stats| {
        const validation: controls.Monitor.Snapshot = if (monitor.best_step != 0) monitor.snapshot() else @splat(0);
        const history: ExpertHistory = validation ++ stats.snapshot();
        return state.saveProgress(a, io, output, trainer.model.ctx, slots(trainer), step, digest, &history);
    }
    if (monitor.best_step == 0) return save(a, io, output, trainer, step, digest);
    const snapshot = monitor.snapshot();
    try state.saveProgress(a, io, output, trainer.model.ctx, slots(trainer), step, digest, &snapshot);
}

pub fn restoreState(a: std.mem.Allocator, io: std.Io, path: []const u8, config: controls.Config, steps: u32, trainer: *inkling.Trainer, digest: state.Digest, monitor: *controls.Monitor, activity: *?ExpertActivity) !u32 {
    if (activity.*) |*stats| {
        var history: ExpertHistory = undefined;
        const step = state.restoreProgress(a, io, path, trainer.model.ctx, slots(trainer), steps, digest, &history) catch |err| {
            if (err != error.MissingExpertHistory) return err;
            const previous = try restoreLegacy(a, io, path, config, steps, trainer, digest, monitor);
            stats.tracked_from_step = previous + 1;
            return previous;
        };
        if (config.eval_every != 0 and step >= config.eval_every)
            try monitor.restore(history[0..monitor_bytes].*, config, step);
        stats.* = try ExpertActivity.decode(history[monitor_bytes..].*, step);
        return step;
    }
    return restoreLegacy(a, io, path, config, steps, trainer, digest, monitor);
}

fn restoreLegacy(a: std.mem.Allocator, io: std.Io, path: []const u8, config: controls.Config, steps: u32, trainer: *inkling.Trainer, digest: state.Digest, monitor: *controls.Monitor) !u32 {
    if (config.eval_every == 0) return restore(a, io, path, trainer, steps, digest);
    var snapshot: controls.Monitor.Snapshot = undefined;
    const step = try state.restoreProgress(a, io, path, trainer.model.ctx, slots(trainer), steps, digest, &snapshot);
    try monitor.restore(snapshot, config, step);
    return step;
}

pub fn checkpointHash(a: std.mem.Allocator, source: *const @import("../architectures/inkling2_checkpoint.zig").Checkpoint) !Hasher {
    var hash = Hasher.init(.{});
    const config = try std.json.Stringify.valueAlloc(a, source.config.value, .{});
    defer a.free(config);
    hashInt(&hash, u64, config.len);
    hash.update(config);
    const bytes = source.reader.file_bytes;
    hashInt(&hash, u64, bytes.len);
    @import("../util/c_file.zig").MmapRegion.adviseBytesSequential(bytes);
    hash.update(bytes);
    return hash;
}

pub fn checkpointHex(prefix: Hasher) [64]u8 {
    var hash = prefix;
    var digest: Digest = undefined;
    hash.final(&digest);
    return std.fmt.bytesToHex(digest, .lower);
}

const built_architectures = @import("../architectures/built.zig");

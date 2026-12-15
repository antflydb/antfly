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

pub fn saveState(a: std.mem.Allocator, io: std.Io, output: []const u8, trainer: *inkling.Trainer, step: u32, digest: state.Digest, monitor: controls.Monitor) !void {
    if (monitor.best_step == 0) return save(a, io, output, trainer, step, digest);
    const snapshot = monitor.snapshot();
    try state.saveProgress(a, io, output, trainer.model.ctx, slots(trainer), step, digest, &snapshot);
}

pub fn restoreState(a: std.mem.Allocator, io: std.Io, path: []const u8, config: controls.Config, steps: u32, trainer: *inkling.Trainer, digest: state.Digest, monitor: *controls.Monitor) !u32 {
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

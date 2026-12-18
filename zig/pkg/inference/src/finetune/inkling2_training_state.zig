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
const builtin = @import("builtin");
const std = @import("std");
const cuda = @import("../ops/cuda/buffer.zig");
const frozen = @import("frozen_head_lora_cuda.zig");
const inkling = @import("inkling2_lora_cuda.zig");
const safetensors = @import("../models/safetensors.zig");
const writer = @import("safetensors_checkpoint.zig");

pub const file_name = "training_state.safetensors";
pub const Digest = [32]u8;
pub const Hasher = std.crypto.hash.Blake3;
const version: f32 = 1;
const names = [_][]const u8{
    "attention.values", "attention.adam_m", "attention.adam_v",
    "head_a.values",    "head_a.adam_m",    "head_a.adam_v",
    "head_b.values",    "head_b.adam_m",    "head_b.adam_v",
};

pub fn hashInt(hash: *Hasher, comptime T: type, value: T) void {
    var bytes: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &bytes, value, .little);
    hash.update(&bytes);
}

/// The checkpoint binding is also the original prefix of the resume digest.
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

fn slot(param: frozen.Parameter) [3]cuda.DeviceBuffer {
    return .{ param.values, param.first_moment, param.second_moment };
}

fn slots(trainer: *inkling.Trainer) [names.len]cuda.DeviceBuffer {
    return slot(trainer.parameters) ++ slot(trainer.head.a) ++ slot(trainer.head.b);
}

fn stateMetadata(steps: u32, digest: Digest) [2 + digest.len]f32 {
    var data: [2 + digest.len]f32 = undefined;
    data[0] = version;
    data[1] = @floatFromInt(steps);
    for (digest, data[2..]) |byte, *value| value.* = @floatFromInt(byte);
    return data;
}

pub fn save(a: std.mem.Allocator, io: std.Io, output: []const u8, trainer: *inkling.Trainer, steps: u32, digest: Digest) !void {
    const ctx = trainer.model.ctx;
    const buffers = slots(trainer);
    var bytes: usize = 0;
    for (buffers) |device| bytes = try std.math.add(usize, bytes, device.len);
    var host = try cuda.HostBuffer.alloc(ctx, bytes);
    defer host.free(ctx);
    errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    var tensors: [names.len + 1]writer.NamedTensor = undefined;
    var shapes: [names.len][1]usize = undefined;
    var offset: usize = 0;
    for (names, buffers, &shapes, tensors[0..names.len]) |name, device, *shape, *tensor| {
        const data = host.bytes()[offset..][0..device.len];
        try device.copyToHost(ctx, data);
        shape.* = .{device.len / 4};
        tensor.* = .{ .name = name, .data = std.mem.bytesAsSlice(f32, @as([]align(4) u8, @alignCast(data))), .shape = shape };
        offset += device.len;
    }
    try ctx.synchronize();
    const metadata = stateMetadata(steps, digest);
    tensors[names.len] = .{ .name = "trainer", .data = &metadata, .shape = &.{metadata.len} };

    const final = try std.fs.path.join(a, &.{ output, file_name });
    defer a.free(final);
    var nonce: [16]u8 = undefined;
    try std.Io.randomSecure(io, &nonce);
    const temporary = try std.fmt.allocPrint(a, "{s}.{s}.tmp", .{ final, std.fmt.bytesToHex(nonce, .lower) });
    defer a.free(temporary);
    try writer.saveControlled(a, temporary, &tensors, null, true);
    errdefer std.Io.Dir.cwd().deleteFile(io, temporary) catch {};
    try std.Io.Dir.renamePreserve(std.Io.Dir.cwd(), temporary, std.Io.Dir.cwd(), final, io);
    if (builtin.os.tag == .linux) {
        try syncDirectory(io, output);
        const parent = std.fs.path.dirname(output) orelse if (std.fs.path.isAbsolute(output)) "/" else ".";
        try syncDirectory(io, parent);
    }
}

fn syncDirectory(io: std.Io, path: []const u8) !void {
    var dir = try std.Io.Dir.cwd().openDir(io, path, .{ .iterate = true });
    defer dir.close(io);
    while (true) switch (std.posix.errno(std.posix.system.fsync(dir.handle))) {
        .SUCCESS => return,
        .INTR => continue,
        else => |err| return std.posix.unexpectedErrno(err),
    };
}

fn readValues(reader: *const safetensors.MMapReader, name: []const u8, count: usize) ![]const f32 {
    const meta = reader.header.tensors.get(name) orelse return error.InvalidInkling2TrainingState;
    if (meta.dtype != .f32 or meta.shape.len != 1 or meta.shape[0] != count) return error.InvalidInkling2TrainingState;
    const raw = try reader.rawTensorBytes(name);
    if (raw.len != count * 4 or @intFromPtr(raw.ptr) % @alignOf(f32) != 0) return error.InvalidInkling2TrainingState;
    return std.mem.bytesAsSlice(f32, @as([]align(4) const u8, @alignCast(raw)));
}

pub fn restore(a: std.mem.Allocator, io: std.Io, path: []const u8, trainer: *inkling.Trainer, total_steps: u32, digest: Digest) !u32 {
    const absolute = try std.Io.Dir.cwd().realPathFileAlloc(io, path, a);
    defer a.free(absolute);
    const buffers = slots(trainer);
    var file_limit: usize = 8192;
    for (buffers) |device| file_limit = try std.math.add(usize, file_limit, device.len);
    var reader = try safetensors.MMapReader.openFileAbsoluteLimited(a, absolute, file_limit, 8192);
    defer reader.deinit();
    try safetensors.validateReader(a, &reader);
    if (reader.header.tensors.count() != names.len + 1) return error.InvalidInkling2TrainingState;
    const metadata = try readValues(&reader, "trainer", 2 + digest.len);
    const steps = metadata[1];
    if (metadata[0] != version or !std.math.isFinite(steps) or steps < 1 or steps >= @as(f32, @floatFromInt(total_steps)) or @trunc(steps) != steps)
        return error.InvalidInkling2TrainingState;
    for (metadata[2..], digest) |value, byte| {
        if (value != @as(f32, @floatFromInt(byte))) return error.Inkling2TrainingStateConfigurationMismatch;
    }
    var payload: [names.len][]const f32 = undefined;
    for (names, buffers, &payload, 0..) |name, device, *data, i| {
        data.* = try readValues(&reader, name, device.len / 4);
        const second_moment = i % 3 == 2;
        for (data.*) |value| {
            if (!std.math.isFinite(value) or (second_moment and value < 0)) return error.InvalidInkling2TrainingState;
        }
    }

    const ctx = trainer.model.ctx;
    errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    for (buffers, payload) |device, data| try device.copyFromHost(ctx, std.mem.sliceAsBytes(data));
    try ctx.synchronize();
    return @intFromFloat(steps);
}

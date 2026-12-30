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

//! FP32 LoRA factors and AdamW slots. Preserve the original Inkling format
//! for full-model states. Head-only states also checksum the step and payload.
const builtin = @import("builtin");
const std = @import("std");
const cuda = @import("../ops/cuda/buffer.zig");
const frozen = @import("frozen_head_lora_cuda.zig");
const safetensors = @import("../models/safetensors.zig");
const writer = @import("safetensors_checkpoint.zig");

pub const file_name = "training_state.safetensors";
pub const Digest = [32]u8;
pub const Hasher = std.crypto.hash.Blake3;

/// Arithmetic inputs that can change the selected dense products even for
/// identical weights and kernel schedules. The device ordinal is immaterial.
pub const CudaMath = struct {
    compute_major: i32,
    compute_minor: i32,
    cublaslt_version: ?usize,

    pub fn init(info: @import("../ops/cuda/context.zig").DeviceInfo, version: ?usize) CudaMath {
        return .{ .compute_major = info.compute_major, .compute_minor = info.compute_minor, .cublaslt_version = version };
    }

    pub fn bind(self: CudaMath, hash: *Hasher) void {
        hashInt(hash, i32, self.compute_major);
        hashInt(hash, i32, self.compute_minor);
        hashInt(hash, u64, self.cublaslt_version orelse 0);
    }
};

test "CUDA frozen vocabulary LoRA resume binds compute capability and cuBLASLt arithmetic" {
    const original = CudaMath.init(.{ .compute_major = 12, .compute_minor = 1 }, 130101);
    var hash = Hasher.init(.{});
    original.bind(&hash);
    for ([_]CudaMath{
        CudaMath.init(.{ .compute_major = 12, .compute_minor = 1 }, 130110),
        CudaMath.init(.{ .compute_major = 12, .compute_minor = 0 }, 130101),
    }) |other| {
        var changed = Hasher.init(.{});
        other.bind(&changed);
        try std.testing.expect(!std.mem.eql(u8, &finish(hash), &finish(changed)));
    }
}

/// Bind optimizer slots to the complete frozen model. The release binding
/// validates the index separately. Hash exactly the mappings used for compute,
/// including untargeted modules and quantization scales, once per shard.
pub const BaseShards = struct {
    const Part = struct {
        name: []const u8,
        bytes: []const u8,
        mapped: bool = false,
        digest: Digest = undefined,

        fn less(_: void, l: Part, r: Part) bool {
            return std.mem.lessThan(u8, l.name, r.name);
        }
    };
    parts: []Part,

    pub fn resolve(a: std.mem.Allocator, reader: *safetensors.ShardedReader) !BaseShards {
        var seen: std.StringHashMapUnmanaged(void) = .empty;
        defer seen.deinit(a);
        var parts: std.ArrayList(Part) = .empty;
        errdefer parts.deinit(a);
        var it = reader.index.weight_map.iterator();
        while (it.next()) |entry| {
            const name = entry.value_ptr.*;
            if ((try seen.getOrPut(a, name)).found_existing) continue;
            const source = try reader.findTensorMeta(entry.key_ptr.*);
            try parts.append(a, .{ .name = name, .bytes = source.reader.file_bytes, .mapped = source.reader.mmap_region != null });
        }
        if (parts.items.len == 0) return error.MissingBaseCheckpoint;
        std.mem.sort(Part, parts.items, {}, Part.less);
        return .{ .parts = try parts.toOwnedSlice(a) };
    }

    pub fn deinit(self: BaseShards, a: std.mem.Allocator) void {
        a.free(self.parts);
    }

    const workers = 6;
    fn scan(parts: []Part, lane: usize) void {
        var i = lane;
        while (i < parts.len) : (i += workers) {
            const part = &parts[i];
            // Tensor readers normally request sparse access. A full identity
            // scan must restore readahead, especially on cold multi-GB shards.
            var read = @import("../util/c_file.zig").MmapRegion.SequentialRead.begin(if (part.mapped) part.bytes else null, part.bytes);
            defer read.deinit();
            @import("../util/sha256.zig").Sha256.hash(part.bytes, &part.digest, .{});
        }
    }

    pub fn compute(self: BaseShards, io: std.Io) Digest {
        var tasks: [workers - 1]?std.Io.Future(void) = @splat(null);
        for (&tasks, 1..) |*task, lane| {
            if (lane >= self.parts.len) break;
            task.* = io.concurrent(scan, .{ self.parts, lane }) catch null;
            if (task.* == null) scan(self.parts, lane);
        }
        scan(self.parts, 0);
        for (&tasks) |*task| if (task.*) |*t| t.await(io);
        var h = Hasher.init(.{});
        h.update("sharded-weights-sha256-v1");
        for (self.parts) |part| {
            hashInt(&h, u64, part.name.len);
            h.update(part.name);
            h.update(&part.digest);
        }
        return finish(h);
    }
};

test "CUDA frozen vocabulary LoRA optimizer identity covers unadapted shards" {
    var parts = [_]BaseShards.Part{
        .{ .name = "decoder", .bytes = "base1" },
        .{ .name = "vision", .bytes = "fixed" },
    };
    const base = BaseShards{ .parts = &parts };
    const before = base.compute(std.testing.io);
    try std.testing.expectEqual(before, base.compute(std.testing.io));
    parts[0].bytes = "base2";
    try std.testing.expect(!std.mem.eql(u8, &before, &base.compute(std.testing.io)));
}
const Context = @import("../ops/cuda/context.zig").CudaContext;
const all_names = [_][]const u8{
    "attention.values", "attention.adam_m", "attention.adam_v",
    "head_a.values",    "head_a.adam_m",    "head_a.adam_v",
    "head_b.values",    "head_b.adam_m",    "head_b.adam_v",
};

pub fn hashInt(hash: *Hasher, comptime T: type, value: T) void {
    var bytes: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &bytes, value, .little);
    hash.update(&bytes);
}

pub fn slot(param: frozen.Parameter) [3]cuda.DeviceBuffer {
    return .{ param.values, param.first_moment, param.second_moment };
}

pub fn headSlots(trainer: *frozen.Trainer) [6]cuda.DeviceBuffer {
    return slot(trainer.a) ++ slot(trainer.b);
}

pub const History = @import("training_controls.zig").Monitor.Snapshot;

fn Layout(comptime n: usize, comptime history_bytes: usize) type {
    const history = history_bytes != 0;
    if (n != 3 and n != 6 and n != 9) @compileError("unexpected LoRA slot count");
    return struct {
        const names = if (n == 3) &[_][]const u8{ "adapter.values", "adapter.adam_m", "adapter.adam_v" } else all_names[all_names.len - n ..];
        const version: f32 = if (n == 3) 5 else if (history_bytes > @sizeOf(History)) 4 else if (history) 3 else if (n == 6) 2 else 1;
        const prefix = 34 + history_bytes;
        const Metadata = [if (n <= 6 or history) prefix + 32 else 34]f32;
    };
}

fn checksum(metadata: []const f32, tensors: anytype) Digest {
    var hash = Hasher.init(.{});
    hash.update(std.mem.sliceAsBytes(metadata));
    for (tensors) |data| hash.update(std.mem.sliceAsBytes(data));
    return finish(hash);
}

fn encode(bytes: anytype, values: []f32) void {
    for (bytes, values) |byte, *value| value.* = @floatFromInt(byte);
}

fn matches(bytes: Digest, values: []const f32) bool {
    for (bytes, values) |byte, value| if (value != @as(f32, @floatFromInt(byte))) return false;
    return true;
}

pub fn save(a: std.mem.Allocator, io: std.Io, output: []const u8, ctx: *Context, buffers: anytype, steps: u32, digest: Digest) !void {
    return saveProgress(a, io, output, ctx, buffers, steps, digest, null);
}

pub fn saveProgress(a: std.mem.Allocator, io: std.Io, output: []const u8, ctx: *Context, buffers: anytype, steps: u32, digest: Digest, history: anytype) !void {
    const with_history = @TypeOf(history) != @TypeOf(null);
    const L = Layout(buffers.len, if (with_history) @sizeOf(@TypeOf(history.*)) else 0);
    const names = L.names;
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
    var metadata: L.Metadata = undefined;
    metadata[0] = L.version;
    metadata[1] = @floatFromInt(steps);
    encode(digest, metadata[2..34]);
    if (with_history) encode(history.*, metadata[34..L.prefix]);
    if (buffers.len <= 6 or with_history) {
        var payload: [names.len][]const f32 = undefined;
        for (&payload, tensors[0..names.len], 0..) |*data, tensor, i| {
            data.* = tensor.data;
            try validateSlot(data.*, i);
        }
        encode(checksum(metadata[0..L.prefix], payload), metadata[L.prefix..]);
    }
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

pub const syncDirectory = @import("checkpoint_publication.zig").syncDirectory;

fn readValues(reader: *const safetensors.MMapReader, name: []const u8, count: usize) ![]const f32 {
    const meta = reader.header.tensors.get(name) orelse return error.InvalidLoraTrainingState;
    if (meta.dtype != .f32 or meta.shape.len != 1 or meta.shape[0] != count) return error.InvalidLoraTrainingState;
    const raw = try reader.rawTensorBytes(name);
    if (raw.len != count * 4 or @intFromPtr(raw.ptr) % @alignOf(f32) != 0) return error.InvalidLoraTrainingState;
    return std.mem.bytesAsSlice(f32, @as([]align(4) const u8, @alignCast(raw)));
}

pub fn restore(a: std.mem.Allocator, io: std.Io, path: []const u8, ctx: *Context, buffers: anytype, total_steps: u32, digest: Digest) !u32 {
    return restoreProgress(a, io, path, ctx, buffers, total_steps, digest, null);
}

pub fn restoreProgress(a: std.mem.Allocator, io: std.Io, path: []const u8, ctx: *Context, buffers: anytype, total_steps: u32, digest: Digest, history: anytype) !u32 {
    const absolute = try std.Io.Dir.cwd().realPathFileAlloc(io, path, a);
    defer a.free(absolute);
    const with_history = @TypeOf(history) != @TypeOf(null);
    const L = Layout(buffers.len, if (with_history) @sizeOf(@TypeOf(history.*)) else 0);
    const names = L.names;
    var file_limit: usize = 8192;
    for (buffers) |device| file_limit = try std.math.add(usize, file_limit, device.len);
    var reader = try safetensors.MMapReader.openFileAbsoluteLimited(a, absolute, file_limit, 8192);
    defer reader.deinit();
    try safetensors.validateReader(a, &reader);
    if (reader.header.tensors.count() != names.len + 1) return error.InvalidLoraTrainingState;
    if (L.version == 4) {
        // Pre-coverage Inkling states carry either no history or only validation.
        // The caller reopens these with their original layout and checksum rules.
        const meta = reader.header.tensors.get("trainer") orelse return error.InvalidLoraTrainingState;
        if (meta.shape.len == 1 and (meta.shape[0] == 34 or meta.shape[0] == 66 + @sizeOf(History)))
            return error.MissingExpertHistory;
    }
    const metadata = try readValues(&reader, "trainer", @typeInfo(L.Metadata).array.len);
    const steps = metadata[1];
    if (metadata[0] != L.version or !std.math.isFinite(steps) or steps < 1 or steps >= @as(f32, @floatFromInt(total_steps)) or @trunc(steps) != steps)
        return error.InvalidLoraTrainingState;
    if (!matches(digest, metadata[2..34])) return error.LoraTrainingStateConfigurationMismatch;
    var payload: [names.len][]const f32 = undefined;
    for (names, buffers, &payload, 0..) |name, device, *data, i| {
        data.* = try readValues(&reader, name, device.len / 4);
        try validateSlot(data.*, i);
    }
    if ((buffers.len <= 6 or with_history) and !matches(checksum(metadata[0..L.prefix], payload), metadata[L.prefix..])) return error.TrainingStateChecksumMismatch;
    if (with_history) {
        for (history, metadata[34..L.prefix]) |*byte, f| {
            if (!std.math.isFinite(f) or f < 0 or f > 255 or @trunc(f) != f) return error.InvalidLoraTrainingState;
            byte.* = @intFromFloat(f);
        }
    }
    errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    for (buffers, payload) |device, data| try device.copyFromHost(ctx, std.mem.sliceAsBytes(data));
    try ctx.synchronize();
    return @intFromFloat(steps);
}

fn validateSlot(values: []const f32, i: usize) !void {
    for (values) |value| {
        if (!std.math.isFinite(value) or (i % 3 == 2 and value < 0)) return error.InvalidLoraTrainingState;
    }
}

pub fn finish(hash: Hasher) Digest {
    var digest: Digest = undefined;
    hash.final(&digest);
    return digest;
}

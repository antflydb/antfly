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

//! One process per visible CUDA device. NCCL uses the producer's own stream,
//! so clipping and the fused optimizer see the reduced FP32 buffers in order.
const std = @import("std");

fn env(name: [*:0]const u8) ?[]const u8 {
    if (comptime !@import("builtin").link_libc) return null;
    return std.mem.span(std.c.getenv(name) orelse return null);
}

/// Shared temporary file suffix without exposing the NCCL bootstrap ID.
pub fn jobTag() ![32]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(env("ANTFLY_NCCL_ID") orelse return error.MissingNcclId, &digest, .{});
    return std.fmt.bytesToHex(digest[0..16].*, .lower);
}

pub fn launched() bool {
    return env("ANTFLY_NCCL_ID") != null;
}

pub const World = struct {
    rank: usize = 0,
    size: usize = 1,

    pub fn load() !World {
        return parse(env("WORLD_SIZE"), env("RANK"), env("ANTFLY_NCCL_ID"));
    }

    fn parse(size_text: ?[]const u8, rank_text: ?[]const u8, bootstrap: ?[]const u8) !World {
        if (size_text == null and rank_text == null and bootstrap == null) return .{};
        const size = try std.fmt.parseInt(usize, size_text orelse return error.MissingWorldSize, 10);
        const rank = try std.fmt.parseInt(usize, rank_text orelse return error.MissingRank, 10);
        if (size > 1 and bootstrap == null) return error.RunWithDistributedLauncher;
        if (size < 1 or size > std.math.maxInt(c_int) or rank >= size) return error.InvalidTrainingWorld;
        return .{ .rank = rank, .size = size };
    }

    pub fn validate(self: World, rows: usize, batch: usize) !void {
        if (rows == 0 or batch == 0 or rows % self.size != 0 or @min(rows, batch) % self.size != 0)
            return error.TrainingBatchNotDivisibleByWorldSize;
    }

    pub fn slice(self: World, start: usize, end: usize) struct { start: usize, end: usize } {
        std.debug.assert((end - start) % self.size == 0);
        const n = (end - start) / self.size;
        return .{ .start = start + self.rank * n, .end = start + (self.rank + 1) * n };
    }

    pub fn owns(self: World, microbatch: usize) bool {
        return microbatch % self.size == self.rank;
    }

    pub fn bind(self: World, hash: anytype) void {
        if (self.size == 1) return;
        hash.update("nccl-data-parallel-v1");
        hash.update(std.mem.asBytes(&self.size));
    }
};

// Stable C ABI from nccl.h. No link dependency for ordinary CUDA jobs.
pub const Id = extern struct { bytes: [128]u8 };

/// The leader keeps this library and the NCCL bootstrap listener alive
/// until every node has reported worker completion.
pub fn uniqueId(lib: *std.DynLib) !Id {
    const get = lib.lookup(*const fn (*Id) callconv(.c) c_int, "ncclGetUniqueId") orelse return error.MissingNcclSymbol;
    var id: Id = undefined;
    if (get(&id) != 0) return error.NcclBootstrapFailed;
    return id;
}
const Handle = ?*anyopaque;
const Api = struct {
    ncclCommInitRank: *const fn (*Handle, c_int, Id, c_int) callconv(.c) c_int,
    ncclCommGetAsyncError: *const fn (Handle, *c_int) callconv(.c) c_int,
    ncclCommDestroy: *const fn (Handle) callconv(.c) c_int,
    ncclCommAbort: *const fn (Handle) callconv(.c) c_int,
    ncclAllReduce: *const fn (u64, u64, usize, c_int, c_int, Handle, Handle) callconv(.c) c_int,
    ncclBroadcast: *const fn (u64, u64, usize, c_int, c_int, Handle, Handle) callconv(.c) c_int,
    ncclGroupStart: *const fn () callconv(.c) c_int,
    ncclGroupEnd: *const fn () callconv(.c) c_int,
    ncclGetErrorString: *const fn (c_int) callconv(.c) [*:0]const u8,
};

// A CUDA stream wait can block the trainer after a peer disappears. Keep
// polling from a separate thread until the communicator is retired. On an
// asynchronous transport failure the worker cannot safely resume CUDA work.
// Its nonzero exit tells the native launcher to stop the entire worker group.
const Monitor = struct {
    comm: Handle,
    api: Api,
    rank: usize,
    thread: std.Thread = undefined,
    stop: std.atomic.Value(bool) = .init(false),

    fn run(self: *Monitor) void {
        const interval: std.c.timespec = .{ .sec = 0, .nsec = 100 * std.time.ns_per_ms };
        while (!self.stop.load(.acquire)) {
            var status: c_int = 0;
            const result = self.api.ncclCommGetAsyncError(self.comm, &status);
            if (result != 0 or status != 0) {
                const code = if (result != 0) result else status;
                std.log.err("NCCL asynchronous failure on rank {d}: {s}", .{ self.rank, self.api.ncclGetErrorString(code) });
                std.process.exit(1);
            }
            _ = std.c.nanosleep(&interval, null);
        }
    }
};

pub const Group = struct {
    world: World,
    lib: std.DynLib,
    api: Api,
    comm: Handle,
    stream: Handle,
    failed: bool = false,
    monitor: ?*Monitor = null,

    pub fn init(world: World, stream: Handle) !?Group {
        if (world.size == 1 and env("ANTFLY_NCCL_ID") == null) return null;
        var id: Id = undefined;
        const hex = env("ANTFLY_NCCL_ID") orelse return error.MissingNcclId;
        if (hex.len != 256) return error.InvalidNcclId;
        _ = try std.fmt.hexToBytes(&id.bytes, hex);
        var lib = try std.DynLib.open("libnccl.so.2");
        errdefer lib.close();
        var api: Api = undefined;
        inline for (@typeInfo(Api).@"struct".field_names) |name| {
            @field(api, name) = lib.lookup(@FieldType(Api, name), name) orelse return error.MissingNcclSymbol;
        }
        var group = Group{ .world = world, .lib = lib, .api = api, .stream = stream, .comm = null };
        try group.check(api.ncclCommInitRank(&group.comm, @intCast(world.size), id, @intCast(world.rank)));
        errdefer _ = api.ncclCommAbort(group.comm);
        if (world.size > 1) {
            const monitor = try std.heap.page_allocator.create(Monitor);
            errdefer std.heap.page_allocator.destroy(monitor);
            monitor.* = .{ .comm = group.comm, .api = api, .rank = world.rank };
            monitor.thread = try std.Thread.spawn(.{}, Monitor.run, .{monitor});
            group.monitor = monitor;
        }
        return group;
    }

    fn check(self: *Group, rc: c_int) !void {
        if (rc == 0) return;
        self.failed = true;
        std.log.err("NCCL rank {d}/{d} failed: {s}", .{ self.world.rank, self.world.size, self.api.ncclGetErrorString(rc) });
        return error.NcclFailure;
    }

    pub fn deinit(self: *Group) void {
        if (self.monitor) |monitor| {
            monitor.stop.store(true, .release);
            monitor.thread.join();
            std.heap.page_allocator.destroy(monitor);
        }
        const rc = if (self.failed) self.api.ncclCommAbort(self.comm) else self.api.ncclCommDestroy(self.comm);
        self.check(rc) catch {};
        self.lib.close();
    }

    pub const Op = enum(c_int) { sum = 0, max = 2, average = 4 };

    pub fn reduce(self: *Group, ptr: u64, count: usize, op: Op) !void {
        if (ptr == 0 or count == 0 or self.failed) return error.InvalidTrainingCollective;
        try self.check(self.api.ncclAllReduce(ptr, ptr, count, 7, @backingInt(op), self.comm, self.stream));
    }

    /// ncclUint8 keeps integer labels and FP32 bits intact across ranks.
    pub fn broadcastBytes(self: *Group, ptr: u64, bytes: usize, root: usize) !void {
        if (ptr == 0 or bytes == 0 or root >= self.world.size or self.failed) return error.InvalidTrainingCollective;
        try self.check(self.api.ncclBroadcast(ptr, ptr, bytes, 1, @intCast(root), self.comm, self.stream));
    }

    /// Small participation masks and cooperative stop votes only. Gradients
    /// and embeddings use reduce() directly without a host round trip.
    pub fn control(self: *Group, ctx: anytype, values: []f32) !void {
        try self.hostReduce(ctx, values, .max);
    }

    pub fn hostReduce(self: *Group, ctx: anytype, values: []f32, op: Op) !void {
        var device = try @import("buffer.zig").DeviceBuffer.alloc(ctx, values.len * 4);
        defer device.free(ctx);
        try device.copyFromHost(ctx, std.mem.sliceAsBytes(values));
        errdefer ctx.synchronize() catch {};
        try self.reduce(device.ptr, values.len, op);
        try device.copyToHost(ctx, std.mem.sliceAsBytes(values));
        try ctx.synchronize();
    }

    pub fn pause(self: *Group, ctx: anytype, requested: bool) !bool {
        var vote = [_]f32{if (requested) 1 else 0};
        try self.control(ctx, &vote);
        return vote[0] != 0;
    }

    pub fn agree(self: *Group, ctx: anytype, digest: [32]u8) !void {
        var pairs: [64]f32 = undefined;
        for (digest, 0..) |value, i| {
            pairs[i * 2] = @floatFromInt(value);
            pairs[i * 2 + 1] = -pairs[i * 2];
        }
        try self.control(ctx, &pairs);
        for (0..32) |i| if (pairs[i * 2] != -pairs[i * 2 + 1]) return error.TrainingReplicaMismatch;
    }

    /// Hash actual parameter and optimizer bytes at checkpoint boundaries.
    /// Stream through bounded scratch instead of materializing a second model.
    pub fn verifyState(self: *Group, ctx: anytype, buffers: anytype) !void {
        if (self.world.size == 1) return;
        const scratch = try std.heap.page_allocator.alloc(u8, 1 << 20);
        defer std.heap.page_allocator.free(scratch);
        var hash = std.crypto.hash.Blake3.init(.{});
        for (buffers) |buf| {
            hash.update(std.mem.asBytes(&buf.len));
            var offset: usize = 0;
            while (offset < buf.len) {
                const bytes = scratch[0..@min(scratch.len, buf.len - offset)];
                const view = try buf.borrowRange(offset, bytes.len);
                try view.copyToHost(ctx, bytes);
                try ctx.synchronize();
                hash.update(bytes);
                offset += bytes.len;
            }
        }
        var digest: [32]u8 = undefined;
        hash.final(&digest);
        try self.agree(ctx, digest);
    }

    /// One nonzero contributor per row. Preserve the exact FP64 score
    /// and the serial summation order using the existing FP32 collective.
    pub fn gatherScores(self: *Group, ctx: anytype, scores: []f64) !void {
        var words: [256 * 4]f32 = undefined;
        if (scores.len > words.len / 4) return error.InvalidTrainingCollective;
        for (scores, 0..) |value, i| {
            const parts: [4]u16 = @bitCast(value);
            for (parts, 0..) |part, j| words[4 * i + j] = @floatFromInt(part);
        }
        try self.hostReduce(ctx, words[0 .. scores.len * 4], .sum);
        for (scores, 0..) |*value, i| {
            var parts: [4]u16 = undefined;
            for (&parts, 0..) |*part, j| {
                const word = words[4 * i + j];
                if (!(word >= 0 and word <= 65535)) return error.InvalidTrainingCollective;
                part.* = @intFromFloat(word);
            }
            value.* = @bitCast(parts);
        }
    }

    pub fn meanLoss(self: *Group, ctx: anytype, value: f64) !f64 {
        if (self.world.size == 1) return value;
        var loss = [_]f32{@floatCast(value)};
        try self.hostReduce(ctx, &loss, .sum);
        return @as(f64, loss[0]) / @as(f64, @floatFromInt(self.world.size));
    }

    pub fn begin(self: *Group) !void {
        try self.check(self.api.ncclGroupStart());
    }

    pub fn end(self: *Group) !void {
        try self.check(self.api.ncclGroupEnd());
    }

    pub fn average(self: *Group, buffers: anytype) !void {
        try self.begin();
        {
            errdefer self.end() catch {};
            for (buffers) |buffer| try self.reduce(buffer.ptr, buffer.len / 4, .average);
        }
        try self.end();
    }
};

test "global batches partition exactly including partial tails" {
    for (1..9) |size| {
        var offset: usize = 0;
        for (0..size) |rank| {
            const w = World{ .rank = rank, .size = size };
            try w.validate(5 * size, 3 * size);
            const s = w.slice(3 * size, 5 * size);
            try std.testing.expectEqual(3 * size + offset, s.start);
            offset += s.end - s.start;
            try std.testing.expect(w.owns(size + rank));
            if (size > 1) {
                try std.testing.expectError(error.TrainingBatchNotDivisibleByWorldSize, w.validate(size + 1, size));
                try std.testing.expectError(error.TrainingBatchNotDivisibleByWorldSize, w.validate(2 * size, size + 1));
            }
        }
        try std.testing.expectEqual(2 * size, offset);
    }
}

test "data parallel launch rejects incomplete bootstrap" {
    try std.testing.expectEqual(World{}, try World.parse(null, null, null));
    try std.testing.expectError(error.RunWithDistributedLauncher, World.parse("2", "0", null));
    try std.testing.expectError(error.MissingWorldSize, World.parse(null, "1", null));
    try std.testing.expectError(error.MissingRank, World.parse("2", null, "id"));
    try std.testing.expectError(error.InvalidTrainingWorld, World.parse("2", "2", "id"));
    try std.testing.expectEqual(@as(usize, 1), (try World.parse("2", "1", "id")).rank);
}

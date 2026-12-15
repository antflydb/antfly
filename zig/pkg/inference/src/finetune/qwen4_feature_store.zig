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

//! Immutable, ordered frozen features. A warm shared cache skips the decoder.
//! Local scratch mode distributes disjoint captures once, before training.
const std = @import("std");
const parallel = @import("../ops/cuda/data_parallel.zig");
const Context = @import("../ops/cuda/context.zig").CudaContext;
const cuda = @import("../ops/cuda/buffer.zig");
const capture = @import("../qwen4_training_features.zig");
const state = @import("cuda_lora_state.zig");
const Staging = @import("embedding_gemma2_fs.zig").OwnedStagingDir;
const cwd = std.Io.Dir.cwd();
const Allocator = std.mem.Allocator;
const Digest = state.Digest;
pub const Storage = enum { shared, local };

const Manifest = struct {
    version: u32,
    shards: usize,
    inputs: Digest,
    train: Digest,
    eval: ?Digest,
};

fn fileHash(a: Allocator, io: std.Io, path: []const u8, limit: usize) !Digest {
    const bytes = try cwd.readFileAlloc(io, path, a, .limited(limit));
    defer a.free(bytes);
    var hash = state.Hasher.init(.{});
    hash.update(bytes);
    return state.finish(hash);
}

fn inputsHash(a: Allocator, io: std.Io, model: []const u8, input: []const u8, eval: ?[]const u8, head: [64]u8) !Digest {
    var man = try @import("../models/manifest.zig").loadFromDir(a, model);
    defer man.deinit();
    // Head.open also checks the NVFP4 release config and shard index digests.
    var hash = state.Hasher.init(.{});
    hash.update("qwen4-nvfp4-last-assistant-f32-v1");
    hash.update(&head);
    hash.update(&try fileHash(a, io, man.tokenizer_json_path orelse return error.MissingTokenizer, 128 << 20));
    hash.update(&try fileHash(a, io, input, 64 << 20));
    if (eval) |path| hash.update(&try fileHash(a, io, path, 64 << 20));
    return state.finish(hash);
}

fn shardPath(arena: Allocator, dir: []const u8, i: usize) ![]const u8 {
    return std.fmt.allocPrint(arena, "{s}/train-{d}.bin", .{ dir, i });
}

pub const Store = struct {
    io: std.Io,
    world: parallel.World,
    storage: Storage,
    cache: ?[]const u8,
    hit: ?Manifest,
    inputs: Digest,
    paths: []const []const u8,
    eval_path: ?[]const u8,

    pub fn prepare(a: Allocator, arena: Allocator, io: std.Io, world: parallel.World, storage: Storage, cache: ?[]const u8, tmp: []const u8, output: []const u8, model: []const u8, head: [64]u8, input: []const u8, eval: ?[]const u8) !Store {
        const inputs = try inputsHash(a, io, model, input, eval, head);
        const hit: ?Manifest = if (cache) |dir| blk: {
            if (cwd.access(io, dir, .{})) |_| {
                const file = try std.fs.path.join(arena, &.{ dir, "manifest.json" });
                const bytes = try cwd.readFileAlloc(io, file, arena, .limited(4096));
                const m = try std.json.parseFromSliceLeaky(Manifest, arena, bytes, .{});
                if (m.version != 1 or m.shards == 0 or m.shards > 65536 or
                    !std.mem.eql(u8, &m.inputs, &inputs) or (m.eval != null) != (eval != null)) return error.FeatureCacheMismatch;
                break :blk m;
            } else |err| if (err != error.FileNotFound) return err;
            if (std.fs.path.dirname(dir)) |parent| try cwd.createDirPath(io, parent);
            break :blk null;
        } else null;
        const paths = try arena.alloc([]const u8, if (hit) |m| m.shards else world.size);
        var eval_path: ?[]const u8 = null;
        if (hit != null) {
            for (paths, 0..) |*path, i| path.* = try shardPath(arena, cache.?, i);
            if (eval != null and world.rank == 0) eval_path = try std.fs.path.join(arena, &.{ cache.?, "eval.bin" });
        } else {
            // The private temp directory is sufficient for node-local scratch.
            // Shared captures use unique sibling files so publication is a rename.
            if (storage == .local or (world.size == 1 and cache == null)) {
                for (paths, 0..) |*path, i| path.* = try shardPath(arena, tmp, i);
            } else {
                const tag = if (world.size > 1) try parallel.jobTag() else blk: {
                    var nonce: [16]u8 = undefined;
                    try std.Io.randomSecure(io, &nonce);
                    break :blk std.fmt.bytesToHex(nonce, .lower);
                };
                for (paths, 0..) |*path, i| path.* = try std.fmt.allocPrint(arena, "{s}.features-{s}-{d}", .{ cache orelse output, tag, i });
            }
            if (eval != null and world.rank == 0) eval_path = try std.fmt.allocPrint(arena, "{s}.eval", .{paths[0]});
            const splits = [_]capture.Dataset{
                .{ .durable = cache != null, .input = eval orelse "", .output = eval_path orelse "" },
                .{ .durable = cache != null, .input = input, .output = paths[world.rank], .world = world },
            };
            try capture.writeDatasets(a, io, model, splits[if (eval_path != null) @as(usize, 0) else 1..]);
        }
        return .{ .io = io, .world = world, .storage = storage, .cache = cache, .hit = hit, .inputs = inputs, .paths = paths, .eval_path = eval_path };
    }

    pub fn deinit(self: Store) void {
        if (self.hit != null) return;
        cwd.deleteFile(self.io, self.paths[self.world.rank]) catch {};
        if (self.eval_path) |path| cwd.deleteFile(self.io, path) catch {};
    }

    pub fn assemble(self: Store, ctx: *Context, group: *parallel.Group) !void {
        var hash = state.Hasher.init(.{});
        hash.update(&self.inputs);
        hash.update(&.{ @intFromBool(self.hit != null), @backingInt(self.storage), @intFromBool(self.cache != null) });
        state.hashInt(&hash, u64, self.paths.len);
        try group.agree(ctx, state.finish(hash));
        if (self.storage != .local or self.world.size == 1) return;
        var host = try cuda.HostBuffer.alloc(ctx, 4 << 20);
        defer host.free(ctx);
        var device = try cuda.DeviceBuffer.alloc(ctx, host.bytes().len);
        defer device.free(ctx);
        errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        for (self.paths, 0..) |path, root| {
            const sender = root == self.world.rank;
            const file = if (sender) try cwd.openFile(self.io, path, .{}) else try cwd.createFile(self.io, path, .{ .exclusive = true });
            defer file.close(self.io);
            var size: u64 = if (sender) try file.length(self.io) else 0;
            if (sender) try device.copyFromHost(ctx, std.mem.asBytes(&size));
            try group.broadcastBytes(device.ptr, 8, root);
            if (!sender) try device.copyToHost(ctx, std.mem.asBytes(&size));
            try ctx.synchronize();
            var offset: u64 = 0;
            while (offset < size) {
                const chunk = host.bytes()[0..@min(host.bytes().len, size - offset)];
                if (sender) {
                    if (try file.readPositionalAll(self.io, chunk, offset) != chunk.len) return error.TruncatedFeatureShard;
                    try device.copyFromHost(ctx, chunk);
                }
                try group.broadcastBytes(device.ptr, chunk.len, root);
                if (!sender) try device.copyToHost(ctx, chunk);
                try ctx.synchronize();
                if (!sender) try file.writeStreamingAll(self.io, chunk);
                offset += chunk.len;
            }
        }
    }

    /// Called only after every rank has mapped and hashed the ordered training rows.
    pub fn commit(self: Store, arena: Allocator, train: Digest, eval: ?Digest) !void {
        if (self.hit) |m| {
            if (!std.mem.eql(u8, &m.train, &train) or (self.world.rank == 0 and !std.meta.eql(m.eval, eval))) return error.FeatureCacheChecksumMismatch;
            return;
        }
        const dir = self.cache orelse return;
        if (self.world.rank != 0) return;
        var stage = try Staging.forNewOutput(arena, self.io, dir);
        defer stage.deinit();
        for (self.paths, 0..) |path, i| try cwd.renamePreserve(path, cwd, try shardPath(arena, stage.path, i), self.io);
        if (self.eval_path) |path| try cwd.renamePreserve(path, cwd, try std.fs.path.join(arena, &.{ stage.path, "eval.bin" }), self.io);
        const manifest = Manifest{ .version = 1, .shards = self.paths.len, .inputs = self.inputs, .train = train, .eval = eval };
        const bytes = try std.json.Stringify.valueAlloc(arena, manifest, .{ .whitespace = .indent_2 });
        const path = try std.fs.path.join(arena, &.{ stage.path, "manifest.json" });
        {
            const file = try cwd.createFile(self.io, path, .{ .exclusive = true });
            defer file.close(self.io);
            try file.writeStreamingAll(self.io, bytes);
            try file.sync(self.io);
        }
        try state.syncDirectory(self.io, stage.path);
        try stage.publish(dir);
        try state.syncDirectory(self.io, std.fs.path.dirname(dir) orelse ".");
    }
};

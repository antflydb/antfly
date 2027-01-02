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

//! Backend-neutral identity for the exact weights, tokenizer, media processor,
//! and embedding recipe. Hash once during admitted model construction.
const std = @import("std");
const file = @import("../util/c_file.zig");
const Control = @import("../execution_control.zig").InferenceExecutionControl;
const receipt = @import("../registry/managed_receipt.zig");
pub const recipe = "embeddinggemma2-f32-mean-v6-webm-presentation";
/// CUDA also uses BF16-specific token scaling and media preparation. Version
/// this complete execution recipe independently of the qualified F32 route.
/// Portable MMA broadens BF16 tiled attention beyond the earlier SM89 route;
/// invalidate earlier CUDA pins rather than mixing scalar/tiled vector recipes.
// The actual encoder arithmetic changed from the historical Lt/full-F32
// route. Invalidate persistent vector/audio identities even for the default
// zero optimization bits; full-F32 optional fallback has its own policy bit.
pub const cuda_recipe = "embeddinggemma2-cuda-bf16-mean-v6-source-row-geometry";

pub fn forBackend(artifact_identity: [64]u8, backend: @import("../backends/backends.zig").BackendType) [64]u8 {
    if (backend != .cuda) return artifact_identity;
    return forCudaPolicy(artifact_identity, @import("../ops/cuda/families/embedding_gemma2/policy.zig").configured());
}

pub fn forCudaPolicy(artifact_identity: [64]u8, policy: @import("../ops/cuda/families/embedding_gemma2/policy.zig").Policy) [64]u8 {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update(cuda_recipe);
    if (policy.automatic_bits != 0) {
        hash.update("\x00" ++ @import("../ops/cuda/families/embedding_gemma2/policy.zig").automatic_recipe);
        const bits = policy.automatic_bits;
        hash.update(&.{ @as(u8, @truncate(bits)), @as(u8, @truncate(bits >> 8)), @as(u8, @truncate(bits >> 16)), @as(u8, @truncate(bits >> 24)) });
    }
    if (policy.arithmeticBits() != 0) {
        hash.update("\x00optimized-v1");
        const bits = policy.arithmeticBits();
        hash.update(&.{@as(u8, @truncate(bits))});
        if (bits > 255) hash.update(&.{@as(u8, @truncate(bits >> 8))});
        if (bits > 65535) hash.update(&.{@as(u8, @truncate(bits >> 16))});
        if (bits > 16777215) hash.update(&.{@as(u8, @truncate(bits >> 24))});
    }
    if (policy.global_gemm) hash.update("\x00global-packed-mqa-bf16-softmax-adaptive-v1");
    if (policy.extended_flash) hash.update("\x00extended-dispatch-v3");
    if (policy.packed_projections) hash.update("\x00packed-consumers-v3");
    if (policy.fused_backbone) hash.update("\x00vision-residual-v2");
    if (policy.audio_conv_gemm) hash.update("\x00audio-conv-tiled-f32-v1");
    if (policy.audio_conv_bf16) hash.update("\x00audio-conv-bf16-wmma-v1");
    if (policy.audio_graph) hash.update("\x00audio-conformer-graph-v1");
    if (policy.audio_frontend_fused) hash.update("\x00audio-frontend-fused-v1");
    if (policy.audio_fft) hash.update("\x00audio-fft512-v1");
    if (policy.spatial_pool) hash.update("\x00spatial-pool-v1");
    if (policy.tuned_gemm) hash.update("\x00tuned-bf16-output-v1");
    if (policy.image_batch or policy.media_batch) hash.update("\x00batched-patches-v2");
    if (policy.media_batch) hash.update("\x00audio-subsample-batch-v2");
    if (policy.graph_replay) hash.update("\x00media-graphs-v3");
    if (policy.native_vision) hash.update("\x00native-vision-bf16-v2");
    hash.update(&.{0});
    hash.update(&artifact_identity);
    return std.fmt.bytesToHex(hash.finalResult(), .lower);
}

pub const sidecars = [_][]const u8{ "config.json", "tokenizer.json", "tokenizer_config.json", "processor_config.json", "config_sentence_transformers.json", "1_Pooling/config.json" };
pub const Snapshot = struct { digest: [64]u8, signature: [32]u8 };

fn same(a: std.json.Value, b: std.json.Value) bool {
    if ((a == .integer or a == .float) and (b == .integer or b == .float)) {
        const x: f64 = if (a == .integer) @floatFromInt(a.integer) else a.float;
        const y: f64 = if (b == .integer) @floatFromInt(b.integer) else b.float;
        return x == y;
    }
    if (std.meta.activeTag(a) != std.meta.activeTag(b)) return false;
    return switch (a) {
        .null => true,
        .bool => a.bool == b.bool,
        .string => std.mem.eql(u8, a.string, b.string),
        .array => blk: {
            if (a.array.items.len != b.array.items.len) break :blk false;
            for (a.array.items, b.array.items) |x, y| if (!same(x, y)) break :blk false;
            break :blk true;
        },
        .object => blk: {
            if (a.object.count() != b.object.count()) break :blk false;
            for (a.object.keys(), a.object.values()) |key, value| if (!same(value, b.object.get(key) orelse break :blk false)) break :blk false;
            break :blk true;
        },
        else => false,
    };
}

pub fn validateProcessor(a: std.mem.Allocator, bytes: []const u8) !void {
    const parsed = try std.json.parseFromSlice(std.json.Value, a, bytes, .{ .duplicate_field_behavior = .@"error" });
    defer parsed.deinit();
    const reference = try std.json.parseFromSlice(std.json.Value, a, @embedFile("embedding_gemma2_processor.json"), .{});
    defer reference.deinit();
    if (parsed.value != .object) return error.InvalidEmbeddingGemma2Processor;
    for ([_][]const u8{ "processor_class", "audio_ms_per_token", "audio_seq_length", "image_seq_length", "feature_extractor", "image_processor", "video_processor" }) |key| {
        if (!same(parsed.value.object.get(key) orelse return error.InvalidEmbeddingGemma2Processor, reference.value.object.get(key).?)) return error.InvalidEmbeddingGemma2Processor;
    }
}

pub fn validateTokenizer(a: std.mem.Allocator, bytes: []const u8) !void {
    const parsed = try std.json.parseFromSlice(std.json.Value, a, bytes, .{ .duplicate_field_behavior = .@"error" });
    defer parsed.deinit();
    if (parsed.value != .object) return error.InvalidEmbeddingGemma2Tokenizer;
    const processor = parsed.value.object.get("post_processor") orelse return error.InvalidEmbeddingGemma2Tokenizer;
    const reference = try std.json.parseFromSlice(std.json.Value, a,
        \\{"type":"TemplateProcessing","single":[{"SpecialToken":{"id":"<bos>","type_id":0}},{"Sequence":{"id":"A","type_id":0}},{"SpecialToken":{"id":"<eos>","type_id":0}}],"special_tokens":{"<bos>":{"id":"<bos>","ids":[2],"tokens":["<bos>"]},"<eos>":{"id":"<eos>","ids":[1],"tokens":["<eos>"]}}}
    , .{});
    defer reference.deinit();
    if (processor != .object) return error.InvalidEmbeddingGemma2Tokenizer;
    for ([_][]const u8{ "type", "single", "special_tokens" }) |key| if (!same(processor.object.get(key) orelse return error.InvalidEmbeddingGemma2Tokenizer, reference.value.object.get(key).?)) return error.InvalidEmbeddingGemma2Tokenizer;
    const added = parsed.value.object.get("added_tokens") orelse return error.InvalidEmbeddingGemma2Tokenizer;
    if (added != .array) return error.InvalidEmbeddingGemma2Tokenizer;
    const required = [_]struct { id: i64, token: []const u8 }{
        .{ .id = 0, .token = "<pad>" },          .{ .id = 1, .token = "<eos>" },         .{ .id = 2, .token = "<bos>" },
        .{ .id = 255999, .token = "<|image>" },  .{ .id = 256000, .token = "<|audio>" }, .{ .id = 258880, .token = "<|image|>" },
        .{ .id = 258881, .token = "<|audio|>" }, .{ .id = 258882, .token = "<image|>" }, .{ .id = 258883, .token = "<audio|>" },
        .{ .id = 258884, .token = "<|video|>" },
    };
    for (required) |want| {
        var found = false;
        for (added.array.items) |entry| {
            if (entry != .object) return error.InvalidEmbeddingGemma2Tokenizer;
            const id = entry.object.get("id") orelse return error.InvalidEmbeddingGemma2Tokenizer;
            if (id != .integer) return error.InvalidEmbeddingGemma2Tokenizer;
            if (id.integer != want.id) continue;
            const content = entry.object.get("content") orelse return error.InvalidEmbeddingGemma2Tokenizer;
            const special = entry.object.get("special") orelse return error.InvalidEmbeddingGemma2Tokenizer;
            if (found or content != .string or !std.mem.eql(u8, content.string, want.token) or special != .bool or !special.bool) return error.InvalidEmbeddingGemma2Tokenizer;
            found = true;
        }
        if (!found) return error.InvalidEmbeddingGemma2Tokenizer;
    }
}

pub fn signature(a: std.mem.Allocator, io: std.Io, directory: []const u8, weights: []const u8) ![32]u8 {
    const actual_weights = try receipt.resolveRegularFilePath(a, io, weights);
    defer a.free(actual_weights);
    const contained_weights = try receipt.resolveContainedArtifactPath(a, io, directory, std.fs.path.basename(weights));
    defer a.free(contained_weights);
    if (!std.mem.eql(u8, actual_weights, contained_weights)) return error.ModelArtifactOutsideRoot;
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    for (0..sidecars.len + 1) |i| {
        const path = try receipt.resolveContainedArtifactPath(a, io, directory, if (i == sidecars.len) std.fs.path.basename(weights) else sidecars[i]);
        defer a.free(path);
        const stat = try std.Io.Dir.cwd().statFile(io, path, .{});
        hash.update(std.mem.asBytes(&stat.inode));
        hash.update(std.mem.asBytes(&stat.size));
        const mtime: i128 = stat.mtime.toNanoseconds();
        const ctime: i128 = stat.ctime.toNanoseconds();
        hash.update(std.mem.asBytes(&mtime));
        hash.update(std.mem.asBytes(&ctime));
    }
    return hash.finalResult();
}

/// Filesystem and browser loaders bind the same exact bytes and recipe.
pub fn fromDigests(digests: [sidecars.len + 1][32]u8) [64]u8 {
    var aggregate = std.crypto.hash.sha2.Sha256.init(.{});
    aggregate.update(recipe);
    for (digests, 0..) |digest, i| {
        aggregate.update(if (i == sidecars.len) "weights" else sidecars[i]);
        aggregate.update(&.{0});
        aggregate.update(&digest);
    }
    return std.fmt.bytesToHex(aggregate.finalResult(), .lower);
}

/// Hashing the checkpoint costs seconds per process start. The digest is
/// remembered beside the file under the file's identity and change times, the
/// same rule the artifact digest cache in `loaded_runtime.zig` applies.
const WeightsMemo = struct { stamp: [32]u8, digest: [32]u8 };
const weights_memo_suffix = ".antfly-embedding-sha256-cache";

fn weightsStamp(io: std.Io, path: []const u8) ![32]u8 {
    const stat = try std.Io.Dir.cwd().statFile(io, path, .{});
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update(std.mem.asBytes(&stat.inode));
    hash.update(std.mem.asBytes(&stat.size));
    const mtime: i128 = stat.mtime.toNanoseconds();
    const ctime: i128 = stat.ctime.toNanoseconds();
    hash.update(std.mem.asBytes(&mtime));
    hash.update(std.mem.asBytes(&ctime));
    return hash.finalResult();
}

fn readWeightsMemo(a: std.mem.Allocator, io: std.Io, path: []const u8, stamp: [32]u8) ?[32]u8 {
    const memo_path = std.mem.concat(a, u8, &.{ path, weights_memo_suffix }) catch return null;
    defer a.free(memo_path);
    const bytes = std.Io.Dir.cwd().readFileAlloc(io, memo_path, a, .limited(1024)) catch return null;
    defer a.free(bytes);
    const memo = std.json.parseFromSlice(WeightsMemo, a, bytes, .{}) catch return null;
    defer memo.deinit();
    return if (std.mem.eql(u8, &memo.value.stamp, &stamp)) memo.value.digest else null;
}

fn writeWeightsMemo(a: std.mem.Allocator, io: std.Io, path: []const u8, stamp: [32]u8, digest: [32]u8) void {
    const memo_path = std.mem.concat(a, u8, &.{ path, weights_memo_suffix }) catch return;
    defer a.free(memo_path);
    const bytes = std.json.Stringify.valueAlloc(a, WeightsMemo{ .stamp = stamp, .digest = digest }, .{}) catch return;
    defer a.free(bytes);
    std.Io.Dir.cwd().writeFile(io, .{ .sub_path = memo_path, .data = bytes }) catch {};
}

pub fn snapshot(a: std.mem.Allocator, io: std.Io, directory: []const u8, weights: []const u8, control: Control) !Snapshot {
    const before = try signature(a, io, directory, weights);
    var digests: [sidecars.len + 1][32]u8 = undefined;
    for (0..sidecars.len + 1) |i| {
        const name = if (i == sidecars.len) "weights" else sidecars[i];
        const path = try receipt.resolveContainedArtifactPath(a, io, directory, if (i == sidecars.len) std.fs.path.basename(weights) else name);
        defer a.free(path);
        const weights_stamp: ?[32]u8 = if (i == sidecars.len) try weightsStamp(io, path) else null;
        if (weights_stamp) |stamp| if (readWeightsMemo(a, io, path, stamp)) |digest| {
            digests[i] = digest;
            continue;
        };
        var region = try file.MmapRegion.initLimited(a, path, if (i == sidecars.len) 4 * 1024 * 1024 * 1024 else 64 * 1024 * 1024);
        defer region.deinit();
        region.preserveFileCacheOnDeinit();
        if (std.mem.eql(u8, name, "processor_config.json")) try validateProcessor(a, region.data);
        if (std.mem.eql(u8, name, "tokenizer.json")) try validateTokenizer(a, region.data);
        var hash = @import("../util/sha256.zig").Sha256.init(.{});
        var offset: usize = 0;
        while (offset < region.data.len) {
            try control.check();
            const end = @min(region.data.len, offset + 4 * 1024 * 1024);
            hash.update(region.data[offset..end]);
            offset = end;
        }
        digests[i] = hash.finalResult();
        if (weights_stamp) |stamp| if (std.mem.eql(u8, &stamp, &try weightsStamp(io, path))) writeWeightsMemo(a, io, path, stamp, digests[i]);
    }
    if (!std.mem.eql(u8, &before, &try signature(a, io, directory, weights))) return error.ModelArtifactsChanging;
    return .{ .digest = fromDigests(digests), .signature = before };
}

/// One loaded model owns its validated snapshot and slow-path lane. Metadata
/// checks stay cheap; concurrent misses recheck after acquiring the lane so
/// only one caller hashes a changed publication. The caller's cancellation
/// releases ownership, allowing another live request to finish validation.
pub const SnapshotValidation = struct {
    value: Snapshot,
    mutex: std.atomic.Mutex = .unlocked,
    lane: @import("../execution_control.zig").ExecutionLane = .{},

    fn cached(self: *SnapshotValidation, current: [32]u8, control: Control) !?Snapshot {
        try control.lock(&self.mutex);
        defer self.mutex.unlock();
        return if (std.mem.eql(u8, &self.value.signature, &current)) self.value else null;
    }

    fn refreshWith(self: *SnapshotValidation, loader: anytype, control: Control) !Snapshot {
        try control.check();
        if (try self.cached(try loader.signature(), control)) |value| return value;
        const lease = try self.lane.acquire(control);
        defer lease.release();
        // Both the published files and the winner's cached snapshot can have
        // changed while this request waited. Never hash a stale observation.
        if (try self.cached(try loader.signature(), control)) |value| return value;
        const value = try loader.snapshot(control);
        try control.lock(&self.mutex);
        self.value = value;
        self.mutex.unlock();
        return value;
    }

    pub fn refresh(self: *SnapshotValidation, a: std.mem.Allocator, io: std.Io, directory: []const u8, weights: []const u8, control: Control) !Snapshot {
        const Loader = struct {
            allocator: std.mem.Allocator,
            io: std.Io,
            directory: []const u8,
            weights: []const u8,
            fn signature(loader: @This()) ![32]u8 {
                return @import("embedding_gemma2_identity.zig").signature(loader.allocator, loader.io, loader.directory, loader.weights);
            }
            fn snapshot(loader: @This(), active: Control) !Snapshot {
                return snapshotCached(loader.allocator, loader.io, loader.directory, loader.weights, active);
            }
        };
        var active = control;
        if (active.io == null) active.io = io;
        return self.refreshWith(Loader{ .allocator = a, .io = io, .directory = directory, .weights = weights }, active);
    }
};

/// Cache only fully verified digests, guarded by the same before/after file
/// signature as execution. Warm planning does not touch checkpoint pages.
pub fn snapshotCached(a: std.mem.Allocator, io: std.Io, directory: []const u8, weights: []const u8, control: Control) !Snapshot {
    const Cache = struct {
        var mutex: std.atomic.Mutex = .unlocked;
        var entries: [8]?Snapshot = @splat(null);
        var next: usize = 0;
    };
    try control.check();
    const current = try signature(a, io, directory, weights);
    while (!Cache.mutex.tryLock()) std.atomic.spinLoopHint();
    for (Cache.entries) |entry| if (entry) |cached| if (std.mem.eql(u8, &cached.signature, &current)) {
        Cache.mutex.unlock();
        return cached;
    };
    Cache.mutex.unlock();
    const value = try snapshot(a, io, directory, weights, control);
    while (!Cache.mutex.tryLock()) std.atomic.spinLoopHint();
    defer Cache.mutex.unlock();
    Cache.entries[Cache.next] = value;
    Cache.next = (Cache.next + 1) % Cache.entries.len;
    return value;
}

test "embeddinggemma2 processor changes fail closed" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    try validateProcessor(a, @embedFile("embedding_gemma2_processor.json"));
    const changed = try a.dupe(u8, @embedFile("embedding_gemma2_processor.json"));
    defer a.free(changed);
    const index = std.mem.indexOf(u8, changed, "\"fft_length\": 512").?;
    changed[index + "\"fft_length\": ".len] = '6';
    try std.testing.expectError(error.InvalidEmbeddingGemma2Processor, validateProcessor(a, changed));
}

test "embeddinggemma2 video processor sampling and token budgets fail closed" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    var parsed = try std.json.parseFromSlice(std.json.Value, a, @embedFile("embedding_gemma2_processor.json"), .{});
    defer parsed.deinit();
    const processor = parsed.value.object.getPtr("video_processor").?;
    for ([_][]const u8{ "fps", "max_frames", "max_soft_tokens" }) |key| {
        const value = processor.object.getPtr(key).?;
        const original = value.*;
        value.* = .{ .integer = 0 };
        const changed = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
        defer a.free(changed);
        try std.testing.expectError(error.InvalidEmbeddingGemma2Processor, validateProcessor(a, changed));
        value.* = original;
    }
}

test "embeddinggemma2 precision identities preserve F32 pins and isolate CUDA recipes" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const artifacts = fromDigests(@splat(@splat(7)));
    try std.testing.expectEqual(artifacts, forBackend(artifacts, .native));
    try std.testing.expectEqual(artifacts, forBackend(artifacts, .metal));
    const cuda = forBackend(artifacts, .cuda);
    try std.testing.expect(!std.mem.eql(u8, &artifacts, &cuda));
    try std.testing.expectEqual(cuda, forBackend(artifacts, .cuda));
    try std.testing.expect(!std.mem.eql(u8, &cuda, &forBackend(fromDigests(@splat(@splat(8))), .cuda)));
}

test "embeddinggemma2 CUDA optimized identities isolate automatic dispatch and overrides" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const policy = @import("../ops/cuda/families/embedding_gemma2/policy.zig");
    const artifacts = fromDigests(@splat(@splat(7)));
    const legacy = forCudaPolicy(artifacts, .{});
    const automatic = forCudaPolicy(artifacts, policy.automatic(true, .{}));
    const explicit = forCudaPolicy(artifacts, policy.automatic(false, .{ .extended_flash = true, .global_gemm = true, .packed_projections = true, .graph_replay = true, .fused_backbone = true }));
    try std.testing.expect(!std.mem.eql(u8, &automatic, &legacy));
    try std.testing.expect(!std.mem.eql(u8, &automatic, &explicit));
    try std.testing.expectEqual(legacy, forCudaPolicy(artifacts, policy.automatic(false, .{})));
    const no_global = forCudaPolicy(artifacts, policy.automatic(true, .{ .global_gemm = false }));
    try std.testing.expect(!std.mem.eql(u8, &automatic, &no_global));
}

test "embeddinggemma2 CUDA optimized identities isolate every arithmetic profile" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Policy = @import("../ops/cuda/families/embedding_gemma2/policy.zig").Policy;
    const profiles = [_]Policy{ .{}, .{ .global_gemm = true }, .{ .extended_flash = true }, .{ .fused_vision = true }, .{ .packed_projections = true }, .{ .graph_replay = true }, .{ .image_batch = true }, .{ .native_vision = true }, .{ .media_batch = true }, .{ .fused_backbone = true }, .{ .tuned_gemm = true }, .{ .spatial_pool = true }, .{ .audio_conv_gemm = true }, .{ .audio_conv_bf16 = true }, .{ .audio_fft = true }, .{ .audio_frontend_fused = true }, .{ .audio_graph = true }, .{ .tuned_gemm = true, .packed_projections = true }, .{ .tuned_gemm = true, .fused_backbone = true, .graph_replay = true } };
    const artifacts = fromDigests(@splat(@splat(7)));
    for (profiles, 0..) |left, i| for (profiles[i + 1 ..]) |right| try std.testing.expect(!std.mem.eql(u8, &forCudaPolicy(artifacts, left), &forCudaPolicy(artifacts, right)));
}

const RevalidationProbe = struct {
    signatures: std.atomic.Value(usize) = .init(0),
    snapshots: std.atomic.Value(usize) = .init(0),
    released: std.atomic.Value(bool) = .init(false),

    const initial = Snapshot{ .digest = @splat('1'), .signature = @splat(1) };
    const updated = Snapshot{ .digest = @splat('2'), .signature = @splat(2) };

    fn signature(self: *@This()) ![32]u8 {
        _ = self.signatures.fetchAdd(1, .seq_cst);
        return updated.signature;
    }
    fn snapshot(self: *@This(), control: Control) !Snapshot {
        _ = self.snapshots.fetchAdd(1, .seq_cst);
        while (!self.released.load(.seq_cst)) {
            try control.check();
            try std.testing.io.sleep(.fromMilliseconds(1), .awake);
        }
        try control.check();
        return updated;
    }
    fn run(validation: *SnapshotValidation, probe: *@This(), control: Control) !Snapshot {
        return validation.refreshWith(probe, control);
    }
    fn waitFor(counter: *std.atomic.Value(usize), minimum: usize) !void {
        const time = @import("antfly_platform").time;
        const deadline = time.monotonicNs() + 5 * std.time.ns_per_s;
        while (counter.load(.seq_cst) < minimum) {
            if (time.monotonicNs() >= deadline) return error.Timeout;
            try std.testing.io.sleep(.fromMilliseconds(1), .awake);
        }
    }
    fn cancelled(raw: ?*anyopaque) bool {
        const value: *std.atomic.Value(bool) = @ptrCast(@alignCast(raw.?));
        return value.load(.seq_cst);
    }
};

test "embedding identity revalidation shares hashing and permits independent models and waiter cancellation" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Probe = RevalidationProbe;
    var validation = SnapshotValidation{ .value = Probe.initial };
    var probe = Probe{};
    var owner = try std.testing.io.concurrent(Probe.run, .{ &validation, &probe, Control{ .io = std.testing.io } });
    defer _ = owner.cancel(std.testing.io) catch Probe.initial;
    try Probe.waitFor(&probe.snapshots, 1);
    var followers: [6]@TypeOf(owner) = undefined;
    var initialized: usize = 0;
    defer for (followers[0..initialized]) |*follower| {
        _ = follower.cancel(std.testing.io) catch Probe.initial;
    };
    for (&followers) |*follower| {
        follower.* = try std.testing.io.concurrent(Probe.run, .{ &validation, &probe, Control{ .io = std.testing.io } });
        initialized += 1;
    }
    try Probe.waitFor(&probe.signatures, 8);
    try std.testing.expectError(error.Timeout, validation.refreshWith(&probe, .{ .io = std.testing.io, .deadline_ns = @import("antfly_platform").time.monotonicNs() + std.time.ns_per_ms }));
    // A slow model cannot hold a process-global validation gate.
    var independent = SnapshotValidation{ .value = Probe.initial };
    var other = Probe{ .released = .init(true) };
    try std.testing.expectEqualDeep(Probe.updated, try independent.refreshWith(&other, .{ .io = std.testing.io }));
    probe.released.store(true, .seq_cst);
    try std.testing.expectEqualDeep(Probe.updated, try owner.await(std.testing.io));
    for (&followers) |*follower| try std.testing.expectEqualDeep(Probe.updated, try follower.await(std.testing.io));
    try std.testing.expectEqualDeep(Probe.updated, try validation.refreshWith(&probe, .{ .io = std.testing.io }));
    try std.testing.expectEqual(@as(usize, 1), probe.snapshots.load(.seq_cst));
}

test "embedding identity revalidation transfers ownership after cancelled hashing" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Probe = RevalidationProbe;
    var validation = SnapshotValidation{ .value = Probe.initial };
    var probe = Probe{};
    var cancelled = std.atomic.Value(bool).init(false);
    var owner = try std.testing.io.concurrent(Probe.run, .{ &validation, &probe, Control{ .io = std.testing.io, .cancellation = .{ .ptr = &cancelled, .is_cancelled_fn = Probe.cancelled } } });
    defer _ = owner.cancel(std.testing.io) catch Probe.initial;
    try Probe.waitFor(&probe.snapshots, 1);
    var follower = try std.testing.io.concurrent(Probe.run, .{ &validation, &probe, Control{ .io = std.testing.io } });
    defer _ = follower.cancel(std.testing.io) catch Probe.initial;
    try Probe.waitFor(&probe.signatures, 3);
    cancelled.store(true, .seq_cst);
    try std.testing.expectError(error.Cancelled, owner.await(std.testing.io));
    try Probe.waitFor(&probe.snapshots, 2);
    probe.released.store(true, .seq_cst);
    try std.testing.expectEqualDeep(Probe.updated, try follower.await(std.testing.io));
    try std.testing.expectEqualDeep(Probe.updated, try validation.refreshWith(&probe, .{ .io = std.testing.io }));
    try std.testing.expectEqual(@as(usize, 2), probe.snapshots.load(.seq_cst));
}

test "embeddinggemma2 CUDA portable attention recipe invalidates earlier pinned vector identities" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const artifacts: [64]u8 = @splat('a');
    const previous = "cfba458ec5aabb915c019c759e32cc36ecddf1edc804e8fcdb40b41be39d0f69";
    const current = forCudaPolicy(artifacts, .{});
    try std.testing.expect(!std.mem.eql(u8, previous, &current));
    try std.testing.expectEqual(artifacts, forBackend(artifacts, .native));
    try std.testing.expectEqual(current, forCudaPolicy(artifacts, .{}));
}

test "CUDA fallback arithmetic has a distinct actual embedding identity" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const artifact: [64]u8 = @splat('a');
    const reduced = forCudaPolicy(artifact, .{});
    const fallback = forCudaPolicy(artifact, .{ .matmul_arithmetic = .full_f32 });
    try std.testing.expect(!std.mem.eql(u8, &reduced, &fallback));
    // Exact A default algorithm: SHA256(v3 portable recipe + NUL + 64 a).
    // Both new contracts must reject that historical persistent-cache key.
    const actual_a_default = "08dc114a42e3cd516ba769d293e65e5255ed43944f0577120739916aa49a5f82";
    try std.testing.expect(!std.mem.eql(u8, actual_a_default, &reduced));
    try std.testing.expect(!std.mem.eql(u8, actual_a_default, &fallback));
    const native_identity = forBackend(artifact, .native);
    try std.testing.expectEqualSlices(u8, &artifact, &native_identity);
}

test "CUDA source operator recipe rejects the exact previous vendor reduction identity" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const artifact: [64]u8 = @splat('a');
    const previous = "21d6a986769026db0be60ede2c83005d23c379279f73ee4a73c313fcfb47dbe9";
    // SHA256(v4 recipe + NUL + exact artifact) is kept as historical evidence.
    const current = forCudaPolicy(artifact, .{});
    try std.testing.expect(!std.mem.eql(u8, previous, &current));
    try std.testing.expectEqual(artifact, forBackend(artifact, .native));
}

test "actual complete audio and optional audio fallback cannot share a persistent identity" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const artifact = @as([64]u8, @splat('a'));
    const complete = forCudaPolicy(artifact, .{});
    const fallback = forCudaPolicy(artifact, .{ .audio_arithmetic = .full_f32 });
    try std.testing.expect(!std.mem.eql(u8, &complete, &fallback));
    const text_fallback = forCudaPolicy(artifact, .{ .matmul_arithmetic = .full_f32 });
    try std.testing.expect(!std.mem.eql(u8, &fallback, &text_fallback));
}

test "CUDA padded source row geometry invalidates actual prior v5 vector identities" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const artifact: [64]u8 = @splat('a');
    const Policy = @import("../ops/cuda/families/embedding_gemma2/policy.zig").Policy;
    const profiles = [_]Policy{ .{}, .{ .audio_arithmetic = .full_f32 }, .{ .matmul_arithmetic = .full_f32, .audio_arithmetic = .full_f32 } };
    const prior_v5 = [_][]const u8{
        "822acab89feeffc9d98e2ada7880a77a7f14dae5442365a9061d85b2a2d01e2e",
        "9a629e9ab58cfa7059562cd7fe8b931e505e4751af1bd9cfcb9902913e332c10",
        "d70309835e1ca34f149994e1017298da4f544e6b645fc56fbbedf555a61f0ebd",
    };
    var current: [profiles.len][64]u8 = undefined;
    for (profiles, prior_v5, &current) |profile, previous, *value| {
        value.* = forCudaPolicy(artifact, profile);
        try std.testing.expect(!std.mem.eql(u8, value, previous));
    }
    try std.testing.expect(!std.mem.eql(u8, &current[0], &current[1]));
    try std.testing.expect(!std.mem.eql(u8, &current[0], &current[2]));
    try std.testing.expect(!std.mem.eql(u8, &current[1], &current[2]));
    try std.testing.expectEqual(artifact, forBackend(artifact, .native));
    try std.testing.expectEqual(artifact, forBackend(artifact, .metal));
}

test "CUDA persistent identity distinguishes actual padded and missing Lt legacy vision programs" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Policy = @import("../ops/cuda/families/embedding_gemma2/policy.zig").Policy;
    const artifact: [64]u8 = @splat('a');
    // Both real fallbacks lack classic/audio BF16, but only one retains Lt
    // and therefore executes the padded source vision phase.
    const padded = Policy{ .matmul_arithmetic = .full_f32, .audio_arithmetic = .full_f32, .source_vision_geometry = .source_padded };
    const legacy = Policy{ .matmul_arithmetic = .full_f32, .audio_arithmetic = .full_f32, .source_vision_geometry = .legacy_dense };
    try std.testing.expectEqual(@as(u32, 1 << 17), padded.arithmeticBits() ^ legacy.arithmeticBits());
    try std.testing.expect(!std.mem.eql(u8, &forCudaPolicy(artifact, padded), &forCudaPolicy(artifact, legacy)));
    const prior_unflagged_fallback: [64]u8 = "2552582f9496881f1203d32629e2723ee6d3414c76f5c3b5b79f27e5e3ead306".*;
    try std.testing.expectEqual(prior_unflagged_fallback, forCudaPolicy(artifact, padded));
    try std.testing.expect(!std.mem.eql(u8, &prior_unflagged_fallback, &forCudaPolicy(artifact, legacy)));
    // The upper flag must survive the existing variable-width serialization.
    const legacy_default = Policy{ .source_vision_geometry = .legacy_dense };
    try std.testing.expect(!std.mem.eql(u8, &forCudaPolicy(artifact, .{}), &forCudaPolicy(artifact, legacy_default)));
    try std.testing.expectEqual(artifact, forBackend(artifact, .native));
    try std.testing.expectEqual(artifact, forBackend(artifact, .metal));
}

test "CUDA automatic policy identity retains the full global attention bit" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Policy = @import("../ops/cuda/families/embedding_gemma2/policy.zig").Policy;
    const artifact: [64]u8 = @splat('a');
    const global_bit = (Policy{ .global_gemm = true }).arithmeticBits();
    const global = forCudaPolicy(artifact, .{ .automatic_bits = global_bit });
    const truncated = forCudaPolicy(artifact, .{ .automatic_bits = @as(u16, @truncate(global_bit)) });
    try std.testing.expect(global_bit > 65535);
    try std.testing.expect(!std.mem.eql(u8, &global, &truncated));
    const full_f32 = forCudaPolicy(artifact, .{ .matmul_arithmetic = .full_f32 });
    const explicit_global = forCudaPolicy(artifact, .{ .global_gemm = true });
    try std.testing.expect(!std.mem.eql(u8, &full_f32, &explicit_global));
}

const built_architectures = @import("../architectures/built.zig");

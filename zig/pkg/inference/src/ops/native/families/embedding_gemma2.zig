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

//! EmbeddingGemma 2 paths of `NativeCompute`.
//!
//! Only EmbeddingGemma 2-specific dispatch, caches and their tests live here. The
//! model-independent backend stays in `native_compute.zig`, which aliases the
//! entry points that the vtable and other files reach.

const embeddinggemma2_weight_cache = @import("../../../models/embedding_gemma2_weight_cache.zig");
const linalg = @import("inference_linalg");
const native = @import("../../../backends/native.zig");
const platform = @import("antfly_platform");
const std = @import("std");
const tensor_mod = @import("../../../backends/tensor.zig");
const native_compute = @import("../../native_compute.zig");
const NativeCompute = native_compute.NativeCompute;
const CT = native_compute.CT;
const DenseVisionTiles = native_compute.DenseVisionTiles;
const WeightStore = native_compute.WeightStore;
const cachedImmutableDensePanels = native_compute.cachedImmutableDensePanels;
const canonicalCpuPanels = native_compute.canonicalCpuPanels;
const convertTensorToOwnedF32 = native_compute.convertTensorToOwnedF32;
const deinitPrefetchQueue = native_compute.deinitPrefetchQueue;
const embeddingGemma2F32WeightOrFallback = native_compute.embeddingGemma2F32WeightOrFallback;
const freeTensor = native_compute.freeTensor;
const getData = native_compute.getData;
const getDataChecked = native_compute.getDataChecked;
const initPrefetchQueue = native_compute.initPrefetchQueue;
const observedAttention = native_compute.observedAttention;
const putF32MirrorCache = native_compute.putF32MirrorCache;
const retainImmutableTensorOp = native_compute.retainImmutableTensorOp;
const run_memory = native_compute.run_memory;
const sdpaOp = native_compute.sdpaOp;
const selectedF32CacheEntryLocked = native_compute.selectedF32CacheEntryLocked;
const selectedF32Mirror = native_compute.selectedF32Mirror;
const tensorStoredShape = native_compute.tensorStoredShape;
const tier_cache_mod = native_compute.tier_cache_mod;
const toBuf = native_compute.toBuf;

pub fn deinitEmbeddingGemma2F32Cache(data: *WeightStore) void {
    platform.sync.lockYielding(&data.embeddinggemma2_f32_cache_lock);
    defer data.embeddinggemma2_f32_cache_lock.unlock();
    var canonical = data.embeddinggemma2_canonical_panels.iterator();
    while (canonical.next()) |entry| {
        const dead_bytes = entry.value_ptr.panels.data.len * @sizeOf(f32);
        entry.value_ptr.panels.deinit(data.allocator);
        data.allocator.free(entry.key_ptr.*);
        if (data.tier_cache) |*cache| {
            if (entry.value_ptr.prepared_physical_bytes != 0) cache.notePreparedReleaseWithLogical(.host, dead_bytes, entry.value_ptr.prepared_physical_bytes, entry.value_ptr.prepared_physical_bytes) else cache.noteRelease(.host, dead_bytes);
        }
    }
    data.embeddinggemma2_canonical_panels.deinit(data.allocator);
    data.embeddinggemma2_canonical_panels = .empty;
    if (data.canonical_panel_prepared_map_bytes != 0) {
        if (data.tier_cache) |*cache| cache.notePreparedReleaseWithLogical(.host, 0, data.canonical_panel_prepared_map_bytes, data.canonical_panel_prepared_map_bytes);
        data.canonical_panel_prepared_map_bytes = 0;
    }
    var panels = data.embeddinggemma2_panels.valueIterator();
    while (panels.next()) |entry| {
        const dead_bytes = entry.panels.data.len * @sizeOf(f32);
        entry.panels.deinit(data.allocator);
        if (data.tier_cache) |*cache| cache.noteRelease(.host, dead_bytes);
    }
    data.embeddinggemma2_panels.deinit(data.allocator);
    data.embeddinggemma2_panels = .empty;
    var it = data.embeddinggemma2_f32_cache.iterator();
    while (it.next()) |entry| {
        data.allocator.free(entry.key_ptr.*);
        data.allocator.free(entry.value_ptr.data);
        if (entry.value_ptr.prepared_shape) |shape| data.allocator.free(shape);
        if (data.tier_cache) |*cache| {
            if (entry.value_ptr.prepared_physical_bytes != 0)
                cache.notePreparedReleaseWithLogical(.host, entry.value_ptr.bytes, entry.value_ptr.prepared_physical_bytes, entry.value_ptr.prepared_physical_bytes)
            else
                cache.noteRelease(.host, entry.value_ptr.bytes);
        }
    }
    data.embeddinggemma2_f32_cache.deinit(data.allocator);
    data.embeddinggemma2_f32_cache = .empty;
    if (data.embeddinggemma2_f32_prepared_map_bytes != 0) {
        if (data.tier_cache) |*cache| cache.notePreparedReleaseWithLogical(.host, 0, data.embeddinggemma2_f32_prepared_map_bytes, data.embeddinggemma2_f32_prepared_map_bytes);
        data.embeddinggemma2_f32_prepared_map_bytes = 0;
    }
    data.embeddinggemma2_f32_cache_bytes = 0;
    data.embeddinggemma2_constant_bytes = 0;
    data.embeddinggemma2_constant_count = 0;
    data.embeddinggemma2_f32_class_bytes = @splat(0);
    data.embeddinggemma2_panel_class_bytes = @splat(0);
}

/// A compute context pins all immutable mirrors it can borrow until teardown.
/// Reclamation never invalidates a live tensor, even across concurrent requests.
pub fn reclaimEmbeddingGemma2Weights(data: *WeightStore, class: embeddinggemma2_weight_cache.MetalClass) usize {
    data.prefetch.lock();
    defer data.prefetch.unlock();
    platform.sync.lockYielding(&data.embeddinggemma2_f32_cache_lock);
    defer data.embeddinggemma2_f32_cache_lock.unlock();
    if (data.embeddinggemma2_f32_readers != 0) return 0;
    var released: usize = 0;
    while (true) {
        var it = data.embeddinggemma2_canonical_panels.iterator();
        const key = blk: {
            while (it.next()) |entry| if (entry.value_ptr.class == class) break :blk entry.key_ptr.*;
            break :blk null;
        } orelse break;
        const entry = data.embeddinggemma2_canonical_panels.fetchRemove(key).?;
        const bytes = entry.value.panels.data.len * @sizeOf(f32);
        entry.value.panels.deinit(data.allocator);
        data.allocator.free(entry.key);
        data.embeddinggemma2_f32_cache_bytes -= bytes;
        data.embeddinggemma2_f32_class_bytes[@backingInt(class)] -= bytes;
        if (data.tier_cache) |*cache| {
            if (entry.value.prepared_physical_bytes != 0) cache.notePreparedReleaseWithLogical(.host, bytes, entry.value.prepared_physical_bytes, entry.value.prepared_physical_bytes) else cache.noteRelease(.host, bytes);
        }
        released += bytes;
    }
    while (true) {
        var panels = data.embeddinggemma2_panels.iterator();
        const key = blk: {
            while (panels.next()) |entry| if (entry.value_ptr.class == class) break :blk entry.key_ptr.*;
            break :blk null;
        } orelse break;
        const entry = data.embeddinggemma2_panels.fetchRemove(key).?.value;
        const bytes = entry.panels.data.len * @sizeOf(f32);
        entry.panels.deinit(data.allocator);
        data.embeddinggemma2_f32_cache_bytes -= bytes;
        data.embeddinggemma2_f32_class_bytes[@backingInt(class)] -= bytes;
        data.embeddinggemma2_panel_class_bytes[@backingInt(class)] -= bytes;
        if (data.tier_cache) |*cache| cache.noteRelease(.host, bytes);
        released += bytes;
    }

    while (true) {
        var it = data.embeddinggemma2_f32_cache.iterator();
        const name = blk: {
            while (it.next()) |entry| if (embeddinggemma2_weight_cache.nativeClass(std.mem.sliceTo(entry.key_ptr.*, '|')) == class) break :blk entry.key_ptr.*;
            break :blk null;
        } orelse break;
        const entry = data.embeddinggemma2_f32_cache.fetchRemove(name).?;
        data.allocator.free(entry.value.data);
        if (entry.value.prepared_shape) |shape| {
            data.allocator.free(shape);
            data.embeddinggemma2_constant_bytes -= entry.value.bytes;
            data.embeddinggemma2_constant_count -= 1;
        }
        data.allocator.free(entry.key);
        data.embeddinggemma2_f32_cache_bytes -= entry.value.bytes;
        data.embeddinggemma2_f32_class_bytes[@backingInt(class)] -= entry.value.bytes;
        if (data.tier_cache) |*cache| {
            if (entry.value.prepared_physical_bytes != 0)
                cache.notePreparedReleaseWithLogical(.host, entry.value.bytes, entry.value.prepared_physical_bytes, entry.value.prepared_physical_bytes)
            else
                cache.noteRelease(.host, entry.value.bytes);
        }
        released += entry.value.bytes;
    }
    return released;
}

pub fn cachedEmbeddingGemma2F32Weight(self: *NativeCompute, name: []const u8, source: *const tensor_mod.Tensor) !?[]f32 {
    const selected = (try selectedF32Mirror(self, name, source)) orelse return null;
    const class_index = @backingInt(selected.class);
    const bytes = selected.bytes;
    const limit = selected.limit;
    const cache = &self.data.tier_cache.?;
    platform.sync.lockYielding(&self.data.embeddinggemma2_f32_cache_lock);
    defer self.data.embeddinggemma2_f32_cache_lock.unlock();
    if (!self.mirror_cache_receiving and !self.canonical_panel_receiving and !self.hasModelCacheReader()) {
        self.data.embeddinggemma2_f32_readers += 1;
        self.embeddinggemma2_cache_reader = true;
    }
    if (try selectedF32CacheEntryLocked(self, name)) |entry| {
        try self.retainMirrorReader();
        if (entry.bytes != bytes) return error.InvalidTensorShape;
        if ((self.mirror_cache_receiving or self.canonical_panel_receiving) and entry.prepared_physical_bytes == 0) return null;
        return entry.data;
    }
    if (self.mirror_cache_receiving or self.canonical_panel_receiving) return null;
    if (self.canonical_panel_preparation_required) return error.UnpreparedNativePanelCacheOperation;
    if (self.data.embeddinggemma2_f32_cache.count() >= embeddinggemma2_weight_cache.max_entries or
        self.data.embeddinggemma2_f32_class_bytes[class_index] > limit or
        bytes > limit - self.data.embeddinggemma2_f32_class_bytes[class_index]) return null;
    cache.reserve(.host, bytes) catch {
        cache.noteDenied(.host, bytes);
        return null;
    };
    errdefer cache.noteRelease(.host, bytes);
    const owned_name = try self.data.allocator.dupe(u8, name);
    errdefer self.data.allocator.free(owned_name);
    const dense = try convertTensorToOwnedF32(self.data.allocator, source);
    errdefer self.data.allocator.free(dense);
    try putF32MirrorCache(self.data, owned_name, .{ .data = dense, .bytes = bytes });
    self.data.embeddinggemma2_f32_cache_bytes += bytes;
    self.data.embeddinggemma2_f32_class_bytes[class_index] += bytes;
    return dense;
}

test "embeddinggemma2 native immutable mirrors survive request teardown and release admission on unload" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    const name = "language_model.layers.0.self_attn.q_proj.weight";
    var bits = [_]u16{ 0x3f80, 0xc000, 0x3f00, 0x0001 };
    const expected = [_]f32{ 1, -2, 0.5, @bitCast(@as(u32, 0x00010000)) };
    var controller = run_memory.AdmissionController{};
    controller.configureSharedLimits(.{ .host_limit_bytes = 32 });
    defer controller.deinit();
    var store = WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty, .tier_cache = tier_cache_mod.SharedCache.init(.{ .host_limit_bytes = 32 }) };
    defer store.resident_weights.deinit(a);
    defer store.tier_cache.?.deinitAdmission();
    try store.tier_cache.?.configureAdmission(a, &controller, .cpu, .{ .host_limit_bytes = 32, .combined_limit_bytes = 32 }, .{});
    initPrefetchQueue(&store, a);
    defer deinitPrefetchQueue(&store);
    try store.resident_weights.put(a, name, .{ .tensor = .{
        .data = std.mem.sliceAsBytes(&bits),
        .dtype = .bf16,
        .shape = &.{ 2, 2 },
        .name = name,
        .allocator = a,
        .owns_data = false,
        .owns_shape = false,
    } });
    var cached_ptr: ?[*]f32 = null;
    for (0..3) |_| {
        var request_budget = run_memory.RunBudget.init(.{ .host_limit_bytes = 32 });
        var request = NativeCompute.init(a, &store, &request_budget);
        request.cache_embeddinggemma2_bf16_weights = true;
        var cb = request.computeBackend();
        const weight = try cb.getWeight(name);
        try std.testing.expect(!toBuf(weight).owned);
        try std.testing.expectEqualSlices(f32, &expected, toBuf(weight).data);
        if (cached_ptr) |ptr| try std.testing.expect(ptr == toBuf(weight).data.ptr) else cached_ptr = toBuf(weight).data.ptr;
        cb.free(weight);
        request.deinit();
        try std.testing.expectEqual(@as(usize, 0), request_budget.host_weight_bytes);
        try std.testing.expectEqual(@as(usize, 16), store.tier_cache.?.host_bytes);
        try std.testing.expectEqual(@as(usize, 16), controller.snapshot().host_weight_bytes);
    }
    deinitEmbeddingGemma2F32Cache(&store);
    try std.testing.expectEqual(@as(usize, 0), store.tier_cache.?.host_bytes);
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().host_weight_bytes);
}

test "embeddinggemma2 native mirror denials and allocation failures preserve fallback and accounting" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    const name = "language_model.norm.weight";
    var bits = [_]u16{ 0x3f80, 0xc000 };
    const source = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(&bits), .dtype = .bf16, .shape = &.{2}, .name = name, .allocator = a, .owns_data = false, .owns_shape = false };
    for (0..3) |fail_index| {
        var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = fail_index });
        var store = WeightStore{ .allocator = failing.allocator(), .resident_weights = .empty, .lazy_weights = .empty, .tier_cache = tier_cache_mod.SharedCache.init(.{ .host_limit_bytes = 64 }) };
        defer deinitEmbeddingGemma2F32Cache(&store);
        var compute = NativeCompute{ .allocator = a, .data = &store, .cache_embeddinggemma2_bf16_weights = true };
        defer compute.deinit();
        try std.testing.expect((try embeddingGemma2F32WeightOrFallback(&compute, name, &source)) == null);
        try std.testing.expect(failing.has_induced_failure);
        try std.testing.expectEqual(@as(usize, 0), store.embeddinggemma2_f32_cache.count());
        try std.testing.expectEqual(@as(usize, 0), store.tier_cache.?.host_bytes);
    }
    var store = WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty, .tier_cache = tier_cache_mod.SharedCache.init(.{ .host_limit_bytes = 4 }) };
    initPrefetchQueue(&store, a);
    defer deinitPrefetchQueue(&store);
    defer store.resident_weights.deinit(a);
    try store.resident_weights.put(a, name, .{ .tensor = source });
    var compute = NativeCompute.init(a, &store, null);
    defer compute.deinit();
    try std.testing.expect((try embeddingGemma2F32WeightOrFallback(&compute, name, &source)) == null);
    compute.cache_embeddinggemma2_bf16_weights = true;
    var cb = compute.computeBackend();
    const weight = try cb.getWeight(name);
    defer cb.free(weight);
    try std.testing.expect(toBuf(weight).owned);
    try std.testing.expectEqualSlices(f32, &.{ 1, -2 }, toBuf(weight).data);
    try std.testing.expectEqual(@as(usize, 0), store.tier_cache.?.host_bytes);
    try std.testing.expectEqual(@as(usize, 0), store.embeddinggemma2_f32_cache.count());
    store.embeddinggemma2_f32_class_bytes[0] = embeddinggemma2_weight_cache.max_bytes;
    defer store.embeddinggemma2_f32_class_bytes[0] = 0;
    try std.testing.expect((try embeddingGemma2F32WeightOrFallback(&compute, name, &source)) == null);
    try std.testing.expect((try embeddingGemma2F32WeightOrFallback(&compute, "language_model.embed_tokens.weight", &source)) == null);
}

pub fn embeddingGemma2VisionAttentionOp(ctx: *anyopaque, q: CT, k: CT, v: CT, batch: usize, sequence: usize, heads: usize, dim: usize) anyerror!CT {
    const self: *NativeCompute = @ptrCast(@alignCast(ctx));
    if (!self.cache_embeddinggemma2_bf16_weights or sequence < 32) return sdpaOp(ctx, q, k, v, &.{}, null, batch, sequence, heads, dim);
    const rows = std.math.mul(usize, batch, sequence) catch return error.InvalidAttentionShape;
    const hidden = std.math.mul(usize, heads, dim) catch return error.InvalidAttentionShape;
    const shape = [_]i64{ std.math.cast(i64, rows) orelse return error.InvalidAttentionShape, std.math.cast(i64, hidden) orelse return error.InvalidAttentionShape };
    for ([_]CT{ q, k, v }) |tensor| {
        const stored = tensorStoredShape(tensor) orelse return sdpaOp(ctx, q, k, v, &.{}, null, batch, sequence, heads, dim);
        if (!std.mem.eql(i64, stored, &shape)) return sdpaOp(ctx, q, k, v, &.{}, null, batch, sequence, heads, dim);
    }
    const WideKeys = struct {
        pub const dense_query_block = 128;
        pub const dense_key_block = 2048;
        pub const sgemmTransBSync = native.sgemmTransBSync;
        pub const sgemmSync = native.sgemmSync;
        pub const sgemmSyncValue = native.sgemmSyncValue;
        pub const sgemmTransBSyncValue = native.sgemmTransBSyncValue;
    };
    const calibrate = native.useBlas() and sequence >= 256 and heads == 12 and dim == 64 and !platform.env.getenvBool("ANTFLY_EMBEDDINGGEMMA2_DISABLE_ATTENTION_CALIBRATION");
    const ticket = if (calibrate) native_compute.dense_vision_tiles.begin(.{ .batch = batch, .sequence = sequence, .heads = heads, .dim = dim }) else DenseVisionTiles.Ticket{};
    const started = if (ticket.slot != null) platform.time.monotonicNs() else 0;
    var completed = false;
    defer if (ticket.slot != null) native_compute.dense_vision_tiles.finish(ticket, if (completed) platform.time.monotonicNs() - started else null);
    const output = if (native.useBlas() and ticket.policy == 1)
        try observedAttention(linalg.denseAttentionHostWithGemmIo, linalg.denseAttentionHostWithGemmIoObserved, .{ WideKeys, self.allocator, self.io, try getDataChecked(q), try getDataChecked(k), try getDataChecked(v), batch, sequence, heads, dim })
    else if (native.useBlas())
        try observedAttention(linalg.denseAttentionHostWithGemmIo, linalg.denseAttentionHostWithGemmIoObserved, .{ native.SegmentAttentionGemm, self.allocator, self.io, try getDataChecked(q), try getDataChecked(k), try getDataChecked(v), batch, sequence, heads, dim })
    else
        try observedAttention(linalg.denseAttentionPortableHostWithIo, linalg.denseAttentionPortableHostWithIoObserved, .{ self.allocator, self.io, try getDataChecked(q), try getDataChecked(k), try getDataChecked(v), batch, sequence, heads, dim });
    const tensor = try self.makeOwnedBuf(output);
    errdefer freeTensor(self, tensor);
    const result = try self.withLogicalShape(tensor, &shape);
    completed = true;
    return result;
}

test "embeddinggemma2 native media mirrors cannot be reclaimed while compute borrowers are live" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    var store = WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty, .tier_cache = tier_cache_mod.SharedCache.init(.{ .host_limit_bytes = 128 }) };
    initPrefetchQueue(&store, a);
    defer deinitPrefetchQueue(&store);
    defer store.resident_weights.deinit(a);
    var bits = [_]u16{ 0x3f80, 0x4000 };
    for ([_][]const u8{ "vision_tower.encoder.layers.0.input_layernorm.weight", "audio_tower.layers.0.norm_out.weight" }) |name| {
        var compute = NativeCompute.init(a, &store, null);
        compute.cache_embeddinggemma2_bf16_weights = true;
        const source = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(&bits), .dtype = .bf16, .shape = &.{2}, .name = name, .allocator = a, .owns_data = false, .owns_shape = false };
        const mirror = (try cachedEmbeddingGemma2F32Weight(&compute, name, &source)).?;
        const class = embeddinggemma2_weight_cache.nativeClass(name).?;
        try std.testing.expectEqual(@as(usize, 0), reclaimEmbeddingGemma2Weights(&store, class));
        try std.testing.expectEqualSlices(f32, &.{ 1, 2 }, mirror);
        compute.deinit();
        try std.testing.expectEqual(@as(usize, 8), reclaimEmbeddingGemma2Weights(&store, class));
        try std.testing.expectEqual(@as(usize, 0), store.tier_cache.?.host_bytes);
    }
    deinitEmbeddingGemma2F32Cache(&store);
}

test "embeddinggemma2 native packed QKV reuses admitted snapshots and preserves independent outputs" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    var store = WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty, .tier_cache = tier_cache_mod.SharedCache.init(.{ .host_limit_bytes = 1024 }) };
    initPrefetchQueue(&store, a);
    defer deinitPrefetchQueue(&store);
    defer store.resident_weights.deinit(a);
    var compute = NativeCompute.init(a, &store, null);
    compute.cache_embeddinggemma2_bf16_weights = true;
    var cb = compute.computeBackend();
    var values = [_]f32{ 1, 2, 3, 4 };
    const names = [_][]const u8{ "vision_tower.encoder.layers.0.self_attn.q_proj.linear.weight", "vision_tower.encoder.layers.0.self_attn.k_proj.linear.weight", "vision_tower.encoder.layers.0.self_attn.v_proj.linear.weight" };
    var weights: [3]CT = undefined;
    for (&weights, names) |*weight, name| {
        try store.resident_weights.put(a, name, .{ .tensor = .{ .data = std.mem.sliceAsBytes(&values), .shape = &.{ 2, 2 }, .dtype = .f32, .name = name, .allocator = a, .owns_data = false, .owns_shape = false } });
        weight.* = try cb.getWeight(name);
    }
    const input = try cb.fromFloat32Shape(&.{ 2, 3, 5, 7 }, &.{ 2, 2 });
    for (0..2) |_| {
        const result = try cb.linearTripleNoBias(input, weights[0], weights[1], weights[2], 2, 2, 2);
        defer {
            cb.free(result.first);
            cb.free(result.second);
            cb.free(result.third);
        }
        for ([_]CT{ result.first, result.second, result.third }) |part| try std.testing.expectEqualSlices(f32, &.{ 8, 18, 19, 43 }, getData(part));
        try std.testing.expectEqual(@as(usize, 1), store.embeddinggemma2_f32_cache.count());
        try std.testing.expectEqual(@as(usize, 48), store.tier_cache.?.host_bytes);
    }
    cb.free(input);
    for (weights) |weight| cb.free(weight);
    compute.deinit();
    try std.testing.expectEqual(@as(usize, 48), reclaimEmbeddingGemma2Weights(&store, .vision));
    deinitEmbeddingGemma2F32Cache(&store);
}

test "embeddinggemma2 variable packed linears preserve unequal widths cache ownership and pressure fallback" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    var store = WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty, .tier_cache = tier_cache_mod.SharedCache.init(.{ .host_limit_bytes = 1024 }) };
    initPrefetchQueue(&store, a);
    defer deinitPrefetchQueue(&store);
    defer store.resident_weights.deinit(a);
    var compute = NativeCompute.init(a, &store, null);
    compute.cache_embeddinggemma2_bf16_weights = true;
    const cb = compute.computeBackend();
    var first_values = [_]f32{ 1, 2, 3, 4 };
    var second_values = [_]f32{ -1, 2 };
    const names = [_][]const u8{ "language_model.layers.0.mlp.gate_proj.weight", "language_model.layers.0.mlp.up_proj.weight" };
    try store.resident_weights.put(a, names[0], .{ .tensor = .{ .data = std.mem.sliceAsBytes(&first_values), .shape = &.{ 2, 2 }, .dtype = .f32, .name = names[0], .allocator = a, .owns_data = false, .owns_shape = false } });
    try store.resident_weights.put(a, names[1], .{ .tensor = .{ .data = std.mem.sliceAsBytes(&second_values), .shape = &.{ 1, 2 }, .dtype = .f32, .name = names[1], .allocator = a, .owns_data = false, .owns_shape = false } });
    const input = try cb.fromFloat32Shape(&.{ 2, 3, 5, 7 }, &.{ 2, 2 });
    for (0..2) |_| {
        const output = (try cb.linearPackedNamed(input, &names, &.{ 2, 1 }, 2, 2)).?;
        defer cb.free(output);
        try std.testing.expectEqualSlices(f32, &.{ 8, 18, 4, 19, 43, 9 }, getData(output));
        try std.testing.expectEqual(@as(usize, 24), store.tier_cache.?.host_bytes);
        try std.testing.expectEqual(@as(usize, 1), store.embeddinggemma2_f32_cache.count());
    }
    cb.free(input);
    compute.deinit();
    try std.testing.expectEqual(@as(usize, 24), reclaimEmbeddingGemma2Weights(&store, .language));
    deinitEmbeddingGemma2F32Cache(&store);
    store.tier_cache = tier_cache_mod.SharedCache.init(.{ .host_limit_bytes = 1 });
    var denied = NativeCompute.init(a, &store, null);
    defer denied.deinit();
    denied.cache_embeddinggemma2_bf16_weights = true;
    const other = denied.computeBackend();
    const data = try other.fromFloat32Shape(&.{ 2, 3 }, &.{ 1, 2 });
    defer other.free(data);
    try std.testing.expect(try other.linearPackedNamed(data, &names, &.{ 2, 1 }, 1, 2) == null);
    try std.testing.expectEqual(@as(usize, 0), store.tier_cache.?.host_bytes);
    try std.testing.expectEqual(@as(usize, 0), store.embeddinggemma2_f32_cache.count());
}

test "embeddinggemma2 canonical projection views share one BF16 snapshot in either warmup order" {
    try built_architectures.skipUnless(.embedding_gemma2);
    if (!native.useBlas()) return error.SkipZigTest;
    const a = std.testing.allocator;
    const names = [_][]const u8{ "language_model.layers.0.mlp.gate_proj.weight", "language_model.layers.0.mlp.up_proj.weight" };
    for ([_]bool{ false, true }) |packed_first| {
        var store = WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty, .tier_cache = tier_cache_mod.SharedCache.init(.{ .host_limit_bytes = 24 }) };
        initPrefetchQueue(&store, a);
        defer deinitPrefetchQueue(&store);
        defer store.resident_weights.deinit(a);
        defer deinitEmbeddingGemma2F32Cache(&store);
        var first = [_]u16{ 0x3f80, 0x4000, 0x4040, 0x4080 };
        var second = [_]u16{ 0xbf80, 0x4000 };
        try store.resident_weights.put(a, names[0], .{ .tensor = .{ .data = std.mem.sliceAsBytes(&first), .shape = &.{ 2, 2 }, .dtype = .bf16, .name = names[0], .allocator = a, .owns_data = false, .owns_shape = false } });
        try store.resident_weights.put(a, names[1], .{ .tensor = .{ .data = std.mem.sliceAsBytes(&second), .shape = &.{ 1, 2 }, .dtype = .bf16, .name = names[1], .allocator = a, .owns_data = false, .owns_shape = false } });
        for (0..2) |request| {
            var compute = NativeCompute.init(a, &store, null);
            defer compute.deinit();
            compute.cache_embeddinggemma2_bf16_weights = true;
            const cb = compute.computeBackend();
            const input = try cb.fromFloat32Shape(&.{ 2, 3 }, &.{ 1, 2 });
            defer cb.free(input);
            if (!packed_first or request > 0) {
                const up = try cb.getWeight(names[1]);
                defer cb.free(up);
                const result = try cb.linearNoBias(input, up, 1, 2, 1);
                defer cb.free(result);
                try std.testing.expectEqualSlices(f32, &.{4}, getData(result));
            }
            const result = (try cb.linearPackedNamed(input, &names, &.{ 2, 1 }, 1, 2)).?;
            defer cb.free(result);
            try std.testing.expectEqualSlices(f32, &.{ 8, 18, 4 }, getData(result));
            const up = try cb.acquireWeight(names[1]);
            defer cb.free(up);
            var it = store.embeddinggemma2_f32_cache.valueIterator();
            const entry = it.next().?;
            try std.testing.expectEqual(entry.data.ptr + 4, toBuf(up).data.ptr);
            try std.testing.expectEqual(@as(usize, 1), store.embeddinggemma2_f32_cache.count());
            try std.testing.expectEqual(@as(usize, 24), store.tier_cache.?.host_bytes);
            // Snapshot lifetime is independent of checkpoint staging and the
            // next request's allocator/handles.
            @memset(&first, 0);
            @memset(&second, 0);
        }
        try std.testing.expectEqual(@as(usize, 24), reclaimEmbeddingGemma2Weights(&store, .language));
    }
}

test "embeddinggemma2 prepared constants snapshot shape survive requests and yield under audio pressure" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    var store = WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty, .tier_cache = tier_cache_mod.SharedCache.init(.{ .host_limit_bytes = 16 }) };
    initPrefetchQueue(&store, a);
    defer deinitPrefetchQueue(&store);
    defer deinitEmbeddingGemma2F32Cache(&store);
    for (0..2) |request| {
        var compute = NativeCompute.init(a, &store, null);
        defer compute.deinit();
        compute.cache_embeddinggemma2_bf16_weights = true;
        const cb = compute.computeBackend();
        const key = "audio_tower.prepared.test.v1";
        if (request == 0) {
            const input = try cb.fromFloat32Shape(&.{ 1, 2, 3, 4 }, &.{ 2, 2 });
            defer cb.free(input);
            const result = (try cb.modelConstant(key, input)).?;
            defer cb.free(result);
            @memset(toBuf(input).data, 0);
            try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, getData(result));
            try std.testing.expect(try cb.modelConstant("audio_tower.prepared.denied", input) == null);
        }
        const result = (try cb.modelConstant(key, null)).?;
        defer cb.free(result);
        try std.testing.expect((try cb.tensorShapeMatches(result, &.{ 2, 2 })).?);
        try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, getData(result));
        try std.testing.expectEqual(@as(usize, 0), reclaimEmbeddingGemma2Weights(&store, .audio));
        try std.testing.expectEqual(@as(usize, 16), store.embeddinggemma2_constant_bytes);
    }
    try std.testing.expectEqual(@as(usize, 16), reclaimEmbeddingGemma2Weights(&store, .audio));
    try std.testing.expectEqual(@as(usize, 0), store.embeddinggemma2_constant_count);
}

test "embeddinggemma2 prepared constants allocation failures never leave unowned snapshots" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Case = struct {
        fn run(a: std.mem.Allocator) !void {
            var store = WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty, .tier_cache = tier_cache_mod.SharedCache.init(.{ .host_limit_bytes = 1024 }) };
            initPrefetchQueue(&store, a);
            defer deinitPrefetchQueue(&store);
            defer deinitEmbeddingGemma2F32Cache(&store);
            var compute = NativeCompute.init(a, &store, null);
            defer compute.deinit();
            compute.cache_embeddinggemma2_bf16_weights = true;
            const cb = compute.computeBackend();
            const input = try cb.fromFloat32Shape(&.{ 1, 2, 3, 4 }, &.{ 2, 2 });
            defer cb.free(input);
            if (try cb.modelConstant("audio_tower.prepared.test.v1", input)) |result| cb.free(result);
        }
    };
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "embeddinggemma2 prepared constant cancellation releases consumers and permits snapshot retry" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Probe = struct {
        checks: usize = 0,
        fail_at: usize,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.checks += 1;
            if (self.checks >= self.fail_at) return error.Cancelled;
        }
    };
    const a = std.testing.allocator;
    var store = WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty, .tier_cache = tier_cache_mod.SharedCache.init(.{ .host_limit_bytes = 16 }) };
    initPrefetchQueue(&store, a);
    defer deinitPrefetchQueue(&store);
    defer deinitEmbeddingGemma2F32Cache(&store);
    var compute = NativeCompute.init(a, &store, null);
    defer compute.deinit();
    compute.cache_embeddinggemma2_bf16_weights = true;
    var cb = compute.computeBackend();
    const input = try cb.fromFloat32Shape(&.{ 1, 2, 3, 4 }, &.{ 2, 2 });
    defer cb.free(input);
    const key = "audio_tower.prepared.cancel.v1";
    var before = Probe{ .fail_at = 1 };
    cb.execution_control = .{ .ptr = &before, .check_fn = Probe.check };
    try std.testing.expectError(error.Cancelled, cb.modelConstant(key, input));
    try std.testing.expectEqual(@as(usize, 0), store.embeddinggemma2_constant_count);
    var after = Probe{ .fail_at = 2 };
    cb.execution_control = .{ .ptr = &after, .check_fn = Probe.check };
    try std.testing.expectError(error.Cancelled, cb.modelConstant(key, input));
    try std.testing.expectEqual(@as(usize, 1), store.embeddinggemma2_constant_count);
    cb.execution_control = null;
    const result = (try cb.modelConstant(key, null)).?;
    defer cb.free(result);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, getData(result));
}

test "embeddinggemma2 prepared panels share admission pin readers and reclaim atomically" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Case = struct {
        fn run(a: std.mem.Allocator) !void {
            var store = WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty, .tier_cache = tier_cache_mod.SharedCache.init(.{ .host_limit_bytes = 49152 }) };
            initPrefetchQueue(&store, a);
            defer deinitPrefetchQueue(&store);
            var compute = NativeCompute.init(a, &store, null);
            var live = true;
            defer if (live) compute.deinit();
            compute.cache_embeddinggemma2_bf16_weights = true;
            var raw: [128 * 64 * 2]u8 = undefined;
            for (0..128 * 64) |i| {
                raw[i * 2] = 0x80;
                raw[i * 2 + 1] = 0x3f;
            }
            var source = tensor_mod.Tensor{ .data = &raw, .shape = &.{ 128, 64 }, .dtype = .bf16, .name = "language_model.layers.0.self_attn.o_proj.weight", .allocator = a, .owns_data = false, .owns_shape = false };
            const dense = (try cachedEmbeddingGemma2F32Weight(&compute, source.name, &source)).?;
            const panels = (try cachedImmutableDensePanels(&compute, dense[0..4096], 64, 64)).?;
            const again = (try cachedImmutableDensePanels(&compute, dense[0..4096], 64, 64)).?;
            try std.testing.expectEqual(panels.data.ptr, again.data.ptr);
            try std.testing.expectEqual(@as(usize, 49152), store.tier_cache.?.host_bytes);
            try std.testing.expectEqual(@as(usize, 0), reclaimEmbeddingGemma2Weights(&store, .language));
            // Unowned request memory cannot become a persistent weight plan.
            var other: [4096]f32 = @splat(2);
            try std.testing.expect(try cachedImmutableDensePanels(&compute, &other, 64, 64) == null);
            // A second geometry cannot bypass the shared cap.
            try std.testing.expect(try cachedImmutableDensePanels(&compute, dense[4096..8192], 64, 64) == null);
            compute.deinit();
            live = false;
            try std.testing.expectEqual(@as(usize, 49152), reclaimEmbeddingGemma2Weights(&store, .language));
            try std.testing.expectEqual(@as(usize, 0), store.tier_cache.?.host_bytes);
            try std.testing.expectEqual(@as(usize, 0), store.embeddinggemma2_panels.count());
        }
    };
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "embeddinggemma2 canonical CPU panels own typed grouped weights without dense mirrors" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const Case = struct {
        fn run(a: std.mem.Allocator, exercise_dispatch: bool) !void {
            const names = [_][]const u8{ "language_model.layers.0.mlp.gate_proj.weight", "language_model.layers.0.mlp.up_proj.weight" };
            var store = WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty, .tier_cache = tier_cache_mod.SharedCache.init(.{ .host_limit_bytes = 32768 }) };
            initPrefetchQueue(&store, a);
            defer deinitPrefetchQueue(&store);
            defer store.resident_weights.deinit(a);
            var raw: [2][64 * 64]u16 = .{ @splat(0x3f80), @splat(0x4000) };
            for (names, 0..) |name, i| try store.resident_weights.put(a, name, .{ .tensor = .{ .data = std.mem.sliceAsBytes(&raw[i]), .shape = &.{ 64, 64 }, .dtype = .bf16, .name = name, .allocator = a, .owns_data = false, .owns_shape = false } });
            var compute = NativeCompute.init(a, &store, null);
            var live = true;
            defer if (live) compute.deinit();
            compute.cache_embeddinggemma2_bf16_weights = true;
            const panels = (try canonicalCpuPanels(&compute, &names, 64)).?;
            @memset(&raw[0], 0);
            @memset(&raw[1], 0);
            const warm = (try canonicalCpuPanels(&compute, &names, 64)).?;
            try std.testing.expectEqual(panels.data.ptr, warm.data.ptr);
            try std.testing.expectEqual(@as(usize, 0), store.embeddinggemma2_f32_cache.count());
            try std.testing.expectEqual(@as(usize, 32768), store.tier_cache.?.host_bytes);
            var input: [2 * 64]f32 = @splat(1);
            var output: [2 * 128]f32 = undefined;
            try linalg.sgemmPrepared(null, 2, panels, &input, &output);
            for (0..2) |r| {
                for (output[r * 128 ..][0..64]) |v| try std.testing.expectEqual(@as(f32, 64), v);
                for (output[r * 128 + 64 ..][0..64]) |v| try std.testing.expectEqual(@as(f32, 128), v);
            }
            if (exercise_dispatch and !native.useBlas()) {
                const cb = compute.computeBackend();
                const x = try cb.fromFloat32Shape(&input, &.{ 2, 64 });
                defer cb.free(x);
                const up = try cb.getWeight(names[1]);
                defer cb.free(up);
                const y = try cb.linearNoBias(x, up, 2, 64, 64);
                defer cb.free(y);
                for (getData(y)) |v| try std.testing.expectEqual(@as(f32, 128), v);
                const grouped = (try cb.linearPackedNamed(x, &names, &.{ 64, 64 }, 2, 64)).?;
                defer cb.free(grouped);
                try std.testing.expectEqualSlices(f32, &output, getData(grouped));
                try std.testing.expectEqual(@as(usize, 1), store.embeddinggemma2_canonical_panels.count());
            }
            try std.testing.expectEqual(@as(usize, 0), reclaimEmbeddingGemma2Weights(&store, .language));
            compute.deinit();
            live = false;
            try std.testing.expectEqual(@as(usize, 32768), reclaimEmbeddingGemma2Weights(&store, .language));
            try std.testing.expectEqual(@as(usize, 0), store.tier_cache.?.host_bytes);
            store.tier_cache.?.budget.host_limit_bytes = 32767;
            var denied = NativeCompute.init(a, &store, null);
            defer denied.deinit();
            denied.cache_embeddinggemma2_bf16_weights = true;
            try std.testing.expect(try canonicalCpuPanels(&denied, &names, 64) == null);
            try std.testing.expectEqual(@as(usize, 0), store.embeddinggemma2_canonical_panels.count());
            try std.testing.expectEqual(@as(usize, 0), store.embeddinggemma2_f32_readers);
            try std.testing.expectEqual(@as(usize, 0), store.tier_cache.?.host_bytes);
            if (exercise_dispatch) {
                const source = &store.resident_weights.getPtr(names[0]).?.tensor;
                source.data = source.data[0 .. source.data.len - 2];
                try std.testing.expectError(error.InvalidTensorShape, canonicalCpuPanels(&denied, &names, 64));
                try std.testing.expectEqual(@as(usize, 0), store.embeddinggemma2_canonical_panels.count());
            }
        }
    };
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Case.run, .{false});
    try Case.run(std.testing.allocator, true);
}

test "native origin retained cache tensor blocks reclaim after source compute close" {
    try built_architectures.skipUnless(.embedding_gemma2);
    const a = std.testing.allocator;
    var source_store = WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    defer source_store.deinitOwned();
    initPrefetchQueue(&source_store, a);
    const name = try a.dupe(u8, "language_model.layers.0.self_attn.q_proj.weight");
    var name_owned = true;
    defer if (name_owned) a.free(name);
    const values = try a.dupe(f32, &.{ 1, 2, 3, 4 });
    var values_owned = true;
    defer if (values_owned) a.free(values);
    try source_store.embeddinggemma2_f32_cache.put(a, name, .{ .data = values, .bytes = 16 });
    values_owned = false;
    name_owned = false;
    source_store.embeddinggemma2_f32_cache_bytes = 16;
    source_store.embeddinggemma2_f32_class_bytes[@backingInt(embeddinggemma2_weight_cache.MetalClass.language)] = 16;
    var destination_store = WeightStore{ .allocator = a, .resident_weights = .empty, .lazy_weights = .empty };
    defer destination_store.deinitOwned();
    var destination = NativeCompute.init(a, &destination_store, null);
    defer destination.deinit();
    var source = NativeCompute.init(a, &source_store, null);
    var source_open = true;
    defer if (source_open) source.deinit();
    // Exact reader state established by an actual model-cache borrow. Avoid
    // driver/tier budget dependencies in this bounded host lifetime canary.
    source.embeddinggemma2_cache_reader = true;
    source_store.embeddinggemma2_f32_readers = 1;
    const original = try source.makeBuf(values, false);
    var original_owned = true;
    defer if (original_owned) freeTensor(&destination, original);
    original_owned = false;
    _ = try source.attachWeightAuthority(original);
    original_owned = true;
    const retained = (try retainImmutableTensorOp(&source, original)).?;
    var retained_owned = true;
    defer if (retained_owned) freeTensor(&destination, retained);
    freeTensor(&destination, original);
    original_owned = false;
    source.deinit();
    source_open = false;
    const reclaimed = reclaimEmbeddingGemma2Weights(&source_store, .language);
    // Never dereference a freed payload on the old implementation. The failed
    // ownership assertion is sufficient evidence; metadata cleanup is bounded.
    try std.testing.expectEqual(@as(usize, 0), reclaimed);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 3, 4 }, getData(retained));
    freeTensor(&destination, retained);
    retained_owned = false;
    try std.testing.expectEqual(@as(usize, 16), reclaimEmbeddingGemma2Weights(&source_store, .language));
}

const built_architectures = @import("../../../architectures/built.zig");

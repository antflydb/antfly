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

const std = @import("std");
const build_options = @import("build_options");
const runtime = @import("../runtime/root.zig");
const tensor_store_mod = @import("../models/tensor_store.zig");
const weight_source_mod = @import("../models/weight_source.zig");
const safetensors_mod = @import("../models/safetensors.zig");
const native_linalg = @import("../backends/native.zig");
const tier_planner = runtime.tier.planner;
const tier_cache_mod = runtime.tier.cache;
const prefetch_mod = runtime.tier.prefetch;
const tier_shared_mod = runtime.tier.shared;
const moe_residency = runtime.moe.residency;
const backend_contracts = @import("../graph/backend_contracts.zig");
const supports_native_metal_provider = build_options.enable_metal;
const metal_native_provider_mod = if (supports_native_metal_provider) @import("../backends/metal_native_provider.zig") else struct {
    pub const MetalNativeProvider = void;
};

const QuantizedStorage = weight_source_mod.QuantizedStorage;
const LoadedWeight = weight_source_mod.LoadedWeight;
const Tensor = @import("../backends/tensor.zig").Tensor;
const ExpertCoord = moe_residency.ExpertCoord;
const ResidencyTier = tier_planner.ResidencyTier;
const PlacementPlan = tier_planner.PlacementPlan;

pub const QuantExecutionMode = enum {
    prefer_backend_dense,
    wrapper_direct_quant,
    device_native,
};

pub const PackedExpertViewEntry = struct {
    bytes: []const u8,
    owned_copy: ?[]const u8 = null,
    last_access_epoch: u64 = 0,
    pin_count: usize = 0,

    pub fn deinit(self: *PackedExpertViewEntry) void {
        if (self.owned_copy) |bytes| std.heap.c_allocator.free(@constCast(bytes));
    }
};

pub const LazyWeightEntry = struct {
    tensor_ref: tensor_store_mod.LazyTensorRef,
    /// Immutable checkpoint value identity, shared by transient lookup handles.
    /// Assigned from execution/source_identity's shared non-recycling namespace.
    prepared_value_identity: std.atomic.Value(u64) = .init(0),
    quantized_storage: ?QuantizedStorage = null,
    host_loaded: ?@import("../models/weight_source.zig").LoadedWeight = null,
    expert_coord: ?ExpertCoord = null,
    projection_mask: u8 = 0,
    loaded_bytes: usize = 0,
    backend_loaded_bytes: usize = 0,
    /// Model loader selected an immutable BF16 matrix with one shared device
    /// allocation as both its host-readable value and native projection buffer.
    shared_bf16_projection: bool = false,
    page_patch_source_replaced: bool = false,
    pin_count: usize = 0,
    pending_prefetch: bool = false,
    prefetch_score: u64 = 0,
    guard: ?prefetch_mod.LockHandle = null,
    placement: PlacementPlan = .{
        .class = .other,
        .preferred_tier = .host,
        .spill_tier = .disk,
    },
    prefer_dense: bool = false,
    /// Quantize the dense source to Q8_0 when it loads (Laya
    /// `weight_quantization`). Reloads after eviction quantize again.
    quantize_q8_0: bool = false,
    /// Round a dense F32 source to one F16 copy when it loads (a model's
    /// load-time precision for its matrices, as an F16 export would store
    /// them). Reloads after eviction round again.
    convert_f16: bool = false,
    active_tier: ResidencyTier = .disk,
    last_access_epoch: u64 = 0,
};

pub const PrefetchQueue = prefetch_mod.Queue(*LazyWeightEntry);

pub const JinaLoraAdapter = struct {
    allocator: std.mem.Allocator,
    reader: safetensors_mod.MMapReader,
    scale: f32,

    pub fn create(allocator: std.mem.Allocator, adapter_weights_path: []const u8, scale: f32) !*JinaLoraAdapter {
        const self = try allocator.create(JinaLoraAdapter);
        errdefer allocator.destroy(self);
        self.* = .{
            .allocator = allocator,
            .reader = try safetensors_mod.MMapReader.openFileAbsolute(allocator, adapter_weights_path),
            .scale = scale,
        };
        return self;
    }

    pub fn destroy(self: *JinaLoraAdapter) void {
        const allocator = self.allocator;
        self.reader.deinit();
        allocator.destroy(self);
    }

    pub fn mergeIntoLoadedWeight(self: *const JinaLoraAdapter, base_name: []const u8, loaded: *LoadedWeight) !void {
        if (!std.mem.endsWith(u8, base_name, ".weight")) return;

        const adapter_a_name = try jinaAdapterANameForBaseWeight(self.allocator, base_name);
        defer self.allocator.free(adapter_a_name);
        if (!self.reader.header.tensors.contains(adapter_a_name)) return;

        const adapter_b_name = try jinaAdapterBNameForAdapterA(self.allocator, adapter_a_name);
        defer self.allocator.free(adapter_b_name);
        if (!self.reader.header.tensors.contains(adapter_b_name)) return error.IncompleteJinaV5Adapter;

        try ensureLoadedWeightIsOwnedF32(self.allocator, loaded);

        var adapter_a = try readSafetensorAsF32(self.allocator, &self.reader, adapter_a_name);
        defer adapter_a.deinit();
        var adapter_b = try readSafetensorAsF32(self.allocator, &self.reader, adapter_b_name);
        defer adapter_b.deinit();

        try mergeLoraPairIntoWeight(loaded, adapter_a.tensor, adapter_b.tensor, self.scale);
    }
};

fn jinaAdapterANameForBaseWeight(allocator: std.mem.Allocator, base_name: []const u8) ![]const u8 {
    const suffix = ".weight";
    if (!std.mem.endsWith(u8, base_name, suffix)) return error.InvalidAdapterTensorName;
    return try std.fmt.allocPrint(allocator, "base_model.model.{s}.lora_A.weight", .{base_name[0 .. base_name.len - suffix.len]});
}

fn jinaAdapterBNameForAdapterA(allocator: std.mem.Allocator, adapter_a_name: []const u8) ![]const u8 {
    const suffix = ".lora_A.weight";
    if (!std.mem.endsWith(u8, adapter_a_name, suffix)) return error.InvalidAdapterTensorName;
    return try std.fmt.allocPrint(allocator, "{s}.lora_B.weight", .{adapter_a_name[0 .. adapter_a_name.len - suffix.len]});
}

fn readSafetensorAsF32(
    allocator: std.mem.Allocator,
    reader: *const safetensors_mod.MMapReader,
    name: []const u8,
) !LoadedWeight {
    var tensor = try reader.readTensor(name);
    if (tensor.dtype == .f16 or tensor.dtype == .bf16) {
        const converted = try weight_source_mod.convertToF32(allocator, &tensor);
        tensor.deinit();
        tensor = converted;
    } else if (tensor.dtype == .f32 and !tensor.owns_data) {
        const converted = try Tensor.initFloat32(allocator, tensor.name, tensor.shape, tensor.asFloat32());
        tensor.deinit();
        tensor = converted;
    }
    if (tensor.dtype != .f32) {
        tensor.deinit();
        return error.UnsupportedAdapterTensorType;
    }
    return .{ .tensor = tensor, .quantized = false };
}

fn ensureLoadedWeightIsOwnedF32(allocator: std.mem.Allocator, loaded: *LoadedWeight) !void {
    if (loaded.quantized_storage) |*storage| {
        storage.deinit();
        loaded.quantized_storage = null;
        loaded.quantized = false;
    }

    if (loaded.tensor.dtype == .f32 and loaded.tensor.owns_data) return;

    const converted = switch (loaded.tensor.dtype) {
        .f16, .bf16 => try weight_source_mod.convertToF32(allocator, &loaded.tensor),
        .f32 => try Tensor.initFloat32(allocator, loaded.tensor.name, loaded.tensor.shape, loaded.tensor.asFloat32()),
        else => return error.UnsupportedJinaV5AdapterBaseWeight,
    };
    loaded.tensor.deinit();
    loaded.tensor = converted;
}

fn mergeLoraPairIntoWeight(base_weight: *LoadedWeight, adapter_a: Tensor, adapter_b: Tensor, scale: f32) !void {
    if (base_weight.quantized or base_weight.tensor.dtype != .f32) return error.UnsupportedJinaV5AdapterBaseWeight;
    if (base_weight.tensor.shape.len != 2 or adapter_a.shape.len != 2 or adapter_b.shape.len != 2) return error.InvalidAdapterTensorShape;

    const out_dim: usize = @intCast(base_weight.tensor.shape[0]);
    const in_dim: usize = @intCast(base_weight.tensor.shape[1]);
    const rank: usize = @intCast(adapter_a.shape[0]);
    if (rank == 0) return error.InvalidAdapterTensorShape;
    if (@as(usize, @intCast(adapter_a.shape[1])) != in_dim) return error.AdapterInputDimMismatch;
    if (@as(usize, @intCast(adapter_b.shape[0])) != out_dim) return error.AdapterOutputDimMismatch;
    if (@as(usize, @intCast(adapter_b.shape[1])) != rank) return error.AdapterRankMismatch;

    native_linalg.sgemmSync(
        out_dim,
        in_dim,
        rank,
        scale,
        adapter_b.asFloat32(),
        adapter_a.asFloat32(),
        1.0,
        base_weight.tensor.asFloat32Mut(),
    );
}

/// A constructor publishes use authority separately from actual source proof.
/// Raw and explicitly generic/trainable stores retain copy semantics.
pub const F32WeightBorrow = enum {
    copy_only,
    /// Current loaded bytes must still equal the actual canonical mapped source.
    canonical_mapped,
    /// Existing qualified immutable Model-value contract, including owned caches.
    immutable_model_values,
};

pub const WeightStore = struct {
    /// Caller holds the actual store residency lock and Model lifetime. This
    /// query performs no allocation/Io and grants no authority for foreign tables,
    /// copied/owned tensors, adapter overlays or unopened mutable shard metadata.
    pub fn currentMappedF32Borrow(self: *const WeightStore, entry: *const LazyWeightEntry) !bool {
        if (self.f32_weight_borrow != .canonical_mapped or self.jina_lora_adapter != null or entry.quantize_q8_0 or entry.quantized_storage != null) return false;
        const loaded = if (entry.host_loaded) |*value| value else return false;
        const actual = &loaded.tensor;
        if (loaded.quantized or loaded.quantized_storage != null or actual.dtype != .f32 or actual.owns_data) return false;
        const store = self.tensor_store orelse return false;
        if (store.matchesMappedGgufF32(&entry.tensor_ref, actual)) return true;
        const expected = (store.nativeTypedMappedSource(&entry.tensor_ref) catch |err| switch (err) {
            error.NativeTypedShardNotOpened => return false,
            else => return err,
        }) orelse return false;
        if (expected.dtype != .f32 or actual.data.ptr != expected.data.ptr or actual.data.len != expected.data.len or !std.mem.eql(i64, actual.shape, expected.shape) or !std.mem.eql(u8, actual.name, expected.name)) return false;
        const actual_mapping = actual.mmap_source_bytes orelse return false;
        const expected_mapping = expected.mmap_source_bytes orelse return false;
        return actual_mapping.ptr == expected_mapping.ptr and actual_mapping.len == expected_mapping.len and actual.asFloat32IfAligned() != null;
    }

    scalar_bounds: @import("../models/embedding_gemma2_weight_cache.zig").ScalarBoundsCache = .{},
    allocator: std.mem.Allocator,
    resident_weight_estimate_bytes: usize = 0,
    /// Immutable source payload retained alongside a complete image-page run.
    reader_page_source_bytes: usize = 0,
    // Original patch bytes may subsequently be requested by another consumer.
    // Once resident they too are mandatory until this model is destroyed.
    reader_page_extra_source: std.atomic.Value(usize) = .init(0),
    prepared_temporal_patch: ?PreparedTemporalPatch = null,
    /// Subset already published by this store. PAGE planning may overlap its
    /// prefetch worker, while the immutable source manifest stays constant.
    reader_page_published_bytes: std.atomic.Value(usize) = .init(0),
    prefix: []const u8,
    lazy_weights: std.StringHashMapUnmanaged(LazyWeightEntry),
    prefetch: PrefetchQueue = .uninstalled,
    prefetch_initialized: bool = false,
    tensor_store: ?tensor_store_mod.TensorStore = null,
    moe_num_experts: usize = 0,
    a4b_inference: ?backend_contracts.A4bInferenceConfig = null,
    residency: ?moe_residency.SharedResidency = null,
    tier_cache: ?tier_cache_mod.SharedCache = null,
    shared_prefetch: ?*tier_shared_mod.SharedPrefetchState = null,
    allow_direct_quant: bool = true,
    quant_execution_mode: QuantExecutionMode = .prefer_backend_dense,
    prefer_f32_dense_tensors: bool = false,
    /// Constructor-only read-only use contract. The mapped case additionally
    /// proves the CURRENT loaded Tensor against its canonical source at lookup;
    /// it never authorizes borrowing an overlay or mutable generic/training value.
    f32_weight_borrow: F32WeightBorrow = .copy_only,
    /// Legacy GLiNER may additionally route borrowed weight+bias pairs through
    /// its established MPS slot path. Other immutable-F32 inference sessions
    /// borrow storage without changing their numerical dispatch.
    prefer_immutable_gliner_f32_mps: bool = false,
    mirror_kv_to_manager: bool = true,
    access_epoch: u64 = 1,
    packed_expert_views: std.StringHashMapUnmanaged(PackedExpertViewEntry) = .empty,
    packed_expert_view_bytes: usize = 0,
    shared_metal_native_provider: if (supports_native_metal_provider) ?*metal_native_provider_mod.MetalNativeProvider else void =
        if (supports_native_metal_provider) null else {},
    shared_metal_native_provider_lock: if (supports_native_metal_provider) std.Io.Mutex else void =
        if (supports_native_metal_provider) .init else {},
    /// Creators belonging to the exact shared Metal provider. Request
    /// contexts can retire independently of these admitted immutable roots.
    metal_projection_packs: if (supports_native_metal_provider) @import("../backends/dense_projection_pack.zig").Cache else void =
        if (supports_native_metal_provider) .{} else {},
    /// Immutable physical FP32 weights/relative constants. Request ComputeBackend
    /// wrappers borrow this owner; it is destroyed before the shared provider.
    boundary_resident: ?*@import("gliner_boundary_resident.zig").Owner = null,
    laya_resident: if (supports_native_metal_provider) ?*@import("metal/families/laya.zig").Owner else void = if (supports_native_metal_provider) null else {},
    jina_lora_adapter: ?*JinaLoraAdapter = null,
};

test "gpu hosted immutable F32 borrowing is disabled for ordinary stores" {
    const store = WeightStore{
        .allocator = std.testing.allocator,
        .prefix = "",
        .lazy_weights = .empty,
    };
    try std.testing.expectEqual(F32WeightBorrow.copy_only, store.f32_weight_borrow);
    try std.testing.expect(!store.prefer_immutable_gliner_f32_mps);
}

pub const PreparedTemporalPatch = struct {
    shared_storage: *anyopaque,
    host_storage: []align(@alignOf(f32)) u8,
    weights: @import("temporal_patch_projection.zig").Weights,

    pub fn deinit(self: PreparedTemporalPatch, allocator: std.mem.Allocator) void {
        releaseSharedBf16Projection(self.shared_storage);
        allocator.free(self.host_storage);
    }
};

pub const TemporalPatchSpec = struct { kernel: []const u8, bias: []const u8, output_dim: usize, patch_size: usize };

/// Prepare the checkpoint's two temporal planes in the F32 order consumed by
/// the incumbent CPU projections. A managed model installs this once before
/// publication, after binding the actual host quota. Unfunded sessions retain
/// their per-request route.
pub fn prepareTemporalPatch(data: *WeightStore, spec: TemporalPatchSpec) !void {
    if (comptime !supports_native_metal_provider or @import("builtin").os.tag != .macos) return;
    if (data.prepared_temporal_patch != null or spec.patch_size == 0 or spec.patch_size > 16 or spec.output_dim == 0) return;
    const output_dim = spec.output_dim;
    const area = spec.patch_size * spec.patch_size;
    const cache = if (data.tier_cache) |*tier| tier else return;
    if (cache.admission == null) return;
    const source = data.tensor_store orelse return;
    const kernel = data.lazy_weights.getPtr(spec.kernel) orelse return;
    const bias = data.lazy_weights.getPtr(spec.bias) orelse return;
    if (kernel.host_loaded != null or bias.host_loaded != null or kernel.quantize_q8_0 or bias.quantize_q8_0) return;
    const weight = (source.nativeTypedFile(&kernel.tensor_ref) catch |err| switch (err) {
        error.NativeTypedShardNotOpened => return,
        else => return err,
    }) orelse return;
    const offsets = (source.nativeTypedFile(&bias.tensor_ref) catch |err| switch (err) {
        error.NativeTypedShardNotOpened => return,
        else => return err,
    }) orelse return;
    if (weight.tensor.dtype != .bf16 or offsets.tensor.dtype != .bf16 or
        !std.mem.eql(i64, weight.tensor.shape, &.{ @intCast(output_dim), 3, 2, @intCast(spec.patch_size), @intCast(spec.patch_size) }) or
        !std.mem.eql(i64, offsets.tensor.shape, &.{@intCast(output_dim)})) return;
    const source_bytes = try std.math.add(usize, weight.tensor.data.len, offsets.tensor.data.len);
    if (source_bytes > data.reader_page_source_bytes) return error.InvalidTensorSize;
    // A complete F32 temporal plane has the same size as both BF16 source
    // planes. One is backed by the prepaid device model lease, the other and
    // the original BF16 bias use exactly the old host charge. Putting the
    // short bias on the host avoids allocation granularity on the Metal side.
    const plane_bytes = weight.tensor.data.len;
    const plane = plane_bytes / @sizeOf(f32);
    if (!cache.reserveWithinBackendBaseline(plane_bytes)) return;
    var installed = false;
    defer if (!installed) cache.noteRelease(.backend, plane_bytes);
    cache.reserve(.host, source_bytes) catch return;
    defer if (!installed) cache.noteRelease(.host, source_bytes);
    const metal = @import("../backends/metal_runtime.zig");
    const shared_storage = metal.antfly_metal_create_shared_weight_buffer(plane_bytes) orelse return;
    defer if (!installed) releaseSharedBf16Projection(shared_storage);
    const ptr = metal.antfly_metal_buffer_contents(shared_storage) orelse return;
    const first = @as([*]f32, @ptrCast(@alignCast(ptr)))[0..plane];
    const host_storage = data.allocator.alignedAlloc(u8, .of(f32), source_bytes) catch return;
    errdefer data.allocator.free(host_storage);
    const second = std.mem.bytesAsSlice(f32, host_storage[0..plane_bytes]);
    const prepared_bias = std.mem.bytesAsSlice(u16, @as([]align(@alignOf(u16)) u8, @alignCast(host_storage[plane_bytes..])));
    // The checkpoint FD stays pinned by the loader. A bounded read, directly
    // widened into final storage, avoids faulting a second whole source map.
    const read = @import("../util/c_file.zig").readRegionFromFd;
    const channels_per_read = 12;
    var buffer: [channels_per_read * 2 * 16 * 16 * @sizeOf(u16)]u8 = undefined;
    var channel: usize = 0;
    while (channel < output_dim * 3) {
        const count = @min(channels_per_read, output_dim * 3 - channel);
        const elements = count * area;
        const src = buffer[0 .. elements * 2 * @sizeOf(u16)];
        try read(weight.fd, src, try std.math.add(u64, weight.offset, channel * 2 * area * @sizeOf(u16)));
        fillTemporalPatchPlanes(first[channel * area ..][0..elements], second[channel * area ..][0..elements], src, area);
        channel += count;
    }
    try read(offsets.fd, host_storage[plane_bytes..], offsets.offset);
    data.prepared_temporal_patch = .{ .shared_storage = shared_storage, .host_storage = host_storage, .weights = .{ .first = first, .second = second, .bias = prepared_bias, .input_dim = 3 * area, .output_dim = output_dim } };
    kernel.page_patch_source_replaced = true;
    bias.page_patch_source_replaced = true;
    _ = data.reader_page_published_bytes.fetchAdd(source_bytes, .release);
    installed = true;
}

fn fillTemporalPatchPlanes(first: []f32, second: []f32, source: []const u8, area: usize) void {
    const widen = @import("../backends/tensor.zig").widenBf16LittleEndian;
    for (0..first.len / area) |channel| {
        const pair = source[channel * 2 * area * 2 ..][0 .. 2 * area * 2];
        widen(pair[0 .. area * 2], first[channel * area ..][0..area]);
        widen(pair[area * 2 ..], second[channel * area ..][0..area]);
    }
}

test "temporal patch planes retain checkpoint bits and channel order" {
    const weights: [24]u16 = .{ 0x3f80, 0x8000, 0x7fc1, 0x4000, 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19 };
    var raw: [48]u8 = undefined;
    for (weights, 0..) |bits, i| std.mem.writeInt(u16, raw[2 * i ..][0..2], bits, .little);
    var dest: [24]f32 = undefined;
    fillTemporalPatchPlanes(dest[0..12], dest[12..], &raw, 2);
    for (0..2) |o| for (0..3) |c| for (0..2) |t| for (0..2) |i| {
        const src = ((o * 3 + c) * 2 + t) * 2 + i;
        const dst = t * 12 + (o * 3 + c) * 2 + i;
        try std.testing.expectEqual(@as(u32, weights[src]) << 16, @as(u32, @bitCast(dest[dst])));
    };
}

test "LightOnOCR3 managed temporal patch charges its prepared source once and rolls back under a tight limit" {
    if (comptime !supports_native_metal_provider or @import("builtin").os.tag != .macos) return error.SkipZigTest;
    const a = std.testing.allocator;
    if (!sharedBf16ProjectionAvailable()) return error.SkipZigTest;
    const plane: usize = 16 * 3 * 16 * 16 * @sizeOf(f32);
    const source_bytes = plane + 16 * @sizeOf(u16);
    const header = "{\"kernel\":{\"dtype\":\"BF16\",\"shape\":[16,3,2,16,16],\"data_offsets\":[0,49152]},\"bias\":{\"dtype\":\"BF16\",\"shape\":[16],\"data_offsets\":[49152,49184]}}";
    const padded = comptime std.mem.alignForward(usize, header.len, 8);
    const payload = try a.alloc(u8, 8 + padded + source_bytes);
    defer a.free(payload);
    std.mem.writeInt(u64, payload[0..8], padded, .little);
    @memset(payload[8..][0..padded], ' ');
    @memcpy(payload[8..][0..header.len], header);
    const raw = payload[8 + padded ..];
    for (0..plane / 2) |i| std.mem.writeInt(u16, raw[2 * i ..][0..2], if ((i / 256) % 2 == 0) 0x3f80 else 0x4000, .little);
    for (0..16) |i| std.mem.writeInt(u16, raw[plane + 2 * i ..][0..2], 0x4040, .little);
    var dir = std.testing.tmpDir(.{});
    defer dir.cleanup();
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "weights", .data = payload });
    const path = try dir.dir.realPathFileAlloc(std.testing.io, "weights", a);
    defer a.free(path);
    const source = (try tensor_store_mod.SafetensorsStore.initAbsolute(a, path)).tensorStore();
    defer source.deinit();
    try dir.dir.rename("weights", dir.dir, "opened", std.testing.io);
    try dir.dir.writeFile(std.testing.io, .{ .sub_path = "weights", .data = "another file" });
    const spec = TemporalPatchSpec{ .kernel = "kernel", .bias = "bias", .patch_size = 16, .output_dim = 16 };
    for ([_]usize{ source_bytes - 1, source_bytes, source_bytes, source_bytes + plane }, [_]usize{ plane, plane - 1, plane, plane }) |host_limit, baseline| {
        var controller = runtime.tier.memory.AdmissionController{};
        defer controller.deinit();
        var model = try controller.tryAcquire(.gpu, .{}, .{ .backend_weight_bytes = baseline }, false);
        defer model.release();
        var store = WeightStore{ .allocator = a, .prefix = "", .lazy_weights = .empty, .reader_page_source_bytes = source_bytes, .tier_cache = .init(.{}), .tensor_store = source };
        defer store.lazy_weights.deinit(a);
        try store.lazy_weights.put(a, spec.kernel, .{ .tensor_ref = .{ .name = spec.kernel, .byte_len = plane } });
        try store.lazy_weights.put(a, spec.bias, .{ .tensor_ref = .{ .name = spec.bias, .byte_len = 32 } });
        const cache = &store.tier_cache.?;
        try cache.configureAdmission(a, &controller, .gpu, .{ .host_limit_bytes = host_limit }, .{ .backend_limit_bytes = baseline });
        defer cache.deinitAdmission();
        try prepareTemporalPatch(&store, spec);
        try std.testing.expectEqual(baseline, controller.snapshot().backend_weight_bytes);
        try std.testing.expectEqual(source_bytes, store.reader_page_source_bytes);
        if (host_limit < source_bytes or baseline < plane) {
            try std.testing.expect(store.prepared_temporal_patch == null);
            try std.testing.expectEqual(@as(usize, 0), controller.snapshot().host_weight_bytes);
            try std.testing.expectEqual(@as(usize, 0), cache.backend_bytes);
            try std.testing.expect(!store.lazy_weights.get("kernel").?.page_patch_source_replaced);
            continue;
        }
        const owner = store.prepared_temporal_patch orelse return error.MissingTemporalPatch;
        defer owner.deinit(a);
        for (owner.weights.first, owner.weights.second) |first, second| {
            try std.testing.expectEqual(@as(f32, 1), first);
            try std.testing.expectEqual(@as(f32, 2), second);
        }
        for (owner.weights.bias) |bits| try std.testing.expectEqual(@as(u16, 0x4040), bits);
        try prepareTemporalPatch(&store, spec);
        try std.testing.expectEqual(owner.shared_storage, store.prepared_temporal_patch.?.shared_storage);
        try std.testing.expectEqual(owner.host_storage.ptr, store.prepared_temporal_patch.?.host_storage.ptr);
        try std.testing.expectEqual(source_bytes, controller.snapshot().host_weight_bytes);
        try std.testing.expectEqual(source_bytes, store.reader_page_published_bytes.load(.acquire));
        try std.testing.expectEqual(plane, cache.backend_bytes);
        const original = store.lazy_weights.getPtr("kernel").?;
        original.pending_prefetch = true;
        simplePrefetchProcess(&store, original);
        try std.testing.expect(!original.pending_prefetch and original.host_loaded == null);
        try std.testing.expectEqual(@as(usize, 0), store.reader_page_extra_source.load(.acquire));
        if (host_limit > source_bytes) {
            try ensureHostLazyWeightLoadedSimple(&store, original);
            defer original.host_loaded.?.deinit();
            try ensureHostLazyWeightLoadedSimple(&store, original);
            try std.testing.expectEqual(plane, store.reader_page_extra_source.load(.acquire));
            try std.testing.expectEqual(source_bytes + plane, store.reader_page_published_bytes.load(.acquire));
            try std.testing.expectEqual(source_bytes + plane, controller.snapshot().host_weight_bytes);
        }
    }
}

pub fn touchLazyWeight(data: *WeightStore, entry: *LazyWeightEntry) void {
    entry.last_access_epoch = data.access_epoch;
    data.access_epoch +|= 1;
}

/// Simple prefetch callback suitable for backends that don't do their own
/// Simple prefetch callback for Metal-hosted weights. Runs the synchronous host
/// load and resets the pending flag.
pub fn simplePrefetchProcess(ctx: *anyopaque, entry: *LazyWeightEntry) void {
    const data: *WeightStore = @ptrCast(@alignCast(ctx));
    entry.pending_prefetch = false;
    // These immutable values already have their prepared backing. An explicit
    // consumer can still demand an original patch and owns its extra residency.
    if (!entry.shared_bf16_projection and !entry.page_patch_source_replaced) ensureHostLazyWeightLoadedSimple(data, entry) catch {};
}

pub fn sharedBf16ProjectionAvailable() bool {
    if (comptime !supports_native_metal_provider) return false;
    const metal = @import("../backends/metal_runtime.zig");
    var device: metal.MetalDeviceInfo = .{};
    return metal.antfly_metal_device_info_get(&device) == 0 and device.has_unified_memory != 0;
}

pub fn releaseSharedBf16Projection(handle: *anyopaque) void {
    if (comptime supports_native_metal_provider) @import("../backends/metal_runtime.zig").antfly_metal_buffer_release(handle);
}

/// Load-time only, before provider publication. The model weight lease covers
/// the encoded bytes. Publish only a whole storage allocation that fits that
/// exact reservation. All CPU descriptors and BF16 slots share this owner.
pub fn prepareSharedBf16Projection(store: tensor_store_mod.TensorStore, entry: *LazyWeightEntry) !bool {
    if (comptime !supports_native_metal_provider or @import("builtin").os.tag != .macos) return false;
    if (entry.host_loaded != null or entry.quantize_q8_0 or entry.quantized_storage != null or
        entry.pin_count != 0 or entry.loaded_bytes != 0 or entry.backend_loaded_bytes != 0) return false;
    const source = (store.nativeBf16ProjectionFile(&entry.tensor_ref) catch |err| switch (err) {
        error.NativeTypedShardNotOpened => return false,
        else => return err,
    }) orelse return false;
    const metal = @import("../backends/metal_runtime.zig");
    const bytes = source.tensor.data.len;
    const handle = metal.antfly_metal_create_shared_weight_buffer(bytes) orelse return false;
    var committed = false;
    defer if (!committed) releaseSharedBf16Projection(handle);
    const ptr = metal.antfly_metal_buffer_contents(handle) orelse return false;
    const dest = @as([*]u8, @ptrCast(ptr))[0..bytes];
    // Consume the exact open checkpoint FD directly into the final storage.
    // This does not fault the checkpoint mapping into a second resident buffer.
    try @import("../util/c_file.zig").readRegionFromFd(source.fd, dest, source.offset);
    var tensor = source.tensor;
    tensor.data = dest;
    tensor.mmap_source_bytes = null;
    tensor.lifetime = .{ .context = handle, .release = releaseSharedBf16Projection };
    entry.host_loaded = .{ .tensor = tensor };
    entry.active_tier = .backend;
    entry.backend_loaded_bytes = bytes;
    entry.shared_bf16_projection = true;
    committed = true;
    return true;
}

pub fn simplePrefetchPriority(entry: *LazyWeightEntry) u64 {
    return entry.prefetch_score;
}

/// Install a prefetch queue on the store using caller-supplied callbacks.
pub fn installPrefetchQueue(
    data: *WeightStore,
    allocator: std.mem.Allocator,
    process_fn: *const fn (ctx: *anyopaque, entry: *LazyWeightEntry) void,
    priority_fn: *const fn (entry: *LazyWeightEntry) u64,
) void {
    if (data.prefetch_initialized) return;
    data.prefetch = PrefetchQueue.initWithPriority(allocator, data, process_fn, priority_fn);
    data.prefetch_initialized = true;
    var it = data.lazy_weights.iterator();
    while (it.next()) |entry| {
        entry.value_ptr.guard = data.prefetch.lockHandle();
    }
}

pub fn startPrefetchWorker(data: *WeightStore) !void {
    try data.prefetch.start();
}

pub fn stopPrefetchWorker(data: *WeightStore) void {
    if (!data.prefetch_initialized) return;
    data.prefetch.stop();
}

/// Stops the worker and retires borrowed guards. Call before destroying
/// lazy_weights, whose entries still refer to this queue's Io and mutex.
pub fn deinitPrefetchQueue(data: *WeightStore) void {
    data.scalar_bounds.deinit(data.allocator);
    if (!data.prefetch_initialized) return;
    data.prefetch.stop();
    var lazy_it = data.lazy_weights.iterator();
    while (lazy_it.next()) |entry| entry.value_ptr.guard = null;
    data.prefetch.deinit();
    data.prefetch_initialized = false;
}

pub fn deinitPackedExpertViews(data: *WeightStore, allocator: std.mem.Allocator) void {
    var it = data.packed_expert_views.iterator();
    while (it.next()) |entry| {
        var view = entry.value_ptr.*;
        view.deinit();
        allocator.free(entry.key_ptr.*);
    }
    data.packed_expert_views.deinit(allocator);
    data.packed_expert_view_bytes = 0;
}

fn expectedDenseCacheBytes(
    data: *const WeightStore,
    entry: *const LazyWeightEntry,
    quantized_storage: ?*const QuantizedStorage,
) !usize {
    if (quantized_storage) |storage| {
        var element_count: usize = 1;
        for (storage.shape) |dim| {
            if (dim < 0) return error.InvalidTensorShape;
            element_count = std.math.mul(usize, element_count, @intCast(dim)) catch
                return error.MemoryBudgetExceeded;
        }
        if (storage.packed_expert) |packed_view| {
            if (packed_view.expert_count == 0) return error.InvalidTensorShape;
            element_count = std.math.divExact(
                usize,
                element_count,
                @intCast(packed_view.expert_count),
            ) catch return error.InvalidTensorShape;
            if (entry.tensor_ref.fused_gate_up) {
                element_count = std.math.divExact(usize, element_count, 2) catch
                    return error.InvalidTensorShape;
            }
        }
        return std.math.mul(usize, element_count, @sizeOf(f32)) catch
            error.MemoryBudgetExceeded;
    }

    // LoRA merge requires an owned f32 base. Conservatively reserve the f16 /
    // bf16 expansion before materialization; an already-f32 source settles the
    // unused half after loading.
    if (data.jina_lora_adapter != null) {
        return std.math.mul(usize, entry.tensor_ref.byte_len, 2) catch
            error.MemoryBudgetExceeded;
    }
    return entry.tensor_ref.byte_len;
}

fn rawPackedMmapBytesAreBorrowed(
    has_packed_expert_view: bool,
    raw_mmap_backed: bool,
    raw_owned: bool,
) bool {
    return has_packed_expert_view and raw_mmap_backed and !raw_owned;
}

pub fn ensureHostLazyWeightLoadedSimple(data: *WeightStore, entry: *LazyWeightEntry) !void {
    if (entry.expert_coord) |coord| {
        if (data.residency) |*residency| {
            try residency.noteTouch(coord, data.moe_num_experts);
        }
    }
    if (entry.host_loaded != null) return;
    if (entry.shared_bf16_projection) return error.SharedProjectionRequiresDevice;
    if (entry.quantized_storage != null and !entry.prefer_dense) return;

    const tensor_store = data.tensor_store orelse return error.MissingWeight;
    if (entry.quantize_q8_0) {
        var dense = try tensor_store.loadTensorRef(&entry.tensor_ref);
        defer dense.deinit();
        var storage = try @import("../models/weight_source.zig").quantizeDenseQ8_0(data.allocator, &dense.tensor);
        errdefer storage.deinit();
        const bytes = storage.raw_bytes.len;
        if (data.tier_cache) |*tier_cache| {
            tier_cache.reserve(.host, bytes) catch |err| {
                tier_cache.noteDenied(.host, bytes);
                return err;
            };
        }
        entry.loaded_bytes = bytes;
        entry.quantized_storage = storage;
        entry.active_tier = .host;
        return;
    }
    if (entry.convert_f16) {
        var dense = try tensor_store.loadTensorRef(&entry.tensor_ref);
        defer dense.deinit();
        const source = &dense.tensor;
        if (source.dtype != .f32 or source.data.len % 4 != 0) return error.InvalidTensorType;
        const count = source.data.len / 4;
        const bytes = count * @sizeOf(f16);
        if (data.tier_cache) |*tier_cache| {
            tier_cache.reserve(.host, bytes) catch |err| {
                tier_cache.noteDenied(.host, bytes);
                return err;
            };
        }
        errdefer if (data.tier_cache) |*tier_cache| tier_cache.noteRelease(.host, bytes);
        const half = try data.allocator.alloc(f16, count);
        errdefer data.allocator.free(half);
        for (half, 0..) |*value, index| value.* = @floatCast(@as(f32, @bitCast(std.mem.readInt(u32, source.data[index * 4 ..][0..4], .little))));
        // A pointwise convolution's trailing unit kernel axis goes, so it
        // loads as the matrix its F16 export stores.
        const source_shape = if (source.shape.len == 3 and source.shape[2] == 1) source.shape[0..2] else source.shape;
        const shape = try data.allocator.dupe(i64, source_shape);
        errdefer data.allocator.free(shape);
        entry.host_loaded = .{ .tensor = .{
            .data = std.mem.sliceAsBytes(half),
            .dtype = .f16,
            .shape = shape,
            .name = entry.tensor_ref.name,
            .allocator = data.allocator,
            .owns_data = true,
            .owns_shape = true,
            .data_alignment = .of(f16),
        } };
        entry.loaded_bytes = bytes;
        entry.active_tier = .host;
        return;
    }
    if (data.allow_direct_quant and !entry.prefer_dense) {
        if (try tensor_store.loadQuantizedStorageRef(&entry.tensor_ref)) |storage_value| {
            var loaded_storage = storage_value;
            errdefer loaded_storage.deinit();
            // Packed expert entries borrow the same model mmap span. Charge
            // owned preparation buffers here, not the full virtual tensor once
            // per expert/projection alias. This is a storage property, not an
            // A4B policy property; model/session admission accounts for the
            // mmap-backed working set separately.
            const mmap_borrowed_packed = rawPackedMmapBytesAreBorrowed(
                loaded_storage.packed_expert != null,
                loaded_storage.raw_mmap_backed,
                loaded_storage.raw_owned,
            );
            entry.loaded_bytes = if (mmap_borrowed_packed)
                loaded_storage.prepared.ownedBytes()
            else
                loaded_storage.raw_bytes.len + loaded_storage.prepared.ownedBytes();
            if (entry.loaded_bytes != 0) {
                if (data.tier_cache) |*tier_cache| {
                    tier_cache.reserve(.host, entry.loaded_bytes) catch |err| {
                        tier_cache.noteDenied(.host, entry.loaded_bytes);
                        entry.loaded_bytes = 0;
                        return err;
                    };
                }
            }
            entry.quantized_storage = loaded_storage;
            entry.active_tier = .host;
            return;
        }
    }
    if (data.allow_direct_quant and entry.prefer_dense and entry.quantized_storage == null) {
        if (try tensor_store.loadQuantizedStorageRef(&entry.tensor_ref)) |loaded_storage| {
            entry.quantized_storage = loaded_storage;
        }
    }

    // Direct-quant-disabled paths still need an exact dense expansion estimate
    // before materialization. A temporary metadata-only storage view supplies
    // shape and packed-expert geometry without changing execution policy.
    var sizing_storage: ?QuantizedStorage = null;
    defer if (sizing_storage) |*storage| storage.deinit();
    if (entry.tensor_ref.quantized and entry.quantized_storage == null) {
        sizing_storage = try tensor_store.loadQuantizedStorageRef(&entry.tensor_ref);
    }
    const quantized_storage = if (entry.quantized_storage) |*storage|
        storage
    else if (sizing_storage) |*storage|
        storage
    else
        null;
    const expected_bytes = try expectedDenseCacheBytes(data, entry, quantized_storage);
    var cache_reserved_bytes: usize = 0;
    if (data.tier_cache) |*tier_cache| {
        tier_cache.reserve(.host, expected_bytes) catch |err| {
            tier_cache.noteDenied(.host, expected_bytes);
            return err;
        };
        cache_reserved_bytes = expected_bytes;
    }
    errdefer if (cache_reserved_bytes != 0) {
        data.tier_cache.?.noteRelease(.host, cache_reserved_bytes);
    };

    entry.host_loaded = try tensor_store.loadTensorRef(&entry.tensor_ref);
    errdefer if (entry.host_loaded) |*loaded| {
        loaded.deinit();
        entry.host_loaded = null;
        entry.loaded_bytes = 0;
        entry.active_tier = entry.placement.spill_tier;
    };
    if (entry.host_loaded.?.quantized_storage) |*storage| {
        storage.deinit();
        entry.host_loaded.?.quantized_storage = null;
        entry.host_loaded.?.quantized = false;
    }
    if (data.jina_lora_adapter) |adapter| {
        try adapter.mergeIntoLoadedWeight(entry.tensor_ref.name, &entry.host_loaded.?);
    }
    entry.loaded_bytes = entry.host_loaded.?.tensor.data.len;
    entry.active_tier = if (entry.loaded_bytes == 0) .disk else .host;
    if (data.tier_cache) |*tier_cache| {
        if (entry.loaded_bytes > cache_reserved_bytes) {
            const additional = entry.loaded_bytes - cache_reserved_bytes;
            tier_cache.reserve(.host, additional) catch |err| {
                tier_cache.noteDenied(.host, additional);
                return err;
            };
            cache_reserved_bytes = entry.loaded_bytes;
        } else if (entry.loaded_bytes < cache_reserved_bytes) {
            tier_cache.noteRelease(.host, cache_reserved_bytes - entry.loaded_bytes);
            cache_reserved_bytes = entry.loaded_bytes;
        }
    }
    if (data.reader_page_source_bytes != 0) {
        // Every unpromoted dense entry in this exact inventory belongs to the
        // image page. These immutable entries live until the store retires.
        if (entry.page_patch_source_replaced) _ = data.reader_page_extra_source.fetchAdd(entry.loaded_bytes, .release);
        _ = data.reader_page_published_bytes.fetchAdd(entry.loaded_bytes, .release);
    }
}

test "packed mmap admission is keyed to storage ownership rather than A4B policy" {
    try std.testing.expect(rawPackedMmapBytesAreBorrowed(true, true, false));
    try std.testing.expect(!rawPackedMmapBytesAreBorrowed(false, true, false));
    try std.testing.expect(!rawPackedMmapBytesAreBorrowed(true, false, false));
    try std.testing.expect(!rawPackedMmapBytesAreBorrowed(true, true, true));
}

test "jina adapter names map base weight to PEFT LoRA tensors" {
    const allocator = std.testing.allocator;
    const adapter_a = try jinaAdapterANameForBaseWeight(allocator, "layers.0.self_attn.q_proj.weight");
    defer allocator.free(adapter_a);
    try std.testing.expectEqualStrings("base_model.model.layers.0.self_attn.q_proj.lora_A.weight", adapter_a);

    const adapter_b = try jinaAdapterBNameForAdapterA(allocator, adapter_a);
    defer allocator.free(adapter_b);
    try std.testing.expectEqualStrings("base_model.model.layers.0.self_attn.q_proj.lora_B.weight", adapter_b);
}

test "jina adapter merge ignores non-weight tensor names" {
    const allocator = std.testing.allocator;
    const adapter_path = try std.fmt.allocPrint(allocator, "/tmp/antfly_jina_lora_empty_{d}.safetensors", .{std.posix.system.getpid()});
    defer allocator.free(adapter_path);
    defer std.Io.Dir.deleteFileAbsolute(std.testing.io, adapter_path) catch {};

    const raw_header = "{}";
    const header_len = std.mem.alignForward(usize, raw_header.len, 8);
    const file_bytes = try allocator.alloc(u8, 8 + header_len);
    defer allocator.free(file_bytes);
    std.mem.writeInt(u64, file_bytes[0..8], header_len, .little);
    @memcpy(file_bytes[8 .. 8 + raw_header.len], raw_header);
    @memset(file_bytes[8 + raw_header.len ..], ' ');
    {
        var file = try std.Io.Dir.createFileAbsolute(std.testing.io, adapter_path, .{ .truncate = true });
        defer file.close(std.testing.io);
        try file.writeStreamingAll(std.testing.io, file_bytes);
    }

    var adapter = try JinaLoraAdapter.create(allocator, adapter_path, 1.0);
    defer adapter.destroy();

    const shape = [_]i64{1};
    const values = [_]f32{42.0};
    var base_weight = LoadedWeight{
        .tensor = try Tensor.initFloat32(allocator, "rotary_emb.inv_freq", &shape, &values),
    };
    defer base_weight.deinit();

    try adapter.mergeIntoLoadedWeight("rotary_emb.inv_freq", &base_weight);
    try std.testing.expectEqual(@as(f32, 42.0), base_weight.tensor.asFloat32()[0]);
}

test "gpu hosted jina lora merge applies scaled adapter update" {
    const allocator = std.testing.allocator;
    const base_shape = [_]i64{ 2, 3 };
    const a_shape = [_]i64{ 2, 3 };
    const b_shape = [_]i64{ 2, 2 };
    const base_values = [_]f32{
        1.0, 2.0, 3.0,
        4.0, 5.0, 6.0,
    };
    const a_values = [_]f32{
        1.0, 0.0, 2.0,
        0.0, 3.0, 1.0,
    };
    const b_values = [_]f32{
        2.0, 1.0,
        0.0, 4.0,
    };

    var base_weight = LoadedWeight{
        .tensor = try Tensor.initFloat32(allocator, "base", &base_shape, &base_values),
    };
    defer base_weight.deinit();
    var adapter_a = try Tensor.initFloat32(allocator, "a", &a_shape, &a_values);
    defer adapter_a.deinit();
    var adapter_b = try Tensor.initFloat32(allocator, "b", &b_shape, &b_values);
    defer adapter_b.deinit();

    try mergeLoraPairIntoWeight(&base_weight, adapter_a, adapter_b, 0.5);

    try std.testing.expectEqualSlices(f32, &.{
        2.0, 3.5,  5.5,
        4.0, 11.0, 8.0,
    }, base_weight.tensor.asFloat32());
}

test "jina lora adapter merges matching safetensors sidecar into loaded base weight" {
    const allocator = std.testing.allocator;
    const adapter_path = try std.fmt.allocPrint(allocator, "/tmp/antfly_jina_lora_adapter_{d}.safetensors", .{std.posix.system.getpid()});
    defer allocator.free(adapter_path);
    defer std.Io.Dir.deleteFileAbsolute(std.testing.io, adapter_path) catch {};

    const a_values = [_]f32{
        1.0, 0.0, 2.0,
        0.0, 3.0, 1.0,
    };
    const b_values = [_]f32{
        2.0, 1.0,
        0.0, 4.0,
    };
    const a_bytes = std.mem.sliceAsBytes(&a_values);
    const b_bytes = std.mem.sliceAsBytes(&b_values);
    const raw_header = try std.fmt.allocPrint(
        allocator,
        "{{\"base_model.model.layers.0.self_attn.q_proj.lora_A.weight\":{{\"dtype\":\"F32\",\"shape\":[2,3],\"data_offsets\":[0,{d}]}},\"base_model.model.layers.0.self_attn.q_proj.lora_B.weight\":{{\"dtype\":\"F32\",\"shape\":[2,2],\"data_offsets\":[{d},{d}]}}}}",
        .{ a_bytes.len, a_bytes.len, a_bytes.len + b_bytes.len },
    );
    defer allocator.free(raw_header);
    const header_len = std.mem.alignForward(usize, raw_header.len, 8);
    const file_bytes = try allocator.alloc(u8, 8 + header_len + a_bytes.len + b_bytes.len);
    defer allocator.free(file_bytes);
    std.mem.writeInt(u64, file_bytes[0..8], header_len, .little);
    @memcpy(file_bytes[8 .. 8 + raw_header.len], raw_header);
    @memset(file_bytes[8 + raw_header.len .. 8 + header_len], ' ');
    @memcpy(file_bytes[8 + header_len .. 8 + header_len + a_bytes.len], a_bytes);
    @memcpy(file_bytes[8 + header_len + a_bytes.len ..], b_bytes);

    {
        var file = try std.Io.Dir.createFileAbsolute(std.testing.io, adapter_path, .{ .truncate = true });
        defer file.close(std.testing.io);
        try file.writeStreamingAll(std.testing.io, file_bytes);
    }

    var adapter = try JinaLoraAdapter.create(allocator, adapter_path, 0.5);
    defer adapter.destroy();

    const base_shape = [_]i64{ 2, 3 };
    const base_values = [_]f32{
        1.0, 2.0, 3.0,
        4.0, 5.0, 6.0,
    };
    var base_weight = LoadedWeight{
        .tensor = try Tensor.initFloat32(allocator, "layers.0.self_attn.q_proj.weight", &base_shape, &base_values),
    };
    defer base_weight.deinit();

    try adapter.mergeIntoLoadedWeight("layers.0.self_attn.q_proj.weight", &base_weight);

    try std.testing.expectEqualSlices(f32, &.{
        2.0, 3.5,  5.5,
        4.0, 11.0, 8.0,
    }, base_weight.tensor.asFloat32());
}

test "GPU cold prefetch teardown never touches an uninitialized queue" {
    const Probe = struct {
        fn process(_: *anyopaque, _: *LazyWeightEntry) void {}
    };
    var marker: u8 = 0;
    var store = WeightStore{ .allocator = std.testing.allocator, .prefix = "", .lazy_weights = .empty };
    // A valid canary makes an accidental access deterministic without reading
    // undefined bytes. The publication flag deliberately remains false.
    store.prefetch = @TypeOf(store.prefetch).init(std.testing.allocator, &marker, Probe.process);
    defer store.prefetch.deinit();
    store.prefetch.worker_enabled = true;
    stopPrefetchWorker(&store);
    stopPrefetchWorker(&store);
    try std.testing.expect(store.prefetch.worker_enabled);
    try std.testing.expect(!store.prefetch_initialized);
    deinitPrefetchQueue(&store);
}

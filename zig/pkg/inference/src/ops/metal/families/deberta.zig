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

//! DeBERTa paths of `MetalCompute`.
//!
//! Only DeBERTa-specific dispatch, caches and their tests live here. The
//! model-independent backend stays in `metal_compute.zig`, which aliases the
//! entry points that the vtable and other files reach.

const build_options = @import("build_options");
const gguf_tensor_types = @import("../../../gguf/tensor_types.zig");
const native_compute_mod = @import("../../native_compute.zig");
const ops = @import("../../ops.zig");
const std = @import("std");
const metal_compute_mod = @import("../../metal_compute.zig");
const MetalCompute = metal_compute_mod.MetalCompute;
const CT = metal_compute_mod.CT;
const MetalTensor = metal_compute_mod.MetalTensor;
const expectMetalRepeatsStable = metal_compute_mod.expectMetalRepeatsStable;
const fillSignedUnit = metal_compute_mod.fillSignedUnit;
const getenvBool = metal_compute_mod.getenvBool;
const glinerDebertaSuppressPlannedComputeBarriers = metal_compute_mod.glinerDebertaSuppressPlannedComputeBarriers;
const multi_simdgroup_head_dim = metal_compute_mod.multi_simdgroup_head_dim;
const multi_simdgroup_num_heads = metal_compute_mod.multi_simdgroup_num_heads;
const multi_simdgroup_repeats = metal_compute_mod.multi_simdgroup_repeats;
const multi_simdgroup_seq_len = metal_compute_mod.multi_simdgroup_seq_len;
const nsToMs = metal_compute_mod.nsToMs;
const testMetalWeightStoreInit = metal_compute_mod.testMetalWeightStoreInit;
const traceGlinerStages = metal_compute_mod.traceGlinerStages;
const ActiveDebertaEncoderFramePlanKey = MetalCompute.ActiveDebertaEncoderFramePlanKey;
const CompactEmbeddingRows = MetalCompute.CompactEmbeddingRows;
const compactEmbeddingRows = MetalCompute.compactEmbeddingRows;
const decoderRuntimeApplyLinearPairOp = MetalCompute.decoderRuntimeApplyLinearPairOp;
const decoderRuntimeApplyLinearQkvOp = MetalCompute.decoderRuntimeApplyLinearQkvOp;
const disentangledRelativeAttentionOp = MetalCompute.disentangledRelativeAttentionOp;
const embeddingLookupOp = MetalCompute.embeddingLookupOp;
const freeOp = MetalCompute.freeOp;
const layerNormOp = MetalCompute.layerNormOp;
const metal_runtime = MetalCompute.metal_runtime;
const monotonicNowNs = MetalCompute.monotonicNowNs;
const toBuf = MetalCompute.toBuf;

fn enableDebertaFusedEmbeddings() bool {
    if (getenvBool("ANTFLY_METAL_DISABLE_DEBERTA_FUSED_EMBEDDINGS")) return false;
    return true;
}

pub fn debertaRelativeIndexDeviceTensor(
    self: *MetalCompute,
    relative_index: []const i64,
    unique_count: usize,
) !MetalTensor {
    // The runtime ABI carries indices in an f32 device buffer. Keep the
    // conversion exact instead of silently rounding an oversized index.
    if (unique_count > 1 << 24) return error.InvalidTensorShape;
    if (self.deberta_relative_index_device_cache) |*cached| {
        if (self.deberta_relative_index_unique_count == unique_count and
            std.mem.eql(i64, self.deberta_relative_index_values_cache, relative_index))
        {
            return cached.retainedCopy();
        }
    }

    const values = try self.allocator.alloc(f32, relative_index.len);
    defer self.allocator.free(values);
    for (relative_index, 0..) |index, i| {
        if (index < 0 or @as(usize, @intCast(index)) >= unique_count) return error.InvalidTensorShape;
        values[i] = @floatFromInt(index);
    }
    const shape = [_]i32{@intCast(relative_index.len)};
    var replacement = try self.deviceTensorFromF32Slice(values, &shape);
    errdefer self.retireTemporaryWorkspaceValue(&replacement);
    const cached_values = try self.allocator.dupe(i64, relative_index);
    errdefer self.allocator.free(cached_values);

    if (self.deberta_relative_index_device_cache) |*cached| cached.deinit();
    if (self.deberta_relative_index_values_cache.len != 0) self.allocator.free(self.deberta_relative_index_values_cache);
    self.deberta_relative_index_device_cache = replacement;
    self.deberta_relative_index_values_cache = cached_values;
    self.deberta_relative_index_unique_count = unique_count;
    return self.deberta_relative_index_device_cache.?.retainedCopy();
}

pub fn debertaRelativeEmbeddingsOp(
    ctx: *anyopaque,
    request: *const ops.DebertaRelativeEmbeddingRequest,
) anyerror!?CT {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    if (request.bucket_ids.len == 0 or request.hidden_size == 0) return null;
    var hasher = std.hash.Wyhash.init(0);
    hasher.update(std.mem.sliceAsBytes(request.bucket_ids));
    const bucket_ids_hash = hasher.final();
    const norm_eps_bits: u32 = @bitCast(request.norm_eps);

    self.lockDebertaRelativeProjectionCache();
    const cache = &self.provider_impl.deberta_relative_embedding_cache;
    if (cache.valid and
        cache.bucket_ids_hash == bucket_ids_hash and
        cache.bucket_count == request.bucket_ids.len and
        cache.hidden_size == request.hidden_size and
        cache.norm_eps_bits == norm_eps_bits)
    {
        const cached_tensor = cache.tensor orelse {
            self.provider_impl.deberta_relative_projection_cache_mutex.unlock();
            return null;
        };
        var tensor = cached_tensor.retainedCopy() catch |err| {
            self.provider_impl.deberta_relative_projection_cache_mutex.unlock();
            return err;
        };
        self.provider_impl.deberta_relative_projection_cache_mutex.unlock();
        errdefer self.retireTemporaryWorkspaceValue(&tensor);
        return self.ctFromOwnedMetalTensor(tensor);
    }
    self.provider_impl.deberta_relative_projection_cache_mutex.unlock();

    // A Q8 relative table cannot feed layerNorm directly. Decode it on
    // device instead of falling back through a full host download and
    // upload whenever the requested bucket layout changes. The temporary
    // has ordinary owned storage; only the normalized gathered table is
    // retained by the existing bounded relative-embedding cache.
    var decoded_weight: ?CT = null;
    defer if (decoded_weight) |weight| freeOp(ctx, weight);
    const weight_buf = toBuf(request.weight);
    if (weight_buf.quantized_storage orelse weight_buf.runtime_quantized_storage) |storage| {
        if (!std.meta.eql(storage.tensor_type, gguf_tensor_types.TensorType{ .known = .Q8_0 }) or
            storage.packed_expert != null or storage.shape.len != 2 or
            storage.shape[0] <= 0) return null;
        const columns = std.math.cast(usize, storage.shape[1]) orelse return null;
        if (columns != request.hidden_size) return null;
        const rows: usize = @intCast(storage.shape[0]);
        const slot = (try self.ensureQuantizedStorageLinearSlot(request.weight, request.hidden_size, rows)) orelse return null;
        var dense = (try metal_runtime.decoderRuntimeCopyQuantLinearSlotToF32(
            self.provider_impl,
            slot,
            0,
            rows,
            request.hidden_size,
            rows,
            1.0,
        )) orelse return null;
        decoded_weight = self.ctFromOwnedMetalTensor(dense) catch |err| {
            dense.deinit();
            return err;
        };
    }

    const normed = layerNormOp(
        ctx,
        decoded_weight orelse request.weight,
        request.layer_norm_weight,
        request.layer_norm_bias,
        request.hidden_size,
        request.norm_eps,
    ) catch |err| switch (err) {
        error.UnsupportedTensorType => return null,
        else => return err,
    };
    defer freeOp(ctx, normed);
    const gathered = try embeddingLookupOp(
        ctx,
        normed,
        request.bucket_ids,
        request.bucket_ids.len,
        request.hidden_size,
    );

    self.stageDebertaRelativeEmbeddings(
        gathered,
        bucket_ids_hash,
        request.bucket_ids.len,
        request.hidden_size,
        norm_eps_bits,
    ) catch {};
    return gathered;
}

pub fn stageDebertaRelativeEmbeddings(
    self: *MetalCompute,
    gathered: CT,
    bucket_ids_hash: u64,
    bucket_count: usize,
    hidden_size: usize,
    norm_eps_bits: u32,
) !void {
    const runtime = self.provider_impl.raw_decode_runtime orelse return;
    var tensor = try self.ownedDeviceMetalTensorFromCt(gathered);
    errdefer self.retireTemporaryWorkspaceValue(&tensor);
    const frame_active = metal_runtime.hasActiveFrame(runtime);

    self.lockDebertaRelativeProjectionCache();
    defer self.provider_impl.deberta_relative_projection_cache_mutex.unlock();
    const cache = &self.provider_impl.deberta_relative_embedding_cache;
    const owner_token = @intFromPtr(self);
    if (!cache.valid and cache.owner_token != 0 and cache.owner_token != owner_token) {
        // Another active frame owns this pending entry. Never release its
        // device buffer; this request can use its local gathered tensor
        // without populating the shared cache.
        tensor.deinit();
        return;
    }
    if (cache.valid and
        cache.bucket_ids_hash == bucket_ids_hash and
        cache.bucket_count == bucket_count and
        cache.hidden_size == hidden_size and
        cache.norm_eps_bits == norm_eps_bits)
    {
        tensor.deinit();
        return;
    }
    cache.deinit();
    cache.* = .{
        .tensor = tensor,
        .bucket_ids_hash = bucket_ids_hash,
        .bucket_count = bucket_count,
        .hidden_size = hidden_size,
        .norm_eps_bits = norm_eps_bits,
        .owner_token = if (frame_active) @intFromPtr(self) else 0,
        .valid = !frame_active,
    };
}

pub fn stageDebertaRelativeProjection(
    self: *MetalCompute,
    q_slot: usize,
    k_slot: usize,
    seq_len: usize,
    relative_count: usize,
    hidden_size: usize,
    q_ct: CT,
    k_ct: CT,
) !void {
    if (q_slot >= self.provider_impl.deberta_relative_projection_cache.len) return;
    const runtime = self.provider_impl.raw_decode_runtime orelse return;
    if (!metal_runtime.hasActiveFrame(runtime)) return;

    var q_src = try self.ownedDeviceMetalTensorFromCt(q_ct);
    defer self.retireTemporaryWorkspaceValue(&q_src);
    var k_src = try self.ownedDeviceMetalTensorFromCt(k_ct);
    defer self.retireTemporaryWorkspaceValue(&k_src);
    const shape = [_]i32{ @intCast(relative_count), @intCast(hidden_size) };
    const elements = try std.math.mul(usize, relative_count, hidden_size);
    const bytes = try std.math.mul(usize, elements, @sizeOf(f32));
    var q_cached = try MetalTensor.deviceAllocateFresh(@ptrCast(runtime), bytes, .private, &shape);
    errdefer self.retireTemporaryWorkspaceValue(&q_cached);
    var k_cached = try MetalTensor.deviceAllocateFresh(@ptrCast(runtime), bytes, .private, &shape);
    errdefer self.retireTemporaryWorkspaceValue(&k_cached);
    try q_src.copyInto(&q_cached);
    try k_src.copyInto(&k_cached);

    self.lockDebertaRelativeProjectionCache();
    defer self.provider_impl.deberta_relative_projection_cache_mutex.unlock();
    const entry = &self.provider_impl.deberta_relative_projection_cache[q_slot];
    const owner_token = @intFromPtr(self);
    if (!entry.valid and entry.owner_token != 0 and entry.owner_token != owner_token) {
        // A concurrent frame may still reference this pending entry.
        // Preserve it and let this request proceed without caching.
        q_cached.deinit();
        k_cached.deinit();
        return;
    }
    if (entry.valid and
        entry.k_slot == k_slot and
        entry.seq_len == seq_len and
        entry.relative_count == relative_count and
        entry.hidden_size == hidden_size)
    {
        q_cached.deinit();
        k_cached.deinit();
        return;
    }
    entry.deinit();
    entry.* = .{
        .q = q_cached,
        .k = k_cached,
        .k_slot = k_slot,
        .seq_len = seq_len,
        .relative_count = relative_count,
        .hidden_size = hidden_size,
        .owner_token = owner_token,
        .valid = false,
    };
}

pub fn debertaEmbeddingsOp(ctx: *anyopaque, request: *const ops.DebertaEmbeddingsRequest) anyerror!?CT {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    const trace = traceGlinerStages();
    const total_start_ns = if (trace) monotonicNowNs() else 0;
    self.timing_stats.metal_runtime_deberta_embeddings_attempts += 1;
    var success = false;
    defer {
        if (!success) self.timing_stats.metal_runtime_deberta_embeddings_fallbacks += 1;
    }
    if (!enableDebertaFusedEmbeddings()) return null;
    if (request.total == 0 or request.hidden_size == 0) return null;
    if (request.input_ids.len != request.total or request.attention_mask.len != request.total) return null;

    const probe_start_ns = if (trace) monotonicNowNs() else 0;
    var weight_probe = self.ownedMetalTensorFromCt(request.word_embeddings) catch |err| switch (err) {
        error.UnsupportedTensorType => return null,
        else => return err,
    };
    defer self.retireTemporaryWorkspaceValue(&weight_probe);
    var gamma_probe = self.ownedMetalTensorFromCt(request.layer_norm_weight) catch |err| switch (err) {
        error.UnsupportedTensorType => return null,
        else => return err,
    };
    defer self.retireTemporaryWorkspaceValue(&gamma_probe);
    var beta_probe = self.ownedMetalTensorFromCt(request.layer_norm_bias) catch |err| switch (err) {
        error.UnsupportedTensorType => return null,
        else => return err,
    };
    defer self.retireTemporaryWorkspaceValue(&beta_probe);
    if (weight_probe.ndim() != 2 or gamma_probe.ndim() != 1 or beta_probe.ndim() != 1) return null;
    if (@as(usize, @intCast(weight_probe.dim(1))) != request.hidden_size) return null;
    if (@as(usize, @intCast(gamma_probe.dim(0))) != request.hidden_size or @as(usize, @intCast(beta_probe.dim(0))) != request.hidden_size) return null;
    const probe_ns = if (trace) monotonicNowNs() - probe_start_ns else 0;

    const cache_start_ns = if (trace) monotonicNowNs() else 0;
    const weight_shape = [_]i32{ weight_probe.dim(0), @intCast(request.hidden_size) };
    const norm_shape = [_]i32{@intCast(request.hidden_size)};
    var compact: ?CompactEmbeddingRows = null;
    defer if (compact) |rows| rows.deinit();
    const compact_host = !weight_probe.isDevice() and weight_probe.dtype == .f32 and
        request.total < @as(usize, @intCast(weight_shape[0]));
    var weight_mt = if (compact_host) blk: {
        compact = try compactEmbeddingRows(self.allocator, try weight_probe.toHostSlice(), @intCast(weight_shape[0]), request.hidden_size, request.input_ids, request.control);
        const selected_shape = [_]i32{ @intCast(request.total), @intCast(request.hidden_size) };
        break :blk try self.deviceTensorFromF32Slice(compact.?.values, &selected_shape);
    } else try self.cachedDeviceTensorFromCt(&self.deberta_embedding_weight_device_cache, request.word_embeddings, &weight_shape);
    defer self.retireTemporaryWorkspaceValue(&weight_mt);
    var gamma_mt = try self.cachedDeviceTensorFromCt(&self.deberta_embedding_ln_weight_device_cache, request.layer_norm_weight, &norm_shape);
    defer self.retireTemporaryWorkspaceValue(&gamma_mt);
    var beta_mt = try self.cachedDeviceTensorFromCt(&self.deberta_embedding_ln_bias_device_cache, request.layer_norm_bias, &norm_shape);
    defer self.retireTemporaryWorkspaceValue(&beta_mt);
    const cache_ns = if (trace) monotonicNowNs() - cache_start_ns else 0;

    if (request.control) |active| try active.check();
    const runtime_start_ns = if (trace) monotonicNowNs() else 0;
    if (try metal_runtime.decoderRuntimeDebertaEmbeddingsF32Device(self.provider_impl, .{
        .weight = weight_mt,
        .gamma = gamma_mt,
        .beta = beta_mt,
        .ids = if (compact) |rows| rows.ids else request.input_ids,
        .mask = request.attention_mask,
        .total = request.total,
        .dim = request.hidden_size,
        .eps = request.eps,
    })) |tensor| {
        var owned_tensor = tensor;
        errdefer self.retireTemporaryWorkspaceValue(&owned_tensor);
        const runtime_ns = if (trace) monotonicNowNs() - runtime_start_ns else 0;
        success = true;
        self.timing_stats.metal_runtime_deberta_embeddings_successes += 1;
        if (trace) {
            std.debug.print(
                "metal_gliner_stage: deberta_embeddings total_ms={d:.3} probe_ms={d:.3} cache_ms={d:.3} runtime_ms={d:.3} rows={d} total={d} dim={d} weight_device={} gamma_device={} beta_device={}\n",
                .{
                    nsToMs(monotonicNowNs() - total_start_ns),
                    nsToMs(probe_ns),
                    nsToMs(cache_ns),
                    nsToMs(runtime_ns),
                    @as(usize, @intCast(weight_probe.dim(0))),
                    request.total,
                    request.hidden_size,
                    weight_mt.isDevice(),
                    gamma_mt.isDevice(),
                    beta_mt.isDevice(),
                },
            );
        }
        return self.ctFromOwnedMetalTensor(owned_tensor);
    }
    return null;
}

fn debertaEncoderFramePlanLayerHash(layers: []const ops.DebertaEncoderLayerSpec) u64 {
    var hasher = std.hash.Wyhash.init(0);
    for (layers) |layer| {
        std.hash.autoHash(&hasher, layer.q_linear_slot);
        std.hash.autoHash(&hasher, layer.k_linear_slot);
        std.hash.autoHash(&hasher, layer.v_linear_slot);
        std.hash.autoHash(&hasher, layer.attention_output_linear_slot);
        std.hash.autoHash(&hasher, layer.intermediate_linear_slot);
        std.hash.autoHash(&hasher, layer.output_linear_slot);
        std.hash.autoHash(&hasher, layer.attention_layer_norm_slot);
        std.hash.autoHash(&hasher, layer.output_layer_norm_slot);
    }
    return hasher.final();
}

fn debertaEncoderFramePlanKey(request: *const ops.DebertaEncoderFramePlanRequest) ActiveDebertaEncoderFramePlanKey {
    return .{
        .contract = request.contract,
        .layer_count = request.layer_count,
        .batch = request.batch,
        .seq_len = request.seq_len,
        .hidden_size = request.hidden_size,
        .intermediate_size = request.intermediate_size,
        .num_attention_heads = request.num_attention_heads,
        .position_buckets = request.position_buckets,
        .max_position_embeddings = request.max_position_embeddings,
        .norm_eps_bits = @bitCast(request.norm_eps),
        .layers_hash = debertaEncoderFramePlanLayerHash(request.layers),
        .packed_qkv_cache_bytes = request.packed_qkv_cache_bytes,
        .attention_scratch_bytes = request.attention_scratch_bytes,
    };
}

pub fn debertaEncoderPlanFrameOp(
    ctx: *anyopaque,
    request: *const ops.DebertaEncoderFramePlanRequest,
) anyerror!bool {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    self.timing_stats.metal_runtime_deberta_encoder_frame_plan_attempts += 1;
    var plan_success = false;
    defer {
        if (!plan_success) self.timing_stats.metal_runtime_deberta_encoder_frame_plan_failures += 1;
    }
    if (request.contract != .gliner_deberta_encoder) return false;
    if (request.layer_count == 0 or request.layers.len != request.layer_count) return false;
    if (request.batch == 0 or request.seq_len == 0 or request.hidden_size == 0 or request.intermediate_size == 0) return false;
    if (request.num_attention_heads == 0 or request.hidden_size % request.num_attention_heads != 0) return false;
    if (request.position_buckets == 0 or request.max_position_embeddings == 0) return false;

    if (request.packed_qkv_cache_bytes) |packed_bytes| {
        const attention_bytes = request.attention_scratch_bytes orelse return false;
        try metal_runtime.configureDebertaCacheLimits(self.provider_impl.raw_decode_runtime, packed_bytes, attention_bytes);
    } else if (request.attention_scratch_bytes != null) return false;

    const plan_key = debertaEncoderFramePlanKey(request);
    if (self.hasReusableDebertaEncoderFramePlan(plan_key)) {
        self.timing_stats.metal_runtime_deberta_encoder_frame_plan_reuses += 1;
        self.timing_stats.metal_runtime_deberta_encoder_frame_plan_successes += 1;
        plan_success = true;
        return true;
    }

    for (request.layers) |layer| {
        if (layer.attention_layer_norm_slot >= metal_runtime.decoder_runtime_layer_norm_slot_capacity or
            layer.output_layer_norm_slot >= metal_runtime.decoder_runtime_layer_norm_slot_capacity)
        {
            return false;
        }
        if (!self.linearSlotPreparedForDebertaFrame(layer.q_linear_slot, request.hidden_size, request.hidden_size)) return false;
        if (!self.linearSlotPreparedForDebertaFrame(layer.k_linear_slot, request.hidden_size, request.hidden_size)) return false;
        if (!self.linearSlotPreparedForDebertaFrame(layer.v_linear_slot, request.hidden_size, request.hidden_size)) return false;
        if (!self.linearSlotPreparedForDebertaFrame(layer.attention_output_linear_slot, request.hidden_size, request.hidden_size)) return false;
        if (!self.linearSlotPreparedForDebertaFrame(layer.intermediate_linear_slot, request.hidden_size, request.intermediate_size)) return false;
        if (!self.linearSlotPreparedForDebertaFrame(layer.output_linear_slot, request.intermediate_size, request.hidden_size)) return false;
    }

    self.active_deberta_encoder_frame_plan_key = plan_key;
    self.timing_stats.metal_runtime_deberta_encoder_frame_plan_successes += 1;
    plan_success = true;
    return true;
}

pub fn debertaEncoderLayerOp(
    ctx: *anyopaque,
    request: *const ops.DebertaEncoderLayerRequest,
) anyerror!?CT {
    const self: *MetalCompute = @ptrCast(@alignCast(ctx));
    self.timing_stats.metal_runtime_deberta_encoder_layer_attempts += 1;
    errdefer self.timing_stats.metal_runtime_deberta_encoder_layer_fallbacks += 1;
    if (request.contract != .gliner_deberta_encoder) return null;
    if (request.batch == 0 or request.seq_len == 0 or request.hidden_size == 0 or request.intermediate_size == 0) return null;
    if (request.num_attention_heads == 0 or request.head_dim == 0) return null;
    if (request.num_attention_heads * request.head_dim != request.hidden_size) return null;
    if (request.relative_unique_count == 0 or request.relative_full_count == 0) return null;
    const rows = try std.math.mul(usize, request.batch, request.seq_len);
    const runtime = self.provider_impl.raw_decode_runtime;
    var suppress_planned_barriers = false;
    if (glinerDebertaSuppressPlannedComputeBarriers() and metal_runtime.hasActiveFrame(runtime)) {
        metal_runtime.pushPlannedComputeBarrierSuppression(runtime) catch return null;
        suppress_planned_barriers = true;
    }
    defer if (suppress_planned_barriers) {
        metal_runtime.popPlannedComputeBarrierSuppression(runtime) catch {};
    };

    const layer_scope = self.beginActivePlannedComputeScopeIfPossible(.layer, .layer);
    defer self.endActivePlannedComputeScope(layer_scope);

    const qkv_request: ops.DecoderRuntimeApplyLinearQkvRequest = .{
        .q_slot = request.layer.q_linear_slot,
        .k_slot = request.layer.k_linear_slot,
        .v_slot = request.layer.v_linear_slot,
        .input = request.hidden,
        .in_dim = request.hidden_size,
        .q_out_dim = request.hidden_size,
        .kv_out_dim = request.hidden_size,
    };
    const qkv = (try decoderRuntimeApplyLinearQkvOp(ctx, &qkv_request)) orelse return null;
    defer freeOp(ctx, qkv.first);
    defer freeOp(ctx, qkv.second);
    defer freeOp(ctx, qkv.third);

    const rel_qk = if (try self.cachedDebertaRelativeProjection(
        request.layer.q_linear_slot,
        request.layer.k_linear_slot,
        request.seq_len,
        request.relative_unique_count,
        request.hidden_size,
    )) |cached| cached else blk: {
        const projected = (try decoderRuntimeApplyLinearPairOp(ctx, &.{
            .slot_a = request.layer.q_linear_slot,
            .slot_b = request.layer.k_linear_slot,
            .input = request.relative_embeddings,
            .in_dim = request.hidden_size,
            .out_dim = request.hidden_size,
        })) orelse {
            self.timing_stats.metal_runtime_deberta_relative_qk_pair_fallbacks += 1;
            return null;
        };
        self.stageDebertaRelativeProjection(
            request.layer.q_linear_slot,
            request.layer.k_linear_slot,
            request.seq_len,
            request.relative_unique_count,
            request.hidden_size,
            projected.first,
            projected.second,
        ) catch {};
        break :blk projected;
    };
    self.timing_stats.metal_runtime_deberta_relative_qk_pair_calls += 1;
    var q_r = rel_qk.first;
    var k_r = rel_qk.second;
    defer freeOp(ctx, q_r);
    defer freeOp(ctx, k_r);

    if (request.relative_full_to_unique) |ids| {
        if (try self.tryDisentangledRelativeAttentionResident(
            qkv.first,
            qkv.second,
            qkv.third,
            q_r,
            k_r,
            ids,
            request.relative_unique_count,
            request.attention_mask,
            request.batch,
            request.seq_len,
            request.num_attention_heads,
            request.head_dim,
        )) |compact_attn_out| {
            defer freeOp(ctx, compact_attn_out);
            return try self.finishDebertaEncoderLayer(request, rows, compact_attn_out);
        }

        // The compact route is optional. Preserve the validated expanded
        // path as the atomic fallback for unsupported devices/shapes.
        const q_expanded = try embeddingLookupOp(ctx, q_r, ids, request.relative_full_count, request.hidden_size);
        errdefer freeOp(ctx, q_expanded);
        const k_expanded = try embeddingLookupOp(ctx, k_r, ids, request.relative_full_count, request.hidden_size);
        freeOp(ctx, q_r);
        freeOp(ctx, k_r);
        q_r = q_expanded;
        k_r = k_expanded;
    }

    const attn_out = try disentangledRelativeAttentionOp(
        ctx,
        qkv.first,
        qkv.second,
        qkv.third,
        q_r,
        k_r,
        request.attention_mask,
        request.batch,
        request.seq_len,
        request.num_attention_heads,
        request.head_dim,
    );
    defer freeOp(ctx, attn_out);

    return try self.finishDebertaEncoderLayer(request, rows, attn_out);
}

pub fn finishDebertaEncoderLayer(
    self: *MetalCompute,
    request: *const ops.DebertaEncoderLayerRequest,
    rows: usize,
    attn_out: CT,
) !?CT {
    var attn_out_mt = try self.ownedDeviceMetalTensorFromCt(attn_out);
    defer self.retireTemporaryWorkspaceValue(&attn_out_mt);
    var hidden_mt = try self.ownedDeviceMetalTensorFromCt(request.hidden);
    defer self.retireTemporaryWorkspaceValue(&hidden_mt);
    const attn_normed_output_mt = (try metal_runtime.tryApplyQuantizedRuntimeLinearLayerNorm(
        self.provider_impl,
        request.layer.attention_output_linear_slot,
        request.layer.attention_layer_norm_slot,
        attn_out_mt,
        hidden_mt,
        rows,
        request.hidden_size,
        request.hidden_size,
        request.norm_eps,
    )) orelse (try metal_runtime.tryApplyDenseRuntimeLinearLayerNorm(
        self.provider_impl,
        request.layer.attention_output_linear_slot,
        request.layer.attention_layer_norm_slot,
        attn_out_mt,
        hidden_mt,
        rows,
        request.hidden_size,
        request.hidden_size,
        request.norm_eps,
    )) orelse return null;
    const attn_normed = try self.ctFromOwnedMetalTensor(attn_normed_output_mt);
    // `defer` alone covers every exit; a redundant errdefer would double-free
    // attn_normed on an error return (both would run).
    defer freeOp(self, attn_normed);

    var attn_normed_mt = try self.ownedDeviceMetalTensorFromCt(attn_normed);
    defer self.retireTemporaryWorkspaceValue(&attn_normed_mt);
    const output_mt = (try metal_runtime.tryApplyQuantizedRuntimeFfnLayerNorm(
        self.provider_impl,
        request.layer.intermediate_linear_slot,
        request.layer.output_linear_slot,
        request.layer.output_layer_norm_slot,
        attn_normed_mt,
        attn_normed_mt,
        rows,
        request.hidden_size,
        request.intermediate_size,
        request.norm_eps,
        request.activation,
    )) orelse (try metal_runtime.tryApplyDenseRuntimeFfnLayerNorm(
        self.provider_impl,
        request.layer.intermediate_linear_slot,
        request.layer.output_linear_slot,
        request.layer.output_layer_norm_slot,
        attn_normed_mt,
        attn_normed_mt,
        rows,
        request.hidden_size,
        request.intermediate_size,
        request.norm_eps,
        request.activation,
    )) orelse return null;

    self.timing_stats.metal_runtime_deberta_encoder_layer_successes += 1;
    return self.takeTensor(output_mt);
}

fn expectStableDebertaForward(allocator: std.mem.Allocator) !void {
    const batch: usize = 1;
    const seq_len = multi_simdgroup_seq_len;
    const num_heads = multi_simdgroup_num_heads;
    const head_dim = multi_simdgroup_head_dim;
    const hidden = num_heads * head_dim;
    const total = batch * seq_len * hidden;
    const rel_rows = 2 * seq_len - 1;

    const q_data = try allocator.alloc(f32, total);
    defer allocator.free(q_data);
    const k_data = try allocator.alloc(f32, total);
    defer allocator.free(k_data);
    const v_data = try allocator.alloc(f32, total);
    defer allocator.free(v_data);
    const q_r_data = try allocator.alloc(f32, rel_rows * hidden);
    defer allocator.free(q_r_data);
    const k_r_data = try allocator.alloc(f32, rel_rows * hidden);
    defer allocator.free(k_r_data);
    fillSignedUnit(q_data, 1);
    fillSignedUnit(k_data, 2);
    fillSignedUnit(v_data, 3);
    fillSignedUnit(q_r_data, 5);
    fillSignedUnit(k_r_data, 6);

    const mask = try allocator.alloc(i64, batch * seq_len);
    defer allocator.free(mask);
    @memset(mask, 1);

    const token_shape = [_]i32{ @intCast(batch * seq_len), @intCast(hidden) };
    const rel_shape = [_]i32{ @intCast(rel_rows), @intCast(hidden) };

    var native_ws = native_compute_mod.WeightStore{
        .allocator = allocator,
        .resident_weights = .empty,
        .lazy_weights = .empty,
    };
    defer native_ws.resident_weights.deinit(allocator);
    defer native_ws.lazy_weights.deinit(allocator);
    var native_compute = native_compute_mod.NativeCompute.init(allocator, &native_ws, null);
    defer native_compute.deinit();
    var native_cb = native_compute.computeBackend();

    const native_q = try native_cb.fromFloat32Shape(q_data, &token_shape);
    defer native_cb.free(native_q);
    const native_k = try native_cb.fromFloat32Shape(k_data, &token_shape);
    defer native_cb.free(native_k);
    const native_v = try native_cb.fromFloat32Shape(v_data, &token_shape);
    defer native_cb.free(native_v);
    const native_q_r = try native_cb.fromFloat32Shape(q_r_data, &rel_shape);
    defer native_cb.free(native_q_r);
    const native_k_r = try native_cb.fromFloat32Shape(k_r_data, &rel_shape);
    defer native_cb.free(native_k_r);

    const native_out = try native_cb.disentangledRelativeAttention(
        native_q,
        native_k,
        native_v,
        native_q_r,
        native_k_r,
        mask,
        batch,
        seq_len,
        num_heads,
        head_dim,
    );
    defer native_cb.free(native_out);
    const native_data = try native_cb.toFloat32(native_out, allocator);
    defer allocator.free(native_data);

    var metal_ws = testMetalWeightStoreInit(allocator);
    defer metal_ws.lazy_weights.deinit(allocator);
    var metal_compute = try MetalCompute.init(allocator, &metal_ws, null);
    defer metal_compute.deinit();
    var metal_cb = metal_compute.computeBackend();

    const metal_q = try metal_cb.fromFloat32Shape(q_data, &token_shape);
    defer metal_cb.free(metal_q);
    const metal_k = try metal_cb.fromFloat32Shape(k_data, &token_shape);
    defer metal_cb.free(metal_k);
    const metal_v = try metal_cb.fromFloat32Shape(v_data, &token_shape);
    defer metal_cb.free(metal_v);
    const metal_q_r = try metal_cb.fromFloat32Shape(q_r_data, &rel_shape);
    defer metal_cb.free(metal_q_r);
    const metal_k_r = try metal_cb.fromFloat32Shape(k_r_data, &rel_shape);
    defer metal_cb.free(metal_k_r);

    var baseline: ?[]f32 = null;
    defer if (baseline) |first| allocator.free(first);
    for (0..multi_simdgroup_repeats) |_| {
        const metal_out = try metal_cb.disentangledRelativeAttention(
            metal_q,
            metal_k,
            metal_v,
            metal_q_r,
            metal_k_r,
            mask,
            batch,
            seq_len,
            num_heads,
            head_dim,
        );
        defer metal_cb.free(metal_out);
        try expectMetalRepeatsStable(allocator, &metal_cb, native_data, 1e-4, &baseline, metal_out);
    }
}

fn exerciseCompactDebertaRows(allocator: std.mem.Allocator) !void {
    if (!build_options.enable_metal) return error.SkipZigTest;
    const rows = try MetalCompute.compactEmbeddingRows(allocator, &.{ 1, 2, 3, 4, 5, 6, 7, 8 }, 4, 2, &.{ 3, 1, 3 }, null);
    defer rows.deinit();
    try std.testing.expectEqualSlices(f32, &.{ 7, 8, 3, 4, 7, 8 }, rows.values);
    try std.testing.expectEqualSlices(i64, &.{ 0, 1, 2 }, rows.ids);
}

test "metal_compute: compact DeBERTa rows validate indices and unwind allocation or cancellation" {
    try built_architectures.skipUnless(.deberta);
    if (!build_options.enable_metal) return error.SkipZigTest;
    const a = std.testing.allocator;
    try @import("antfly_platform").allocator.checkAllAllocationFailures(a, exerciseCompactDebertaRows, .{});
    try std.testing.expectError(error.InvalidTensorShape, MetalCompute.compactEmbeddingRows(a, &.{ 1, 2 }, 2, 1, &.{-1}, null));
    try std.testing.expectError(error.InvalidTensorShape, MetalCompute.compactEmbeddingRows(a, &.{ 1, 2 }, 2, 1, &.{2}, null));
    try std.testing.expectError(error.InvalidTensorShape, MetalCompute.compactEmbeddingRows(a, &.{ 1, 2 }, 3, 1, &.{0}, null));
    try std.testing.expectError(error.InvalidTensorShape, MetalCompute.compactEmbeddingRows(a, &.{}, std.math.maxInt(usize), 2, &.{0}, null));
    const Probe = struct {
        calls: usize = 0,
        fn check(raw: ?*anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw.?));
            self.calls += 1;
            // Interrupt after allocation, while copying the second chunk.
            if (self.calls == 6) return error.Cancelled;
        }
    };
    var probe = Probe{};
    const ids = @as([129]i64, @splat(0));
    try std.testing.expectError(error.Cancelled, MetalCompute.compactEmbeddingRows(a, &.{ 1, 2 }, 2, 1, &ids, .{ .ptr = &probe, .check_fn = Probe.check }));
    try exerciseCompactDebertaRows(a);
}

test "metal_compute: disentangled relative attention forward matches native at multi-simdgroup threadgroup width" {
    try built_architectures.skipUnless(.deberta);
    if (!build_options.enable_metal) return error.SkipZigTest;
    if (!@import("../../../backends/metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;

    try expectStableDebertaForward(std.testing.allocator);
}

test "metal_compute: legacy threadgroup disentangled relative attention matches native at multi-simdgroup threadgroup width" {
    try built_architectures.skipUnless(.deberta);
    if (!build_options.enable_metal) return error.SkipZigTest;
    if (!@import("../../../backends/metal_runtime.zig").metalDeviceAvailable()) return error.SkipZigTest;

    // The `_tg` forward kernel is the only one of the three whose partials[]
    // reduction no default dispatch reaches: flash4 wins for every shape it
    // supports and uses a separate bests[] slot. Forcing it here is what gates
    // its barrier — without it the kernel is ~10% off native at this shape.
    const env = struct {
        extern "c" fn setenv(name: [*:0]const u8, value: [*:0]const u8, overwrite: c_int) c_int;
        extern "c" fn unsetenv(name: [*:0]const u8) c_int;
    };
    if (env.setenv("ANTFLY_METAL_FORCE_DEBERTA_TG", "1", 1) != 0) return error.SkipZigTest;
    defer _ = env.unsetenv("ANTFLY_METAL_FORCE_DEBERTA_TG");

    try expectStableDebertaForward(std.testing.allocator);
}

const built_architectures = @import("../../../architectures/built.zig");

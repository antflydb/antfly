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

//! LightOnOCR paths of `CudaCompute`.
//!
//! Only LightOnOCR-specific dispatch, caches and their tests live here. The
//! model-independent backend stays in `cuda_compute.zig`, which aliases the
//! entry points that the vtable and other files reach.

const CacheCleanup = @import("../../../../../execution/cleanup_context.zig").Context;
const GraphReadbackBacking = @import("../../../../../execution/runtime_observation.zig").CudaDecoderWorkspace.ReadbackBacking;
const buffer_mod = @import("../../../buffer.zig");
const cuda_enabled = @import("build_options").enable_cuda;
const cudnn_sdpa_mod = @import("../../../cudnn_sdpa.zig");
const driver_mod = @import("../../../driver.zig");
const kv_pool_mod = @import("../../../../../runtime/kv/pool.zig");
const kv_storage_runtime = @import("../../../../../runtime/kv/storage_runtime.zig");
const ops = @import("../../../../ops.zig");
const platform = @import("antfly_platform");
const std = @import("std");
const tensor_mod = @import("../../../../../backends/tensor.zig");
const cuda_compute = @import("../../../cuda_compute.zig");
const DeviceInfo = @import("../../../context.zig").DeviceInfo;
const CapabilityProfile = cuda_compute.CapabilityProfile;
const LightOnGateUpKey = cuda_compute.LightOnGateUpKey;
const EncoderPrecisionProfile = cuda_compute.EncoderPrecisionProfile;
const CudaCompute = cuda_compute.CudaCompute;
const CT = cuda_compute.CT;
const CudaKvDeviceStorage = cuda_compute.CudaKvDeviceStorage;
const CudaTensor = cuda_compute.CudaTensor;
const LightOnActivationSources = cuda_compute.LightOnActivationSources;
const LightOnProjectionKey = cuda_compute.LightOnProjectionKey;
const OwnedF32Output = cuda_compute.OwnedF32Output;
const PackedAttentionDestination = cuda_compute.PackedAttentionDestination;
const SourceLinearTemporary = cuda_compute.SourceLinearTemporary;
const TestCacheFunding = cuda_compute.TestCacheFunding;
const acquireBf16ActivationForCublasLt = cuda_compute.acquireBf16ActivationForCublasLt;
const addScalar = cuda_compute.addScalar;
const allocDeviceBuffer = cuda_compute.allocDeviceBuffer;
const allocDeviceBufferOrdinary = cuda_compute.allocDeviceBufferOrdinary;
const allocOperationScratch = cuda_compute.allocOperationScratch;
const allocShape2 = cuda_compute.allocShape2;
const beginOperationProfile = cuda_compute.beginOperationProfile;
const cachedLightOnMropePositions = cuda_compute.cachedLightOnMropePositions;
const checkedAdd = cuda_compute.checkedAdd;
const checkedMul = cuda_compute.checkedMul;
const convertBf16ActivationForCublasLt = cuda_compute.convertBf16ActivationForCublasLt;
const copyBoundedGraphReceipt = cuda_compute.copyBoundedGraphReceipt;
const copyFromDeviceTracked = cuda_compute.copyFromDeviceTracked;
const copyFromHostTracked = cuda_compute.copyFromHostTracked;
const copyToHostTrackedAndSync = cuda_compute.copyToHostTrackedAndSync;
const createTensor = cuda_compute.createTensor;
const createTensorWithDType = cuda_compute.createTensorWithDType;
const cublasLtWorkspace = cuda_compute.cublasLtWorkspace;
const cudaCublasLtEnabled = cuda_compute.cudaCublasLtEnabled;
const cudaDeferredFreeBudgetBytes = cuda_compute.cudaDeferredFreeBudgetBytes;
const cudaDeferredFreeConfiguredBytes = cuda_compute.cudaDeferredFreeConfiguredBytes;
const cudaDeferredFreeEnabled = cuda_compute.cudaDeferredFreeEnabled;
const cudaPinnedScalarDownloadsDisabled = cuda_compute.cudaPinnedScalarDownloadsDisabled;
const cudaTempCacheBudgetBytes = cuda_compute.cudaTempCacheBudgetBytes;
const cuda_kv_format_f16 = cuda_compute.cuda_kv_format_f16;
const cuda_kv_value_format_f16 = cuda_compute.cuda_kv_value_format_f16;
const deinitResidentWeights = cuda_compute.deinitResidentWeights;
const denseFfnOutput = cuda_compute.denseFfnOutput;
const embeddingLookupTensorScaledCommon = cuda_compute.embeddingLookupTensorScaledCommon;
const ensureCount = cuda_compute.ensureCount;
const ensureF32 = cuda_compute.ensureF32;
const f32ToBf16BitsRoundNearestEven = cuda_compute.f32ToBf16BitsRoundNearestEven;
const freeTensor = cuda_compute.freeTensor;
const isImmutableResidentWeight = cuda_compute.isImmutableResidentWeight;
const lightOnDevice = cuda_compute.lightOnDevice;
const lightOnOwnedDecodeCapture = cuda_compute.lightOnOwnedDecodeCapture;
const linearNoBiasWithDestination = cuda_compute.linearNoBiasWithDestination;
const makeRetainedTensorView = cuda_compute.makeRetainedTensorView;
const metadataOnlyTestCompute = cuda_compute.metadataOnlyTestCompute;
const modelConstantOp = cuda_compute.modelConstantOp;
const packedBf16GateUpWeight = cuda_compute.packedBf16GateUpWeight;
const recycleLightOnStateBuffer = cuda_compute.recycleLightOnStateBuffer;
const releaseDeviceBuffer = cuda_compute.releaseDeviceBuffer;
const releaseDeviceBufferUsing = cuda_compute.releaseDeviceBufferUsing;
const runCublasLtBf16Matmul = cuda_compute.runCublasLtBf16Matmul;
const runDenseFfnDown = cuda_compute.runDenseFfnDown;
const stageBf16ActivationForCublasLt = cuda_compute.stageBf16ActivationForCublasLt;
const synchronizeAndDrainDeferredDeviceFreesUnlockedUsing = cuda_compute.synchronizeAndDrainDeferredDeviceFreesUnlockedUsing;
const takeLightOnDeferredBufferUnlocked = cuda_compute.takeLightOnDeferredBufferUnlocked;
const tensorFromCt = cuda_compute.tensorFromCt;
const validateAttentionWorkspaceAliases = cuda_compute.validateAttentionWorkspaceAliases;
const validateFfnScratch = cuda_compute.validateFfnScratch;
const vtable = cuda_compute.vtable;
const CacheFunding = CudaCompute.CacheFunding;
const DerivedWeightStorage = CudaCompute.DerivedWeightStorage;
const LightOnAttentionInputs = CudaCompute.LightOnAttentionInputs;
const LightOnNormRecord = CudaCompute.LightOnNormRecord;
const create = CudaCompute.create;
const deinit = CudaCompute.deinit;
const inputProjectionGeometry = CudaCompute.inputProjectionGeometry;
const lightOnBf16VisionEnabled = CudaCompute.lightOnBf16VisionEnabled;
const lightOnNormCacheKey = CudaCompute.lightOnNormCacheKey;
const lightOnProjectionFusionEnabled = CudaCompute.lightOnProjectionFusionEnabled;
const lightOnProjectionResidualEnabled = CudaCompute.lightOnProjectionResidualEnabled;
const sameCacheAdmission = CudaCompute.sameCacheAdmission;
const glideGatedFfnNoBias = @import("../glide/compute.zig").glideGatedFfnNoBias;

/// LightOnOCR state carried by `CudaCompute.lighton`.
pub const State = struct {
    fused_vision_mlp_enabled: bool = false,
    fused_vision_qkv_enabled: bool = false,
    norm_weight_cache_enabled: bool = false,
    norm_weight_cache_hits: usize = 0,
    norm_weight_cache_misses: usize = 0,
    vision_fused: @import("../../../vision_fusions.zig").Module = .{},
    vision_up: @import("../../../projection_epilogues_bf16.zig").Module = .{},
    vision_down: @import("../../../projection_epilogues_bf16.zig").DownModule = .{},
    head: @import("../../../projection_top1_bf16.zig").Module = .{},
    fused_head_disabled: bool = false,
    precision: EncoderPrecisionProfile = .f32,
    vision_bf16: @import("../../../encoder_block_bf16.zig").Module = .{},
    attention_inputs: @import("../../../attention_inputs_f32.zig").Module = .{},
    recurrent: @import("../../../gated_delta.zig").Module = .{},
    attention: @import("../../../paged_attention_bf16.zig").Module = .{},
    attention_enabled: bool = false,
    attention_chunk128: ?bool = null,
    batched_kv_write_enabled: bool = false,
    gemm_bucket_rows: bool = false,
    bf16_decode_outputs: bool = false,
    // Experimental BF16 projection boundary for both prefix and decode rows.
    // Tensor ABI and recurrent state remain F32; this is not full BF16 execution.
    bf16_projection_outputs: bool = false,
    vision_bias_epilogue_calls: usize = 0,
    projection_residual_calls: usize = 0,
    vision_output_residual_calls: usize = 0,
    vision_norm_qkv_calls: usize = 0,
    bf16_prefill_ffn: bool = false,
    bf16_prefill_ffn_calls: usize = 0,
    fused_ffn: bool = false,
    ffn_bf16_inputs: bool = false,
    ffn_block_enabled: bool = false,
    physical128_enabled: bool = false,
    cuda_burst_calls: u64 = 0,
    cuda_burst_extra_steps: u64 = 0,
    cuda_burst_extra_rows: u64 = 0,
    cuda_burst_max_width: u64 = 0,
    activation: @import("../../../bf16_fusions.zig").Module = .{},
    fused_ffn_calls: usize = 0,
    cached_mrope_enabled: bool = false,
    mrope_cache_hits: usize = 0,
    mrope_cache_uploads: usize = 0,
    gate_up_cache: std.AutoHashMapUnmanaged(LightOnGateUpKey, DerivedWeightStorage) = .{},
    fused_batch_recurrent: bool = false,
    wide_microbatches: bool = false,
    fused_projections: bool = false,
    fused_projection_calls: usize = 0,
    projection_cache: std.AutoHashMapUnmanaged(LightOnProjectionKey, DerivedWeightStorage) = .{},
    prefix_batch_enabled: bool = false,
    prefix_shared_qk_enabled: bool = false,
    state_pool_enabled: bool = false,
    shared_recurrent_weights_enabled: bool = false,
    state_pool_hits: usize = 0,
    state_pool_misses: usize = 0,
    deferred_buffer_reuses: usize = 0,
    deferred_buffer_reused_bytes: usize = 0,
    deferred_state_reuses: usize = 0,
    packed_state_calls: usize = 0,
    state_pool_releases: std.atomic.Value(usize) = .init(0),
    shared_recurrent_weight_borrows: usize = 0,
    parallel_prefix: ?bool = null,
    cached_recurrent_gates: bool = false,
    recurrent_batch_enabled: bool = false,
    ragged_recurrent_enabled: bool = false,
    fused_gdn_decode_enabled: bool = false,
    burst_readback: @import("../../../burst_readback.zig").Slot = .{},
    async_burst_downloads: usize = 0,
    async_burst_interleavings: usize = 0,
    packed_async_downloads: usize = 0,
    packed_async_interleavings: usize = 0,
    packed_sync_downloads: usize = 0,
    norm_catalog: []const LightOnNormRecord = &.{},
    norm_catalog_published: bool = false,
    norm_catalog_valid: std.atomic.Value(bool) = .init(false),
    // Armed only by real managed cold publication after legacy roots upgraded.
    // Existing hits stay usable; new norm roots require actual cold Funding.
    decode_graph_enabled: bool = false,

    /// Routes chosen from the environment and the device when the backend starts.
    /// `automatic` enables the routes qualified for this device and library set.
    pub fn configured(profile: ?CapabilityProfile, info: *const DeviceInfo, automatic: bool) !State {
        return .{
            .attention_enabled = platform.env.getenvBoolDefault("ANTFLY_CUDA_ENABLE_LIGHTON_BATCHED_ATTENTION", profile == .lightonocr3 and @import("../../../paged_attention_bf16.zig").packetSupported(info.compute_major, info.driver_version)),
            .attention_chunk128 = if (platform.env.getenv("ANTFLY_CUDA_ENABLE_LIGHTON_ATTENTION_CHUNK128") != null) platform.env.getenvBool("ANTFLY_CUDA_ENABLE_LIGHTON_ATTENTION_CHUNK128") else null,
            .batched_kv_write_enabled = platform.env.getenvBoolDefault("ANTFLY_CUDA_ENABLE_LIGHTON_BATCHED_KV_WRITE", profile == .lightonocr3 and @import("../../../paged_attention_bf16.zig").packetSupported(info.compute_major, info.driver_version)),
            .gemm_bucket_rows = @import("../../../recurrent_device_policy.zig").EagerGemmRows.enabled(),
            .fused_head_disabled = platform.env.getenvBool("ANTFLY_CUDA_DISABLE_LIGHTON_FUSED_HEAD"),
            .head = .{
                .k2560_enabled = platform.env.getenvBoolDefault("ANTFLY_CUDA_ENABLE_PROJECTION_TOP1_K2560", true),
            },
            .bf16_decode_outputs = platform.env.getenvBool("ANTFLY_CUDA_ENABLE_LIGHTON_BF16_DECODE_OUTPUTS"),
            .bf16_projection_outputs = platform.env.getenvBool("ANTFLY_CUDA_ENABLE_LIGHTON_BF16_PROJECTION_OUTPUTS"),
            .bf16_prefill_ffn = platform.env.getenvBool("ANTFLY_CUDA_ENABLE_LIGHTON_BF16_PREFILL_FFN"),
            .decode_graph_enabled = platform.env.getenvBoolDefault("ANTFLY_CUDA_ENABLE_LIGHTON_MODEL_GRAPH", profile == .lightonocr3),
            .fused_ffn = platform.env.getenvBool("ANTFLY_CUDA_ENABLE_LIGHTON_FUSED_FFN"),
            .ffn_bf16_inputs = platform.env.getenvBoolDefault("ANTFLY_CUDA_ENABLE_LIGHTON_FFN_BF16_INPUTS", automatic),
            .ffn_block_enabled = platform.env.getenvBoolDefault("ANTFLY_CUDA_ENABLE_LIGHTON_FFN_BLOCK", automatic),
            .physical128_enabled = platform.env.getenvBool("ANTFLY_LIGHTONOCR3_PHYSICAL128"),
            .fused_projections = platform.env.getenvBoolDefault("ANTFLY_CUDA_ENABLE_LIGHTON_FUSED_PROJECTIONS", automatic),
            .wide_microbatches = platform.env.getenvBool("ANTFLY_LIGHTONOCR3_CUDA_WIDE_MICROBATCHES"),
            .cached_mrope_enabled = platform.env.getenvBoolDefault("ANTFLY_CUDA_ENABLE_LIGHTON_CACHED_MROPE_POSITIONS", automatic),
            .fused_batch_recurrent = platform.env.getenvBool("ANTFLY_CUDA_ENABLE_LIGHTON_FUSED_BATCH_RECURRENT"),
            .prefix_batch_enabled = platform.env.getenvBool("ANTFLY_CUDA_ENABLE_LIGHTON_BATCHED_PREFIX"),
            .prefix_shared_qk_enabled = platform.env.getenvBool("ANTFLY_CUDA_ENABLE_LIGHTON_PREFIX_SHARED_QK"),
            .state_pool_enabled = platform.env.getenvBoolDefault("ANTFLY_CUDA_ENABLE_LIGHTON_STATE_POOL", automatic),
            .shared_recurrent_weights_enabled = platform.env.getenvBoolDefault("ANTFLY_CUDA_ENABLE_LIGHTON_SHARED_RECURRENT_WEIGHTS", automatic),
            .parallel_prefix = if (platform.env.getenv("ANTFLY_CUDA_ENABLE_LIGHTON_PARALLEL_PREFIX")) |value| platform.env.truthy(value) else null,
            .cached_recurrent_gates = platform.env.getenvBoolDefault("ANTFLY_CUDA_ENABLE_LIGHTON_CACHED_RECURRENT_GATES", automatic),
            .recurrent_batch_enabled = platform.env.getenvBoolDefault("ANTFLY_CUDA_ENABLE_LIGHTON_BATCHED_RECURRENT", automatic),
            .ragged_recurrent_enabled = platform.env.getenvBoolDefault("ANTFLY_CUDA_ENABLE_LIGHTON_RAGGED_RECURRENT", automatic),
            .fused_gdn_decode_enabled = platform.env.getenvBoolDefault("ANTFLY_CUDA_ENABLE_LIGHTON_FUSED_GDN_DECODE", automatic),
            .precision = try EncoderPrecisionProfile.resolveWithAttention(platform.env.getenv("ANTFLY_CUDA_LIGHTON_PRECISION_PROFILE"), platform.env.getenvBoolDefault("ANTFLY_CUDA_ENABLE_LIGHTON_VISION_CUDNN", true)),
            .fused_vision_mlp_enabled = platform.env.getenvBoolDefault("ANTFLY_CUDA_ENABLE_LIGHTON_FUSED_VISION_MLP", automatic),
            .fused_vision_qkv_enabled = platform.env.getenvBoolDefault("ANTFLY_CUDA_ENABLE_LIGHTON_FUSED_VISION_QKV", automatic),
            .norm_weight_cache_enabled = platform.env.getenvBoolDefault("ANTFLY_CUDA_ENABLE_LIGHTON_NORM_WEIGHT_CACHE", profile == .lightonocr3),
        };
    }
};

pub fn publishLightOnNormCatalog(self: *CudaCompute) !void {
    if (self.lighton.norm_catalog_published) return error.ModelWeightsAlreadyPublished;
    if (self.capability_profile != .lightonocr3 or self.lazy_host_store != null) return;
    try self.embedding_gemma2.constants.ensureTotalCapacity(self.allocator, @import("../../../../../models/embedding_gemma2_weight_cache.zig").prepared_max_entries);
    try self.lighton.projection_cache.ensureTotalCapacity(self.allocator, 32);
    try self.lighton.gate_up_cache.ensureTotalCapacity(self.allocator, 32);
    var count: u32 = 0;
    var iterator = self.resident_weights.iterator();
    while (iterator.next()) |entry| {
        if (entry.key_ptr.*.len != 0 and entry.key_ptr.*.len <= 256) count += 1;
    }
    const records = try self.allocator.alloc(LightOnNormRecord, count);
    errdefer self.allocator.free(records);
    iterator = self.resident_weights.iterator();
    var index: usize = 0;
    while (iterator.next()) |entry| {
        const value = entry.value_ptr;
        if (entry.key_ptr.*.len == 0 or entry.key_ptr.*.len > 256) continue;
        const eligible = value.dtype == .f32 and value.quant_type == null and !value.owned_by_tensor and value.shape.len == 1 and (value.elem_count == 128 or value.elem_count == 256 or value.elem_count == 1024 or value.elem_count == 2560) and value.buffer.len >= value.elem_count * 4;
        records[index] = .{ .name = try @import("../../../prepared_cache.zig").Name.init(entry.key_ptr.*), .header = @intFromPtr(value), .buffer = value.buffer.ptr, .dimension = value.elem_count, .eligible = eligible, .bf16_matrix = value.dtype == .bf16 and value.quant_type == null and !value.owned_by_tensor and value.shape.len == 2 and value.buffer.len >= try checkedMul(value.elem_count, 2), .rows = if (value.shape.len == 2) @intCast(value.shape[0]) else 0, .columns = if (value.shape.len == 2) @intCast(value.shape[1]) else 0 };
        index += 1;
    }
    // Every reader page resolves checkpoint names and revalidates physical
    // sources during admission. Build both lookup orders before publication.
    // Sorting keeps every alias of a buffer available for exact shape/header checks.
    std.mem.sort(LightOnNormRecord, records, {}, LightOnNormRecord.lessByBuffer);
    try self.resident_catalog_names.ensureTotalCapacity(self.allocator, count);
    for (records) |*record| self.resident_catalog_names.putAssumeCapacityNoClobber(record.name.slice(), record);
    self.lighton.norm_catalog = records;
    self.lighton.norm_catalog_published = true;
    self.lighton.norm_catalog_valid.store(true, .release);
}

pub fn snapshotLightOnNormFunding(self: *const CudaCompute, funding: *@import("../../../prepared_cache.zig").Funding, desired: ?@import("../../../video_cache_budget.zig").Admission) !void {
    try self.lightOnNormMetadataAvailable();
    if (funding.state != .created) return error.InvalidPreparedCacheState;
    self.lockConstantMetadata();
    defer self.unlockConstantMetadata();
    if (self.cacheRetirementPending()) return error.QueueFull;
    const policy = @import("../../../../../models/embedding_gemma2_weight_cache.zig");
    var remaining = if (sameCacheAdmission(self.constant_policy, desired)) policy.prepared_max_bytes -| self.embedding_gemma2.constant_bytes.load(.acquire) else policy.prepared_max_bytes;
    var slots = if (sameCacheAdmission(self.constant_policy, desired)) policy.prepared_max_entries -| self.embedding_gemma2.constant_count.load(.acquire) else policy.prepared_max_entries;
    var projection_slots = 32 - self.lighton.projection_cache.count();
    var pair_slots = 32 - self.lighton.gate_up_cache.count();
    for (funding.entries, 0..) |entry, index| {
        const miss = try self.lightOnNormMissLocked(entry.request, desired);
        if (entry.request == .ocr_retention) {
            const geometry = entry.request.ocr_retention;
            const bytes = try std.math.add(usize, geometry.cache_bytes, geometry.deferred_bytes);
            if (miss) try funding.noteMiss(index, .{ .backend_scratch_bytes = bytes }, 0);
            continue;
        }
        if (entry.request == .external_prefill) {
            if (miss) try funding.noteMiss(index, entry.request.external_prefill.amounts(), 0);
            continue;
        }
        if (entry.request == .auxiliary) {
            if (miss) try funding.noteMiss(index, entry.request.auxiliary.amounts(), 0);
            continue;
        }
        if (entry.request == .derived_weight) {
            const slots_left = if (entry.request.derived_weight.kind == .input_projection) &projection_slots else &pair_slots;
            if (miss and slots_left.* != 0) {
                try funding.noteMiss(index, .{ .backend_weight_bytes = try entry.request.derived_weight.bytes() }, 0);
                slots_left.* -= 1;
            } else if (miss) funding.entries[index].optional_declined = true;
            continue;
        }
        const bytes = entry.request.constant.bytes;
        if (miss and bytes <= remaining and slots != 0) {
            try funding.noteMiss(index, .{ .backend_scratch_bytes = bytes }, 0);
            remaining -= bytes;
            slots -= 1;
        } else if (miss) funding.entries[index].optional_declined = true;
    }
    funding.compute_identity = @intFromPtr(self);
    funding.admission = desired;
    funding.state = .snapped;
}

/// Actual native_generate_lock/reader lane owner, before ctx publication;
/// no inference that Session.execution_gate is the caller's real gate.
pub fn validateLightOnNormFundingForEpoch(cb: *const ops.ComputeBackend, expected: *CudaCompute, work: @import("../../../prepared_cache.zig").Workload, funding: *const @import("../../../prepared_cache.zig").Funding, desired: ?@import("../../../video_cache_budget.zig").Admission) !void {
    if ((cb.vtable != &cuda_compute.vtable and cb.vtable != &cuda_compute.scoped_run_budget_vtable) or cb.ptr != @as(*anyopaque, @ptrCast(expected))) return error.UnsupportedPreparedCacheWorkload;
    try expected.lightOnNormMetadataAvailable();
    for (work.requests) |request| {
        if (request == .ocr_retention) {
            if (expected.resident_training_cache) return error.PreparedCachePlanChanged;
            continue;
        }
        if (request == .external_prefill) {
            _ = try expected.externalPrefillHeaderMiss(request.external_prefill, desired);
            continue;
        }
        if (request == .auxiliary) {
            if (expected.auxiliaryCacheRequest(request.auxiliary.kind) == null) return error.PreparedCachePlanChanged;
            continue;
        }
        if (request == .derived_weight) {
            try expected.validateDerivedWeight(request.derived_weight, true);
            continue;
        }
        const record = try expected.lightOnNormRecord(request);
        const source = expected.resident_weights.getPtr(record.name.slice()) orelse return error.PreparedCachePlanChanged;
        if (@intFromPtr(source) != record.header or source.buffer.ptr != record.buffer or source.dtype != .f32 or source.quant_type != null or source.owned_by_tensor or source.shape.len != 1 or source.elem_count != record.dimension) return error.PreparedCachePlanChanged;
    }
    expected.lockConstantMetadata();
    defer expected.unlockConstantMetadata();
    if (expected.cacheRetirementPending()) return error.QueueFull;
    const empty = !funding.heap_owned;
    if (!empty and (funding.compute_identity != @intFromPtr(expected) or !sameCacheAdmission(funding.admission, desired) or funding.entries.len != work.requests.len)) return error.PreparedCachePlanChanged;
    for (work.requests, 0..) |request, index| {
        const miss = try expected.lightOnNormMissLocked(request, desired);
        if (funding.deny_cold_misses or (request == .constant and funding.deny_constants)) continue;
        if (empty) {
            if (miss) return error.PreparedCachePlanChanged;
        } else {
            const entry = funding.entries[index];
            if (!std.meta.eql(request, entry.request)) return error.PreparedCachePlanChanged;
            if (entry.optional_declined and (request == .constant or request == .auxiliary or request == .derived_weight or request == .external_prefill)) continue;
            if (entry.state == .published) {
                if ((funding.state == .bound or funding.state == .unbound) and !miss) continue;
                return error.PreparedCachePlanChanged; // spent token cannot fund a new miss
            }
            if (miss != entry.miss) return error.PreparedCachePlanChanged;
        }
    }
}

pub fn lightOnAdjustedNormWeight(cb: *const ops.ComputeBackend, weight: CT, dim: usize, offset: f32) !?CT {
    if (comptime !cuda_enabled) return null;
    if (!cb.isDirect(.cuda)) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    if (self.capability_profile != .lightonocr3 or !self.lighton.norm_weight_cache_enabled or
        self.lazy_host_store != null or offset != 1 or
        !(dim == 128 or dim == 256 or dim == 1024 or dim == 2560)) return null;
    const source = tensorFromCt(weight);
    if (source.dtype != .f32 or source.quant_type != null or source.owned_by_tensor or
        source.shape.len != 1 or source.elem_count != dim or source.buffer.len < dim * 4) return null;
    var key_buf: [128]u8 = undefined;
    // Resident weight metadata belongs to the model (owned_by_tensor=false),
    // independently of whether that entry owns its device allocation.
    // Include handle identity so an external alias cannot hit this cache.
    if (self.lighton.norm_catalog_published and !self.lighton.norm_catalog_valid.load(.acquire)) return null;
    const key = try lightOnNormCacheKey(&key_buf, @intFromPtr(source), source.buffer.ptr, dim, offset);
    if (try modelConstantOp(self, key, null)) |cached| {
        self.lighton.norm_weight_cache_hits += 1;
        return cached;
    }
    if (self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active) return null;
    // Checking membership is cold-only. Aliases and external unowned
    // tensors cannot publish a supposedly immutable checkpoint constant.
    var resident = self.resident_weights.iterator();
    var found = false;
    while (resident.next()) |entry| if (entry.value_ptr == source) {
        found = true;
        break;
    };
    if (!found) return null;
    if (!self.managedNormMissFunded(key, try checkedMul(dim, 4))) return null;
    const adjusted = (try addScalar(self, weight, offset)) orelse return null;
    errdefer cb.free(adjusted);
    if (try modelConstantOp(self, key, adjusted)) |snapshot| {
        cb.free(adjusted);
        self.lighton.norm_weight_cache_misses += 1;
        return snapshot;
    }
    // A denied cache reservation keeps the ordinary owned result.
    return adjusted;
}

pub fn lightOnBf16VisionBlock(cb: *const ops.ComputeBackend, input_ct: CT, weights: [12]CT, positions: []const u32, rows: usize, hidden: usize, intermediate: usize, batch: usize, eps: f32, theta: f32) !?CT {
    if (!lightOnBf16VisionEnabled(cb)) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    const compact = @import("../../../encoder_block_bf16.zig");
    // A page past the vendor attention's sequence bound (a full-size page)
    // takes the F32 tower, whose attention streams over keys.
    if (batch != 0 and rows % batch == 0 and rows / batch > cudnn_sdpa_mod.max_ocr_vision_sequence) return null;
    const layout = try compact.Layout.init(rows, hidden, intermediate, 0);
    if (!compact.validRowGeometry(rows, batch) or positions.len != try checkedMul(rows, 2)) return error.InvalidShape;
    if (!std.math.isFinite(eps) or eps <= 0 or !std.math.isFinite(theta) or theta <= 0) return error.InvalidShape;
    const input = tensorFromCt(input_ct);
    if (input.strict_resident_training or input.quant_type != null or (input.dtype != .f32 and input.dtype != .bf16)) return error.UnsupportedTensorType;
    const count = try checkedMul(rows, hidden);
    try ensureCount(input, count);
    if (input.buffer.ptr == 0 or input.buffer.len < try checkedMul(count, input.dtype.byteSize())) return error.InvalidShape;
    var w: [12]buffer_mod.DeviceBuffer = undefined;
    var bias_bytes: usize = 0;
    const weight_counts = [_]usize{ hidden, hidden, 3 * hidden * hidden, 3 * hidden, hidden * hidden, hidden, hidden, hidden, hidden * intermediate, intermediate, intermediate * hidden, hidden };
    for (weights, 0..) |weight, index| {
        const tensor = tensorFromCt(weight);
        if (tensor.quant_type != null or tensor.strict_resident_training) return error.UnsupportedTensorType;
        try ensureCount(tensor, weight_counts[index]);
        const norm = index == 0 or index == 1 or index == 6 or index == 7;
        if (norm) {
            try ensureF32(tensor);
            try ensureCount(tensor, hidden);
            w[index] = tensor.buffer;
        } else if (tensor.dtype == .bf16) {
            w[index] = tensor.buffer;
        } else {
            // BF16 checkpoint biases are expanded by the general weight
            // loader. This profile explicitly rounds any F32 bias once.
            if (index != 3 and index != 5 and index != 9 and index != 11) return error.UnsupportedTensorType;
            try ensureF32(tensor);
            if (tensor.buffer.ptr == 0 or tensor.buffer.len < try checkedMul(weight_counts[index], 4)) return error.InvalidShape;
            const bytes = try checkedMul(weight_counts[index], 2);
            if (!tensor.owned_by_tensor and tensor.bf16_mirror.ptr != 0 and tensor.bf16_mirror.len >= bytes) {
                w[index] = tensor.bf16_mirror;
            } else {
                bias_bytes = try std.math.add(usize, bias_bytes, bytes);
                w[index] = tensor.buffer;
            }
        }
    }
    if (self.embedding_gemma2.cudnn_unavailable) return error.CudnnFailure;
    if (self.embedding_gemma2.cudnn == null) self.embedding_gemma2.cudnn = try cudnn_sdpa_mod.Module.init(self.ctx.stream);
    const attention = &self.embedding_gemma2.cudnn.?;
    const key = cudnn_sdpa_mod.Key{ .batch = batch, .q_heads = hidden / 64, .kv_heads = hidden / 64, .sequence = rows / batch, .dim = 64, .scale = 0.125, .ocr_vision = true, .dtype = .bf16 };
    const workspace_bytes = (try attention.workspaceBytesFor(key)) orelse return error.CudnnFailure;
    if (workspace_bytes > try @import("../../../vision_memory_contract.zig").vendorWorkspaceLimit(rows, hidden)) return null;
    // Retain the existing vendor-workspace admission and retirement
    // policy; encoder temporaries create no additional retained pool.
    if (self.run_budget) |budget| {
        const limit = budget.limits.scratch_limit_bytes;
        const growth = workspace_bytes -| self.embedding_gemma2.cudnn_attention_scratch.buffer.len;
        if (limit != 0 and growth > limit -| budget.scratchTotalBytes()) return error.MemoryBudgetExceeded;
    }
    const vendor_workspace = try self.embedding_gemma2.cudnn_attention_scratch.acquire(&self.ctx, workspace_bytes);
    const cached = try cachedLightOnMropePositions(self, positions);
    const scratch_layout = try buffer_mod.WorkspaceLayout(4).init(.{
        layout.bytes,
        bias_bytes,
        if (input.dtype == .f32) try checkedMul(count, 2) else 0,
        if (cached == null) try checkedMul(positions.len, 4) else 0,
    });
    var backing = try allocOperationScratch(self, scratch_layout.bytes);
    defer releaseDeviceBuffer(self, &backing);
    const arena, const bias_pack, const converted, const local_positions = try scratch_layout.bind(backing);
    const source = if (input.dtype == .bf16) input.buffer else converted;
    const position_buffer = cached orelse local_positions;
    const shape = try allocShape2(self.allocator, rows, hidden);
    errdefer self.allocator.free(shape);
    var output = try allocDeviceBuffer(self, try checkedMul(count, 2));
    errdefer releaseDeviceBuffer(self, &output);
    // After uploads/launches, all temporaries remain alive until a drain
    // on failure. A failed reduced-precision block cannot fall back.
    errdefer self.ctx.synchronize() catch {};
    var bias_offset: usize = 0;
    for ([_]usize{ 3, 5, 9, 11 }) |index| {
        const tensor = tensorFromCt(weights[index]);
        if (tensor.dtype != .f32 or w[index].ptr != tensor.buffer.ptr) continue;
        const bias_count = weight_counts[index];
        const destination = try bias_pack.borrowRange(bias_offset, bias_count * 2);
        try self.kernels.launchF32ToBf16(&self.ctx, destination, tensor.buffer, bias_count);
        w[index] = destination;
        bias_offset += destination.len;
    }
    if (input.dtype == .f32) try self.kernels.launchF32ToBf16(&self.ctx, converted, input.buffer, count);
    if (cached == null) try copyFromHostTracked(self, position_buffer, std.mem.sliceAsBytes(positions));
    try self.lighton.vision_bf16.block(&self.ctx, &self.cublaslt.?, attention, key, arena, layout, cublasLtWorkspace(self), .{ .input = source, .output = output, .weights = w, .positions = position_buffer, .rows = rows, .hidden = hidden, .intermediate = intermediate, .batch = batch, .epsilon = eps, .theta = theta, .attention_workspace = vendor_workspace, .fused_mlp = self.lighton.fused_vision_mlp_enabled });
    return createTensorWithDType(self, output, shape, count, .bf16);
}

/// Token IDs stay on the CUDA stream until the complete bounded burst
/// drains. No page state or caller-owned input is captured by this object.
pub const LightOnTokenBurst = struct {
    owner: *CudaCompute,
    bank: CT,
    embedding_weight: CT,
    suppress: buffer_mod.DeviceBuffer,
    suppress_count: usize,
    rows: usize,
    steps: usize,
    hidden: usize,
    vocab: usize,
    drained: bool = false,
    metadata_backing: buffer_mod.DeviceBuffer = .{},
    head_scratch: buffer_mod.DeviceBuffer = .{},
    selection_scratch: buffer_mod.DeviceBuffer = .{}, // borrowed from the burst or the declared projection stage

    pub fn deinit(burst: *@This()) void {
        // Cancellation and encoding failures must retain the token bank
        // until every queued embedding consumer has finished.
        if (!burst.drained) burst.owner.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
        const cb = burst.owner.computeBackend();
        cb.free(burst.bank);
        releaseDeviceBuffer(burst.owner, &burst.metadata_backing);
        releaseDeviceBuffer(burst.owner, &burst.head_scratch);
        burst.* = undefined;
    }
    pub fn projectArgmax(burst: *@This(), hidden: CT, head: CT, step: usize) !void {
        if (step >= burst.steps) return error.InvalidShape;
        const self = burst.owner;
        const cb = self.computeBackend();
        const input = tensorFromCt(hidden);
        const weight = tensorFromCt(head);
        const fused = @import("../../../projection_top1_bf16.zig");
        if (!self.debug_cuda_graph_capture_active and !self.ctx.debug_graph_capture_active and
            self.fusedHeadAvailable(weight, burst.rows, burst.hidden, burst.vocab) and !input.strict_resident_training)
        {
            const layout = try fused.Scratch.forRows(burst.rows);
            // Both planes stay live through the finish kernel. Use one
            // admitted range and retain it through the whole burst.
            if (burst.head_scratch.ptr == 0) burst.head_scratch = allocDeviceBuffer(self, layout.bytes) catch .{};
            if (burst.head_scratch.ptr != 0) return burst.runFusedHead(input, weight, step, burst.head_scratch);
        }
        const logits = try cb.linearNoBias(hidden, head, burst.rows, burst.hidden, burst.vocab);
        defer cb.free(logits);
        try burst.argmax(logits, step);
    }
    pub fn runFusedHead(burst: *@This(), input: *const CudaTensor, weight: *const CudaTensor, step: usize, backing: buffer_mod.DeviceBuffer) !void {
        const self = burst.owner;
        const fused = @import("../../../projection_top1_bf16.zig");
        if (step >= burst.steps or input.strict_resident_training or !self.fusedHeadAvailable(weight, burst.rows, burst.hidden, burst.vocab)) return error.InvalidExecutionPlan;
        try ensureF32(input);
        try ensureCount(input, try checkedMul(burst.rows, burst.hidden));
        try ensureCount(weight, try checkedMul(burst.hidden, burst.vocab));
        const layout = try fused.Scratch.forRows(burst.rows);
        const scratch = try layout.bind(backing);
        const bytes = burst.rows * @sizeOf(u32);
        const output = try tensorFromCt(burst.bank).buffer.borrowRange(step * bytes, bytes);
        const request = fused.Request{ .input = input.buffer, .weight = weight.buffer, .partial = scratch.partial, .indices = scratch.indices, .suppress = burst.suppress, .output = output, .rows = burst.rows, .hidden = burst.hidden, .suppress_count = burst.suppress_count };
        burst.drained = false;
        try self.lighton.head.run(&self.ctx, request);
        self.stats.launch_argmax += 1;
    }

    pub fn argmax(burst: *@This(), logits: CT, step: usize) !void {
        return burst.argmaxRange(logits, step, 0, burst.rows);
    }
    pub fn argmaxRange(burst: *@This(), logits: CT, step: usize, first: usize, rows: usize) !void {
        if (step >= burst.steps or first > burst.rows or rows > burst.rows - first) return error.InvalidShape;
        const self = burst.owner;
        const input = tensorFromCt(logits);
        try ensureF32(input);
        try ensureCount(input, try checkedMul(rows, burst.vocab));
        const bank = tensorFromCt(burst.bank).buffer;
        const bytes = try checkedMul(rows, @sizeOf(u32));
        const output = buffer_mod.DeviceBuffer{ .ptr = bank.ptr + (step * burst.rows + first) * @sizeOf(u32), .len = bytes };
        burst.drained = false;
        const launched = try self.submitRowArgmax(output, input.buffer, 0, rows, burst.vocab, burst.suppress, burst.suppress_count, burst.selection_scratch);
        if (!launched) return error.UnsupportedOperation;
        self.stats.launch_argmax += 1;
    }
    pub fn embedding(burst: *@This(), step: usize) !CT {
        return burst.embeddingWithDestination(step, null);
    }
    pub fn embeddingWithDestination(burst: *@This(), step: usize, destination: ?CT) !CT {
        if (step >= burst.steps) return error.InvalidShape;
        var ids = tensorFromCt(burst.bank).*;
        const bytes = try checkedMul(burst.rows, @sizeOf(u32));
        ids.buffer = .{ .ptr = ids.buffer.ptr + step * bytes, .len = bytes };
        ids.elem_count = burst.rows;
        var shape = [_]i64{@intCast(burst.rows)};
        ids.shape = &shape;
        burst.drained = false;
        // The descriptor is borrowed only for this launch. The bank and
        // immutable model embedding outlive every consumer on this stream.
        return (try embeddingLookupTensorScaledCommon(burst.owner, burst.embedding_weight, @ptrCast(&ids), burst.rows, burst.hidden, 1.0, destination)) orelse error.UnsupportedOperation;
    }
    pub fn beginRead(burst: *@This(), count: usize) !?@import("../../../burst_readback.zig").Pending {
        if (count != try checkedMul(burst.steps, burst.rows)) return error.InvalidShape;
        const self = burst.owner;
        if (self.capability_profile != .lightonocr3 or cudaPinnedScalarDownloadsDisabled() or
            self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active) return null;
        const source = tensorFromCt(burst.bank).buffer;
        const bytes = try checkedMul(count, @sizeOf(u32));
        const pending = if (self.ctx.video_cache_budget.admission != null)
            if (try self.acquireBurstReadbackSlot()) |slot| try slot.beginPrepared(&self.ctx, source, bytes) else null
        else
            try self.lighton.burst_readback.beginUnadmitted(&self.ctx, source, bytes);
        if (pending != null) {
            if (burst.steps == 1) self.lighton.packed_async_downloads += 1 else self.lighton.async_burst_downloads += 1;
            self.stats.d2h_bytes += count * @sizeOf(u32);
        }
        return pending;
    }
    pub fn noteReadCompleted(burst: *@This(), before_launches: usize) void {
        burst.drained = true;
        if (burst.owner.ctx.stats.kernel_launches > before_launches) {
            if (burst.steps == 1) burst.owner.lighton.packed_async_interleavings += 1 else burst.owner.lighton.async_burst_interleavings += 1;
        }
    }
    pub fn read(burst: *@This(), output: []u32) !void {
        if (output.len != try checkedMul(burst.steps, burst.rows)) return error.InvalidShape;
        try copyToHostTrackedAndSync(burst.owner, tensorFromCt(burst.bank).buffer, std.mem.sliceAsBytes(output));
        if (burst.steps == 1) burst.owner.lighton.packed_sync_downloads += 1;
        burst.drained = true;
    }
    pub fn noteCompleted(burst: *const @This()) void {
        burst.owner.lighton.cuda_burst_calls += 1;
        burst.owner.lighton.cuda_burst_extra_steps += burst.steps - 1;
        burst.owner.lighton.cuda_burst_extra_rows += (burst.steps - 1) * burst.rows;
        burst.owner.lighton.cuda_burst_max_width = @max(burst.owner.lighton.cuda_burst_max_width, burst.steps);
    }
};

pub fn beginLightOnTokenBurst(cb: *const ops.ComputeBackend, embedding_weight: CT, rows: usize, steps: usize, hidden: usize, vocab: usize, suppress_ids: []const i32) !?LightOnTokenBurst {
    if (comptime !cuda_enabled) return null;
    if (!cb.isDirect(.cuda)) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    if (self.capability_profile != .lightonocr3 or self.lazy_host_store != null or self.resident_training_cache or
        self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active or
        !lightOnDevice(self).tensorCores() or
        rows == 0 or rows > 128 or steps == 0 or steps > 8 or (hidden != 1024 and hidden != 2560) or
        vocab == 0 or vocab > std.math.maxInt(i32) or
        self.kernels.embedding_lookup_i32_bf16_weight_f32 == null or
        (if (suppress_ids.len == 0) self.kernels.argmax_rows_f32 == null else self.kernels.argmax_rows_suppress_f32 == null)) return null;
    const weight = tensorFromCt(embedding_weight);
    if (weight.dtype != .bf16 or weight.quant_type != null or !isImmutableResidentWeight(self, weight)) return null;
    try ensureCount(weight, try checkedMul(hidden, vocab));
    const token_count = try checkedMul(rows, steps);
    const token_bytes = try checkedMul(token_count, @sizeOf(u32));
    const suppression_bytes = try checkedMul(suppress_ids.len, @sizeOf(i32));
    // Token output and immutable suppression IDs stay live for the same
    // burst. Give them disjoint views of one admitted allocation.
    const storage = try self.allocRowSelectionBank(try checkedAdd(token_bytes, suppression_bytes), rows, vocab, suppress_ids.len, allocDeviceBuffer);
    var metadata = storage.storage;
    errdefer releaseDeviceBuffer(self, &metadata);
    const tokens = try metadata.borrowRange(0, token_bytes);
    const suppression: buffer_mod.DeviceBuffer = if (suppression_bytes != 0) try metadata.borrowRange(token_bytes, suppression_bytes) else .{};
    const shape = try allocShape2(self.allocator, steps, rows);
    errdefer self.allocator.free(shape);
    errdefer self.ctx.synchronize() catch {};
    if (suppression_bytes != 0) try copyFromHostTracked(self, suppression, std.mem.sliceAsBytes(suppress_ids));
    const bank = try createTensorWithDType(self, tokens, shape, token_count, .i32);
    tensorFromCt(bank).owns_buffer = false;
    return .{ .owner = self, .bank = bank, .metadata_backing = metadata, .selection_scratch = storage.partials, .embedding_weight = embedding_weight, .suppress = suppression, .suppress_count = suppress_ids.len, .rows = rows, .steps = steps, .hidden = hidden, .vocab = vocab };
}

pub fn lightOnAttentionInputs(cb: *const ops.ComputeBackend, query_gate: CT, key: CT, query_weight: CT, key_weight: CT, positions: []const u32, rows: usize, query_heads: usize, key_heads: usize) !?LightOnAttentionInputs {
    const InputLayout = @import("../../../bounded_decode_graph.zig").AttentionInputs;
    if (!lightOnProjectionResidualEnabled(cb) or rows == 0 or rows > 8192 or
        !InputLayout.supports(query_heads, key_heads, 256)) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    if (positions.len != rows * 3) return error.InvalidShape;
    const inputs = [_]*const CudaTensor{ tensorFromCt(query_gate), tensorFromCt(key), tensorFromCt(query_weight), tensorFromCt(key_weight) };
    const counts = [_]usize{ rows * query_heads * 512, rows * key_heads * 256, 256, 256 };
    for (inputs, counts) |input, count| {
        if (input.strict_resident_training or input.dtype != .f32 or input.quant_type != null) return null;
        try ensureCount(input, count);
        if (input.buffer.ptr == 0 or input.buffer.len < count * 4) return error.InvalidShape;
    }
    // Reuse the existing admitted position cache (or graph-owned positions).
    // A declined cache uses the ordinary unfused path without new storage.
    const position_buffer = (try cachedLightOnMropePositions(self, positions)) orelse return null;
    const q_count = rows * query_heads * 256;
    const k_count = rows * key_heads * 256;
    const destinations = if (self.bounded_decode_graph.active)
        try self.bounded_decode_graph.bindAttentionInputs(try InputLayout.init(rows, query_heads, key_heads, 256))
    else
        null;
    const query = try self.allocLightOnF32Tensor(rows, query_heads * 256, if (destinations) |value| value[0] else null);
    errdefer cb.free(query);
    const output_key = try self.allocLightOnF32Tensor(rows, key_heads * 256, if (destinations) |value| value[1] else null);
    errdefer cb.free(output_key);
    const gate = try self.allocLightOnF32Tensor(rows, query_heads * 256, if (destinations) |value| value[2] else null);
    errdefer cb.free(gate);
    errdefer self.ctx.synchronize() catch {};
    try self.lighton.attention_inputs.run(&self.ctx, .{
        .query_gate = inputs[0].buffer,
        .key = inputs[1].buffer,
        .query_weight = inputs[2].buffer,
        .key_weight = inputs[3].buffer,
        .positions = position_buffer,
        .query_out = tensorFromCt(query).buffer,
        .key_out = tensorFromCt(output_key).buffer,
        .gate_out = tensorFromCt(gate).buffer,
        .rows = rows,
        .query_heads = query_heads,
        .key_heads = key_heads,
        .theta = 10000000,
        .frequency_scale = 1,
        .epsilon = 1e-6,
    });
    std.debug.assert(tensorFromCt(query).elem_count == q_count and tensorFromCt(output_key).elem_count == k_count);
    return .{ .query = query, .key = output_key, .gate = gate };
}

/// Fuse only the F32 attention output projection's final residual add.
/// The existing norm, BF16 GEMM input and recurrent/KV state are unchanged.
pub fn lightOnProjectionResidual(cb: *const ops.ComputeBackend, input_ct: CT, weight_ct: CT, residual_ct: CT, rows: usize, in_dim: usize, hidden: usize) !?CT {
    if (!lightOnProjectionResidualEnabled(cb) or rows == 0 or rows > 8192 or
        !((hidden == 1024 and in_dim == 2048) or (hidden == 2560 and in_dim == 4096))) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    const input = tensorFromCt(input_ct);
    const weight = tensorFromCt(weight_ct);
    const residual = tensorFromCt(residual_ct);
    if (weight.dtype != .bf16 or weight.quant_type != null or input.strict_resident_training or
        weight.strict_resident_training or residual.strict_resident_training) return null;
    try ensureF32(input);
    try ensureF32(residual);
    try ensureCount(input, try checkedMul(rows, in_dim));
    try ensureCount(weight, try checkedMul(hidden, in_dim));
    try ensureCount(residual, try checkedMul(rows, hidden));
    if (input.buffer.ptr == 0 or weight.buffer.ptr == 0 or residual.buffer.ptr == 0 or
        input.buffer.len < try checkedMul(try checkedMul(rows, in_dim), 4) or
        weight.buffer.len < try checkedMul(try checkedMul(hidden, in_dim), 2) or
        residual.buffer.len < try checkedMul(try checkedMul(rows, hidden), 4)) return error.InvalidShape;
    const staged = (try stageBf16ActivationForCublasLt(self, input, rows, in_dim)) orelse return null;
    const count = try checkedMul(rows, hidden);
    const bytes = try checkedMul(count, @sizeOf(f32));
    const destination = if (self.bounded_decode_graph.active) try self.bounded_decode_graph.bindAttentionResidual(bytes) else null;
    if (destination) |output| {
        const regions = [_]buffer_mod.DeviceBuffer{ input.buffer, staged, weight.buffer, residual.buffer, output };
        try buffer_mod.validateRegions(5, regions, .{ input.buffer.len, staged.len, weight.buffer.len, bytes, bytes }, .{ 4, 2, 2, 4, 4 }, 4);
    }
    var output = try OwnedF32Output.fromOwnedShapeDestination(self, try allocShape2(self.allocator, rows, hidden), count, bytes, destination);
    defer output.deinit();
    errdefer self.ctx.synchronize() catch {};
    var operation_profile = beginOperationProfile(self, .attention_output, .bf16_projection, rows);
    defer if (operation_profile) |*scope| scope.end();
    try self.cublaslt.?.matmulBf16WeightResidualF32Out(&self.ctx, output.buffer, staged, weight.buffer, residual.buffer, cublasLtWorkspace(self), rows, in_dim, hidden);
    self.stats.bf16_cublaslt_linear_calls += 1;
    self.lighton.projection_residual_calls += 1;
    return output.intoTensor();
}

/// Keep layer-norm output compact until the existing QKV GEMM. The
/// projection, bias, residual and downstream attention retain F32 policy.
pub fn lightOnVisionNormQkv(cb: *const ops.ComputeBackend, input_ct: CT, weights: [4]CT, rows: usize, dim: usize, eps: f32) !?CT {
    if (!cb.isDirect(.cuda)) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    if (!self.lightOnVisionQkvEnabled() or
        self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active or
        self.resident_training_cache or self.lazy_host_store != null or self.lighton.bf16_projection_outputs or
        (dim != 768 and dim != 1024) or rows < 256 or rows > 65536 or
        !cudaCublasLtEnabled() or self.cublaslt == null or self.cublaslt_bf16_tuning_profile != .off) return null;
    if (!std.math.isFinite(eps) or eps <= 0) return error.InvalidTensorShape;
    const input = tensorFromCt(input_ct);
    if (input.strict_resident_training) return null;
    try ensureF32(input);
    try ensureCount(input, try checkedMul(rows, dim));
    const tensors = [_]*const CudaTensor{ tensorFromCt(weights[0]), tensorFromCt(weights[1]), tensorFromCt(weights[2]), tensorFromCt(weights[3]) };
    const counts = [_]usize{ dim, dim, 3 * dim * dim, 3 * dim };
    for (tensors, counts, 0..) |tensor, count, i| {
        if (tensor.strict_resident_training) return null;
        if (i == 2) {
            if (tensor.quant_type != null or tensor.dtype != .bf16) return null;
        } else try ensureF32(tensor);
        try ensureCount(tensor, count);
    }
    try self.lighton.vision_fused.init(&self.ctx);
    var normalized = try allocOperationScratch(self, try checkedMul(try checkedMul(rows, dim), 2));
    defer releaseDeviceBuffer(self, &normalized);
    var output = try OwnedF32Output.alloc2(self, rows, 3 * dim, try checkedMul(rows, 3 * dim));
    defer output.deinit();
    var projection = self.cublaslt.?.preflightUntunedDense(&self.ctx, .{ .precision = .bf16, .with_bias = true, .rows = rows, .in_dim = dim, .out_dim = 3 * dim }, .{ .dst = output.buffer, .input = normalized, .weight = tensors[2].buffer, .bias = tensors[3].buffer, .workspace = cublasLtWorkspace(self) }) catch |err| switch (err) {
        error.CublasLtUnsupported => return null,
        else => return err,
    };
    defer projection.deinit();
    errdefer self.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
    try self.lighton.vision_fused.norm(&self.ctx, .{ normalized.ptr, input.buffer.ptr, tensors[0].buffer.ptr, tensors[1].buffer.ptr }, @intCast(rows), @intCast(dim), eps);
    try projection.submit(&self.ctx);
    self.stats.launch_norm += 1;
    self.stats.launch_norm_layer += 1;
    self.stats.launch_linear += 1;
    self.stats.bf16_cublaslt_linear_calls += 1;
    self.lighton.vision_norm_qkv_calls += 1;
    self.lighton.vision_bias_epilogue_calls += 1;
    return output.intoTensor();
}

pub fn lightOnVisionMlp(cb: *const ops.ComputeBackend, input_ct: CT, weights: [6]CT, rows: usize, dim: usize, hidden: usize, eps: f32) !?CT {
    if (comptime !cuda_enabled) return null;
    if (!cb.isDirect(.cuda)) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    if (!self.lightOnVisionMlpEnabled() or
        self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active or rows == 0 or rows > 65536 or
        !((dim == 768 and hidden == 3072) or (dim == 1024 and hidden == 4096)) or
        !cudaCublasLtEnabled() or self.cublaslt == null or self.cublaslt_bf16_tuning_profile != .off) return null;
    if (!std.math.isFinite(eps) or eps <= 0) return error.InvalidTensorShape;
    const input = tensorFromCt(input_ct);
    try ensureF32(input);
    const count = try checkedMul(rows, dim);
    const wide = try checkedMul(rows, hidden);
    try ensureCount(input, count);
    const tensors = [6]*const CudaTensor{ tensorFromCt(weights[0]), tensorFromCt(weights[1]), tensorFromCt(weights[2]), tensorFromCt(weights[3]), tensorFromCt(weights[4]), tensorFromCt(weights[5]) };
    const counts = [_]usize{ dim, dim, hidden * dim, hidden, dim * hidden, dim };
    for (tensors, counts, 0..) |tensor, n, i| {
        if (i == 2 or i == 4) {
            if (tensor.quant_type != null or tensor.dtype != .bf16) return null;
        } else try ensureF32(tensor);
        try ensureCount(tensor, n);
    }
    try self.lighton.vision_fused.init(&self.ctx);
    const epilogue = @import("../../../projection_epilogues_bf16.zig");
    const fused_up = epilogue.supported(self.ctx.info.compute_major, self.ctx.info.compute_minor, rows, dim, hidden);
    const fused_down = epilogue.supportedDown(self.ctx.info.compute_major, self.ctx.info.compute_minor, rows, dim, hidden, false);
    const layout = try @import("../../../dense_ffn_workspace.zig").GeluWorkspace.init(count, wide, fused_up, false);
    var scratch = try allocOperationScratch(self, layout.bytes);
    defer releaseDeviceBuffer(self, &scratch);
    const normalized = try layout.normalized.view(scratch);
    const activated = try layout.activated.view(scratch);
    const projected = try layout.projected.view(scratch);
    var output = try OwnedF32Output.alloc2(self, rows, dim, count);
    defer output.deinit();
    const dst = output.buffer;
    const blas = &self.cublaslt.?;
    const workspace = cublasLtWorkspace(self);
    var up = if (fused_up) null else blas.preflightUntunedDense(&self.ctx, .{ .precision = .bf16, .rows = rows, .in_dim = dim, .out_dim = hidden }, .{ .dst = projected, .input = normalized, .weight = tensors[2].buffer, .workspace = workspace }) catch |err| switch (err) {
        error.CublasLtUnsupported => return null,
        else => return err,
    };
    defer if (up) |*plan| plan.deinit();
    var down = if (fused_down) null else blas.preflightUntunedDense(&self.ctx, .{ .precision = .bf16, .rows = rows, .in_dim = hidden, .out_dim = dim }, .{ .dst = dst, .input = activated, .weight = tensors[4].buffer, .workspace = workspace }) catch |err| switch (err) {
        error.CublasLtUnsupported => return null,
        else => return err,
    };
    defer if (down) |*plan| plan.deinit();
    // All optional vendor selections precede submission. After norm the
    // original arithmetic either finishes once or propagates its error.
    errdefer self.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
    try self.lighton.vision_fused.norm(&self.ctx, .{ normalized.ptr, input.buffer.ptr, tensors[0].buffer.ptr, tensors[1].buffer.ptr }, @intCast(rows), @intCast(dim), eps);
    if (up) |*plan| {
        try plan.submit(&self.ctx);
        try self.lighton.vision_fused.gelu(&self.ctx, .{ activated.ptr, projected.ptr, tensors[3].buffer.ptr }, @intCast(wide), @intCast(hidden));
    } else {
        try self.lighton.vision_up.run(&self.ctx, .{ .input = normalized, .weight = tensors[2].buffer, .bias = tensors[3].buffer, .output = activated, .rows = rows, .hidden = dim, .wide = hidden, .round_before_gelu = false });
    }
    if (down) |*plan| {
        try plan.submit(&self.ctx);
        try self.lighton.vision_fused.residual(&self.ctx, .{ dst.ptr, dst.ptr, tensors[5].buffer.ptr, input.buffer.ptr }, @intCast(count), @intCast(dim));
    } else {
        try self.lighton.vision_down.run(&self.ctx, .{ .input = activated, .weight = tensors[4].buffer, .bias = tensors[5].buffer, .residual = input.buffer, .output = dst, .rows = rows, .hidden = dim, .wide = hidden, .bf16_io = false });
    }
    self.lighton.vision_fused.calls += 1;
    return output.intoTensor();
}

/// Immutable BF16 checkpoint-row concatenation, one input cast/GEMM and
/// four FP32 outputs. A singleton directly retains its contiguous GEMM slices.
pub fn lightOnInputProjections(cb: *const ops.ComputeBackend, input_ct: CT, weights: [4]CT, rows: usize, hidden: usize, mixed_dim: usize, z_dim: usize, heads: usize) !?[4]CT {
    if (comptime !cuda_enabled) return null;
    if (!lightOnProjectionFusionEnabled(cb)) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    if (self.lazy_host_store != null or ((self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active) and !lightOnOwnedDecodeCapture(self)) or
        !lightOnDevice(self).portableKernels() or
        rows == 0 or rows > 8192 or !inputProjectionGeometry(hidden, mixed_dim, z_dim, heads) or
        !cudaCublasLtEnabled() or self.cublaslt == null) return null;
    if (self.derived_weights_retiring) return null;
    const input = tensorFromCt(input_ct);
    try ensureF32(input);
    try ensureCount(input, try checkedMul(rows, hidden));
    const widths = [4]usize{ mixed_dim, z_dim, heads, heads };
    var sources: [4]driver_mod.CUdeviceptr = undefined;
    for (weights, widths, 0..) |ct, width, i| {
        const weight = tensorFromCt(ct);
        if (weight.quant_type != null or weight.dtype != .bf16) return null;
        try ensureCount(weight, try checkedMul(width, hidden));
        if (weight.buffer.len < try checkedMul(weight.elem_count, 2)) return error.InvalidShape;
        sources[i] = weight.buffer.ptr;
    }
    const total_width = mixed_dim + z_dim + 2 * heads;
    const key = LightOnProjectionKey{ .sources = sources, .hidden = hidden, .width = total_width };
    const combined_owner = self.lighton.projection_cache.get(key) orelse create: {
        if (self.lighton.projection_cache.count() >= 32) return null;
        const request: CacheFunding.DerivedWeight = .{ .kind = .input_projection, .sources = sources, .widths = widths, .hidden = hidden };
        var lease = (try self.acquireDerivedWeight(request)) orelse return null;
        defer lease.releaseAfterSdkDeath();
        try self.lighton.projection_cache.ensureUnusedCapacity(self.allocator, 1);
        const bytes = try request.bytes();
        var storage = buffer_mod.DeviceBuffer.alloc(&self.ctx, bytes) catch return null;
        errdefer {
            self.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
            _ = storage.freeChecked(&self.ctx) catch platform.inference_process_supervisor.restartWorker();
        }
        var offset: usize = 0;
        for (weights, widths) |ct, width| {
            const n = width * hidden * 2;
            try copyFromDeviceTracked(self, .{ .ptr = storage.ptr + offset, .len = n }, tensorFromCt(ct).buffer, n);
            offset += n;
        }
        const owner: DerivedWeightStorage = .{ .buffer = storage, .quota = lease.publishQuota() };
        self.lockConstantMetadata();
        self.lighton.projection_cache.putAssumeCapacity(key, owner);
        self.unlockConstantMetadata();
        break :create owner;
    };
    const combined = combined_owner.buffer;
    const activation = (try acquireBf16ActivationForCublasLt(self, input, rows, hidden, rows)) orelse return null;
    const staged = activation.buffer;
    const count = try checkedMul(rows, total_width);
    const joined_bytes = try checkedMul(count, @sizeOf(f32));
    const owner = &self.bounded_decode_graph;
    const assigned = owner.active and rows == owner.rows and hidden == owner.hidden;
    const destination = if (assigned) try owner.bindJoinedRecurrentProjection(joined_bytes) else null;
    var assigned_outputs: [4]?buffer_mod.DeviceBuffer = @splat(null);
    if (assigned) {
        for (widths, &assigned_outputs, 0..) |width, *output_destination, index| {
            const bytes = try checkedMul(try checkedMul(rows, width), @sizeOf(f32));
            output_destination.* = try owner.bindRecurrentProjection(@fromBackingInt(@intCast(index)), bytes);
        }
    }
    if (destination) |dst| {
        // The joined result is written before splitting into the four
        // projections, while staged activations and packed weights are live.
        const regions = [_]buffer_mod.DeviceBuffer{
            staged,
            combined,
            dst,
            assigned_outputs[0] orelse return error.InvalidExecutionPlan,
            assigned_outputs[1] orelse return error.InvalidExecutionPlan,
            assigned_outputs[2] orelse return error.InvalidExecutionPlan,
            assigned_outputs[3] orelse return error.InvalidExecutionPlan,
        };
        const needs = [_]usize{ staged.len, combined.len, joined_bytes, regions[3].len, regions[4].len, regions[5].len, regions[6].len };
        try buffer_mod.validateRegions(7, regions, needs, .{ 2, 2, 4, 4, 4, 4, 4 }, 2);
    }
    var joined = destination orelse try allocDeviceBuffer(self, joined_bytes);
    defer if (destination == null) releaseDeviceBuffer(self, &joined);
    try convertBf16ActivationForCublasLt(self, input, activation, rows);
    if (!try runCublasLtBf16Matmul(self, joined, staged, combined, cublasLtWorkspace(self), rows, hidden, total_width)) return null;
    self.stats.bf16_cublaslt_linear_calls += 1;
    errdefer self.ctx.synchronize() catch {};
    // The one-row GEMM already writes four contiguous output planes.
    // Each view keeps the joined device allocation alive independently.
    if (rows == 1 and !owner.active) {
        const parent_ct = parent: {
            const shape = try allocShape2(self.allocator, 1, total_width);
            errdefer self.allocator.free(shape);
            break :parent try createTensor(self, joined, shape, count);
        };
        joined = .{}; // ownership moved to the parent
        defer cb.free(parent_ct);
        const parent = tensorFromCt(parent_ct);
        var views: [4]CT = undefined;
        var ready: usize = 0;
        errdefer for (views[0..ready]) |view| cb.free(view);
        var offset: usize = 0;
        for (widths, &views) |width, *view| {
            const bytes = try checkedMul(width, @sizeOf(f32));
            const span = try parent.buffer.borrowRange(offset, bytes);
            const shape = try allocShape2(self.allocator, 1, width);
            errdefer self.allocator.free(shape);
            view.* = try makeRetainedTensorView(self, parent, span, shape, width);
            ready += 1;
            offset += bytes;
        }
        self.lighton.fused_projection_calls += 1;
        return views;
    }
    var outputs: [4]CT = undefined;
    var created: usize = 0;
    errdefer for (outputs[0..created]) |output| cb.free(output);
    for (widths, 0..) |width, i| {
        if (assigned) {
            const elements = try checkedMul(rows, width);
            const bytes = try checkedMul(elements, @sizeOf(f32));
            var output = try OwnedF32Output.fromOwnedShapeDestination(self, try allocShape2(self.allocator, rows, width), elements, bytes, assigned_outputs[i]);
            outputs[i] = output.intoTensor();
        } else {
            outputs[i] = (try cb.allocUninitF32Shape(&.{ @intCast(rows), @intCast(width) })).?;
        }
        created += 1;
    }
    try self.lighton.recurrent.init(&self.ctx);
    try self.lighton.recurrent.splitProjections(&self.ctx, .{ tensorFromCt(outputs[0]).buffer.ptr, tensorFromCt(outputs[1]).buffer.ptr, tensorFromCt(outputs[2]).buffer.ptr, tensorFromCt(outputs[3]).buffer.ptr, joined.ptr }, @intCast(count), @intCast(mixed_dim), @intCast(z_dim), @intCast(heads));
    if (destination) |span| owner.bound_recurrent_joined_projection_bytes = span.len;
    self.lighton.fused_projection_calls += 1;
    return outputs;
}

pub fn canBorrowLightOnRecurrentWeight(self: *CudaCompute, tensor: *const CudaTensor) bool {
    return self.lighton.shared_recurrent_weights_enabled and self.capability_profile == .lightonocr3 and
        self.lazy_host_store == null and !self.resident_training_cache and
        tensor.dtype == .f32 and isImmutableResidentWeight(self, tensor);
}

/// Pack a fresh pooled state without adding bytes or cache entries for
/// its views. Existing independent states retain their storage contract.
pub fn preparePackedLightOnRecurrentState(self: *CudaCompute, state: *@import("../../../gated_delta.zig").State, weights: [4]CT, weight_counts: [4]usize, channels: usize, vh: usize) !bool {
    if (state.packed_storage.ptr != 0 or state.history[0].ptr != 0 or state.history[1].ptr != 0 or state.recurrent.ptr != 0) return false;
    for (state.weights) |weight| if (weight.ptr != 0) return false;
    if (!lightOnStatePoolEnabled(self)) return false;
    const history_bytes = try checkedMul(channels, 4 * @sizeOf(f32));
    const recurrent_bytes = try checkedMul(try checkedMul(vh, 128 * 128), @sizeOf(f32));
    var bytes = try checkedAdd(try checkedMul(history_bytes, 2), recurrent_bytes);
    var borrowed: [4]bool = undefined;
    var sources: [4]driver_mod.CUdeviceptr = undefined;
    for (weights, weight_counts, &borrowed, &sources) |weight, count, *borrow, *source| {
        const tensor = tensorFromCt(weight);
        borrow.* = self.canBorrowLightOnRecurrentWeight(tensor);
        source.* = tensor.buffer.ptr;
        if (!borrow.*) bytes = try checkedAdd(bytes, try checkedMul(count, @sizeOf(f32)));
    }
    var storage = try allocLightOnStateBuffer(self, bytes);
    errdefer {
        // An accepted widening/copy must drain before a failed unpublished
        // owner can be freed. Failure never publishes partial descriptors.
        if (state.temporary_budget != null) {
            self.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
            _ = storage.freeChecked(&self.ctx) catch platform.inference_process_supervisor.restartWorker();
        } else {
            self.ctx.synchronize() catch {};
            storage.free(&self.ctx);
        }
    }
    const history = [_]buffer_mod.DeviceBuffer{
        .{ .ptr = storage.ptr, .len = history_bytes, .borrowed = true },
        .{ .ptr = storage.ptr + history_bytes, .len = history_bytes, .borrowed = true },
    };
    const recurrence = buffer_mod.DeviceBuffer{ .ptr = storage.ptr + 2 * history_bytes, .len = recurrent_bytes, .borrowed = true };
    var offset = 2 * history_bytes + recurrent_bytes;
    var snapshots: [4]buffer_mod.DeviceBuffer = undefined;
    var ownership: [4]bool = undefined;
    var borrow_count: usize = 0;
    for (weights, weight_counts, borrowed, &snapshots, &ownership) |weight, count, borrow, *snapshot, *owned| {
        const tensor = tensorFromCt(weight);
        owned.* = !borrow;
        if (borrow) {
            snapshot.* = tensor.buffer;
            borrow_count += 1;
            continue;
        }
        const weight_bytes = try checkedMul(count, @sizeOf(f32));
        snapshot.* = .{ .ptr = storage.ptr + offset, .len = weight_bytes, .borrowed = true };
        if (tensor.dtype == .f32) {
            try copyFromDeviceTracked(self, snapshot.*, tensor.buffer, weight_bytes);
        } else {
            try self.scalar_clamp_kernel.widen16Bit(&self.ctx, tensor.buffer.ptr, snapshot.ptr, count, tensor.dtype == .bf16);
        }
        offset += weight_bytes;
    }
    std.debug.assert(offset == storage.len);
    state.packed_storage = storage;
    state.history = history;
    state.recurrent = recurrence;
    state.weights = snapshots;
    state.owns_weights = ownership;
    state.weight_sources = sources;
    self.lighton.shared_recurrent_weight_borrows += borrow_count;
    self.lighton.packed_state_calls += 1;
    return true;
}

pub fn prepareLightOnRecurrentStateWithBudget(self: *CudaCompute, state: *@import("../../../gated_delta.zig").State, weights: [4]CT, weight_counts: [4]usize, kh: usize, vh: usize, pre_admitted: bool, budget: ?*@import("../../../../../execution/recurrent_state_admission.zig").Budget) !void {
    // Exact owner callback is installed even when optional pooling is off.
    state.release_context = self;
    state.release_buffer_with_cleanup = &recycleLightOnStateBufferWithCleanup;
    state.prepare_release_with_cleanup = &prepareLightOnStateReleaseWithCleanup;
    if (lightOnStatePoolEnabled(self)) {
        state.release_context = self;
        state.release_buffer = &recycleLightOnStateBuffer;
    }
    const channels = (2 * kh + vh) * 128;
    if (state.ctx == null) {
        // Pooled readers pre-admit the exact persistent envelope. Generic
        // generation acquires a separate lease for this additional GPU
        // state, retained until its physical buffers have been freed.
        if (!pre_admitted) {
            const layout = @import("../../../../../execution/recurrent_state_admission.zig").Layout{ .key_heads = kh, .value_heads = vh };
            if (budget) |prepared| {
                try prepared.acquire(@intFromPtr(self), layout);
                state.temporary_budget = prepared;
                // A borrowed invocation peak may return only after SDK
                // death or transfer to an independently FUNDED cache root.
                // Legacy admission==null alone is no such root witness.
                if (!self.ocr_retained_cache_quota.hasLease()) state.release_buffer = null;
            } else if (self.ctx.video_cache_budget.admission) |admission| {
                state.admission = try admission.controller.tryAcquire(.gpu, admission.limits, .{ .backend_scratch_bytes = try layout.bytes() }, admission.check_live_memory);
            }
        }
        state.ctx = &self.ctx;
        state.key_heads = kh;
        state.value_heads = vh;
    }
    if (try self.preparePackedLightOnRecurrentState(state, weights, weight_counts, channels, vh)) return;
    // Persistent state bypasses scratch arenas and oversized temporary reuse.
    // DeviceBuffer admission charges every physical allocation to this session.
    state.ctx = &self.ctx;
    state.key_heads = kh;
    state.value_heads = vh;
    for (&state.history) |*history| if (history.ptr == 0) {
        history.* = try allocLightOnStateBuffer(self, channels * 4 * 4);
    };
    if (state.recurrent.ptr == 0) state.recurrent = try allocLightOnStateBuffer(self, vh * 128 * 128 * 4);
    for (weights, weight_counts, 0..) |weight, count, i| {
        if (state.weights[i].ptr != 0) continue;
        const tensor = tensorFromCt(weight);
        // Resident scalar/vector weights are immutable and model-owned.
        // A page state cannot outlive this same model's CUDA context.
        if (self.canBorrowLightOnRecurrentWeight(tensor)) {
            state.weights[i] = tensor.buffer;
            state.owns_weights[i] = false;
            state.weight_sources[i] = tensor.buffer.ptr;
            self.lighton.shared_recurrent_weight_borrows += 1;
            continue;
        }
        var owned = try allocLightOnStateBuffer(self, count * 4);
        errdefer if (budget != null) {
            self.ctx.synchronize() catch platform.inference_process_supervisor.restartWorker();
            _ = owned.freeChecked(&self.ctx) catch platform.inference_process_supervisor.restartWorker();
        } else owned.free(&self.ctx);
        if (tensor.dtype == .f32) {
            try copyFromDeviceTracked(self, owned, tensor.buffer, count * 4);
        } else {
            try self.scalar_clamp_kernel.widen16Bit(&self.ctx, tensor.buffer.ptr, owned.ptr, count, tensor.dtype == .bf16);
        }
        state.weights[i] = owned;
        state.weight_sources[i] = tensor.buffer.ptr;
    }
}

pub fn lightOnCompactBf16FfnBlock(self: *CudaCompute, request: CudaCompute.DenseSiluFfnBlockRequest, input: *const CudaTensor, norm: *const CudaTensor, weights: [3]*const CudaTensor) !CT {
    const rows = request.rows;
    const hidden = request.hidden;
    const intermediate = request.intermediate;
    const narrow_count = try checkedMul(rows, hidden);
    const wide_count = try checkedMul(rows, intermediate);
    try self.lighton.activation.init(&self.ctx);
    const layout = try CudaCompute.DenseFfnProgram.Layout.initCompact(rows, hidden, intermediate);
    const assigned = if (self.bounded_decode_graph.active) try self.bounded_decode_graph.bindFfnScratch(layout) else null;
    const capture = if (assigned == null and self.execution_scope != null) try SourceLinearTemporary.preflightCapture(self) else false;
    const output = try denseFfnOutput(self, input, norm, weights, layout, assigned != null);
    errdefer freeTensor(self, output);
    var temporary: ?SourceLinearTemporary = if (assigned == null) try SourceLinearTemporary.acquireCachedOrDeclared(self, layout.scratch_bytes, capture) else null;
    defer if (temporary) |*storage| storage.deinit(self);
    const scratch = assigned orelse temporary.?.bank;
    if (assigned != null) try validateFfnScratch(scratch, input, norm, weights);
    // The initial BF16 normalization dies after both projections. Gate and
    // up die after SiLU, so the down projection can write over the gate.
    const normalized = try scratch.borrowRange(0, narrow_count * @sizeOf(u16));
    const activated = try scratch.borrowRange(0, wide_count * @sizeOf(u16));
    const gate = try scratch.borrowRange(layout.gate_offset, wide_count * @sizeOf(u16));
    const up = try scratch.borrowRange(layout.up_offset, wide_count * @sizeOf(u16));
    const projected = try scratch.borrowRange(layout.gate_offset, narrow_count * @sizeOf(u16));
    errdefer self.ctx.synchronize() catch {};
    try self.lighton.activation.runRms(&self.ctx, .{ normalized.ptr, input.buffer.ptr, norm.buffer.ptr }, @intCast(rows), @intCast(hidden), request.eps, if (std.math.approxEqAbs(f32, request.weight_offset, 0, 1e-6)) 0 else request.weight_offset);
    self.stats.launch_norm += 1;
    self.stats.launch_norm_rms += 1;
    const blas = &self.cublaslt.?;
    const workspace = cublasLtWorkspace(self);
    _ = try blas.matmulBf16WeightBf16OutWithTuning(&self.ctx, gate, normalized, weights[0].buffer, workspace, rows, hidden, intermediate, .{});
    _ = try blas.matmulBf16WeightBf16OutWithTuning(&self.ctx, up, normalized, weights[1].buffer, workspace, rows, hidden, intermediate, .{});
    try self.lighton.activation.runSeparateBf16Inputs(&self.ctx, .{ activated.ptr, gate.ptr, up.ptr }, @intCast(wide_count));
    _ = try blas.matmulBf16WeightBf16OutWithTuning(&self.ctx, projected, activated, weights[2].buffer, workspace, rows, intermediate, hidden, .{});
    try self.lighton.activation.runBf16Residual(&self.ctx, .{ tensorFromCt(output).buffer.ptr, projected.ptr, input.buffer.ptr }, @intCast(narrow_count));
    self.stats.launch_elementwise += 2;
    self.stats.bf16_cublaslt_linear_calls += 3;
    self.stats.bf16_decode_output_calls += 3;
    return output;
}

fn lightOnFfnBf16Down(self: *CudaCompute, sources: LightOnActivationSources, down: *const CudaTensor, rows: usize, hidden: usize, intermediate: usize, activated: buffer_mod.DeviceBuffer, destination: ?buffer_mod.DeviceBuffer) !CT {
    try self.lighton.activation.init(&self.ctx);
    const count = try checkedMul(rows, hidden);
    const bytes = try checkedMul(count, @sizeOf(f32));
    var output = try OwnedF32Output.fromOwnedShapeDestination(self, try allocShape2(self.allocator, rows, hidden), count, bytes, destination);
    defer output.deinit();
    errdefer self.ctx.synchronize() catch {};
    try runDenseFfnDown(self, sources, down, rows, hidden, intermediate, null, activated, output.buffer, null);
    return output.intoTensor();
}

pub fn lightOnGatedFfnNoBias(ctx: *anyopaque, request: *const ops.GatedFfnNoBiasRequest) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (self.glide.cuda) return glideGatedFfnNoBias(self, request);
    if (request.pre_norm_weight != null) return null;
    if ((!self.lighton.fused_ffn and !self.lighton.ffn_bf16_inputs) or self.capability_profile != .lightonocr3 or
        self.lazy_host_store != null or // Paired source addresses must remain immutable.
        !lightOnDevice(self).portableKernels() or
        request.rows == 0 or request.rows > 8192 or request.activation != .silu or
        ((self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active) and !lightOnOwnedDecodeCapture(self))) return null;
    if (self.derived_weights_retiring) return null;
    const rows = request.rows;
    const hidden = request.hidden_size;
    const intermediate = request.intermediate_size;
    if (!CudaCompute.gateUpGeometry(hidden, intermediate)) return null;
    const input = tensorFromCt(request.input);
    try ensureF32(input);
    try ensureCount(input, try checkedMul(rows, hidden));
    const gate = tensorFromCt(request.gate_weight);
    const up = tensorFromCt(request.up_weight);
    const down = tensorFromCt(request.down_weight);
    const weight_count = try checkedMul(hidden, intermediate);
    for ([_]*const CudaTensor{ gate, up, down }) |weight| {
        if (weight.quant_type != null or weight.dtype != .bf16) return null;
        try ensureCount(weight, weight_count);
        if (weight.buffer.len < try checkedMul(weight_count, 2)) return error.InvalidShape;
    }
    if (!cudaCublasLtEnabled() or self.cublaslt == null or
        (!self.lighton.ffn_bf16_inputs and self.kernels.activation_multiply_fused_gate_up_f32 == null)) return null;
    if (self.lighton.ffn_bf16_inputs and (self.resident_training_cache or input.strict_resident_training or
        gate.strict_resident_training or up.strict_resident_training or down.strict_resident_training)) return null;
    if (self.lighton.ffn_bf16_inputs and !self.lighton.fused_ffn) {
        // Keep independent checkpoint projections without retaining another
        // gate/up weight copy. Both GEMMs consume the same staged input.
        const staged = (try stageBf16ActivationForCublasLt(self, input, rows, hidden)) orelse return null;
        const bytes = try checkedMul(try checkedMul(rows, intermediate), 4);
        const layout = try CudaCompute.DenseFfnProgram.Layout.init(rows, hidden, intermediate, 0);
        const assigned = try self.bounded_decode_graph.bindGateUp(rows, hidden, layout.scratch_bytes, &.{ input.buffer, staged, gate.buffer, up.buffer, down.buffer });
        var scratch = if (assigned) |storage| storage.scratch else try allocOperationScratch(self, layout.scratch_bytes);
        defer if (assigned == null) releaseDeviceBuffer(self, &scratch);
        const gate_values = try scratch.borrowRange(layout.gate_offset, bytes);
        const up_values = try scratch.borrowRange(layout.up_offset, bytes);
        const activated = try scratch.borrowRange(0, bytes / 2);
        errdefer self.ctx.synchronize() catch {};
        const workspace = cublasLtWorkspace(self);
        if (!try runCublasLtBf16Matmul(self, gate_values, staged, gate.buffer, workspace, rows, hidden, intermediate) or
            !try runCublasLtBf16Matmul(self, up_values, staged, up.buffer, workspace, rows, hidden, intermediate)) return error.CublasLtError;
        self.stats.bf16_cublaslt_linear_calls += 2;
        const output = try lightOnFfnBf16Down(self, .{ .separate = .{ .gate = gate_values, .up = up_values } }, down, rows, hidden, intermediate, activated, if (assigned) |storage| storage.output else null);
        self.lighton.fused_ffn_calls += 1;
        return output;
    }
    const pair = (try packedBf16GateUpWeight(self, gate, up, hidden, intermediate)) orelse return null;
    const staged = (try stageBf16ActivationForCublasLt(self, input, rows, hidden)) orelse return null;
    const two_intermediate = try checkedMul(intermediate, 2);
    const mode: @import("../../../dense_ffn_workspace.zig").GateUp = if (self.lighton.ffn_bf16_inputs) .joined_bf16 else .joined_f32;
    const layout = try mode.joined(rows, intermediate);
    const activation_bytes = layout.activation.bytes;
    const assigned = try self.bounded_decode_graph.bindGateUp(rows, hidden, layout.bytes, &.{ input.buffer, staged, pair, down.buffer });
    var scratch = if (assigned) |storage| storage.scratch else try allocOperationScratch(self, layout.bytes);
    defer if (assigned == null) releaseDeviceBuffer(self, &scratch);
    const projected = try scratch.borrowRange(0, layout.projection);
    if (!try runCublasLtBf16Matmul(self, projected, staged, pair, cublasLtWorkspace(self), rows, hidden, two_intermediate)) return null;
    self.stats.bf16_cublaslt_linear_calls += 1;
    const activation = try scratch.borrowRange(layout.activation.offset, activation_bytes);
    if (self.lighton.ffn_bf16_inputs) {
        const output = try lightOnFfnBf16Down(self, .{ .joined = projected }, down, rows, hidden, intermediate, activation, if (assigned) |storage| storage.output else null);
        self.lighton.fused_ffn_calls += 1;
        return output;
    }
    const cb = self.computeBackend();
    const activation_shape = try allocShape2(self.allocator, rows, intermediate);
    var activation_view = try OwnedF32Output.fromOwnedShapeDestination(self, activation_shape, rows * intermediate, activation_bytes, activation);
    defer activation_view.deinit();
    const activated = activation_view.intoTensor();
    defer cb.free(activated);
    try self.kernels.launchActivationMultiplyFusedGateUpF32(&self.ctx, tensorFromCt(activated).buffer, projected, rows, intermediate, @backingInt(request.activation));
    self.stats.launch_elementwise += 1;
    const destination: ?buffer_mod.DeviceBuffer = if (assigned) |storage| storage.output else null;
    const output = if (destination != null)
        try cb.observeBackendEntry(.linear_no_bias, &linearNoBiasWithDestination, .{ self, activated, request.down_weight, rows, intermediate, hidden, false, destination })
    else
        try cb.linearNoBias(activated, request.down_weight, rows, intermediate, hidden);
    self.lighton.fused_ffn_calls += 1;
    return output;
}

/// Persistent state uses only exact ordinary-cache allocations. It must never
/// bind a frame arena or an oversized scratch buffer to a per-page lease.
fn lightOnStatePoolEnabled(self: *const CudaCompute) bool {
    return self.lighton.state_pool_enabled and self.capability_profile == .lightonocr3 and
        self.lazy_host_store == null and !self.resident_training_cache and
        !self.debug_cuda_graph_capture_active and !self.ctx.debug_graph_capture_active and
        cudaTempCacheBudgetBytes(self) != 0 and
        (self.ctx.video_cache_budget.admission == null or self.ocr_retained_cache_quota.hasLease());
}

fn allocLightOnStateBuffer(self: *CudaCompute, len: usize) !buffer_mod.DeviceBuffer {
    if (!lightOnStatePoolEnabled(self)) return buffer_mod.DeviceBuffer.alloc(&self.ctx, len);
    {
        while (!self.temp_buffer_mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.temp_buffer_mutex.unlock();
        for (self.temp_buffers.buffers.items, 0..) |buffer, i| {
            if (buffer.len != len or buffer.borrowed or (buffer.allocation_bytes != 0 and buffer.allocation_bytes != len)) continue;

            const reused = self.temp_buffers.swapRemove(i);
            self.lighton.state_pool_hits += 1;
            self.stats.temp_buffer_hits += 1;
            return reused;
        }
        if (takeLightOnDeferredBufferUnlocked(self, len, true)) |reused| {
            self.lighton.state_pool_hits += 1;
            self.lighton.deferred_state_reuses += 1;
            self.stats.temp_buffer_hits += 1;
            return reused;
        }
        self.lighton.state_pool_misses += 1;
    }
    return buffer_mod.DeviceBuffer.alloc(&self.ctx, len);
}

fn prepareLightOnStateReleaseWithCleanup(context: *anyopaque, state: *const @import("../../../gated_delta.zig").State, current: CacheCleanup) !void {
    const self: *CudaCompute = @ptrCast(@alignCast(context));
    const backend = self.computeBackend();
    if (current.boundary != null or current.outside_execution) {
        try CudaCompute.invalidateLightOnDecodeGraphMatching(&backend, current, .state_mutation, .{ .recurrent = state.recurrent.ptr });
    } else if (self.lighton.decode_graph_enabled) {
        self.bounded_decode_graph.invalidateMatching(&self.ctx, .{ .recurrent = state.recurrent.ptr });
    }
}

fn recycleLightOnStateBufferWithCleanup(context: *anyopaque, buffer: *buffer_mod.DeviceBuffer, recycle: bool, current: CacheCleanup) !void {
    _ = current; // caller prepared the actual owner once before all descriptors
    if (buffer.ptr == 0) return;
    const self: *CudaCompute = @ptrCast(@alignCast(context));
    if (recycle and self.lighton.state_pool_enabled and self.capability_profile == .lightonocr3 and
        cudaTempCacheBudgetBytes(self) != 0 and
        (self.ctx.video_cache_budget.admission == null or self.ocr_retained_cache_quota.hasLease()))
    {
        _ = self.lighton.state_pool_releases.fetchAdd(1, .monotonic);
        try releaseDeviceBufferUsing(self, buffer, true, .recycle);
    } else _ = try buffer.freeChecked(&self.ctx);
}

pub fn tryLightOnBatchedAttention(self: *CudaCompute, q: CT, k: CT, v: CT, attention: ops.AttentionContext, views: []const ops.KvBatchView, heads: usize, kv_heads: usize, dim: usize, assigned: ?PackedAttentionDestination) !?CT {
    const module = @import("../../../paged_attention_bf16.zig");
    if (!self.lighton.attention_enabled or self.capability_profile != .lightonocr3 or
        !module.packetSupported(self.ctx.info.compute_major, self.ctx.info.driver_version) or
        attention.query_sequence_len != 1 or attention.skip_kv_write or
        attention.sliding_window != 0 or attention.attn_or_mask != null or attention.attention_sink.hasMetadata() or
        views.len < 2 or views.len > module.max_packet_rows or !module.geometrySupported(heads, kv_heads, dim) or
        ((self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active) and !lightOnOwnedDecodeCapture(self))) return null;
    const storage = views[0].kv_storage orelse return null;
    if (storage.storage.config.dtype != .f16 or storage.storage.config.page_size_tokens == 0) return null;
    const hook = storage.device_write_hook orelse return null;
    if (hook.vtable != &CudaKvDeviceStorage.hook_vtable) return null;
    const device_storage: *CudaKvDeviceStorage = @ptrCast(@alignCast(hook.ctx));
    if (device_storage.compute != self or device_storage.dtype != .f16) return null;
    const width = heads * dim;
    const kv_width = kv_heads * dim;
    const qt = tensorFromCt(q);
    const kt = tensorFromCt(k);
    const vt = tensorFromCt(v);
    if (qt.buffer.len < views.len * width * 4 or kt.buffer.len < views.len * kv_width * 4 or vt.buffer.len < views.len * kv_width * 4) return error.InvalidShape;
    var params = module.Params{ .q = qt.buffer.ptr, .items = @intCast(views.len), .heads = @intCast(heads), .kv_heads = @intCast(kv_heads), .page_size = storage.storage.config.page_size_tokens, .row_values = @intCast(kv_width) };
    const owner = &self.bounded_decode_graph;
    const capture_row: ?usize = if (owner.active and owner.capture_block_counts.len != 0) row: {
        if (owner.capture_block_counts.len != owner.sequence_count) return error.InvalidExecutionPlan;
        const first = std.mem.indexOfScalar(u64, owner.sequences[0..owner.sequence_count], views[0].kv_cache.sequence_id) orelse return error.InvalidExecutionPlan;
        if (views.len > owner.sequence_count - first) return error.InvalidExecutionPlan;
        break :row first;
    } else null;
    var sequences: [module.max_packet_rows]*const kv_storage_runtime.SequenceState = undefined;
    var private_tails = true;
    var max_tokens: usize = 0;
    for (views, 0..) |view, i| {
        if (view.kv_storage != storage or (view.kv_cache.kv_storage != null and view.kv_cache.kv_storage != storage)) return null;
        if ((view.per_item_query_len orelse 1) != 1 or
            (view.per_item_kv_position_offset orelse attention.kv_position_offset) != 0) return null;
        const tokens = view.per_item_kv_len orelse attention.kv_sequence_len;
        const total = view.per_item_total_len orelse attention.total_sequence_len;
        if (tokens == 0 or tokens != total) return null;
        // The physical storage allocator may issue different IDs from the
        // manager. Its admitted sequence is stable until the first KV write.
        const sequence = try storage.sequenceMut(view.kv_cache.sequence_id);
        const available = try checkedAdd(sequence.block_table.len(), sequence.reserved_tail_blocks.items.len);
        const count = if (capture_row) |first| bound: {
            if (owner.sequences[first + i] != view.kv_cache.sequence_id) return error.InvalidExecutionPlan;
            break :bound owner.capture_block_counts[first + i];
        } else if (owner.active)
            available
        else
            std.math.divCeil(usize, tokens, params.page_size) catch return error.InvalidPagedKvState;
        if (available < count) return null;
        for (views[0..i]) |prior| if (prior.kv_cache.sequence_id == view.kv_cache.sequence_id) return error.InvalidPagedKvBatch;
        if (!params.reservePage(i, tokens, total - 1, count)) return null;
        sequences[i] = sequence;
        private_tails = private_tails and (tokens - 1) / params.page_size >= sequence.block_table.shared_prefix_blocks;
        max_tokens = @max(max_tokens, tokens);
    }
    // Copy only the requested prefix, once. In eager decode this omits
    // potentially large future reservations; capture includes its exact horizon.
    for (sequences[0..views.len], params.pages[0..views.len]) |sequence, page| {
        const ids = params.blocks[page.block_offset..][0..page.block_count];
        const active = @min(ids.len, sequence.block_table.len());
        @memcpy(ids[0..active], sequence.block_table.blocks.items[0..active]);
        @memcpy(ids[active..], sequence.reserved_tail_blocks.items[0 .. ids.len - active]);
    }
    const captured = self.bounded_decode_graph.active;
    const scratch_layout = if (captured) bound: {
        const scratch = self.bounded_decode_graph.attention_scratch orelse return error.InvalidExecutionPlan;
        break :bound try scratch.forPacket(views.len, max_tokens, .{ .heads = heads, .kv_heads = kv_heads, .dim = dim });
    } else module.ScratchLayout.init(views.len, heads, kv_heads, dim, max_tokens, module.useChunk128(self.lighton.attention_chunk128, heads)) catch return null;
    params.chunks = scratch_layout.chunks;
    if (captured) {
        params.graph_progress = self.bounded_decode_graph.counter().ptr;
        params.graph_step = self.bounded_decode_graph.capture_step;
        params.page_table_offset = try self.bounded_decode_graph.nextAttentionPageTableOffset(views.len);
    }
    // Allocate and qualify the module before the first KV mutation. Physical
    // buffers use the existing budgeted temporary pool and retire on this stream.
    try self.lighton.attention.init(&self.ctx);
    const output_bytes = scratch_layout.output_elements * @sizeOf(f32);
    const shape = if (assigned == null) try allocShape2(self.allocator, views.len, width) else null;
    errdefer if (shape) |owned| self.allocator.free(owned);
    var output = if (assigned) |target| bound: {
        const parent = tensorFromCt(target.parent);
        try ensureF32(parent);
        const offset = try checkedMul(target.row_offset, width * @sizeOf(f32));
        if (offset > parent.buffer.len or output_bytes > parent.buffer.len - offset) return error.InvalidAssignedOutputAuthority;
        const destination: buffer_mod.DeviceBuffer = .{ .ptr = try std.math.add(u64, parent.buffer.ptr, offset), .len = output_bytes, .borrowed = true };
        _ = try buffer_mod.validateRegion(destination, output_bytes, @alignOf(f32));
        break :bound destination;
    } else if (captured) try self.bounded_decode_graph.bindLayerOutput(.attention, views.len, width) else try allocDeviceBuffer(self, output_bytes);
    errdefer if (assigned == null and !captured) releaseDeviceBuffer(self, &output);
    var scratch = if (captured)
        try self.bounded_decode_graph.bindAttentionWorkspace(scratch_layout.bytes)
    else
        try allocOperationScratch(self, scratch_layout.bytes);
    defer if (!captured) releaseDeviceBuffer(self, &scratch);
    params.out = output.ptr;
    params.partials = scratch.ptr;
    params.statistics = scratch.ptr + scratch_layout.statistics_offset;
    const shared_key = try device_storage.layerKey(views[0].kv_cache.sequence_id, attention.layer_index);
    if (assigned != null or captured) {
        // Validate both write spans before the suffix can mutate KV state.
        try validateAttentionWorkspaceAliases(output, scratch, &.{ qt.buffer, kt.buffer, vt.buffer });
        if (device_storage.layers.getPtr(shared_key)) |layer| {
            try validateAttentionWorkspaceAliases(output, scratch, &.{ layer.k, layer.v });
        }
    }
    // An existing physical allocation covers most decode steps. Retain the
    // general storage path for growth, first writes, or shared-prefix tails.
    const direct_suffix = direct: {
        if (!self.lighton.batched_kv_write_enabled or !private_tails) break :direct false;
        const existing = device_storage.layers.getPtr(shared_key) orelse break :direct false;
        if (existing.compressed_format != cuda_kv_format_f16 or existing.value_format != cuda_kv_value_format_f16 or
            existing.key_row_bytes != kv_width * 2 or existing.value_row_bytes != kv_width * 2 or
            existing.page_size_tokens != params.page_size or existing.capacity_tokens > std.math.maxInt(u32) / kv_width) break :direct false;
        if (!params.suffixWritesDisjoint(existing.capacity_tokens)) break :direct false;
        const regions = [5]buffer_mod.DeviceBuffer{ qt.buffer, kt.buffer, vt.buffer, existing.k, existing.v };
        const lengths = [5]usize{ qt.buffer.len, kt.buffer.len, vt.buffer.len, existing.k.len, existing.v.len };
        buffer_mod.validateRegions(regions.len, regions, lengths, .{ @alignOf(f32), @alignOf(f32), @alignOf(f32), @alignOf(u16), @alignOf(u16) }, 3) catch return error.InvalidPagedKvBatch;
        params.k = existing.k.ptr;
        params.v = existing.v.ptr;
        params.new_k = kt.buffer.ptr;
        params.new_v = vt.buffer.ptr;
        params.capacity = @intCast(existing.capacity_tokens);
        try self.lighton.attention.writeSuffix(&self.ctx, &params);
        existing.token_count = @max(existing.token_count, max_tokens);
        existing.position_offset = 0;
        self.stats.device_kv_writes += views.len;
        break :direct true;
    };
    if (!direct_suffix) {
        if (self.bounded_decode_graph.active and self.bounded_decode_graph.phase != .warm)
            return error.CudaGraphCaptureUnsafeKvWrite;
        for (views, 0..) |view, i| {
            const tokens = params.pages[i].tokens;
            try storage.writeLayerKvSuffixDevice(.{
                .sequence_id = view.kv_cache.sequence_id,
                .layer_index = attention.layer_index,
                .total_token_count = tokens,
                .suffix_token_count = 1,
                .position_offset = 0,
                .num_kv_heads = @intCast(kv_heads),
                .head_dim = @intCast(dim),
            }, .{ .handle = @ptrFromInt(kt.buffer.ptr + i * kv_width * 4), .byte_offset = 0, .byte_len = kv_width * 4 }, .{ .handle = @ptrFromInt(vt.buffer.ptr + i * kv_width * 4), .byte_offset = 0, .byte_len = kv_width * 4 });
        }
    }
    // Growing a later page can relocate the shared layer. Resolve its physical
    // buffers only after all suffix writes have established final capacity.
    const layer = device_storage.layers.getPtr(shared_key) orelse return error.InvalidPagedKvState;
    if (layer.compressed_format != cuda_kv_format_f16 or layer.value_format != cuda_kv_value_format_f16 or
        layer.key_row_bytes != kv_width * 2 or layer.value_row_bytes != kv_width * 2 or
        layer.capacity_tokens > std.math.maxInt(u32) / kv_width) return error.InvalidPagedKvState;
    // The direct suffix already validated every block against this same
    // allocation. General writes may grow it and need the final bounds check.
    if (!direct_suffix) {
        for (params.pages[0..views.len]) |page| for (params.blockIds(page)) |block_id| {
            if ((@as(usize, block_id) + 1) * params.page_size > layer.capacity_tokens) return error.InvalidPagedKvState;
        };
    }
    params.k = layer.k.ptr;
    params.v = layer.v.ptr;
    params.capacity = @intCast(layer.capacity_tokens);
    try self.lighton.attention.run(&self.ctx, &params, scratch_layout.chunk128);
    self.stats.device_kv_batch_steps += 1;
    self.stats.device_kv_batch_items += views.len;
    self.stats.device_kv_successes += 1;
    if (assigned) |target| return target.parent;
    const result = try createTensor(self, output, shape.?, scratch_layout.output_elements);
    tensorFromCt(result).owns_buffer = !captured;
    return result;
}

test "CUDA resident weight cache teardown respects borrowed storage without a driver" {
    const a = std.testing.allocator;
    var compute = metadataOnlyTestCompute();
    compute.allocator = a;
    compute.resident_weights = .empty;
    defer deinitResidentWeights(&compute);
    compute.capability_profile = .lightonocr3;
    compute.lighton.norm_weight_cache_enabled = true;
    defer compute.embedding_gemma2.constants.deinit(a);
    defer compute.lighton.gate_up_cache.deinit(a);
    defer compute.lighton.projection_cache.deinit(a);
    for ([_][]const u8{ "alias-a", "alias-b", "other" }, 0..) |name, i| {
        const key = try a.dupe(u8, name);
        errdefer a.free(key);
        const dimension: usize = if (i == 1) 256 else 128;
        const shape = try a.dupe(i64, &.{@intCast(dimension)});
        errdefer a.free(shape);
        try compute.resident_weights.put(a, key, .{
            .buffer = .{ .ptr = if (i == 2) 12288 else 4096, .len = dimension * 4 },
            .bf16_mirror = .{ .ptr = 8192, .len = 8 },
            .dtype = .f32,
            .shape = shape,
            .elem_count = dimension,
            .owns_buffer = false,
            .owns_bf16_mirror = false,
            .owns_training_upload_host = false,
            .owned_by_tensor = false,
        });
    }
    try compute.publishLightOnNormCatalog();
    try std.testing.expectEqual(@as(usize, 2), compute.recordsForBuffer(4096).len);
    try std.testing.expectEqual(@as(usize, 0), compute.recordsForBuffer(8192).len);
    try std.testing.expectEqual(@as(usize, 1), compute.recordsForBuffer(12288).len);
    const alias = (try compute.lightOnNormCacheRequest(&.{ "missing", "alias-b" }, 256, 1)).?;
    try std.testing.expectEqualStrings("alias-b", (try compute.lightOnNormRecord(alias)).name.slice());
    try std.testing.expect(try compute.lightOnNormCacheRequest(&.{ "alias-a", "alias-b" }, 256, 1) == null);
    deinitResidentWeights(&compute);
    try std.testing.expectEqual(@as(usize, 0), compute.resident_catalog_names.count());
    try std.testing.expectEqual(@as(usize, 0), compute.resident_weights.count());
    try std.testing.expectEqual(@as(usize, 0), compute.stats.device_free_calls);
    try std.testing.expectEqual(@as(usize, 0), compute.lighton.norm_catalog.len);
    try std.testing.expect(!compute.lighton.norm_catalog_valid.load(.acquire));
}

test "CUDA immutable resident eligibility follows metadata identity rather than allocation ownership" {
    const a = std.testing.allocator;
    var compute = metadataOnlyTestCompute();
    compute.resident_weights = .empty;
    defer compute.resident_weights.deinit(a);
    compute.lighton.shared_recurrent_weights_enabled = true;
    compute.capability_profile = .lightonocr3;
    var shape = [_]i64{128};
    try compute.resident_weights.put(a, "checkpoint", .{
        .buffer = .{ .ptr = 4096, .len = 512 },
        .dtype = .f32,
        .shape = &shape,
        .elem_count = 128,
        .owned_by_tensor = false,
    });
    const resident = compute.resident_weights.getPtr("checkpoint").?;
    // Actual uploads own the allocation, but tensor handles cannot free them.
    try std.testing.expect(resident.owns_buffer);
    try std.testing.expect(isImmutableResidentWeight(&compute, resident));
    try std.testing.expect(compute.canBorrowLightOnRecurrentWeight(resident));
    resident.owns_buffer = false;
    try std.testing.expect(isImmutableResidentWeight(&compute, resident));
    // Matching storage does not make a detached handle a model checkpoint.
    var alias = resident.*;
    try std.testing.expect(!isImmutableResidentWeight(&compute, &alias));
    alias.owned_by_tensor = true;
    try std.testing.expect(!isImmutableResidentWeight(&compute, &alias));
    resident.owned_by_tensor = true;
    try std.testing.expect(!isImmutableResidentWeight(&compute, resident));
    resident.owned_by_tensor = false;
    resident.strict_resident_training = true;
    try std.testing.expect(!isImmutableResidentWeight(&compute, resident));
    resident.strict_resident_training = false;
    compute.resident_training_cache = true;
    try std.testing.expect(!compute.canBorrowLightOnRecurrentWeight(resident));
    compute.resident_training_cache = false;
    resident.dtype = .bf16;
    try std.testing.expect(isImmutableResidentWeight(&compute, resident));
    try std.testing.expect(!compute.canBorrowLightOnRecurrentWeight(resident));
}

test "LightOnOCR3 CUDA batched attention preserves page bindings and validates before KV mutation" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("../../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    compute.capability_profile = .lightonocr3;
    const cb = compute.computeBackend();
    var manager = @import("../../../../../runtime/kv/manager.zig").KvManager.init(a);
    defer manager.deinit();
    for ([_]usize{ 8, 16 }) |heads| {
        const kv_heads = heads / 4;
        const width = heads * 256;
        const kv_width = kv_heads * 256;
        var storage = try kv_storage_runtime.KvStorageRuntime.init(a, .{
            .backend = .cuda,
            .dtype = .f16,
            .page_size_tokens = 16,
            .num_layers_packed = 1,
            .num_kv_heads = @intCast(kv_heads),
            .head_dim = 256,
        });
        defer storage.deinit();
        try cb.provisionKvDeviceWriteHook(&storage);
        var views: [2]ops.KvBatchView = undefined;
        const lengths = [_]usize{ 17, 1025 };
        const query = try a.alloc(f32, 2 * width);
        defer a.free(query);
        const keys = try a.alloc(f32, 2 * kv_width);
        defer a.free(keys);
        const values = try a.alloc(f32, 2 * kv_width);
        defer a.free(values);
        for (query, 0..) |*x, i| x.* = @sin(@as(f32, @floatFromInt(i)) * 0.13);
        for (lengths, 0..) |n, page| {
            const seq = try storage.attachSequence(0);
            try storage.appendTokens(seq, @intCast(n));
            const prefix = try a.alloc(f32, (n - 1) * kv_width);
            defer a.free(prefix);
            for (prefix, 0..) |*x, i| x.* = @as(f32, @floatFromInt(@as(i32, @intCast((i + page * 7) % 31)) - 15)) / 16;
            const pk = try cb.fromFloat32Shape(prefix, &.{ @intCast(n - 1), @intCast(kv_width) });
            defer cb.free(pk);
            for (prefix, 0..) |*x, i| x.* = @as(f32, @floatFromInt(@as(i32, @intCast((i + page * 11) % 29)) - 14)) / 16;
            const pv = try cb.fromFloat32Shape(prefix, &.{ @intCast(n - 1), @intCast(kv_width) });
            defer cb.free(pv);
            try storage.writeLayerKvSuffixDevice(.{ .sequence_id = seq, .layer_index = 0, .total_token_count = n - 1, .suffix_token_count = n - 1, .position_offset = 0, .num_kv_heads = @intCast(kv_heads), .head_dim = 256 }, .{ .handle = @ptrFromInt(tensorFromCt(pk).buffer.ptr), .byte_offset = 0, .byte_len = prefix.len * 4 }, .{ .handle = @ptrFromInt(tensorFromCt(pv).buffer.ptr), .byte_offset = 0, .byte_len = prefix.len * 4 });
            for (keys[page * kv_width ..][0..kv_width], values[page * kv_width ..][0..kv_width], 0..) |*k, *v, i| {
                k.* = @as(f32, @floatFromInt(@as(i32, @intCast((i + page * 5) % 31)) - 15)) / 16;
                v.* = @as(f32, @floatFromInt(@as(i32, @intCast((i + page * 13) % 29)) - 14)) / 16;
            }
            const table = storage.blockTable(seq).?;
            views[page] = .{ .kv_cache = .{ .sequence_id = seq, .pool_id = 0, .logical_block_count = table.len(), .tail_tokens = table.tail_tokens, .logical_blocks = table.blocks.items, .kv_storage = &storage }, .kv_manager = &manager, .kv_storage = &storage, .per_item_query_len = 1, .per_item_total_len = n, .per_item_kv_len = n, .per_item_kv_position_offset = 0, .per_item_mode = .paged_decode };
        }
        const qt = try cb.fromFloat32Shape(query, &.{ 2, @intCast(width) });
        defer cb.free(qt);
        const kt = try cb.fromFloat32Shape(keys, &.{ 2, @intCast(kv_width) });
        defer cb.free(kt);
        const vt = try cb.fromFloat32Shape(values, &.{ 2, @intCast(kv_width) });
        defer cb.free(vt);
        var attention = ops.AttentionContext{ .mode = .paged_decode, .total_sequence_len = lengths[1], .query_sequence_len = 1, .kv_sequence_len = lengths[1], .kv_batch = &views };
        compute.lighton.attention_enabled = false;
        const expected = try cb.gqaPagedAttention(qt, kt, vt, null, attention, 2, heads, kv_heads, 256);
        defer cb.free(expected);
        compute.lighton.attention_enabled = true;
        compute.lighton.batched_kv_write_enabled = true;
        const suffix_calls = compute.lighton.attention.suffix_write_calls;
        const calls = compute.lighton.attention.calls;
        const original_blocks = views[0].kv_cache.logical_blocks;
        views[0].kv_cache.logical_blocks = views[1].kv_cache.logical_blocks;
        const actual = try cb.gqaPagedAttention(qt, kt, vt, null, attention, 2, heads, kv_heads, 256);
        views[0].kv_cache.logical_blocks = original_blocks;
        defer cb.free(actual);
        try std.testing.expectEqual(calls + 1, compute.lighton.attention.calls);
        try std.testing.expectEqual(suffix_calls + 1, compute.lighton.attention.suffix_write_calls);
        const gold = try cb.toFloat32(expected, a);
        defer a.free(gold);
        const got = try cb.toFloat32(actual, a);
        defer a.free(got);
        for (gold, got) |x, y| try std.testing.expectApproxEqAbs(x, y, 2e-5);
        const initial = try a.alloc(f32, 4 * width);
        defer a.free(initial);
        @memset(initial, -19);
        const parent = try cb.fromFloat32Shape(initial, &.{ 4, @intCast(width) });
        defer cb.free(parent);
        const assigned: PackedAttentionDestination = .{ .parent = parent, .row_offset = 1 };
        {
            const Workspace = @import("../../../../../execution/stream_workspace.zig");
            const module = @import("../../../paged_attention_bf16.zig");
            const bytes = (try module.ScratchLayout.init(views.len, heads, kv_heads, 256, lengths[1], module.useChunk128(compute.lighton.attention_chunk128, heads))).bytes;
            var plan: Workspace.Plan = .{};
            try plan.declareScratch(bytes);
            const layout = try plan.layout(0);
            var bank = try allocDeviceBufferOrdinary(&compute, layout.bytes);
            defer releaseDeviceBuffer(&compute, &bank);
            var scope = try Workspace.Scope.bind(&plan, layout, bank.ptr, bank.len);
            compute.execution_scope = &scope;
            defer compute.execution_scope = null;
            try std.testing.expectEqual(parent, (try tryLightOnBatchedAttention(&compute, qt, kt, vt, attention, &views, heads, kv_heads, 256, assigned)).?);
            try std.testing.expect(scope.complete());
        }
        const joined = try cb.toFloat32(parent, a);
        defer a.free(joined);
        try std.testing.expectEqualSlices(f32, got, joined[width .. 3 * width]);
        try std.testing.expectEqualSlices(f32, initial[0..width], joined[0..width]);
        try std.testing.expectEqualSlices(f32, initial[3 * width ..], joined[3 * width ..]);
        const writes_before_reject = compute.stats.device_kv_writes;
        try std.testing.expectError(error.InvalidAssignedAlias, tryLightOnBatchedAttention(&compute, qt, kt, vt, attention, &views, heads, kv_heads, 256, .{ .parent = qt, .row_offset = 0 }));
        try std.testing.expectEqual(writes_before_reject, compute.stats.device_kv_writes);
        const writes = compute.stats.device_kv_writes;
        var invalid = views;
        invalid[1] = invalid[0];
        attention.kv_batch = &invalid;
        try std.testing.expectError(error.InvalidPagedKvBatch, cb.gqaPagedAttention(qt, kt, vt, null, attention, 2, heads, kv_heads, 256));
        try std.testing.expectEqual(writes, compute.stats.device_kv_writes);
        invalid = views;
        invalid[1].per_item_kv_len = 1041;
        invalid[1].per_item_total_len = 1041;
        try std.testing.expect((try tryLightOnBatchedAttention(&compute, qt, kt, vt, attention, &invalid, heads, kv_heads, 256, null)) == null);
        try std.testing.expectEqual(writes, compute.stats.device_kv_writes);
    }
}

test "LightOnOCR3 CUDA fused recurrent input projections preserve four BF16 GEMMs and immutable source identity" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    const domain = try TestCacheFunding.Domain.create();
    defer domain.release();
    const controller = &domain.controller;
    var compute = try CudaCompute.testing.init(a);
    var owned = true;
    defer if (owned) compute.deinit();
    compute.capability_profile = .lightonocr3;
    compute.lighton.fused_projections = true;
    const cb = compute.computeBackend();
    var prepared: TestCacheFunding = .{};
    defer prepared.close(&compute);
    if (!lightOnDevice(&compute).portableKernels()) return error.SkipZigTest;
    for ([_][4]usize{ .{ 1024, 6144, 2048, 16 }, .{ 2560, 8192, 4096, 32 } }) |geometry| {
        const hidden = geometry[0];
        const widths = [4]usize{ geometry[1], geometry[2], geometry[3], geometry[3] };
        var weights: [4]CT = undefined;
        var acquired: usize = 0;
        defer for (weights[0..acquired]) |weight| cb.free(weight);
        for (widths, 0..) |width, slot| {
            const matrix = try a.alloc(u16, hidden * width);
            defer a.free(matrix);
            for (matrix, 0..) |*v, i| v.* = @intCast(@as(u32, @bitCast(@as(f32, @floatFromInt(@as(i32, @intCast((i * 13 + slot * 7) % 31)) - 15)) / 1024)) >> 16);
            const name = try std.fmt.allocPrint(a, "fused_input.{d}.{d}", .{ hidden, slot });
            defer a.free(name);
            const shape = [_]i64{ @intCast(width), @intCast(hidden) };
            const tensor = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(matrix), .dtype = .bf16, .shape = &shape, .name = name, .allocator = a, .owns_data = false, .owns_shape = false };
            try compute.insertBf16WeightFromTensor(try a.dupe(u8, name), &tensor);
            // Acquired metadata remains stable while later insertions grow
            // the resident map. The model retains the device storage.
            weights[slot] = try cb.acquireWeight(name);
            acquired += 1;
        }
        for ([_]usize{ 1, 21, 42, 64, 432 }) |rows| {
            const values = try a.alloc(f32, rows * hidden);
            defer a.free(values);
            for (values, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast((i * 11 + i / hidden) % 79)) - 39)) / 32;
            const input = try cb.fromFloat32Shape(values, &.{ @intCast(rows), @intCast(hidden) });
            defer cb.free(input);
            if (rows == 1) {
                const retained = controller.snapshot().backend_weight_bytes;
                compute.ctx.video_cache_budget.admission = .{ .controller = controller, .limits = .{ .backend_limit_bytes = 1, .scratch_limit_bytes = 1 }, .check_live_memory = false };
                try std.testing.expectError(error.ResourceLimitExceeded, prepared.derived(&compute, domain, .input_projection, &weights, widths, hidden));
                try std.testing.expect(try CudaCompute.lightOnInputProjections(&cb, input, weights, rows, hidden, widths[0], widths[1], widths[2]) == null);
                try std.testing.expectEqual(retained, controller.snapshot().backend_weight_bytes);
                compute.ctx.video_cache_budget.admission.?.limits.backend_limit_bytes = 512 * 1024 * 1024;
                compute.ctx.video_cache_budget.admission.?.limits.scratch_limit_bytes = 1024 * 1024;
                try prepared.derived(&compute, domain, .input_projection, &weights, widths, hidden);
            }
            try std.testing.expectEqual(@as(usize, 0), controller.snapshot().backend_scratch_bytes);
            const outputs = (try CudaCompute.lightOnInputProjections(&cb, input, weights, rows, hidden, widths[0], widths[1], widths[2])).?;
            defer for (outputs) |output| cb.free(output);
            if (rows == 1) {
                const root = tensorFromCt(outputs[0]).resident_parent orelse return error.MissingRecurrentProjectionOwner;
                var offset: usize = 0;
                for (outputs, widths) |output, width| {
                    const view = tensorFromCt(output);
                    try std.testing.expectEqual(root, view.resident_parent.?);
                    try std.testing.expect(!view.owns_buffer and view.buffer.borrowed);
                    try std.testing.expectEqual(root.buffer.ptr + offset, view.buffer.ptr);
                    try std.testing.expectEqual(width * @sizeOf(f32), view.buffer.len);
                    offset += view.buffer.len;
                }
            }
            for (outputs, weights, widths) |output, weight, width| {
                const original = try cb.linearNoBias(input, weight, rows, hidden, width);
                defer cb.free(original);
                const expected = try cb.toFloat32(original, a);
                defer a.free(expected);
                const actual = try cb.toFloat32(output, a);
                defer a.free(actual);
                for (expected, actual) |e, v| try std.testing.expectApproxEqAbs(e, v, 2e-4);
            }
            const unchanged = try cb.toFloat32(input, a);
            defer a.free(unchanged);
            try std.testing.expectEqualSlices(f32, values, unchanged);
            if (rows == 1) {
                const before = compute.lighton.projection_cache.count();
                const matrix = try a.alloc(u16, hidden * widths[3]);
                defer a.free(matrix);
                @memset(matrix, @as(u16, @intCast(@as(u32, @bitCast(@as(f32, 0.125))) >> 16)));
                const name = try std.fmt.allocPrint(a, "fused_input.replaced_a.{d}", .{hidden});
                defer a.free(name);
                const shape = [_]i64{ @intCast(widths[3]), @intCast(hidden) };
                const tensor = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(matrix), .dtype = .bf16, .shape = &shape, .name = name, .allocator = a, .owns_data = false, .owns_shape = false };
                try compute.insertBf16WeightFromTensor(try a.dupe(u8, name), &tensor);
                var changed_weights = weights;
                changed_weights[3] = try cb.acquireWeight(name);
                defer cb.free(changed_weights[3]);
                prepared.close(&compute);
                try prepared.derived(&compute, domain, .input_projection, &changed_weights, widths, hidden);
                const changed = (try CudaCompute.lightOnInputProjections(&cb, input, changed_weights, rows, hidden, widths[0], widths[1], widths[2])).?;
                for (changed[0..3]) |output| cb.free(output);
                defer cb.free(changed[3]);
                try std.testing.expectEqual(before + 1, compute.lighton.projection_cache.count());
                const replacement = try cb.linearNoBias(input, changed_weights[3], rows, hidden, widths[3]);
                defer cb.free(replacement);
                const expected = try cb.toFloat32(replacement, a);
                defer a.free(expected);
                const actual = try cb.toFloat32(changed[3], a);
                defer a.free(actual);
                for (expected, actual) |e, v| try std.testing.expectApproxEqAbs(e, v, 2e-4);
            }
            compute.capability_profile = .florence2;
            try std.testing.expect(try CudaCompute.lightOnInputProjections(&cb, input, weights, rows, hidden, widths[0], widths[1], widths[2]) == null);
            compute.capability_profile = .lightonocr3;
        }
        prepared.close(&compute);
    }
    try std.testing.expectEqual(@as(usize, 12), compute.lighton.fused_projection_calls);
    try std.testing.expectEqual(@as(usize, 4), compute.lighton.projection_cache.count());
    try std.testing.expectEqual(@as(usize, (8224 * 1024 + 12352 * 2560) * 4), controller.snapshot().backend_weight_bytes);
    prepared.close(&compute);
    compute.deinit();
    owned = false;
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().backend_weight_bytes);
}

test "LightOnOCR3 CUDA norm weight cache preserves bits readonly sources detached borrowers and admission fallback" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    const domain = try @import("../../../../../runtime/tier/admission_domain.zig").Domain.create();
    defer domain.release();
    const pin = domain.pin();
    defer pin.release();
    const controller = pin.controller();
    var compute = try CudaCompute.testing.init(a);
    defer compute.deinit();
    compute.capability_profile = .lightonocr3;
    compute.lighton.norm_weight_cache_enabled = true;
    compute.ctx.video_cache_budget.admission = .{ .controller = controller, .limits = .{ .backend_limit_bytes = 65536, .scratch_limit_bytes = 65536 }, .check_live_memory = false };
    const cb = compute.computeBackend();
    const Funding = @import("../../../prepared_cache.zig");
    const dimensions = [_]usize{ 128, 256, 1024, 2560 };
    var requests: [dimensions.len]Funding.Request = undefined;
    var values: [2560]f32 = undefined;
    for (&values, 0..) |*x, i| x.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 31)) - 15)) / 32;
    for (dimensions, 0..) |dim, i| {
        var name_buf: [64]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, "norm-cache.{d}", .{dim});
        const shape = [_]i64{@intCast(dim)};
        const tensor = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(values[0..dim]), .dtype = .f32, .shape = &shape, .name = name, .allocator = a, .owns_data = false, .owns_shape = false };
        try compute.insertWeightFromTensor(try a.dupe(u8, name), &tensor);
        const source = try cb.getWeight(name);
        defer cb.freeWithCleanup(source, .{ .outside_execution = true });
        const before = compute.stats.add_scalar_calls;
        try std.testing.expect(try CudaCompute.lightOnAdjustedNormWeight(&cb, source, dim, 1) == null);
        try std.testing.expectEqual(before, compute.stats.add_scalar_calls);
        const resident = tensorFromCt(source);
        var key_buf: [128]u8 = undefined;
        const key = try CudaCompute.lightOnNormCacheKey(&key_buf, @intFromPtr(resident), resident.buffer.ptr, dim, 1);
        requests[i] = try Funding.Request.constantSpan(key, dim * @sizeOf(f32));
    }
    const funding = try Funding.Funding.create(.{ .requests = &requests });
    defer funding.finishOutsideExecution();
    for (dimensions, 0..) |dim, i| try funding.noteMiss(i, .{ .backend_scratch_bytes = dim * @sizeOf(f32) }, 0);
    funding.admission = compute.ctx.video_cache_budget.admission;
    funding.state = .snapped;
    try funding.fundOutsideExecution(&pin);
    var sink = try @import("../../../../../execution/retirement_sink.zig").Ref.create();
    defer sink.release();
    var guard = try sink.enter();
    defer guard.finish();
    var epoch = try guard.retainEpoch();
    defer epoch.release();
    try funding.bind(&epoch);
    compute.ctx.prepared_cache_funding = funding;
    defer {
        compute.ctx.prepared_cache_funding = null;
        funding.unbind();
    }
    for (dimensions) |dim| {
        var name_buf: [64]u8 = undefined;
        const name = try std.fmt.bufPrint(&name_buf, "norm-cache.{d}", .{dim});
        const source = try cb.getWeight(name);
        defer cb.freeWithCleanup(source, .{ .outside_execution = true });
        const before = compute.stats.add_scalar_calls;
        const first = (try CudaCompute.lightOnAdjustedNormWeight(&cb, source, dim, 1)).?;
        defer cb.freeWithCleanup(first, .{ .outside_execution = true });
        const hit = (try CudaCompute.lightOnAdjustedNormWeight(&cb, source, dim, 1)).?;
        defer cb.freeWithCleanup(hit, .{ .outside_execution = true });
        try std.testing.expectEqual(before + 1, compute.stats.add_scalar_calls);
        try std.testing.expect(tensorFromCt(first).buffer.ptr != tensorFromCt(source).buffer.ptr);
        try std.testing.expectEqual(tensorFromCt(first).buffer.ptr, tensorFromCt(hit).buffer.ptr);
        const ordinary = (try cb.addScalar(source, 1)).?;
        defer cb.freeWithCleanup(ordinary, .{ .outside_execution = true });
        const expected = try cb.toFloat32(ordinary, a);
        defer a.free(expected);
        const actual = try cb.toFloat32(hit, a);
        defer a.free(actual);
        try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(expected), std.mem.sliceAsBytes(actual));
        const unchanged = try cb.toFloat32(source, a);
        defer a.free(unchanged);
        try std.testing.expectEqualSlices(f32, values[0..dim], unchanged);
        try std.testing.expect(try CudaCompute.lightOnAdjustedNormWeight(&cb, source, dim, 0.5) == null);
        compute.capability_profile = .florence2;
        try std.testing.expect(try CudaCompute.lightOnAdjustedNormWeight(&cb, source, dim, 1) == null);
        compute.capability_profile = .lightonocr3;
    }
    try std.testing.expectEqual(@as(usize, 4), compute.lighton.norm_weight_cache_hits);
    try std.testing.expectEqual(@as(usize, 4), compute.lighton.norm_weight_cache_misses);
    const mutable = try cb.fromFloat32Shape(values[0..128], &.{128});
    defer cb.freeWithCleanup(mutable, .{ .outside_execution = true });
    try std.testing.expect(try CudaCompute.lightOnAdjustedNormWeight(&cb, mutable, 128, 1) == null);
    const last = try cb.getWeight("norm-cache.2560");
    defer cb.freeWithCleanup(last, .{ .outside_execution = true });
    const detached = (try CudaCompute.lightOnAdjustedNormWeight(&cb, last, 2560, 1)).?;
    var detached_owned = true;
    defer if (detached_owned) cb.freeWithCleanup(detached, .{ .outside_execution = true });
    try compute.clearEmbeddingGemma2Constants(false);
    try std.testing.expectEqual(@as(usize, 2560 * 4), controller.snapshot().backend_scratch_bytes);
    const after_detach = try cb.toFloat32(detached, a);
    defer a.free(after_detach);
    for (after_detach, values) |x, y| try std.testing.expectEqual(y + 1, x);
    cb.freeWithCleanup(detached, .{ .outside_execution = true });
    detached_owned = false;
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().backend_scratch_bytes);
    // The consumed funding cannot cover an additional miss. The caller's
    // ordinary add remains available without creating a late cache owner.
    try std.testing.expect(try CudaCompute.lightOnAdjustedNormWeight(&cb, last, 2560, 1) == null);
    const ordinary = (try cb.addScalar(last, 1)).?;
    defer cb.freeWithCleanup(ordinary, .{ .outside_execution = true });
    try std.testing.expect(tensorFromCt(ordinary).resident_parent == null);
    try std.testing.expectEqual(@as(usize, 0), compute.embedding_gemma2.constant_count.load(.acquire));
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().backend_scratch_bytes);
}

test "LightOnOCR3 CUDA fused vision MLP preserves the original BF16 boundaries and F32 residual math" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    for ([_][2]usize{ .{ 768, 3072 }, .{ 1024, 4096 } }) |geometry| {
        const dim = geometry[0];
        const hidden = geometry[1];
        var compute = try CudaCompute.testing.init(a);
        defer compute.deinit();
        compute.capability_profile = .lightonocr3;
        compute.lighton.fused_vision_mlp_enabled = true;
        compute.lighton.bf16_decode_outputs = false;
        compute.lighton.bf16_projection_outputs = false;
        compute.cublaslt_bf16_tuning_profile = .off;
        const cb = compute.computeBackend();
        const matrix = try a.alloc(u16, dim * hidden);
        defer a.free(matrix);
        for (matrix, 0..) |*v, i| {
            const f = @sin(@as(f32, @floatFromInt(i)) * 0.037) * 0.01;
            const bits: @TypeOf(@as(u32, 0)) = @bitCast(f);
            v.* = @truncate((bits + 0x7fff + ((bits >> 16) & 1)) >> 16);
        }
        const names = [_][]const u8{ "vision_mlp.up.weight", "vision_mlp.down.weight" };
        const up_shape = [_]i64{ @intCast(hidden), @intCast(dim) };
        const down_shape = [_]i64{ @intCast(dim), @intCast(hidden) };
        for (names, [_][]const i64{ &up_shape, &down_shape }) |name, shape| {
            const tensor = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(matrix), .dtype = .bf16, .shape = shape, .name = name, .allocator = a, .owns_data = false, .owns_shape = false };
            try compute.insertBf16WeightFromTensor(try a.dupe(u8, name), &tensor);
        }
        const up = try cb.getWeight(names[0]);
        const down = try cb.getWeight(names[1]);
        const norm_values = try a.alloc(f32, dim);
        defer a.free(norm_values);
        const zero_values = try a.alloc(f32, hidden);
        defer a.free(zero_values);
        @memset(norm_values, 1);
        @memset(zero_values, 0.025);
        const nw = try cb.fromFloat32(norm_values);
        defer cb.free(nw);
        const nb = try cb.fromFloat32(zero_values[0..dim]);
        defer cb.free(nb);
        const ub = try cb.fromFloat32(zero_values);
        defer cb.free(ub);
        const db = try cb.fromFloat32(zero_values[0..dim]);
        defer cb.free(db);
        const weights = [_]CT{ nw, nb, up, ub, down, db };
        for ([_]usize{ 129, 2592, 8192, 17280 }) |rows| {
            const input_values = try a.alloc(f32, rows * dim);
            defer a.free(input_values);
            for (input_values, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)) * 0.017) * 0.7;
            const input = try cb.fromFloat32Shape(input_values, &.{ @intCast(rows), @intCast(dim) });
            defer cb.free(input);
            const normalized = try cb.layerNorm(input, nw, nb, dim, 1e-6);
            defer cb.free(normalized);
            const first = try cb.linear(normalized, up, ub, rows, dim, hidden);
            defer cb.free(first);
            const activated = try cb.gelu(first);
            defer cb.free(activated);
            const second = try cb.linear(activated, down, db, rows, hidden, dim);
            defer cb.free(second);
            const reference = try cb.add(input, second);
            defer cb.free(reference);
            const result = (try CudaCompute.lightOnVisionMlp(&cb, input, weights, rows, dim, hidden, 1e-6)).?;
            defer cb.free(result);
            const actual = try cb.toFloat32(result, a);
            defer a.free(actual);
            const expected = try cb.toFloat32(reference, a);
            defer a.free(expected);
            for (expected, actual) |x, y| try std.testing.expectApproxEqAbs(x, y, 2e-4);
            const unchanged = try cb.toFloat32(input, a);
            defer a.free(unchanged);
            try std.testing.expectEqualSlices(f32, input_values, unchanged);
            compute.capability_profile = .florence2;
            try std.testing.expect((try CudaCompute.lightOnVisionMlp(&cb, input, weights, rows, dim, hidden, 1e-6)) == null);
            compute.capability_profile = .lightonocr3;
            try std.testing.expectError(error.InvalidTensorShape, CudaCompute.lightOnVisionMlp(&cb, input, weights, rows, dim, hidden, 0));
        }
        try std.testing.expectEqual(@as(usize, 4), compute.lighton.vision_fused.calls);
        const expected_down_calls: usize = if (@import("../../../projection_epilogues_bf16.zig").supportedDown(compute.ctx.info.compute_major, compute.ctx.info.compute_minor, 8192, dim, hidden, false)) 2 else 0;
        try std.testing.expectEqual(expected_down_calls, compute.lighton.vision_down.calls);
    }
}

test "LightOnOCR3 CUDA recurrent state recycling keeps independent cache admission and immutable resident weights" {
    try checkLightOnStateRecycling(false);
}

test "LightOnOCR3 CUDA deferred state reuse preserves exact owners and independent admission" {
    if (!cudaDeferredFreeEnabled() or cudaDeferredFreeConfiguredBytes() == 0) return error.SkipZigTest;
    try checkLightOnStateRecycling(true);
}

fn checkLightOnStateRecycling(deferred_only: bool) !void {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    const recurrent = @import("../../../gated_delta.zig");
    const memory = @import("../../../../../runtime/tier/memory.zig");
    for ([_]bool{ false, true }) |conv_bf16| for ([_]usize{ 16, 32 }) |vh| {
        var controller = memory.AdmissionController{};
        var compute = try CudaCompute.testing.init(a);
        var owned = true;
        defer if (owned) compute.deinit();
        if (deferred_only and !lightOnDevice(&compute).portableKernels()) return error.SkipZigTest;
        compute.capability_profile = .lightonocr3;
        compute.lighton.state_pool_enabled = true;
        if (deferred_only) {
            compute.runtime_policy.temp_cache_mb = 1;
            compute.runtime_policy.max_temp_buffers = 1;
        }

        compute.lighton.shared_recurrent_weights_enabled = true;
        const cb = compute.computeBackend();
        const c = (32 + vh) * 128;
        const width = vh * 128;
        const counts = [_]usize{ c * 4, vh, vh, 128 };
        const names = [_][]const u8{ "state-pool.conv", "state-pool.alog", "state-pool.dt", "state-pool.norm" };
        var frozen: [4][]f32 = undefined;
        var loaded: usize = 0;
        defer for (frozen[0..loaded]) |values| a.free(values);
        for (counts, names, 0..) |count, name, wi| {
            frozen[wi] = try a.alloc(f32, count);
            loaded += 1;
            for (frozen[wi], 0..) |*x, i| x.* = switch (wi) {
                1 => -0.8,
                2 => 0.1,
                3 => 1,
                else => @as(f32, @floatFromInt(@as(i32, @intCast(i % 7)) - 3)) / 64,
            };
            const shape = [_]i64{@intCast(count)};
            if (conv_bf16 and wi == 0) {
                const bits = try a.alloc(u16, count);
                defer a.free(bits);
                for (bits, frozen[wi]) |*value, f| value.* = f32ToBf16BitsRoundNearestEven(f);
                const tensor = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(bits), .dtype = .bf16, .shape = &shape, .name = name, .allocator = a, .owns_data = false, .owns_shape = false };
                try compute.insertBf16WeightFromTensor(try a.dupe(u8, name), &tensor);
            } else {
                const tensor = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(frozen[wi]), .dtype = .f32, .shape = &shape, .name = name, .allocator = a, .owns_data = false, .owns_shape = false };
                try compute.insertWeightFromTensor(try a.dupe(u8, name), &tensor);
            }
        }
        var weights: [4]CT = undefined;
        for (names, &weights) |name, *weight| weight.* = try cb.getWeight(name);
        const baseline = compute.ctx.device_allocations.snapshot().live;
        try compute.configureCacheAdmission(.{ .controller = &controller, .limits = .{ .backend_limit_bytes = baseline + 64 * 1024 * 1024, .scratch_limit_bytes = 256 * 1024 * 1024 }, .check_live_memory = false });
        const retained = controller.snapshot().backend_scratch_bytes;
        try std.testing.expect(retained != 0);
        // A one-byte-short physical limit cannot publish any packed view or
        // leave partial allocations behind. The retained cache charge survives.
        const expected_bytes = 2 * c * 4 * 4 + vh * 128 * 128 * 4 + if (conv_bf16) counts[0] * 4 else @as(usize, 0);
        const allocation_before = compute.ctx.device_allocations.snapshot();
        try compute.ctx.device_allocations.setLimit(allocation_before.live + expected_bytes - 1);
        var denied: recurrent.State = .{};
        try std.testing.expectError(error.CudaMemoryLimitExceeded, compute.prepareLightOnRecurrentState(&denied, weights, counts, 16, vh, true));
        try std.testing.expectEqual(@as(driver_mod.CUdeviceptr, 0), denied.packed_storage.ptr);
        try std.testing.expectEqual(@as(driver_mod.CUdeviceptr, 0), denied.recurrent.ptr);
        for (denied.history) |view| try std.testing.expectEqual(@as(driver_mod.CUdeviceptr, 0), view.ptr);
        for (denied.weights) |view| try std.testing.expectEqual(@as(driver_mod.CUdeviceptr, 0), view.ptr);
        denied.deinit();
        try std.testing.expectEqual(allocation_before.live, compute.ctx.device_allocations.snapshot().live);
        try std.testing.expectEqual(retained, controller.snapshot().backend_scratch_bytes);
        try compute.ctx.device_allocations.setLimit(allocation_before.limit);
        var first: recurrent.State = .{};
        defer first.deinit();
        try compute.prepareLightOnRecurrentState(&first, weights, counts, 16, vh, false);
        for (weights, first.weights, first.owns_weights, 0..) |source, weight, ownership, wi| {
            if (conv_bf16 and wi == 0) {
                try std.testing.expect(ownership and weight.borrowed);
                try std.testing.expect(weight.ptr != tensorFromCt(source).buffer.ptr);
            } else {
                try std.testing.expectEqual(tensorFromCt(source).buffer.ptr, weight.ptr);
                try std.testing.expect(!ownership);
            }
        }
        try std.testing.expectEqual(expected_bytes, first.packed_storage.len);
        const first_buffers = [_]buffer_mod.DeviceBuffer{ first.history[0], first.history[1], first.recurrent };
        const first_owner = first.packed_storage;
        try std.testing.expect(first_owner.ptr != 0 and !first_owner.borrowed);
        for (first_buffers) |view| {
            try std.testing.expect(view.borrowed and view.allocation_bytes == 0);
            try std.testing.expect(view.ptr >= first_owner.ptr and view.ptr + view.len <= first_owner.ptr + first_owner.len);
        }
        for (first_buffers) |buffer| try compute.kernels.launchFillF32(&compute.ctx, buffer, buffer.len / 4, std.math.nan(f32));
        try compute.ctx.synchronize();
        if (deferred_only) {
            try std.testing.expectEqual(@as(usize, 0), compute.temp_buffers.buffers.items.len);
            var idle = try allocDeviceBufferOrdinary(&compute, 64);
            releaseDeviceBuffer(&compute, &idle);
            try std.testing.expectEqual(@as(usize, 1), compute.temp_buffers.buffers.items.len);
            try std.testing.expect(cudaDeferredFreeBudgetBytes(&compute) > first_owner.len);
        }
        const first_live = compute.ctx.device_allocations.snapshot().live;
        const cached_before = compute.temp_buffers.buffers.items.len;
        const releases_before = compute.lighton.state_pool_releases.load(.monotonic);
        first.deinit();
        if (deferred_only) {
            try std.testing.expectEqual(cached_before, compute.temp_buffers.buffers.items.len);
            try std.testing.expectEqual(@as(usize, 1), compute.deferred_device_frees.items.len);
            try std.testing.expectEqual(first_owner.len, compute.deferred_device_free_bytes);
            for (compute.deferred_device_frees.items) |entry| {
                try std.testing.expect(!entry.borrowed);
                try std.testing.expectEqual(entry.len, entry.allocation_bytes);
            }
        } else try std.testing.expectEqual(cached_before + 1, compute.temp_buffers.buffers.items.len);
        try std.testing.expectEqual(releases_before + 1, compute.lighton.state_pool_releases.load(.monotonic));
        for (compute.temp_buffers.buffers.items) |entry| try std.testing.expect(!entry.borrowed);
        // The independent cache owner funds retired storage after the page's
        // own lease is gone. No allocation is freed or left unreserved.
        try std.testing.expectEqual(retained, controller.snapshot().backend_scratch_bytes);
        try std.testing.expectEqual(first_live, compute.ctx.device_allocations.snapshot().live);
        var exact = try allocLightOnStateBuffer(&compute, 4096);
        try std.testing.expectEqual(@as(usize, 4096), exact.len);
        for (first_buffers) |buffer| try std.testing.expect(buffer.ptr != exact.ptr);
        recycleLightOnStateBuffer(&compute, &exact);
        const before_reuse = compute.ctx.device_allocations.snapshot().live;
        var actual: recurrent.State = .{};
        defer actual.deinit();
        try compute.prepareLightOnRecurrentState(&actual, weights, counts, 16, vh, false);
        try std.testing.expectEqual(before_reuse, compute.ctx.device_allocations.snapshot().live);
        const reused = [_]buffer_mod.DeviceBuffer{ actual.history[0], actual.history[1], actual.recurrent };
        for (reused, 0..) |buffer, i| {
            var found = false;
            for (first_buffers) |prior| found = found or prior.ptr == buffer.ptr;
            try std.testing.expect(found);
            for (reused[0..i]) |prior| try std.testing.expect(prior.ptr != buffer.ptr);
        }
        try std.testing.expect(compute.lighton.state_pool_hits >= 1);
        if (deferred_only) try std.testing.expectEqual(@as(usize, 1), compute.lighton.deferred_state_reuses);
        // Compare fresh execution from poisoned recycled storage with the
        // original independently allocated/cloned state, without changing math.
        compute.lighton.state_pool_enabled = false;
        compute.lighton.shared_recurrent_weights_enabled = false;
        var reference: recurrent.State = .{};
        defer reference.deinit();
        const seq = 17;
        var inputs: [4]CT = undefined;
        var filled: usize = 0;
        defer for (inputs[0..filled]) |input| cb.free(input);
        for ([_]usize{ c, width, vh, vh }, &inputs, 0..) |dim, *input, ii| {
            const values = try a.alloc(f32, seq * dim);
            defer a.free(values);
            for (values, 0..) |*x, i| x.* = @sin(@as(f32, @floatFromInt(i + ii * 19)) * 0.013) * 0.3;
            input.* = try cb.fromFloat32Shape(values, &.{ seq, @intCast(dim) });
            filled += 1;
        }
        const request = .{ .mixed = inputs[0], .z = inputs[1], .beta = inputs[2], .a = inputs[3], .conv_weight = weights[0], .a_log = weights[1], .dt_bias = weights[2], .norm_weight = weights[3], .seq_len = @as(usize, seq), .key_heads = @as(usize, 16), .value_heads = vh, .dim = @as(usize, 128), .value_dim = @as(usize, 128), .conv_kernel = @as(usize, 4), .eps = @as(f32, 1e-6), .destination = @as(?CT, null), .device_state_admitted = false };
        const expected = (try CudaCompute.gatedDeltaLinearCore(&cb, &reference, request)).?;
        var expected_live = true;
        defer if (expected_live) cb.free(expected);
        compute.lighton.state_pool_enabled = true;
        compute.lighton.shared_recurrent_weights_enabled = true;
        const result = (try CudaCompute.gatedDeltaLinearCore(&cb, &actual, request)).?;
        var result_live = true;
        defer if (result_live) cb.free(result);
        const gold = try cb.toFloat32(expected, a);
        defer a.free(gold);
        const got = try cb.toFloat32(result, a);
        defer a.free(got);
        try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(gold), std.mem.sliceAsBytes(got));
        for ([_]buffer_mod.DeviceBuffer{ reference.history[0], reference.recurrent }, [_]buffer_mod.DeviceBuffer{ actual.history[0], actual.recurrent }) |left, right| {
            const l = try a.alloc(u8, left.len);
            defer a.free(l);
            const r = try a.alloc(u8, right.len);
            defer a.free(r);
            try left.copyToHost(&compute.ctx, l);
            try right.copyToHost(&compute.ctx, r);
            try compute.ctx.synchronize();
            try std.testing.expectEqualSlices(u8, l, r);
        }
        // Failed states bypass retention, while borrowed model weights remain
        // intact. The packed owner is freed exactly once; views never recycle.
        const before_failure = compute.ctx.device_allocations.snapshot().live;
        const state_bytes = actual.packed_storage.len;
        const before_failed_releases = compute.lighton.state_pool_releases.load(.monotonic);
        actual.failed = true;
        actual.deinit();
        try std.testing.expectEqual(before_failure - state_bytes, compute.ctx.device_allocations.snapshot().live);
        try std.testing.expectEqual(before_failed_releases, compute.lighton.state_pool_releases.load(.monotonic));
        reference.deinit();
        try std.testing.expectEqual(retained, controller.snapshot().backend_scratch_bytes);
        // Mutable external aliases must retain the old independent snapshot.
        const external = try cb.fromFloat32(frozen[0]);
        var external_live = true;
        defer if (external_live) cb.free(external);
        var changed_weights = weights;
        changed_weights[0] = external;
        var detached: recurrent.State = .{};
        defer detached.deinit();
        try compute.prepareLightOnRecurrentState(&detached, changed_weights, counts, 16, vh, false);
        try std.testing.expect(detached.owns_weights[0]);
        try std.testing.expect(detached.weights[0].ptr != tensorFromCt(external).buffer.ptr);
        try compute.kernels.launchFillF32(&compute.ctx, tensorFromCt(external).buffer, counts[0], 0.875);
        const snapshot = try a.alloc(f32, counts[0]);
        defer a.free(snapshot);
        try detached.weights[0].copyToHost(&compute.ctx, std.mem.sliceAsBytes(snapshot));
        try compute.ctx.synchronize();
        try std.testing.expectEqualSlices(f32, frozen[0], snapshot);
        detached.deinit();
        compute.resident_training_cache = true;
        var training: recurrent.State = .{};
        defer training.deinit();
        try compute.prepareLightOnRecurrentState(&training, weights, counts, 16, vh, false);
        for (training.owns_weights) |ownership| try std.testing.expect(ownership);
        try std.testing.expect(training.release_buffer == null);
        training.deinit();
        compute.resident_training_cache = false;
        for (weights, frozen) |weight, values| {
            const unchanged = try cb.toFloat32(weight, a);
            defer a.free(unchanged);
            try std.testing.expectEqualSlices(f32, values, unchanged);
        }
        try std.testing.expectEqual(retained, controller.snapshot().backend_scratch_bytes);
        // Release caller-owned tensors before their compute owner.
        for (inputs[0..filled]) |input| cb.free(input);
        filled = 0;
        cb.free(expected);
        expected_live = false;
        cb.free(result);
        result_live = false;
        cb.free(external);
        external_live = false;
        compute.deinit();
        owned = false;
        try std.testing.expectEqual(@as(usize, 0), controller.snapshot().backend_scratch_bytes);
    };
}

test "LightOnOCR3 CUDA token burst keeps dependent IDs on device and preserves suppressed ties embeddings and ownership" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    const vocab = 257;
    for ([_]usize{ 1024, 2560 }) |hidden| {
        var compute = try CudaCompute.testing.init(a);
        defer compute.deinit();
        compute.capability_profile = .lightonocr3;
        if (!lightOnDevice(&compute).portableKernels()) return error.SkipZigTest;
        const cb = compute.computeBackend();
        const values = try a.alloc(f32, vocab * hidden);
        defer a.free(values);
        const packed_weights = try a.alloc(u16, values.len);
        defer a.free(packed_weights);
        for (values, packed_weights, 0..) |*value, *bits, i| {
            value.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 31)) - 15)) / 32;
            bits.* = @intCast(@as(u32, @bitCast(value.*)) >> 16);
        }
        const shape = [_]i64{ vocab, @intCast(hidden) };
        const tensor = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(packed_weights), .dtype = .bf16, .shape = &shape, .name = "token-burst.embedding", .allocator = a, .owns_data = false, .owns_shape = false };
        try compute.insertBf16WeightFromTensor(try a.dupe(u8, tensor.name), &tensor);
        try compute.ctx.synchronize();
        const weight = try cb.getWeight(tensor.name);
        defer cb.free(weight);
        for ([_]usize{ 1, 7, 32, 64, 65, 66, 96, 128 }) |rows| {
            for ([_]usize{ 1, 2, 4, 8 }) |steps| {
                for ([_]bool{ false, true }) |suppress| {
                    const ids: []const i32 = if (suppress) &[_]i32{ 5, 16 } else &[_]i32{};
                    var burst = (try CudaCompute.beginLightOnTokenBurst(&cb, weight, rows, steps, hidden, vocab, ids)) orelse return error.UnsupportedOperation;
                    defer burst.deinit();
                    const logits_host = try a.alloc(f32, steps * rows * vocab);
                    defer a.free(logits_host);
                    @memset(logits_host, -0.1);
                    const expected = try a.alloc(u32, steps * rows);
                    defer a.free(expected);
                    for (0..steps) |step| for (0..rows) |row| {
                        const target = 32 + (row * 4 + step * 7) % 200;
                        const base = (step * rows + row) * vocab;
                        logits_host[base + 5] = 100;
                        logits_host[base + 16] = 99;
                        logits_host[base + target] = 10;
                        logits_host[base + target + 1] = 10;
                        expected[step * rows + row] = @intCast(if (suppress) target else 5);
                    };
                    var logits: [8]CT = undefined;
                    var embeddings: [8]CT = undefined;
                    var logits_loaded: usize = 0;
                    var embeddings_loaded: usize = 0;
                    defer for (logits[0..logits_loaded]) |value| cb.free(value);
                    defer for (embeddings[0..embeddings_loaded]) |value| cb.free(value);
                    const before = compute.stats.d2h_bytes;
                    const syncs = compute.stats.download_syncs;
                    for (0..steps) |step| {
                        logits[step] = try cb.fromFloat32Shape(logits_host[step * rows * vocab ..][0 .. rows * vocab], &.{ @intCast(rows), vocab });
                        logits_loaded += 1;
                        try burst.argmax(logits[step], step);
                        embeddings[step] = try burst.embedding(step);
                        embeddings_loaded += 1;
                    }
                    // Every dependent embedding ran without downloading IDs.
                    try std.testing.expectEqual(before, compute.stats.d2h_bytes);
                    var got: [8 * 128]u32 = undefined;
                    try std.testing.expectError(error.InvalidShape, burst.read(got[0..0]));
                    if (steps == 1 and !cudaPinnedScalarDownloadsDisabled()) {
                        var pending = (try burst.beginRead(rows)) orelse return error.UnsupportedOperation;
                        defer pending.deinit();
                        const launches_before = compute.ctx.stats.kernel_launches;
                        try pending.wait();
                        try pending.copy(std.mem.sliceAsBytes(got[0..rows]));
                        burst.noteReadCompleted(launches_before);
                        try std.testing.expectEqual(syncs, compute.stats.download_syncs);
                    } else {
                        try burst.read(got[0 .. steps * rows]);
                        try std.testing.expectEqual(syncs + 1, compute.stats.download_syncs);
                    }
                    try std.testing.expectEqual(before + steps * rows * @sizeOf(u32), compute.stats.d2h_bytes);
                    try std.testing.expectEqualSlices(u32, expected, got[0 .. steps * rows]);
                    for (0..steps) |step| {
                        const actual = try cb.toFloat32(embeddings[step], a);
                        defer a.free(actual);
                        for (0..rows) |row| {
                            const token = expected[step * rows + row];
                            try std.testing.expectEqualSlices(f32, values[token * hidden ..][0..hidden], actual[row * hidden ..][0..hidden]);
                        }
                        const unchanged = try cb.toFloat32(logits[step], a);
                        defer a.free(unchanged);
                        try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(logits_host[step * rows * vocab ..][0 .. rows * vocab]), std.mem.sliceAsBytes(unchanged));
                    }
                    burst.noteCompleted();
                }
            }
        }
        const launches = compute.ctx.stats.kernel_launches;
        try std.testing.expect((try CudaCompute.beginLightOnTokenBurst(&cb, weight, 129, 2, hidden, vocab, &.{})) == null);
        compute.resident_training_cache = true;
        try std.testing.expect((try CudaCompute.beginLightOnTokenBurst(&cb, weight, 1, 2, hidden, vocab, &.{})) == null);
        compute.resident_training_cache = false;
        compute.debug_cuda_graph_capture_active = true;
        try std.testing.expect((try CudaCompute.beginLightOnTokenBurst(&cb, weight, 1, 2, hidden, vocab, &.{})) == null);
        compute.debug_cuda_graph_capture_active = false;
        try std.testing.expectEqual(launches, compute.ctx.stats.kernel_launches);
        try std.testing.expectEqual(@as(u64, 64), compute.lighton.cuda_burst_calls);
        try std.testing.expectEqual(@as(usize, if (cudaPinnedScalarDownloadsDisabled()) 0 else 16), compute.lighton.packed_async_downloads);
        try std.testing.expectEqual(@as(usize, 0), compute.lighton.async_burst_downloads);
        try std.testing.expectEqual(@as(u64, 8), compute.lighton.cuda_burst_max_width);
        // Exceptional/canceled consumers can retire a live bank without a
        // readback: deinit drains its producer before recycling any storage.
        var abandoned = (try CudaCompute.beginLightOnTokenBurst(&cb, weight, 1, 2, hidden, vocab, &.{})).?;
        const input = try cb.fromFloat32(&@as([vocab]f32, @splat(0)));
        defer cb.free(input);
        try abandoned.argmax(input, 0);
        const embedded = try abandoned.embedding(0);
        defer cb.free(embedded);
        const before = compute.stats.d2h_bytes;
        abandoned.deinit();
        try std.testing.expectEqual(before, compute.stats.d2h_bytes);
        const host = try cb.toFloat32(embedded, a);
        defer a.free(host);
        try std.testing.expectEqualSlices(f32, values[0..hidden], host);
    }
}

test "CUDA bounded decoder drains a failed receipt transfer before returning" {
    const Fake = struct {
        var copies: usize = 0;
        var waits: usize = 0;
        var fail_wait = false;
        var active_slot: ?*const @import("../../../burst_readback.zig").Slot = null;
        var destination: ?*anyopaque = null;
        fn current(_: driver_mod.CUcontext) callconv(.c) driver_mod.CUresult {
            return driver_mod.CUDA_SUCCESS;
        }
        fn copy(dst: ?*anyopaque, _: driver_mod.CUdeviceptr, bytes: usize, _: driver_mod.CUstream) callconv(.c) driver_mod.CUresult {
            copies += 1;
            if (destination) |expected| {
                std.debug.assert(expected == dst);
                const output: [*]u8 = @ptrCast(expected);
                @memset(output[0..bytes], 42);
                return driver_mod.CUDA_SUCCESS;
            }
            return 1;
        }
        fn sync(_: driver_mod.CUstream) callconv(.c) driver_mod.CUresult {
            if (active_slot) |slot| std.debug.assert(slot.busy);
            waits += 1;
            if (fail_wait) {
                fail_wait = false;
                return 1;
            }
            return driver_mod.CUDA_SUCCESS;
        }
        fn describe(_: driver_mod.CUresult, name: *?[*:0]const u8) callconv(.c) driver_mod.CUresult {
            name.* = "injected decoder receipt transfer failure";
            return driver_mod.CUDA_SUCCESS;
        }
    };
    const rows = 4;
    const layout = try @import("../../../bounded_decode_graph.zig").StorageLayout.init(rows, 1024, 8, 1);
    var compute = metadataOnlyTestCompute();
    compute.ctx.ctx = @ptrFromInt(1);
    compute.ctx.driver.fns.cuCtxSetCurrent = Fake.current;
    compute.ctx.driver.fns.cuMemcpyDtoHAsync = Fake.copy;
    compute.ctx.driver.fns.cuStreamSynchronize = Fake.sync;
    compute.ctx.driver.fns.cuGetErrorName = Fake.describe;
    compute.ctx.driver.fns.cuGetErrorString = Fake.describe;
    const owner = &compute.bounded_decode_graph;
    owner.rows = rows;
    owner.storage_layout = layout;
    owner.metadata = .{ .ptr = 0x1000, .len = layout.metadata_bytes };
    owner.progress = 2;
    owner.next_positions[0 .. rows * 3].* = @splat(7);
    var claim = CudaCompute.BoundedDecodeClaim{ .compute = &compute, .head_destination = null };
    var burst: CudaCompute.LightOnTokenBurst = undefined;
    burst.drained = false;
    var first: [rows]u32 = @splat(11);
    var second: [rows]u32 = @splat(22);
    Fake.destination = null;
    Fake.copies = 0;
    Fake.waits = 0;
    Fake.fail_wait = false;
    @import("../../../../../test_error_logs.zig").expectErrorLogs(1);
    try std.testing.expectError(error.CudaDriverError, claim.read(&burst, &first, &second));
    try std.testing.expect(burst.drained);
    try std.testing.expectEqual(@as(usize, 1), Fake.copies);
    try std.testing.expectEqual(@as(usize, 1), Fake.waits);
    try std.testing.expectEqual(@as(u32, 2), owner.progress);
    try std.testing.expectEqual(@as([rows * 3]u32, @splat(7)), owner.next_positions[0 .. rows * 3].*);
    try std.testing.expectEqual(@as([rows]u32, @splat(11)), first);
    try std.testing.expectEqual(@as([rows]u32, @splat(22)), second);

    const memory = @import("../../../../../runtime/tier/memory.zig");
    var controller: memory.AdmissionController = .{};
    defer controller.deinit();
    const capacity = @import("../../../burst_readback.zig").capacity;
    var lease = try controller.tryAcquire(.gpu, .{}, .{ .host_scratch_bytes = capacity }, false);
    defer lease.release();
    compute.ctx.video_cache_budget.admission = .{ .controller = &controller, .limits = .{}, .check_live_memory = false };
    var staging: [capacity]u8 = undefined;
    compute.lighton.burst_readback = .{
        .host = .{ .ptr = &staging, .len = capacity },
        .event = @ptrFromInt(1),
        .quota = .{ .raw = lease },
    };
    var out: [44]u8 = undefined;
    Fake.destination = if (cudaPinnedScalarDownloadsDisabled()) &out else &staging;
    const device: buffer_mod.DeviceBuffer = .{ .ptr = 0x2000, .len = out.len };
    burst.drained = false;
    Fake.active_slot = if (cudaPinnedScalarDownloadsDisabled()) null else &compute.lighton.burst_readback;
    defer Fake.active_slot = null;
    Fake.fail_wait = true;
    @import("../../../../../test_error_logs.zig").expectErrorLogs(1);
    try std.testing.expectError(error.CudaDriverError, copyBoundedGraphReceipt(&compute, device, &out, &burst.drained));
    try std.testing.expect(burst.drained);
    try std.testing.expectEqual(@as(usize, 3), Fake.waits);
    try std.testing.expect(!compute.lighton.burst_readback.busy);

    burst.drained = false;
    const backing = try copyBoundedGraphReceipt(&compute, device, &out, &burst.drained);
    try std.testing.expect(burst.drained);
    try std.testing.expectEqual(if (cudaPinnedScalarDownloadsDisabled()) GraphReadbackBacking.request_buffer else .admitted_pinned, backing);
    try std.testing.expectEqual(@as([44]u8, @splat(42)), out);
    try std.testing.expectEqual(@as(usize, 4), Fake.waits);
    try std.testing.expect(!compute.lighton.burst_readback.busy);
    try std.testing.expect(compute.pinned_scalar_download_buffer.host.ptr == null);
}

test "LightOnOCR3 CUDA compact vision norm QKV preserves rounded normalization F32 projection and readonly inputs" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    for ([_]usize{ 768, 1024 }) |dim| {
        var compute = CudaCompute.init(a) catch |err| return @import("../../../testing/device.zig").unavailable(err);
        defer compute.deinit();
        if (!lightOnDevice(&compute).portableKernels()) return error.SkipZigTest;
        compute.capability_profile = .lightonocr3;
        compute.lighton.fused_vision_qkv_enabled = true;
        compute.lighton.bf16_projection_outputs = false;
        compute.cublaslt_bf16_tuning_profile = .off;
        const cb = compute.computeBackend();
        const matrix = try a.alloc(u16, 3 * dim * dim);
        defer a.free(matrix);
        for (matrix, 0..) |*bits, i| bits.* = f32ToBf16BitsRoundNearestEven(@sin(@as(f32, @floatFromInt(i)) * 0.037) * 0.01);
        const matrix_shape = [_]i64{ @intCast(3 * dim), @intCast(dim) };
        const checkpoint = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(matrix), .dtype = .bf16, .shape = &matrix_shape, .name = "vision.norm_qkv.weight", .allocator = a, .owns_data = false, .owns_shape = false };
        try compute.insertBf16WeightFromTensor(try a.dupe(u8, checkpoint.name), &checkpoint);
        const weight = try cb.getWeight(checkpoint.name);
        defer cb.free(weight);
        const gamma_values = try a.alloc(f32, dim);
        defer a.free(gamma_values);
        const beta_values = try a.alloc(f32, dim);
        defer a.free(beta_values);
        const bias_values = try a.alloc(f32, 3 * dim);
        defer a.free(bias_values);
        for (gamma_values, 0..) |*v, i| v.* = 1 + @as(f32, @floatFromInt(i % 13)) / 64;
        for (beta_values, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 7)) - 3)) / 32;
        for (bias_values, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 11)) - 5)) / 128;
        const gamma = try cb.fromFloat32(gamma_values);
        defer cb.free(gamma);
        const beta = try cb.fromFloat32(beta_values);
        defer cb.free(beta);
        const bias = try cb.fromFloat32(bias_values);
        defer cb.free(bias);
        const weights = [_]CT{ gamma, beta, weight, bias };
        for ([_]usize{ 256, 2592 }) |rows| {
            const values = try a.alloc(f32, rows * dim);
            defer a.free(values);
            for (values, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)) * 0.017) * 0.7;
            const input = try cb.fromFloat32Shape(values, &.{ @intCast(rows), @intCast(dim) });
            defer cb.free(input);
            const normalized = try cb.layerNorm(input, gamma, beta, dim, 1e-6);
            defer cb.free(normalized);
            const normalized_values = try cb.toFloat32(normalized, a);
            defer a.free(normalized_values);
            // The fused kernel must round exactly the same F32 norm values
            // that the existing projection stages, including both matrix tails.
            var compact = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, rows * dim * 2);
            defer compact.free(&compute.ctx);
            try compute.lighton.vision_fused.init(&compute.ctx);
            try compute.lighton.vision_fused.norm(&compute.ctx, .{ compact.ptr, tensorFromCt(input).buffer.ptr, tensorFromCt(gamma).buffer.ptr, tensorFromCt(beta).buffer.ptr }, @intCast(rows), @intCast(dim), 1e-6);
            const bits = try a.alloc(u16, rows * dim);
            defer a.free(bits);
            try compact.copyToHost(&compute.ctx, std.mem.sliceAsBytes(bits));
            try compute.ctx.synchronize();
            for (bits, normalized_values) |actual, expected| try std.testing.expectEqual(f32ToBf16BitsRoundNearestEven(expected), actual);
            const reference = try cb.linear(normalized, weight, bias, rows, dim, 3 * dim);
            defer cb.free(reference);
            const casts = compute.stats.bf16_cublaslt_activation_staging_calls;
            const calls = compute.lighton.vision_norm_qkv_calls;
            const projected = (try CudaCompute.lightOnVisionNormQkv(&cb, input, weights, rows, dim, 1e-6)).?;
            defer cb.free(projected);
            try std.testing.expectEqual(tensor_mod.DType.f32, tensorFromCt(projected).dtype);
            try std.testing.expectEqual(calls + 1, compute.lighton.vision_norm_qkv_calls);
            try std.testing.expectEqual(casts, compute.stats.bf16_cublaslt_activation_staging_calls);
            const expected = try cb.toFloat32(reference, a);
            defer a.free(expected);
            const actual = try cb.toFloat32(projected, a);
            defer a.free(actual);
            try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(expected), std.mem.sliceAsBytes(actual));
            const unchanged = try cb.toFloat32(input, a);
            defer a.free(unchanged);
            try std.testing.expectEqualSlices(f32, values, unchanged);
            const launches = compute.ctx.stats.kernel_launches;
            compute.capability_profile = .florence2;
            try std.testing.expect(try CudaCompute.lightOnVisionNormQkv(&cb, input, weights, rows, dim, 1e-6) == null);
            compute.capability_profile = .lightonocr3;
            compute.resident_training_cache = true;
            try std.testing.expect(try CudaCompute.lightOnVisionNormQkv(&cb, input, weights, rows, dim, 1e-6) == null);
            compute.resident_training_cache = false;
            try std.testing.expect(try CudaCompute.lightOnVisionNormQkv(&cb, input, weights, 255, dim, 1e-6) == null);
            try std.testing.expectError(error.InvalidTensorShape, CudaCompute.lightOnVisionNormQkv(&cb, input, weights, rows, dim, 0));
            try std.testing.expectEqual(launches, compute.ctx.stats.kernel_launches);
        }
        for ([_]CT{ gamma, beta, bias }, [_][]const f32{ gamma_values, beta_values, bias_values }) |source, expected| {
            const actual = try cb.toFloat32(source, a);
            defer a.free(actual);
            try std.testing.expectEqualSlices(f32, expected, actual);
        }
        const unchanged_weight = try cb.toFloat32(weight, a);
        defer a.free(unchanged_weight);
        for (matrix, unchanged_weight) |bits, value| try std.testing.expectEqual(@as(u32, bits) << 16, @as(u32, @bitCast(value)));
    }
}

test "LightOnOCR3 CUDA attention projection residual preserves original F32 outputs readonly inputs and prelaunch bounds" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    for ([_][2]usize{ .{ 2048, 1024 }, .{ 4096, 2560 } }) |dims| {
        const in_dim, const hidden = dims;
        var compute = try CudaCompute.testing.init(a);
        defer compute.deinit();
        compute.capability_profile = .lightonocr3;
        compute.lighton.ffn_block_enabled = true;
        compute.lighton.ffn_bf16_inputs = true;
        compute.lighton.bf16_decode_outputs = false;
        compute.lighton.bf16_projection_outputs = false;
        const cb = compute.computeBackend();
        const matrix = try a.alloc(u16, in_dim * hidden);
        defer a.free(matrix);
        for (matrix, 0..) |*value, i| value.* = @truncate(@as(u32, @bitCast(@as(f32, @floatFromInt(@as(i32, @intCast(i % 31)) - 15)) / 1024)) >> 16);
        const shape = [_]i64{ @intCast(hidden), @intCast(in_dim) };
        const host_weight = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(matrix), .dtype = .bf16, .shape = &shape, .name = "projection-residual.weight", .allocator = a, .owns_data = false, .owns_shape = false };
        try compute.insertBf16WeightFromTensor(try a.dupe(u8, host_weight.name), &host_weight);
        try compute.ctx.synchronize();
        const weight = try cb.getWeight(host_weight.name);
        defer cb.free(weight);
        for ([_]usize{ 1, 7, 21, 64, 85, 128, 256, 2316 }) |rows| {
            const values = try a.alloc(f32, rows * in_dim);
            defer a.free(values);
            const prior = try a.alloc(f32, rows * hidden);
            defer a.free(prior);
            for (values, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i)) * 0.013) * 0.1;
            for (prior, 0..) |*v, i| v.* = @cos(@as(f32, @floatFromInt(i)) * 0.017) * 0.3;
            const input = try cb.fromFloat32Shape(values, &.{ @intCast(rows), @intCast(in_dim) });
            defer cb.free(input);
            const residual = try cb.fromFloat32Shape(prior, &.{ @intCast(rows), @intCast(hidden) });
            defer cb.free(residual);
            const projected = try cb.linearNoBias(input, weight, rows, in_dim, hidden);
            defer cb.free(projected);
            const original = try cb.add(projected, residual);
            defer cb.free(original);
            const fused = (try CudaCompute.lightOnProjectionResidual(&cb, input, weight, residual, rows, in_dim, hidden)) orelse return error.TestUnexpectedResult;
            defer cb.free(fused);
            const expected = try cb.toFloat32(original, a);
            defer a.free(expected);
            const actual = try cb.toFloat32(fused, a);
            defer a.free(actual);
            for (expected, actual) |x, y| try std.testing.expectApproxEqAbs(x, y, 2e-4);
            const input_after = try cb.toFloat32(input, a);
            defer a.free(input_after);
            const residual_after = try cb.toFloat32(residual, a);
            defer a.free(residual_after);
            try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(values), std.mem.sliceAsBytes(input_after));
            try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(prior), std.mem.sliceAsBytes(residual_after));
            const launches = compute.ctx.stats.kernel_launches;
            var truncated = tensorFromCt(residual).*;
            truncated.buffer.len = rows * hidden * 4 - 4;
            try std.testing.expectError(error.InvalidShape, CudaCompute.lightOnProjectionResidual(&cb, input, weight, @ptrCast(&truncated), rows, in_dim, hidden));
            compute.resident_training_cache = true;
            try std.testing.expect((try CudaCompute.lightOnProjectionResidual(&cb, input, weight, residual, rows, in_dim, hidden)) == null);
            compute.resident_training_cache = false;
            compute.lighton.bf16_projection_outputs = true;
            try std.testing.expect((try CudaCompute.lightOnProjectionResidual(&cb, input, weight, residual, rows, in_dim, hidden)) == null);
            compute.lighton.bf16_projection_outputs = false;
            try std.testing.expectEqual(launches, compute.ctx.stats.kernel_launches);
        }
        try std.testing.expectEqual(@as(usize, 8), compute.lighton.projection_residual_calls);
        const unchanged = try a.alloc(u16, matrix.len);
        defer a.free(unchanged);
        try tensorFromCt(weight).buffer.copyToHost(&compute.ctx, std.mem.sliceAsBytes(unchanged));
        try compute.ctx.synchronize();
        try std.testing.expectEqualSlices(u16, matrix, unchanged);
    }
}

test "LightOnOCR3 CUDA fused attention inputs preserve original F32 partial Mrope gates and readonly inputs" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = try CudaCompute.testing.init(a);
    defer compute.deinit();
    compute.capability_profile = .lightonocr3;
    compute.lighton.ffn_block_enabled = true;
    compute.lighton.cached_mrope_enabled = true;
    compute.lighton.bf16_decode_outputs = false;
    compute.lighton.bf16_projection_outputs = false;
    const cb = compute.computeBackend();
    var norm_host: [256]f32 = undefined;
    for (&norm_host, 0..) |*v, i| v.* = 1 + @sin(@as(f32, @floatFromInt(i)) * 0.2) * 0.2;
    const norm = try cb.fromFloat32Shape(&norm_host, &.{256});
    defer cb.free(norm);
    for ([_][2]usize{ .{ 8, 2 }, .{ 16, 4 } }) |heads| {
        for ([_]usize{ 1, 2, 7, 21, 85, 128, 662, 2316 }) |rows| {
            const qh, const kh = heads;
            const values = try a.alloc(f32, rows * qh * 512);
            defer a.free(values);
            const keys = try a.alloc(f32, rows * kh * 256);
            defer a.free(keys);
            const positions = try a.alloc(u32, rows * 3);
            defer a.free(positions);
            for (values, 0..) |*v, i| v.* = @sin(@as(f32, @floatFromInt(i % 65536)) * 0.013) * 3;
            for (keys, 0..) |*v, i| v.* = @cos(@as(f32, @floatFromInt(i % 65536)) * 0.017) * 2;
            for (positions, 0..) |*v, i| v.* = @intCast((i * 17 + i / rows * 43) % 1024);
            const input = try cb.fromFloat32Shape(values, &.{ @intCast(rows), @intCast(qh * 512) });
            defer cb.free(input);
            const key = try cb.fromFloat32Shape(keys, &.{ @intCast(rows), @intCast(kh * 256) });
            defer cb.free(key);
            const split = try cb.splitPerHeadGate(input, rows, qh, 256);
            defer cb.free(split.query);
            defer cb.free(split.gate);
            const q_flat = (try cb.reshape2d(split.query, rows * qh, 256)) orelse return error.TestUnexpectedResult;
            defer cb.free(q_flat);
            const k_flat = (try cb.reshape2d(key, rows * kh, 256)) orelse return error.TestUnexpectedResult;
            defer cb.free(k_flat);
            const q_norm = try cb.rmsNorm(q_flat, norm, 256, 1e-6);
            defer cb.free(q_norm);
            const k_norm = try cb.rmsNorm(k_flat, norm, 256, 1e-6);
            defer cb.free(k_norm);
            const q_reshaped = (try cb.reshape2d(q_norm, rows, qh * 256)) orelse return error.TestUnexpectedResult;
            defer cb.free(q_reshaped);
            const k_reshaped = (try cb.reshape2d(k_norm, rows, kh * 256)) orelse return error.TestUnexpectedResult;
            defer cb.free(k_reshaped);
            const q_rope = (try cb.partialMrope(q_reshaped, rows, qh, 256, 10000000, 1, positions, .{ 11, 11, 10 })) orelse return error.TestUnexpectedResult;
            defer cb.free(q_rope);
            const k_rope = (try cb.partialMrope(k_reshaped, rows, kh, 256, 10000000, 1, positions, .{ 11, 11, 10 })) orelse return error.TestUnexpectedResult;
            defer cb.free(k_rope);
            const sigmoid_expected = try cb.sigmoid(split.gate);
            defer cb.free(sigmoid_expected);
            const fused = (try CudaCompute.lightOnAttentionInputs(&cb, input, key, norm, norm, positions, rows, qh, kh)) orelse return error.TestUnexpectedResult;
            defer cb.free(fused.query);
            defer cb.free(fused.key);
            defer cb.free(fused.gate);
            for ([_]CT{ q_rope, k_rope, sigmoid_expected }, [_]CT{ fused.query, fused.key, fused.gate }) |original, actual| {
                const expected = try cb.toFloat32(original, a);
                defer a.free(expected);
                const observed = try cb.toFloat32(actual, a);
                defer a.free(observed);
                for (expected, observed) |x, y| try std.testing.expectApproxEqAbs(x, y, 2e-4);
            }
            if (rows == 2) {
                const Graph = @import("../../../bounded_decode_graph.zig");
                var phase: Graph.GraphPhase = undefined;
                try phase.initInto(.{
                    .epoch = 1,
                    .key = &.{1},
                    .positions = positions,
                    .rows = rows,
                    .hidden = if (qh == 8) 1024 else 2560,
                    .vocab = 8,
                    .future_tokens = 128,
                    .attention_geometry = .{ .heads = qh, .kv_heads = kh, .dim = 256 },
                    .attention_layers = 1,
                    .recurrent_layers = 0,
                });
                try phase.prepareWorkspace(.{ .recurrent_scratch = false, .compact_ffn = null, .projection_staging = false, .fused_attention_inputs = true });
                var metadata = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, phase.storage_layout.metadata_bytes);
                defer metadata.free(&compute.ctx);
                const owner = &compute.bounded_decode_graph;
                owner.storage_layout = phase.storage_layout;
                owner.metadata = metadata;
                owner.rows = rows;
                owner.active = true;
                defer {
                    owner.active = false;
                    owner.metadata = .{};
                    owner.storage_layout = null;
                }
                @memcpy(owner.next_positions[0..positions.len], positions);
                try copyFromHostTracked(&compute, owner.positions(), std.mem.sliceAsBytes(positions));
                const before_allocations = compute.stats.device_alloc_calls;
                const assigned = (try CudaCompute.lightOnAttentionInputs(&cb, input, key, norm, norm, positions, rows, qh, kh)) orelse return error.TestUnexpectedResult;
                defer cb.free(assigned.query);
                defer cb.free(assigned.key);
                defer cb.free(assigned.gate);
                try std.testing.expectEqual(before_allocations, compute.stats.device_alloc_calls);
                const shape = try Graph.AttentionInputs.init(rows, qh, kh, 256);
                const expected_addresses = (try owner.bindAttentionInputs(shape)).?;
                for ([_]CT{ fused.query, fused.key, fused.gate }, [_]CT{ assigned.query, assigned.key, assigned.gate }, expected_addresses) |original, actual, buffer| {
                    try std.testing.expectEqual(buffer.ptr, tensorFromCt(actual).buffer.ptr);
                    try std.testing.expect(!tensorFromCt(actual).owns_buffer);
                    const expected = try cb.toFloat32(original, a);
                    defer a.free(expected);
                    const observed = try cb.toFloat32(actual, a);
                    defer a.free(observed);
                    try std.testing.expectEqualSlices(f32, expected, observed);
                }
            }
            const input_after = try cb.toFloat32(input, a);
            defer a.free(input_after);
            const keys_after = try cb.toFloat32(key, a);
            defer a.free(keys_after);
            try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(values), std.mem.sliceAsBytes(input_after));
            try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(keys), std.mem.sliceAsBytes(keys_after));
            const launches = compute.ctx.stats.kernel_launches;
            var truncated = tensorFromCt(input).*;
            truncated.buffer.len = values.len * 4 - 4;
            try std.testing.expectError(error.InvalidShape, CudaCompute.lightOnAttentionInputs(&cb, @ptrCast(&truncated), key, norm, norm, positions, rows, qh, kh));
            try std.testing.expectError(error.InvalidShape, CudaCompute.lightOnAttentionInputs(&cb, input, key, norm, norm, positions[0 .. positions.len - 1], rows, qh, kh));
            compute.resident_training_cache = true;
            try std.testing.expect((try CudaCompute.lightOnAttentionInputs(&cb, input, key, norm, norm, positions, rows, qh, kh)) == null);
            compute.resident_training_cache = false;
            try std.testing.expectEqual(launches, compute.ctx.stats.kernel_launches);
        }
    }
    try std.testing.expectEqual(@as(usize, 18), compute.lighton.attention_inputs.calls);
    const norm_after = try cb.toFloat32(norm, a);
    defer a.free(norm_after);
    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&norm_host), std.mem.sliceAsBytes(norm_after));
}

test "CUDA typed recurrent SDK failure retains original allocating root and PAGE quota until checked retry" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    const Memory = @import("../../../../../runtime/tier/memory.zig");
    const Sink = @import("../../../../../execution/retirement_sink.zig");
    var compute = try CudaCompute.testing.init(std.testing.allocator);
    defer compute.deinit();
    compute.lighton.state_pool_enabled = false;
    var controller = Memory.AdmissionController{};
    var page = try controller.tryAcquire(.gpu, .{}, .{ .backend_scratch_bytes = 64 }, false);
    defer page.release();
    const original_live = compute.ctx.device_allocations.snapshot().live;
    var state = @import("../../../gated_delta.zig").State{ .ctx = &compute.ctx, .release_context = &compute, .release_buffer = &recycleLightOnStateBuffer, .prepare_release_with_cleanup = &prepareLightOnStateReleaseWithCleanup, .release_buffer_with_cleanup = &recycleLightOnStateBufferWithCleanup, .owns_weights = @splat(false), .packed_storage = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, 64) };
    defer state.deinitWithCleanup(.{ .outside_execution = true }) catch platform.inference_process_supervisor.restartWorker();
    const root = state.packed_storage.ptr;
    state.history[0] = .{ .ptr = root, .len = 32, .borrowed = true };
    const Free = struct {
        fn fail(_: driver_mod.CUdeviceptr) callconv(.c) driver_mod.CUresult {
            return 700;
        }
    };
    const original = compute.ctx.driver.fns.cuMemFree;
    compute.ctx.driver.fns.cuMemFree = Free.fail;
    defer compute.ctx.driver.fns.cuMemFree = original;
    var sink = try Sink.Ref.create();
    defer sink.release();
    var guard = try sink.enter();
    defer guard.finish();
    var epoch = try guard.retainEpoch();
    defer epoch.release();
    try std.testing.expectError(error.CudaDriverError, state.deinitWithCleanup(.{ .boundary = &epoch }));
    try std.testing.expectEqual(root, state.packed_storage.ptr);
    try std.testing.expectEqual(original_live + 64, compute.ctx.device_allocations.snapshot().live);
    try std.testing.expectEqual(@as(usize, 64), controller.snapshot().backend_scratch_bytes);
    compute.ctx.driver.fns.cuMemFree = original;
    try state.deinitWithCleanup(.{ .boundary = &epoch });
    try std.testing.expectEqual(original_live, compute.ctx.device_allocations.snapshot().live);
    try std.testing.expectEqual(@as(usize, 64), controller.snapshot().backend_scratch_bytes);
    // The same checked branch also preserves a root transferred into the
    // original deferred-free queue, rather than dropping failed SDK custody.
    compute.runtime_policy.max_temp_buffers = 0;
    compute.ocr_deferred_free_budget_bytes = 0;
    var deferred = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, 64);
    defer _ = deferred.freeChecked(&compute.ctx) catch platform.inference_process_supervisor.restartWorker();
    const deferred_root = deferred.ptr;
    compute.ctx.driver.fns.cuMemFree = Free.fail;
    try std.testing.expectError(error.CudaDriverError, releaseDeviceBufferUsing(&compute, &deferred, true, .recycle));
    var retained = deferred.ptr == deferred_root;
    for (compute.deferred_device_frees.items) |value| if (value.ptr == deferred_root) {
        retained = true;
    };
    try std.testing.expect(retained);
    try std.testing.expectEqual(original_live + 64, compute.ctx.device_allocations.snapshot().live);
    compute.ctx.driver.fns.cuMemFree = original;
    _ = try deferred.freeChecked(&compute.ctx);
    try synchronizeAndDrainDeferredDeviceFreesUnlockedUsing(&compute, true);
    try std.testing.expectEqual(original_live, compute.ctx.device_allocations.snapshot().live);
    guard.finish();
    page.release();
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().backend_scratch_bytes);
}

test "CUDA NativeState teardown publishes KV retirement and preserves host owners until failed recurrent SDK root retries" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    const StateRuntime = @import("../../../../../execution/decode_state_runtime.zig");
    const Manager = @import("../../../../../runtime/kv/manager.zig").KvManager;
    const Sink = @import("../../../../../execution/retirement_sink.zig");
    const a = std.testing.allocator;
    var compute = try CudaCompute.testing.init(a);
    defer compute.deinit();
    compute.lighton.state_pool_enabled = false;
    var manager = Manager.init(a);
    defer manager.deinit();
    const config: kv_pool_mod.KvPoolConfig = .{ .backend = .cuda, .dtype = .f16, .page_size_tokens = 4, .num_layers_packed = 1, .num_kv_heads = 1, .head_dim = 8 };
    const pool = try manager.addPool(config);
    var storage = try kv_storage_runtime.KvStorageRuntime.init(a, config);
    defer storage.deinit();
    const backend = compute.computeBackend();
    try backend.provisionKvDeviceWriteHook(&storage);
    var state = StateRuntime.NativeDecodeState.initPaged(a, &manager, pool, null);
    var live = true;
    defer if (live) state.deinitWithCleanup(.{ .outside_execution = true }) catch platform.inference_process_supervisor.restartWorker();
    state.kv_storage = &storage;
    var mutex: std.atomic.Mutex = .unlocked;
    state.kv_lock = &mutex;
    try state.notePrefill(1);
    const sequence = state.sequence_id orelse return error.MissingActualKvSequence;
    try state.ensureRecurrentStateCache(.{ .family = .qwen3_5, .num_hidden_layers = 1, .qwen35_has_linear_attention = true, .recurrent_device_only_state = true, .qwen35_full_attention_interval = 4, .qwen35_linear_num_key_heads = 1, .qwen35_linear_num_value_heads = 1, .qwen35_linear_key_head_dim = 128, .qwen35_linear_value_head_dim = 128, .qwen35_linear_conv_kernel_dim = 4 });
    try state.moe_runtime.prepareLayer(0, 1);
    const original_live = compute.ctx.device_allocations.snapshot().live;
    const root = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, 64);
    state.recurrent_state_cache.?.layers[0].cuda_device = .{ .ctx = &compute.ctx, .release_context = &compute, .release_buffer = &recycleLightOnStateBuffer, .prepare_release_with_cleanup = &prepareLightOnStateReleaseWithCleanup, .release_buffer_with_cleanup = &recycleLightOnStateBufferWithCleanup, .owns_weights = @splat(false), .packed_storage = root };
    const Free = struct {
        fn fail(_: driver_mod.CUdeviceptr) callconv(.c) driver_mod.CUresult {
            return 700;
        }
    };
    const actual_free = compute.ctx.driver.fns.cuMemFree;
    compute.ctx.driver.fns.cuMemFree = Free.fail;
    defer compute.ctx.driver.fns.cuMemFree = actual_free;
    var sink = try Sink.Ref.create();
    defer sink.release();
    var guard = try sink.enter();
    defer guard.finish();
    var epoch = try guard.retainEpoch();
    defer epoch.release();
    try std.testing.expectError(error.CudaDriverError, state.deinitWithCleanup(.{ .boundary = &epoch }));
    try std.testing.expect(state.sequence_id == null and state.kv_view == null);
    try std.testing.expect(manager.tokenCount(sequence) == null and storage.tokenCount(sequence) == null);
    try std.testing.expectEqual(root.ptr, state.recurrent_state_cache.?.layers[0].cuda_device.packed_storage.ptr);
    try std.testing.expectEqual(@as(usize, 1), state.moe_runtime.layers.items.len);
    try std.testing.expect(state.kv_block_ids.items.len != 0);
    try std.testing.expectEqual(original_live + 64, compute.ctx.device_allocations.snapshot().live);
    compute.ctx.driver.fns.cuMemFree = actual_free;
    try state.deinitWithCleanup(.{ .boundary = &epoch });
    live = false;
    try std.testing.expect(state.recurrent_state_cache == null and state.kv_manager == null and state.kv_storage == null);
    try std.testing.expectEqual(@as(usize, 0), state.kv_block_ids.capacity);
    try std.testing.expectEqual(@as(usize, 0), state.selection_queries.capacity);
    try std.testing.expectEqual(@as(usize, 0), state.moe_runtime.layers.items.len);
    try std.testing.expectEqual(original_live, compute.ctx.device_allocations.snapshot().live);
    // Fully consumed typed teardown is harmless; no retired sequence/list is
    // revisited, unlike the partial-failure retry above.
    try state.deinitWithCleanup(.{ .boundary = &epoch });
}

test "CUDA derived BF16 input and gate-up caches cold fund exact sources before numerical ownership and keep warm pointers" {
    if (comptime !cuda_enabled) return error.SkipZigTest;
    const a = std.testing.allocator;
    const Cache = @import("../../../prepared_cache.zig");
    const Domain = @import("../../../../../runtime/tier/admission_domain.zig").Domain;
    const Sink = @import("../../../../../execution/retirement_sink.zig");
    const owner = try Domain.create();
    defer owner.release();
    const pin = owner.pin();
    defer pin.release();
    var compute = try CudaCompute.testing.init(a);
    defer compute.deinit();
    compute.capability_profile = .lightonocr3;
    compute.lighton.fused_projections = true;
    compute.lighton.fused_ffn = true;
    compute.lighton.ffn_bf16_inputs = false;
    compute.lighton.bf16_projection_outputs = false;
    if (!lightOnDevice(&compute).portableKernels() or !cudaCublasLtEnabled() or compute.cublaslt == null or compute.kernels.activation_multiply_fused_gate_up_f32 == null) return error.SkipZigTest;
    const cb = compute.computeBackend();
    const names = [_][]const u8{
        "model.layers.0.linear_attn.in_proj_qkv.weight", "model.layers.0.linear_attn.in_proj_z.weight", "model.layers.0.linear_attn.in_proj_b.weight", "model.layers.0.linear_attn.in_proj_a.weight",
        "model.layers.0.mlp.gate_proj.weight",           "model.layers.0.mlp.up_proj.weight",           "model.layers.0.mlp.down_proj.weight",
    };
    const widths = [_]usize{ 6144, 2048, 16, 16, 3584, 3584, 1024 };
    var weights: [7]CT = undefined;
    var acquired: usize = 0;
    defer for (weights[0..acquired]) |weight| cb.free(weight);
    for (names, widths, 0..) |name, width, index| {
        const columns: usize = if (index == 6) 3584 else 1024;
        const values = try a.alloc(u16, width * columns);
        defer a.free(values);
        for (values, 0..) |*value, i| value.* = @intCast(@as(u32, @bitCast(@as(f32, @floatFromInt(@as(i32, @intCast((i * 7 + index * 11) % 29)) - 14)) / 1024)) >> 16);
        const shape = [_]i64{ @intCast(width), @intCast(columns) };
        const tensor: tensor_mod.Tensor = .{ .data = std.mem.sliceAsBytes(values), .dtype = .bf16, .shape = &shape, .name = name, .allocator = a, .owns_data = false, .owns_shape = false };
        try compute.insertBf16WeightFromTensor(try a.dupe(u8, name), &tensor);
        weights[index] = try cb.acquireWeight(name);
        acquired += 1;
    }
    try compute.publishLightOnNormCatalog();
    var config: @import("../../../../../models/gpt.zig").Config = .{ .hidden_size = 1024, .intermediate_size = 3584, .num_hidden_layers = 1, .num_attention_heads = 8, .vocab_size = 64 };
    config.family = .qwen3_5;
    config.qwen35_has_linear_attention = true;
    config.qwen35_linear_num_key_heads = 16;
    config.qwen35_linear_num_value_heads = 16;
    config.qwen35_linear_key_head_dim = 128;
    config.qwen35_linear_value_head_dim = 128;
    config.qwen35_linear_conv_kernel_dim = 4;
    var storage: [3]Cache.Request = undefined;
    var builder: Cache.Builder = .{ .storage = &storage };
    try compute.appendDerivedWeightWorkload(config, &builder);
    try std.testing.expectEqual(@as(usize, 2), builder.len);
    var invalid = storage[0].derived_weight;
    invalid.sources[0] = 1;
    const before_invalid = compute.ctx.device_allocations.snapshot();
    try std.testing.expectError(error.PreparedCachePlanChanged, compute.validateDerivedWeight(invalid, true));
    try std.testing.expectEqualDeep(before_invalid, compute.ctx.device_allocations.snapshot());
    try builder.add(.{ .ocr_retention = .{ .cache_bytes = 0, .deferred_bytes = 0, .pressure_step = @bitSizeOf(usize) } });
    const Probe = struct {
        gate: std.atomic.Mutex = .unlocked,
        callbacks: usize = 0,
        under_gate: bool = false,
        fn observe(self: *@This()) void {
            self.callbacks += 1;
            if (self.gate.tryLock()) self.gate.unlock() else self.under_gate = true;
        }
        fn reserve(raw: *anyopaque, _: @import("../../../../../runtime/tier/memory.zig").AdmissionAmounts) @import("../../../../../runtime/tier/memory.zig").AdmissionResourceError!usize {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.observe();
            return self.callbacks;
        }
        fn retain(raw: *anyopaque, _: usize, _: @import("../../../../../runtime/tier/memory.zig").AdmissionAmounts) @import("../../../../../runtime/tier/memory.zig").AdmissionResourceError!void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.observe();
        }
        fn release(raw: *anyopaque, _: usize) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.observe();
        }
    };
    var probe: Probe = .{};
    try owner.controller.configureResourceBudget(.{ .context = &probe, .try_reserve = Probe.reserve, .retain = Probe.retain, .release = Probe.release });
    const desired: @import("../../../video_cache_budget.zig").Admission = .{ .controller = &owner.controller, .limits = .{ .backend_limit_bytes = 64 * 1024 * 1024, .scratch_limit_bytes = 1 }, .check_live_memory = false };
    compute.constant_policy = desired;
    compute.ctx.video_cache_budget.admission = desired;
    const data: [1024]f32 = @splat(0.125);
    const input = try cb.fromFloat32Shape(&data, &.{ 1, 1024 });
    defer cb.free(input);
    const ffn: ops.GatedFfnNoBiasRequest = .{ .input = input, .gate_weight = weights[4], .up_weight = weights[5], .down_weight = weights[6], .rows = 1, .hidden_size = 1024, .intermediate_size = 3584, .activation = .silu };
    try std.testing.expect(try CudaCompute.lightOnInputProjections(&cb, input, weights[0..4].*, 1, 1024, 6144, 2048, 16) == null);
    if (try cb.gatedFfnNoBias(&ffn)) |ordinary| cb.free(ordinary);
    try std.testing.expectEqual(@as(usize, 0), compute.lighton.projection_cache.count());
    try std.testing.expectEqual(@as(usize, 0), compute.lighton.gate_up_cache.count());
    try std.testing.expectEqual(@as(usize, 0), owner.controller.snapshot().backend_weight_bytes);
    const funding = try Cache.Funding.create(builder.workload());
    defer funding.finishOutsideExecution();
    try compute.snapshotLightOnNormFunding(funding, desired);
    try funding.fundLightOnOutsideExecution(&pin);
    var source = try Sink.Ref.create();
    defer source.release();
    var guard = try source.enter();
    defer guard.finish();
    var epoch = try guard.retainEpoch();
    defer epoch.release();
    var gate_owned = false;
    defer if (gate_owned) probe.gate.unlock();
    try std.testing.expect(probe.gate.tryLock());
    gate_owned = true;
    try CudaCompute.beginLightOnNormFunding(&compute, builder.workload(), funding, &epoch, desired);
    var bound = true;
    defer if (bound) CudaCompute.unbindCacheFunding(&cb, &compute, funding);
    const before = probe.callbacks;
    var addresses: [2]driver_mod.CUdeviceptr = @splat(0);
    for (0..2) |iteration| {
        const outputs = (try CudaCompute.lightOnInputProjections(&cb, input, weights[0..4].*, 1, 1024, 6144, 2048, 16)).?;
        defer for (outputs) |output| cb.free(output);
        for (outputs, weights[0..4], widths[0..4]) |output, weight, width| {
            const separate = try cb.linearNoBias(input, weight, 1, 1024, width);
            defer cb.free(separate);
            const expected = try cb.toFloat32(separate, a);
            defer a.free(expected);
            const actual = try cb.toFloat32(output, a);
            defer a.free(actual);
            for (expected, actual) |x, y| try std.testing.expectApproxEqAbs(x, y, 2e-4);
        }
        const output = (try cb.gatedFfnNoBias(&ffn)).?;
        defer cb.free(output);
        const gate_values = try cb.linearNoBias(input, weights[4], 1, 1024, 3584);
        defer cb.free(gate_values);
        const up_values = try cb.linearNoBias(input, weights[5], 1, 1024, 3584);
        defer cb.free(up_values);
        const activated_gate = try cb.silu(gate_values);
        defer cb.free(activated_gate);
        const activated = try cb.multiply(activated_gate, up_values);
        defer cb.free(activated);
        const separate_ffn = try cb.linearNoBias(activated, weights[6], 1, 3584, 1024);
        defer cb.free(separate_ffn);
        const expected_ffn = try cb.toFloat32(separate_ffn, a);
        defer a.free(expected_ffn);
        const actual_ffn = try cb.toFloat32(output, a);
        defer a.free(actual_ffn);
        for (expected_ffn, actual_ffn) |x, y| try std.testing.expectApproxEqAbs(x, y, 2e-4);

        var pair_it = compute.lighton.gate_up_cache.valueIterator();
        var projection_it = compute.lighton.projection_cache.valueIterator();
        const pair = pair_it.next().?.buffer.ptr;
        const projection = projection_it.next().?.buffer.ptr;
        if (iteration == 0) addresses = .{ projection, pair } else try std.testing.expectEqualDeep(addresses, [2]driver_mod.CUdeviceptr{ projection, pair });
        try std.testing.expectEqual(before, probe.callbacks);
    }
    try std.testing.expectEqual(@as(usize, 16842752 + 14680064), owner.controller.snapshot().backend_weight_bytes);
    try std.testing.expectEqual(@as(usize, 0), owner.controller.snapshot().backend_scratch_bytes);
    CudaCompute.unbindCacheFunding(&cb, &compute, funding);
    bound = false;
    probe.gate.unlock();
    gate_owned = false;
    guard.finish(); // publication A is gone; concrete cache owners remain
    var final_guard = try source.enter();
    defer final_guard.finish();
    var final_epoch = try final_guard.retainEpoch();
    defer final_epoch.release();
    try std.testing.expect(probe.gate.tryLock());
    gate_owned = true;
    const Free = struct {
        fn fail(_: driver_mod.CUdeviceptr) callconv(.c) driver_mod.CUresult {
            return 1;
        }
    };
    const actual_free = compute.ctx.driver.fns.cuMemFree;
    compute.ctx.driver.fns.cuMemFree = Free.fail;
    defer compute.ctx.driver.fns.cuMemFree = actual_free;
    try std.testing.expectError(error.CudaDriverError, compute.clearDerivedWeightsWithCleanup(.{ .boundary = &final_epoch }));
    try std.testing.expectEqual(@as(usize, 16842752 + 14680064), owner.controller.snapshot().backend_weight_bytes);
    try std.testing.expectEqual(before, probe.callbacks);
    compute.ctx.driver.fns.cuMemFree = actual_free;
    try compute.clearDerivedWeightsWithCleanup(.{ .boundary = &final_epoch });
    try std.testing.expectEqual(before, probe.callbacks);
    probe.gate.unlock();
    gate_owned = false;
    final_guard.finish();
    try std.testing.expectEqual(@as(usize, 0), owner.controller.snapshot().backend_weight_bytes);
    try std.testing.expect(!probe.under_gate);
}

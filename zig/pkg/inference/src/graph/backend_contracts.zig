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

// Backend-neutral runtime contracts shared by graph/model runtimes and
// concrete backend implementations.
//
// Keep device-specific storage, kernels, and command submission out of this
// file. Those stay in backend modules such as backends/metal_runtime.zig.

const std = @import("std");
const ml = @import("ml");
const runtime = @import("../runtime/root.zig");
const a4b_qualification = @import("../runtime/moe/a4b_qualification.zig");
const gguf_tensor_types = @import("../gguf/tensor_types.zig");
const quant_matmul = @import("quant_matmul.zig");

/// Opaque tensor handle. The concrete type depends on the compute backend.
/// Tensors are freed by the backend that created them.
pub const CT = *anyopaque;

pub const BackendKind = enum {
    native,
    metal,
    pjrt,
    cuda,
    wasm,
    webgpu,
    graph,
};

/// Physical prefill outputs. Tasks choose the consumer contract; native and
/// compiled providers share it without materializing unused vocabulary rows.
pub const PrefillOutputIntent = enum {
    kv_only,
    last_logits,
    greedy_token,
    last_logits_and_hidden,
    greedy_token_and_hidden,

    pub fn capturesHidden(self: PrefillOutputIntent) bool {
        return self == .last_logits_and_hidden or self == .greedy_token_and_hidden;
    }

    pub fn isGreedy(self: PrefillOutputIntent) bool {
        return self == .greedy_token or self == .greedy_token_and_hidden;
    }
};

/// Public residency policy for the qualified Gemma 4 26B-A4B Q4_0 runtime.
/// The execution backend resolves `auto` once, at model load, so a session
/// cannot silently change its memory contract while serving requests.
pub const A4bResidencyMode = enum(u8) {
    auto,
    streamed,
    resident,
};

/// Host-file to CUDA transfer policy for the qualified A4B runtime. `auto`
/// selects the bounded multithreaded pipeline and may fall back to the legacy
/// mmap upload only when the host cannot provide the required pinned staging
/// resources. The choice is frozen at admission.
pub const A4bLoadStrategy = enum(u8) {
    auto,
    pipeline,
    legacy,
};

/// Selection policy for an optional prepared A4B CUDA load pack. Prepared
/// packs are derived, bit-preserving load artifacts; the canonical model
/// remains the source of architecture and tokenizer metadata.
pub const A4bPreparedPackMode = enum(u8) {
    auto,
    off,
    required,
};

/// The complete caller-controlled A4B surface. Expert slots, prefetch depth,
/// worker counts, and routing placement are intentionally backend-owned.
pub const A4bInferenceRequest = struct {
    residency_mode: A4bResidencyMode = .auto,
    /// Total memory envelope in MiB. Zero selects the conservative 2 GiB
    /// streamed floor; an explicitly smaller value is rejected.
    memory_budget_mb: u32 = 0,
    /// Optional KV reservation within the same envelope, in MiB.
    kv_budget_mb: u32 = 0,
    /// Scratch reserved inside the model envelope. Zero selects the 64 MiB default.
    scratch_reserve_mb: u32 = 0,
    load_strategy: A4bLoadStrategy = .auto,
    /// Zero selects the production default. Explicit values are bounded so a
    /// model request cannot create an unbounded host thread pool.
    load_workers: u8 = 0,
    /// Zero selects the production default. This is the aggregate pinned-host
    /// staging envelope rather than a per-worker allocation.
    load_staging_mb: u32 = 0,
    prepared_pack: A4bPreparedPackMode = .auto,
    drop_host_cache_after_load: bool = false,
};

/// The qualified CUDA lane owns the complete packed expert set. This value is
/// the single source of truth for its implicit public request and must be used
/// by device construction, resource admission, and CLI preflight alike.
/// A4B's qualified CUDA envelope, for the A4B-specific listing estimates.
pub const qualified_cuda_a4b_memory_budget_mb: u32 = qualified_a4b_geometries[0].cuda_resident_budget_mb;

/// The non-KV part of a qualified envelope: resident experts, dense
/// weights, overhead and reserve.
fn residentNonKvMb(qualified_mb: u32) u64 {
    const default_kv_mb = A4bInferenceConfig.kvBudgetBytesForBudget(@as(u64, qualified_mb) * 1024 * 1024) / (1024 * 1024);
    return @as(u64, qualified_mb) - default_kv_mb;
}

/// A resident-expert request on CUDA against a qualified envelope of
/// `qualified_mb`: no budget gets the envelope and resident placement; a KV
/// budget alone sits on top of the envelope's non-KV part rather than
/// inside it, which would starve the weights.
pub fn effectiveResidentExpertRequest(request: ?A4bInferenceRequest, qualified_mb: u32) A4bInferenceRequest {
    var effective = request orelse A4bInferenceRequest{};
    if (effective.memory_budget_mb == 0 and effective.kv_budget_mb != 0 and effective.residency_mode != .streamed)
        effective.memory_budget_mb = @intCast(residentNonKvMb(qualified_mb) + effective.kv_budget_mb);
    if (effective.memory_budget_mb == 0)
        effective.memory_budget_mb = qualified_mb;
    if (effective.residency_mode == .auto)
        effective.residency_mode = .resident;
    return effective;
}

/// A CUDA request without a budget gets its geometry's qualified envelope
/// plus a larger KV cache where the device has room for it. The non-KV part
/// is the envelope's, so only the cache grows: the default 1 GiB held
/// prompts to about 2200 tokens.
pub const resident_expert_max_kv_budget_mb: u32 = 8 * 1024;
pub const resident_expert_device_headroom_mb: u32 = 4 * 1024;

/// Scratch a resident request gets beside the grown cache, so prefill
/// admission (`estimateGptGenerationForKvPolicy`, 433 MiB at 2,048 rows of
/// the qualified geometry) can take the largest chunk the device MoE path
/// serves. With the 64 MiB default reserve a prompt past the coalescing
/// limit ran as 256-row chunks.
pub const resident_expert_prefill_scratch_mb: u32 = 512;

/// Weight share a resident request gets beside the grown cache and scratch
/// for prefill-only copies of its weights: BF16 mirrors of the dense Q4_0
/// projections (3,138 MiB). The expert projections read the packed banks the
/// decode kernels use, so the default holds one copy of every expert.
pub const resident_expert_prefill_weights_mb: u32 = 3200;

/// Added to the weight share when packed expert planes are asked for
/// (12,252 MiB for the qualified geometry, a second copy of every expert).
pub const resident_expert_prefill_planes_mb: u32 = 12200;

/// Whether `config` carries the prefill weight share on top of the qualified
/// envelope's.
pub fn residentExpertPrefillWeightsAdmitted(config: A4bInferenceConfig) bool {
    const qualified_mb = config.geometry.cuda_resident_budget_mb;
    if (qualified_mb == 0 or config.residency_mode != .resident) return false;
    const default_reserve_mb = A4bInferenceConfig.default_safety_reserve_bytes / (1024 * 1024);
    const share_mb = residentNonKvMb(qualified_mb) - default_reserve_mb + resident_expert_prefill_weights_mb;
    return (config.memory_budget_bytes -| config.kv_budget_bytes -| config.safety_reserve_bytes) >= share_mb * 1024 * 1024;
}

/// `prefill_scratch_mb` is the scratch reserve to grow to where the device
/// has room for it beside the larger cache (`resident_expert_prefill_scratch_mb`);
/// zero, or a request that names its own reserve, keeps the request's.
/// `prefill_weights_mb` is added to the weights' share where the device
/// still has room after both (`resident_expert_prefill_weights_mb`).
pub fn deviceSizedResidentExpertRequest(request: ?A4bInferenceRequest, geometry: A4bExpertGeometry, device_bytes: u64, prefill_scratch_mb: u32, prefill_weights_mb: u32) ?A4bInferenceRequest {
    const base = request orelse A4bInferenceRequest{};
    const qualified_mb = geometry.cuda_resident_budget_mb;
    if (qualified_mb == 0 or base.residency_mode == .streamed) return request;
    const fixed_mb = residentNonKvMb(qualified_mb);
    if (base.memory_budget_mb == 0 and base.kv_budget_mb != 0) return effectiveResidentExpertRequest(base, qualified_mb);
    if (base.memory_budget_mb != 0 or device_bytes == 0) return request;
    const default_kv_mb = @as(u64, qualified_mb) - fixed_mb;
    const room_mb = device_bytes / (1024 * 1024) -| (fixed_mb + resident_expert_device_headroom_mb);
    const kv_mb = @min(room_mb, resident_expert_max_kv_budget_mb);
    if (kv_mb <= default_kv_mb) return request;
    var sized = base;
    sized.kv_budget_mb = @intCast(kv_mb);
    sized.memory_budget_mb = @intCast(fixed_mb + kv_mb);
    // The reserve grows on top of the envelope, as the cache does: the
    // weights keep the qualified envelope's share.
    const default_reserve_mb: u32 = @intCast(A4bInferenceConfig.default_safety_reserve_bytes / (1024 * 1024));
    if (base.scratch_reserve_mb == 0 and prefill_scratch_mb > default_reserve_mb and room_mb - kv_mb >= prefill_scratch_mb) {
        sized.scratch_reserve_mb = prefill_scratch_mb;
        sized.memory_budget_mb += prefill_scratch_mb - default_reserve_mb;
    }
    const taken_mb = kv_mb + (@max(sized.scratch_reserve_mb, default_reserve_mb) - default_reserve_mb);
    if (prefill_weights_mb != 0 and room_mb >= taken_mb + prefill_weights_mb) sized.memory_budget_mb += prefill_weights_mb;
    return sized;
}

test "resident-expert KV grows with device room and leaves the qualified non-KV envelope" {
    const gib: u64 = 1024 * 1024 * 1024;
    const large = deviceSizedResidentExpertRequest(null, qualified_a4b_geometries[0], 128 * gib, 0, 0).?;
    try std.testing.expectEqual(resident_expert_max_kv_budget_mb, large.kv_budget_mb);
    try std.testing.expectEqual(qualified_cuda_a4b_memory_budget_mb - 1024 + resident_expert_max_kv_budget_mb, large.memory_budget_mb);
    const config = try buildCudaA4bInferenceConfig(large, qualified_a4b_geometries[0]);
    try std.testing.expectEqual(A4bResidencyMode.resident, config.residency_mode);
    // A 24 GiB device keeps the qualified envelope's 1 GiB cache.
    try std.testing.expect(deviceSizedResidentExpertRequest(null, qualified_a4b_geometries[0], 20 * gib, resident_expert_prefill_scratch_mb, 0) == null);
    // An explicit KV budget keeps the non-KV envelope; explicit memory
    // budgets and streamed requests are left alone.
    const kv_only = deviceSizedResidentExpertRequest(.{ .kv_budget_mb = 4096 }, qualified_a4b_geometries[0], 128 * gib, resident_expert_prefill_scratch_mb, 0).?;
    try std.testing.expectEqual(A4bResidencyMode.resident, (try buildCudaA4bInferenceConfig(.{ .kv_budget_mb = 4096 }, qualified_a4b_geometries[0])).residency_mode);
    try std.testing.expectEqual(@as(u32, 4096), kv_only.kv_budget_mb);
    try std.testing.expectEqual(qualified_cuda_a4b_memory_budget_mb - 1024 + 4096, kv_only.memory_budget_mb);
    try std.testing.expectEqual(@as(u32, 9000), deviceSizedResidentExpertRequest(.{ .memory_budget_mb = 9000, .kv_budget_mb = 512 }, qualified_a4b_geometries[0], 128 * gib, resident_expert_prefill_scratch_mb, 0).?.memory_budget_mb);
    try std.testing.expectEqual(@as(u32, 0), deviceSizedResidentExpertRequest(.{ .residency_mode = .streamed }, qualified_a4b_geometries[0], 128 * gib, resident_expert_prefill_scratch_mb, 0).?.kv_budget_mb);
}

test "resident-expert prefill scratch grows beside the device-sized cache and outside the weights' share" {
    const gib: u64 = 1024 * 1024 * 1024;
    const geometry = qualified_a4b_geometries[0];
    const plain = try buildCudaA4bInferenceConfig(deviceSizedResidentExpertRequest(null, geometry, 128 * gib, 0, 0), geometry);
    const grown_request = deviceSizedResidentExpertRequest(null, geometry, 128 * gib, resident_expert_prefill_scratch_mb, 0).?;
    try std.testing.expectEqual(resident_expert_prefill_scratch_mb, grown_request.scratch_reserve_mb);
    const grown = try buildCudaA4bInferenceConfig(grown_request, geometry);
    try std.testing.expectEqual(A4bResidencyMode.resident, grown.residency_mode);
    try std.testing.expectEqual(@as(u64, resident_expert_prefill_scratch_mb) * 1024 * 1024, grown.safety_reserve_bytes);
    try std.testing.expectEqual(plain.kv_budget_bytes, grown.kv_budget_bytes);
    try std.testing.expectEqual(
        plain.memory_budget_bytes - plain.kv_budget_bytes - plain.safety_reserve_bytes,
        grown.memory_budget_bytes - grown.kv_budget_bytes - grown.safety_reserve_bytes,
    );
    // A named reserve is the caller's, and a device with room for the cache
    // alone keeps the default.
    try std.testing.expectEqual(@as(u32, 64), deviceSizedResidentExpertRequest(.{ .scratch_reserve_mb = 64 }, geometry, 128 * gib, resident_expert_prefill_scratch_mb, 0).?.scratch_reserve_mb);
    // The weight share for prefill copies comes after the cache and scratch.
    const with_weights = deviceSizedResidentExpertRequest(null, geometry, 128 * gib, resident_expert_prefill_scratch_mb, resident_expert_prefill_weights_mb).?;
    try std.testing.expectEqual(grown_request.memory_budget_mb + resident_expert_prefill_weights_mb, with_weights.memory_budget_mb);
    try std.testing.expect(residentExpertPrefillWeightsAdmitted(try buildCudaA4bInferenceConfig(with_weights, geometry)));
    try std.testing.expect(!residentExpertPrefillWeightsAdmitted(grown));
    try std.testing.expect(!residentExpertPrefillWeightsAdmitted(plain));
    const no_weight_room = (residentNonKvMb(geometry.cuda_resident_budget_mb) + resident_expert_device_headroom_mb + resident_expert_max_kv_budget_mb + resident_expert_prefill_scratch_mb + 1024) * 1024 * 1024;
    try std.testing.expectEqual(grown_request.memory_budget_mb, deviceSizedResidentExpertRequest(null, geometry, no_weight_room, resident_expert_prefill_scratch_mb, resident_expert_prefill_weights_mb).?.memory_budget_mb);
    const tight_bytes = (residentNonKvMb(geometry.cuda_resident_budget_mb) + resident_expert_device_headroom_mb + resident_expert_max_kv_budget_mb + 100) * 1024 * 1024;
    try std.testing.expectEqual(@as(u32, 0), deviceSizedResidentExpertRequest(null, geometry, tight_bytes, resident_expert_prefill_scratch_mb, 0).?.scratch_reserve_mb);
}

/// The Metal envelope a request without a budget gets on a machine with room
/// for every expert: the qualified resident lane, which decodes about ten
/// times faster than the 2 GiB streamed floor.
pub const metal_resident_a4b_memory_budget_mb: u32 = 16 * 1024;
pub const metal_resident_a4b_kv_budget_mb: u32 = 512;
pub const metal_resident_a4b_min_system_bytes: u64 = 32 * 1024 * 1024 * 1024;

pub fn effectiveMetalA4bRequest(request: ?A4bInferenceRequest, system_memory_bytes: u64) ?A4bInferenceRequest {
    return effectiveMetalA4bRequestWithDefault(request, system_memory_bytes, true);
}

/// `resident_default` is whether a request that names neither a budget nor a
/// placement may take the resident envelope; a request that asks for resident
/// placement gets it either way and leaves the refusal to admission.
pub fn effectiveMetalA4bRequestWithDefault(
    request: ?A4bInferenceRequest,
    system_memory_bytes: u64,
    resident_default: bool,
) ?A4bInferenceRequest {
    var effective = request orelse A4bInferenceRequest{};
    if (effective.memory_budget_mb != 0 or effective.residency_mode == .streamed) return request;
    if (system_memory_bytes < metal_resident_a4b_min_system_bytes) return request;
    if (!resident_default and effective.residency_mode != .resident) return request;
    effective.memory_budget_mb = metal_resident_a4b_memory_budget_mb;
    // Requests admit their own KV on top of the model's reservation, so keep
    // the streamed envelope's reservation; a larger one shortens prompts.
    if (effective.kv_budget_mb == 0) effective.kv_budget_mb = metal_resident_a4b_kv_budget_mb;
    return effective;
}

/// Whether live admission would take the resident envelope from this
/// availability sample, exactly as the load asks for it (requests admit
/// their KV separately). The resident lane keeps every
/// expert page resident, so the envelope is real memory: when the host cannot
/// give it and keep its reserve, the default falls back to the streamed
/// envelope, which loads in 2 GiB. A host that reports no availability keeps
/// the resident default.
pub fn metalA4bResidentFitsLive(info: ?runtime.tier.memory.SystemMemoryInfo) bool {
    const sample = info orelse return true;
    const capacity = runtime.tier.memory.liveHostAdmissionCapacity(sample) orelse return true;
    return capacity >= @as(u64, metal_resident_a4b_memory_budget_mb) * 1024 * 1024;
}

var metal_a4b_resident_default_state = std.atomic.Value(u8).init(0);

/// The process's default placement for Metal A4B requests that name none,
/// decided at the first call and kept: the load plan, the loader and each
/// request resolve the envelope separately and must agree. Kill switch:
/// `ANTFLY_A4B_METAL_RESIDENT_LIVE_FALLBACK=0` keeps the resident default
/// whatever the host reports.
pub fn metalA4bResidentDefault(system_memory_bytes: u64) bool {
    if (system_memory_bytes < metal_resident_a4b_min_system_bytes) return false;
    const decided = metal_a4b_resident_default_state.load(.acquire);
    if (decided != 0) return decided == 1;
    const env = @import("antfly_platform").env;
    const fallback_enabled = if (env.getenv("ANTFLY_A4B_METAL_RESIDENT_LIVE_FALLBACK")) |value|
        !std.mem.eql(u8, value, "0")
    else
        true;
    const info = if (fallback_enabled) runtime.tier.memory.currentSystemMemoryInfo() else null;
    const fits = metalA4bResidentFitsLive(info);
    const wanted: u8 = if (fits) 1 else 2;
    if (metal_a4b_resident_default_state.cmpxchgStrong(0, wanted, .acq_rel, .acquire)) |previous| return previous == 1;
    if (!fits) {
        const sample = info.?;
        std.log.warn(
            "gemma4_a4b_runtime: resident envelope does not fit live memory, loading streamed: needs_mb={d} capacity_mb={d} available_mb={d} total_mb={d}; free memory and restart, or ask for residency_mode=resident, for the resident lane",
            .{
                metal_resident_a4b_memory_budget_mb,
                (runtime.tier.memory.liveHostAdmissionCapacity(sample) orelse 0) / (1024 * 1024),
                (sample.available_bytes orelse 0) / (1024 * 1024),
                sample.total_bytes / (1024 * 1024),
            },
        );
    }
    return fits;
}

test "Metal A4B default placement falls back to streamed when live memory cannot hold the resident envelope" {
    const large: u64 = 36 * 1024 * 1024 * 1024;
    const total: usize = 38_654_705_664;
    // The refused load: 69 percent free on a 36 GiB Mac leaves 17,008 MB of
    // capacity under the node headroom, short of the 16 GiB envelope.
    const tight: runtime.tier.memory.SystemMemoryInfo = .{ .total_bytes = total, .available_bytes = 26_671_746_908, .availability_basis = .macos_memory_pressure };
    // One percent more is enough: the bar is the one admission applies.
    const roomy: runtime.tier.memory.SystemMemoryInfo = .{ .total_bytes = total, .available_bytes = total / 100 * 70, .availability_basis = .macos_memory_pressure };
    try std.testing.expect(!metalA4bResidentFitsLive(tight));
    try std.testing.expect(metalA4bResidentFitsLive(roomy));
    try std.testing.expect(metalA4bResidentFitsLive(null));
    try std.testing.expect(metalA4bResidentFitsLive(.{ .total_bytes = total }));
    // Without room the default is the streamed envelope main loads with.
    try std.testing.expect(effectiveMetalA4bRequestWithDefault(null, large, false) == null);
    const streamed = try buildA4bInferenceConfig(effectiveMetalA4bRequestWithDefault(null, large, false) orelse .{}, qualified_a4b_geometries[0]);
    try std.testing.expectEqual(A4bResidencyMode.streamed, streamed.residency_mode);
    try std.testing.expectEqual(metal_resident_a4b_memory_budget_mb, effectiveMetalA4bRequestWithDefault(null, large, true).?.memory_budget_mb);
    // Asking for resident placement or a budget is not a default.
    try std.testing.expectEqual(metal_resident_a4b_memory_budget_mb, effectiveMetalA4bRequestWithDefault(.{ .residency_mode = .resident }, large, false).?.memory_budget_mb);
    try std.testing.expectEqual(@as(u32, 4096), effectiveMetalA4bRequestWithDefault(.{ .memory_budget_mb = 4096 }, large, false).?.memory_budget_mb);
}

test "Metal A4B requests without a budget get the resident envelope on large machines" {
    const large: u64 = 36 * 1024 * 1024 * 1024;
    const small: u64 = 24 * 1024 * 1024 * 1024;
    try std.testing.expectEqual(metal_resident_a4b_memory_budget_mb, effectiveMetalA4bRequest(null, large).?.memory_budget_mb);
    try std.testing.expect(effectiveMetalA4bRequest(null, small) == null);
    try std.testing.expectEqual(@as(u32, 4096), effectiveMetalA4bRequest(.{ .memory_budget_mb = 4096 }, large).?.memory_budget_mb);
    try std.testing.expectEqual(@as(u32, 0), effectiveMetalA4bRequest(.{ .residency_mode = .streamed }, large).?.memory_budget_mb);
    try std.testing.expectEqual(metal_resident_a4b_memory_budget_mb, effectiveMetalA4bRequest(.{ .residency_mode = .resident }, large).?.memory_budget_mb);
    const config = try buildA4bInferenceConfig(effectiveMetalA4bRequest(null, large).?, qualified_a4b_geometries[0]);
    try std.testing.expectEqual(A4bResidencyMode.resident, config.residency_mode);
    try std.testing.expectEqual(@as(u64, metal_resident_a4b_kv_budget_mb) * 1024 * 1024, config.kv_budget_bytes);
}

pub const A4bExpertGeometry = struct {
    moe_layer_count: u16,
    expert_count: u16,
    top_k: u8,
    hidden_size: u32,
    expert_intermediate_size: u32,
    /// Encoded Q4_0 bytes for gate, up, and down for one routed expert.
    encoded_expert_bytes: u64,
    /// The CUDA memory envelope this geometry was qualified resident in
    /// (every expert slot, dense weights, the default KV and reserve); 0
    /// when none was. The request defaults and graph replay key on it.
    cuda_resident_budget_mb: u32 = 0,
};

/// This is deliberately a single-entry qualification table. Supporting a
/// shape is a release claim, not a best-effort dispatch decision.
pub const qualified_a4b_geometries = [_]A4bExpertGeometry{.{
    .moe_layer_count = a4b_qualification.moe_layer_count,
    .expert_count = a4b_qualification.expert_count,
    .top_k = a4b_qualification.top_k,
    .hidden_size = a4b_qualification.hidden_size,
    .expert_intermediate_size = a4b_qualification.expert_intermediate_size,
    .encoded_expert_bytes = a4b_qualification.encoded_expert_bytes,
    .cuda_resident_budget_mb = 16 * 1024,
}};

/// The largest qualified CUDA resident envelope, for defaults applied before
/// a model's geometry is known.
pub fn maxQualifiedCudaResidentBudgetMb() u32 {
    var largest: u32 = 0;
    for (qualified_a4b_geometries) |geometry| largest = @max(largest, geometry.cuda_resident_budget_mb);
    return largest;
}

pub const A4bInferenceConfig = struct {
    residency_mode: A4bResidencyMode,
    memory_budget_bytes: u64,
    kv_budget_bytes: u64,
    safety_reserve_bytes: u64 = default_safety_reserve_bytes,
    expert_cache_slots: u8,
    geometry: A4bExpertGeometry,
    load_strategy: A4bLoadStrategy,
    load_workers: u8,
    load_staging_bytes: u64,
    prepared_pack: A4bPreparedPackMode,
    drop_host_cache_after_load: bool,

    pub const min_memory_budget_mb: u32 = 2048;
    /// Unassigned headroom inside the public envelope. Sixty-four MiB is the
    /// largest reserve that still admits one complete top-8 route at 2 GiB
    /// with the qualified model's measured static footprint.
    pub const default_safety_reserve_bytes: u64 = 64 * 1024 * 1024;
    pub const static_overhead_bytes: u64 = 700 * 1024 * 1024;
    pub const min_expert_cache_slots: u8 = 8;
    pub const max_expert_cache_slots: u8 = 128;
    pub const expert_arena_alignment: u64 = 16 * 1024;
    pub const default_load_workers: u8 = 4;
    pub const max_load_workers: u8 = 8;
    pub const default_load_staging_mb: u32 = 256;
    pub const min_load_staging_mb: u32 = 64;
    pub const max_load_staging_mb: u32 = 1024;

    pub fn softLimitBytes(self: A4bInferenceConfig) u64 {
        return self.memory_budget_bytes -| self.safety_reserve_bytes;
    }

    pub fn fullResidencyFloorBytes(self: A4bInferenceConfig) u64 {
        const arena_bytes = std.mem.alignForward(
            u64,
            self.geometry.encoded_expert_bytes,
            expert_arena_alignment,
        );
        return static_overhead_bytes + self.kv_budget_bytes +
            @as(u64, self.geometry.moe_layer_count) *
                @as(u64, self.geometry.expert_count) * arena_bytes +
            self.safety_reserve_bytes;
    }

    pub fn kvBudgetBytesForBudget(budget_bytes: u64) u64 {
        const mib: u64 = 1024 * 1024;
        const floor: u64 = 384 * mib;
        const cap: u64 = 1024 * mib;
        const quarter = (budget_bytes / 4 / mib) * mib;
        return @max(floor, @min(quarter, cap));
    }
};

pub const A4bConfigError = error{
    /// The envelope cannot hold the minimum expert cache beside the dense
    /// weights, KV and reserve: a configuration that can never load.
    ExpertBudgetTooSmall,
    /// Full residency was asked for and the envelope cannot hold every
    /// expert slot: a configuration that can never load.
    ResidentExpertBudgetTooSmall,
    A4bUnsupportedArtifact,
    A4bUnsupportedGeometry,
    A4bInvalidLoadWorkers,
    A4bInvalidLoadStagingBudget,
};

/// The qualification table's entry for a model's expert shape (with its
/// qualified envelopes), or null.
pub fn qualifiedGeometry(geometry: A4bExpertGeometry) ?A4bExpertGeometry {
    for (qualified_a4b_geometries) |candidate| {
        var shape = candidate;
        shape.cuda_resident_budget_mb = geometry.cuda_resident_budget_mb;
        if (std.meta.eql(shape, geometry)) return candidate;
    }
    return null;
}

pub fn isQualifiedA4bGeometry(geometry: A4bExpertGeometry) bool {
    return qualifiedGeometry(geometry) != null;
}

/// The message that comes with a budget a configuration can never meet:
/// the expert geometry and the bytes it needs against the bytes it has.
fn noteExpertShortfall(comptime what: []const u8, geometry: A4bExpertGeometry, required: u64, available: u64) void {
    std.log.warn("resident experts: " ++ what ++ " for {d} layers x {d} experts (top {d}, hidden {d}, {d} bytes per expert): needs {d} bytes, the envelope has {d}", .{
        geometry.moe_layer_count, geometry.expert_count, geometry.top_k, geometry.hidden_size, geometry.encoded_expert_bytes, required, available,
    });
}

/// Freeze the public request into a backend-neutral, fail-closed load-time
/// contract. `auto` selects resident only when the complete expert set and
/// reserves fit; there is no partially resident public mode.
pub fn buildA4bInferenceConfig(
    request: A4bInferenceRequest,
    detected: A4bExpertGeometry,
) A4bConfigError!A4bInferenceConfig {
    const geometry = qualifiedGeometry(detected) orelse return error.A4bUnsupportedGeometry;
    if (request.memory_budget_mb != 0 and
        request.memory_budget_mb < A4bInferenceConfig.min_memory_budget_mb)
    {
        noteExpertShortfall("memory budget below the streamed floor", geometry, @as(u64, A4bInferenceConfig.min_memory_budget_mb) * 1024 * 1024, @as(u64, request.memory_budget_mb) * 1024 * 1024);
        return error.ExpertBudgetTooSmall;
    }
    if (request.load_workers > A4bInferenceConfig.max_load_workers)
        return error.A4bInvalidLoadWorkers;
    if (request.load_staging_mb != 0 and
        (request.load_staging_mb < A4bInferenceConfig.min_load_staging_mb or
            request.load_staging_mb > A4bInferenceConfig.max_load_staging_mb))
    {
        return error.A4bInvalidLoadStagingBudget;
    }

    const budget_mb = if (request.memory_budget_mb == 0)
        A4bInferenceConfig.min_memory_budget_mb
    else
        request.memory_budget_mb;
    const budget_bytes = @as(u64, budget_mb) * 1024 * 1024;
    const kv_budget_bytes = if (request.kv_budget_mb == 0)
        A4bInferenceConfig.kvBudgetBytesForBudget(budget_bytes)
    else
        @as(u64, request.kv_budget_mb) * 1024 * 1024;
    const arena_bytes = std.mem.alignForward(
        u64,
        geometry.encoded_expert_bytes,
        A4bInferenceConfig.expert_arena_alignment,
    );
    const reserve_bytes = if (request.scratch_reserve_mb == 0)
        A4bInferenceConfig.default_safety_reserve_bytes
    else
        @as(u64, request.scratch_reserve_mb) * 1024 * 1024;
    if (reserve_bytes < A4bInferenceConfig.default_safety_reserve_bytes) {
        noteExpertShortfall("scratch reserve below the safety reserve", geometry, A4bInferenceConfig.default_safety_reserve_bytes, reserve_bytes);
        return error.ExpertBudgetTooSmall;
    }
    const available = budget_bytes -| A4bInferenceConfig.static_overhead_bytes -|
        kv_budget_bytes -| reserve_bytes;
    const per_slot_bytes = @as(u64, geometry.moe_layer_count) * arena_bytes;
    // The minimum slot count must still fit after carving out a caller's KV
    // reservation. Clamping it up would overcommit the model envelope.
    if ((request.kv_budget_mb != 0 or request.scratch_reserve_mb != 0) and available / per_slot_bytes < A4bInferenceConfig.min_expert_cache_slots) {
        noteExpertShortfall("minimum expert cache does not fit", geometry, per_slot_bytes * A4bInferenceConfig.min_expert_cache_slots, available);
        return error.ExpertBudgetTooSmall;
    }
    const slots: u8 = @intCast(std.math.clamp(
        available / per_slot_bytes,
        @as(u64, A4bInferenceConfig.min_expert_cache_slots),
        @as(u64, A4bInferenceConfig.max_expert_cache_slots),
    ));

    var config = A4bInferenceConfig{
        .residency_mode = .streamed,
        .memory_budget_bytes = budget_bytes,
        .kv_budget_bytes = kv_budget_bytes,
        .safety_reserve_bytes = reserve_bytes,
        .expert_cache_slots = slots,
        .geometry = geometry,
        .load_strategy = request.load_strategy,
        .load_workers = if (request.load_workers == 0)
            A4bInferenceConfig.default_load_workers
        else
            request.load_workers,
        .load_staging_bytes = @as(u64, if (request.load_staging_mb == 0)
            A4bInferenceConfig.default_load_staging_mb
        else
            request.load_staging_mb) * 1024 * 1024,
        .prepared_pack = request.prepared_pack,
        .drop_host_cache_after_load = request.drop_host_cache_after_load,
    };
    const full_resident = @as(u16, slots) == geometry.expert_count and
        budget_bytes >= config.fullResidencyFloorBytes();
    config.residency_mode = switch (request.residency_mode) {
        .auto => if (full_resident) .resident else .streamed,
        .streamed => .streamed,
        .resident => if (full_resident) .resident else {
            noteExpertShortfall("full residency does not fit", geometry, config.fullResidencyFloorBytes(), budget_bytes);
            return error.ResidentExpertBudgetTooSmall;
        },
    };
    return config;
}

pub fn buildCudaA4bInferenceConfig(
    request: ?A4bInferenceRequest,
    geometry: A4bExpertGeometry,
) A4bConfigError!A4bInferenceConfig {
    const qualified = qualifiedGeometry(geometry) orelse return error.A4bUnsupportedGeometry;
    return buildA4bInferenceConfig(effectiveResidentExpertRequest(request, qualified.cuda_resident_budget_mb), qualified);
}

test "A4B explicit KV reservation fits inside the resident or streamed envelope" {
    const geometry = qualified_a4b_geometries[0];
    const config = try buildA4bInferenceConfig(.{ .residency_mode = .resident, .memory_budget_mb = 18432, .kv_budget_mb = 2304 }, geometry);
    try std.testing.expectEqual(@as(u64, 2304 * 1024 * 1024), config.kv_budget_bytes);
    try std.testing.expect(config.fullResidencyFloorBytes() <= config.memory_budget_bytes);
    try std.testing.expectError(error.ExpertBudgetTooSmall, buildA4bInferenceConfig(.{ .residency_mode = .streamed, .memory_budget_mb = 2048, .kv_budget_mb = 2048 }, geometry));
}

test "A4B explicit scratch reserve stays inside the model envelope" {
    const g = qualified_a4b_geometries[0];
    const mib = 1024 * 1024;
    const config = try buildCudaA4bInferenceConfig(.{ .memory_budget_mb = 18432, .kv_budget_mb = 2048, .scratch_reserve_mb = 256 }, g);
    try std.testing.expectEqual(@as(u64, 256 * mib), config.safety_reserve_bytes);
    try std.testing.expectEqual(A4bResidencyMode.resident, config.residency_mode);
    try std.testing.expect(config.fullResidencyFloorBytes() <= config.memory_budget_bytes);
    try std.testing.expectError(error.ExpertBudgetTooSmall, buildA4bInferenceConfig(.{ .scratch_reserve_mb = 16 }, g));
    try std.testing.expectError(error.ExpertBudgetTooSmall, buildA4bInferenceConfig(.{ .scratch_reserve_mb = 2048 }, g));
}

test "A4B inference contract is qualified and budget derived" {
    const geometry = qualified_a4b_geometries[0];
    const floor = try buildA4bInferenceConfig(.{}, geometry);
    try std.testing.expectEqual(A4bResidencyMode.streamed, floor.residency_mode);
    try std.testing.expectEqual(@as(u8, 8), floor.expert_cache_slots);
    try std.testing.expectEqual(@as(u64, 2048) * 1024 * 1024, floor.memory_budget_bytes);
    try std.testing.expectEqual(@as(u64, 512) * 1024 * 1024, floor.kv_budget_bytes);
    try std.testing.expectEqual(A4bLoadStrategy.auto, floor.load_strategy);
    try std.testing.expectEqual(@as(u8, 4), floor.load_workers);
    try std.testing.expectEqual(@as(u64, 256) * 1024 * 1024, floor.load_staging_bytes);

    try std.testing.expectEqual(@as(u8, 24), (try buildA4bInferenceConfig(.{ .memory_budget_mb = 4096 }, geometry)).expert_cache_slots);
    try std.testing.expectEqual(@as(u8, 45), (try buildA4bInferenceConfig(.{ .memory_budget_mb = 6144 }, geometry)).expert_cache_slots);
    try std.testing.expectEqual(@as(u8, 66), (try buildA4bInferenceConfig(.{ .memory_budget_mb = 8192 }, geometry)).expert_cache_slots);

    const arena_bytes = std.mem.alignForward(
        u64,
        geometry.encoded_expert_bytes,
        A4bInferenceConfig.expert_arena_alignment,
    );
    const tracked_floor = A4bInferenceConfig.static_overhead_bytes + floor.kv_budget_bytes +
        @as(u64, geometry.moe_layer_count) * @as(u64, floor.expert_cache_slots) * arena_bytes;
    try std.testing.expect(tracked_floor <= floor.softLimitBytes());

    const resident = try buildA4bInferenceConfig(.{ .memory_budget_mb = 16384 }, geometry);
    try std.testing.expectEqual(A4bResidencyMode.resident, resident.residency_mode);
    try std.testing.expectEqual(@as(u8, 128), resident.expert_cache_slots);
    try std.testing.expect(resident.memory_budget_bytes >= resident.fullResidencyFloorBytes());
}

test "CUDA A4B effective policy defaults to the qualified resident envelope" {
    const geometry = qualified_a4b_geometries[0];
    const implicit = try buildCudaA4bInferenceConfig(null, geometry);
    try std.testing.expectEqual(A4bResidencyMode.resident, implicit.residency_mode);
    try std.testing.expectEqual(
        @as(u64, qualified_cuda_a4b_memory_budget_mb) * 1024 * 1024,
        implicit.memory_budget_bytes,
    );

    const explicit_streamed = try buildCudaA4bInferenceConfig(.{
        .residency_mode = .streamed,
        .memory_budget_mb = 2048,
    }, geometry);
    try std.testing.expectEqual(A4bResidencyMode.streamed, explicit_streamed.residency_mode);
    try std.testing.expectError(
        error.ResidentExpertBudgetTooSmall,
        buildCudaA4bInferenceConfig(.{ .memory_budget_mb = 2048 }, geometry),
    );
}

test "A4B inference contract fails closed" {
    const geometry = qualified_a4b_geometries[0];
    try std.testing.expectError(
        error.ExpertBudgetTooSmall,
        buildA4bInferenceConfig(.{ .memory_budget_mb = 2047 }, geometry),
    );
    try std.testing.expectError(
        error.ResidentExpertBudgetTooSmall,
        buildA4bInferenceConfig(.{ .residency_mode = .resident }, geometry),
    );
    try std.testing.expectError(
        error.A4bInvalidLoadWorkers,
        buildA4bInferenceConfig(.{ .load_workers = 9 }, geometry),
    );
    try std.testing.expectError(
        error.A4bInvalidLoadStagingBudget,
        buildA4bInferenceConfig(.{ .load_staging_mb = 32 }, geometry),
    );
    var wrong = geometry;
    wrong.expert_count -= 1;
    try std.testing.expectError(error.A4bUnsupportedGeometry, buildA4bInferenceConfig(.{}, wrong));
}

pub const TensorStorageClass = enum {
    unknown,
    host_f32,
    host_dense,
    host_packed_quant,
    metal_buffer,
    webgpu_buffer,
    pjrt_buffer,
    cuda_buffer,
    runtime_input,
    constant,
    metadata_view,

    pub fn isHost(self: TensorStorageClass) bool {
        return switch (self) {
            .host_f32, .host_dense, .host_packed_quant, .runtime_input, .constant => true,
            else => false,
        };
    }

    pub fn isDevice(self: TensorStorageClass) bool {
        return switch (self) {
            .metal_buffer, .webgpu_buffer, .pjrt_buffer, .cuda_buffer => true,
            else => false,
        };
    }

    pub fn isViewMetadata(self: TensorStorageClass) bool {
        return self == .metadata_view;
    }
};

pub const TensorStrides = struct {
    values: [ml.graph.shape.max_rank]i64 = @splat(0),
    rank: u8 = 0,

    pub fn init(strides: []const i64) TensorStrides {
        std.debug.assert(strides.len <= ml.graph.shape.max_rank);
        var result = TensorStrides{ .rank = @intCast(strides.len) };
        @memcpy(result.values[0..strides.len], strides);
        return result;
    }

    pub fn none() TensorStrides {
        return .{};
    }

    pub fn dense(shape: ml.graph.Shape) TensorStrides {
        var result = TensorStrides{ .rank = shape.rank() };
        var stride: i64 = 1;
        var axis = shape.rank();
        while (axis > 0) {
            axis -= 1;
            result.values[axis] = stride;
            const dim = shape.dims[axis];
            if (dim > 0) {
                stride = std.math.mul(i64, stride, dim) catch 0;
            } else {
                stride = 0;
            }
        }
        return result;
    }

    pub fn asSlice(self: *const TensorStrides) []const i64 {
        return self.values[0..self.rank];
    }
};

pub const TensorDesc = struct {
    shape: ml.graph.Shape,
    storage: TensorStorageClass = .unknown,
    strides: TensorStrides = .{},
    quant_format: ?quant_matmul.Format = null,
    attention_kv_format: ?quant_matmul.AttentionKvFormat = null,
    attention_storage: ?quant_matmul.AttentionStorage = null,
    view_source: ?ml.graph.NodeId = null,
    resident_backend: ?BackendKind = null,
    /// Proven storage location for a supplied parameter. Unlike uploadability
    /// seeding (`resident_backend`), this never predicts a future transfer.
    current_backend: ?BackendKind = null,
    device_id: u32 = 0,

    pub fn init(shape: ml.graph.Shape, storage: TensorStorageClass) TensorDesc {
        return .{
            .shape = shape,
            .storage = storage,
            .strides = TensorStrides.dense(shape),
        };
    }

    pub fn view(
        shape: ml.graph.Shape,
        source: ml.graph.NodeId,
        strides: TensorStrides,
        resident_backend: ?BackendKind,
        device_id: u32,
    ) TensorDesc {
        return .{
            .shape = shape,
            .storage = .metadata_view,
            .strides = strides,
            .view_source = source,
            .resident_backend = resident_backend,
            .device_id = device_id,
        };
    }

    pub fn packedQuant(shape: ml.graph.Shape, format: quant_matmul.Format) TensorDesc {
        return .{
            .shape = shape,
            .storage = .host_packed_quant,
            .strides = TensorStrides.dense(shape),
            .quant_format = format,
        };
    }

    pub fn attentionKv(
        shape: ml.graph.Shape,
        storage_class: TensorStorageClass,
        kv_format: quant_matmul.AttentionKvFormat,
        attention_storage: quant_matmul.AttentionStorage,
        resident_backend: ?BackendKind,
        device_id: u32,
    ) TensorDesc {
        return .{
            .shape = shape,
            .storage = storage_class,
            .strides = TensorStrides.dense(shape),
            .attention_kv_format = kv_format,
            .attention_storage = attention_storage,
            .resident_backend = resident_backend,
            .device_id = device_id,
        };
    }

    pub fn isView(self: TensorDesc) bool {
        return self.storage.isViewMetadata() or self.view_source != null;
    }

    pub fn isHostResident(self: TensorDesc) bool {
        return self.storage.isHost();
    }

    pub fn isDeviceResident(self: TensorDesc) bool {
        return self.storage.isDevice();
    }

    pub fn isPackedQuant(self: TensorDesc) bool {
        return self.quant_format != null or self.storage == .host_packed_quant;
    }

    pub fn isAttentionKv(self: TensorDesc) bool {
        return self.attention_kv_format != null;
    }
};

pub fn quantFormatFromGgufTensorType(tensor_type: gguf_tensor_types.TensorType) ?quant_matmul.Format {
    return switch (tensor_type) {
        .known => |known| switch (known) {
            .Q4_0 => .q4_0,
            .Q4_1 => .q4_1,
            .Q5_0 => .q5_0,
            .Q5_1 => .q5_1,
            .Q8_0 => .q8_0,
            .Q8_1 => .q8_1,
            .Q2_K => .q2_k,
            .Q3_K => .q3_k,
            .Q4_K => .q4_k,
            .Q5_K => .q5_k,
            .Q6_K => .q6_k,
            .Q8_K => .q8_k,
            .IQ1_S => .iq1_s,
            .IQ1_M => .iq1_m,
            .IQ2_XXS => .iq2_xxs,
            .IQ2_XS => .iq2_xs,
            .IQ2_S => .iq2_s,
            .IQ3_XXS => .iq3_xxs,
            .IQ3_S => .iq3_s,
            .IQ4_NL => .iq4_nl,
            .IQ4_XS => .iq4_xs,
            .TQ1_0 => .tq1_0,
            .TQ2_0 => .tq2_0,
            .I2_S => .i2_s,
            .I8_S => .i8_s,
            .TL1 => .tl1,
            .MXFP4 => .mxfp4,
            .NVFP4 => .nvfp4,
            .Q1_0 => .q1_0,
            else => null,
        },
        .bitnet_tl2 => .tl2,
        else => null,
    };
}

pub const DecoderRuntimeGreedyRequest = struct {
    hidden_size: usize,
    intermediate_size: usize,
    num_layers: usize,
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
    vocab_size: usize,
    kv_tokens: usize,
};

pub const DecoderRuntimePrepareAbsoluteEmbeddingsRequest = struct {
    token_embedding: CT,
    position_embedding: CT,
    vocab_size: usize,
    max_position_embeddings: usize,
    hidden_size: usize,
};

pub const DecoderRuntimeEmbedAbsolutePositionRequest = struct {
    token_id: usize,
    position_id: usize,
    hidden_size: usize,
};

pub const DecoderRuntimePrepareLayerNormRequest = struct {
    slot: usize,
    weight: CT,
    bias: CT,
    hidden_size: usize,
};

pub const DecoderRuntimeEnsureLayerNormSlotRequest = struct {
    /// Explicit invocation scope. Zero never authorizes reuse of an unknown
    /// source across independent calls. No ambient/TLS preparation state.
    preparation_scope: u64 = 0,
    weight: CT,
    bias: CT,
    hidden_size: usize,
    /// The slot is prepared again on every request: keep its parameters in
    /// host-visible device storage where memory is unified, which needs no
    /// upload pass. Backends without such storage ignore it.
    host_visible_storage: bool = false,
    /// The weight and bias are immutable model weights: a backend may keep
    /// the slot for later requests of the model (Metal: on its provider).
    model_lifetime: bool = false,
};

pub const DecoderRuntimeApplyLayerNormRequest = struct {
    slot: usize,
    input: CT,
    hidden_size: usize,
    eps: f32,
};

pub const DecoderRuntimePrepareRmsNormRequest = struct {
    slot: usize,
    weight: CT,
    hidden_size: usize,
};

pub const DecoderRuntimeEnsureRmsNormSlotRequest = struct {
    /// Explicit invocation scope. Zero never authorizes reuse of an unknown
    /// source across independent calls. No ambient/TLS preparation state.
    preparation_scope: u64 = 0,
    weight: CT,
    hidden_size: usize,
};

pub const DecoderRuntimeApplyRmsNormRequest = struct {
    slot: usize,
    input: CT,
    hidden_size: usize,
    eps: f32,
};

pub const DecoderRuntimeApplyLayerNormLinearArgmaxRequest = struct {
    norm_slot: usize,
    linear_slot: usize,
    input: CT,
    hidden_size: usize,
    eps: f32,
    out_dim: usize,
};

pub const DecoderRuntimeApplyLayerNormLinearRequest = struct {
    norm_slot: usize,
    linear_slot: usize,
    input: CT,
    hidden_size: usize,
    eps: f32,
    out_dim: usize,
};

pub const DecoderRuntimeApplyRmsNormLinearArgmaxRequest = struct {
    norm_slot: usize,
    linear_slot: usize,
    input: CT,
    hidden_size: usize,
    eps: f32,
    out_dim: usize,
    suppress_token_ids: []const i32 = &.{},
};

pub const DecoderRuntimeApplyRmsNormLinearRequest = struct {
    norm_slot: usize,
    linear_slot: usize,
    input: CT,
    hidden_size: usize,
    eps: f32,
    out_dim: usize,
    /// Diagnostic-only escape hatch used by the fail-closed LM-head repack
    /// quality campaign. Ordinary full-logit consumers retain checkpoint
    /// semantics through the exact companion slot.
    use_transformed_lm_head: bool = false,
};

pub const DecoderRuntimeApplyLayerNormLinearSampleRequest = struct {
    norm_slot: usize,
    linear_slot: usize,
    input: CT,
    hidden_size: usize,
    eps: f32,
    out_dim: usize,
    temperature: f32,
    top_k: usize,
    top_p: f32,
    min_p: f32,
    repetition_penalty: f32,
    frequency_penalty: f32,
    presence_penalty: f32,
    token_history: []const i64,
};

pub const DecoderRuntimeApplyRmsNormLinearSampleRequest = struct {
    norm_slot: usize,
    linear_slot: usize,
    input: CT,
    hidden_size: usize,
    eps: f32,
    out_dim: usize,
    temperature: f32,
    top_k: usize,
    top_p: f32,
    min_p: f32,
    repetition_penalty: f32,
    frequency_penalty: f32,
    presence_penalty: f32,
    token_history: []const i64,
};

/// Sample from the full logits left resident in the backend's sample-logits
/// buffer by the most recent decode frame's fused lm-head tail.
pub const DecoderRuntimeSampleResidentLogitsRequest = struct {
    /// Identifies the tail that produced the resident buffer. Backends use the
    /// slot and shape to reject sampling when that buffer contains lossy
    /// transformed logits rather than checkpoint-format logits.
    linear_slot: usize,
    hidden_size: usize,
    out_dim: usize,
    /// Gemma-style final-logit softcap applied on-device before sampling
    /// (0 = disabled).
    final_logit_softcap: f32 = 0,
    temperature: f32,
    top_k: usize,
    top_p: f32,
    min_p: f32,
    repetition_penalty: f32,
    frequency_penalty: f32,
    presence_penalty: f32,
    token_history: []const i64,
};

pub const DecoderRuntimePrepareLinearRequest = struct {
    slot: usize,
    weight: CT,
    bias: CT,
    in_dim: usize,
    out_dim: usize,
    retain_dense_fallback: bool = true,
    disable_mapped_quant_weight: bool = false,
    dense_fallback_max_bytes: ?usize = null,
    /// True only for the vocab-projection (lm_head) slot; gates head-specific
    /// prepare transforms (the opt-in Q4 repack) so shape heuristics cannot
    /// misfire on large FFN projections.
    lm_head: bool = false,
    /// Optional slot that retains the checkpoint-format lm_head while `slot`
    /// carries a lossy fast-path transform. Backends that do not implement
    /// exact candidate refinement ignore it.
    lm_head_refine_slot: ?usize = null,
    /// Stage this dense-BF16 slot to Q8_0 at prepare time (half the bytes,
    /// planned quant-MMV route instead of a dense encoder break).
    prefer_q8_over_dense_bf16: bool = false,
    allow_direct_quant_fallback: bool = false,
    prefer_bf16_fallback: bool = false,
    prefer_f16_mps_fallback: bool = false,
    prefer_f32_mps_fallback: bool = false,
    /// A qualified artifact may require its requested dense fallback precision.
    /// Ordinary preferences retain legacy reuse of any compatible dense slot.
    /// The first policy using this is exact PII DeBERTa F32 Metal mirrors.
    require_preferred_dense_precision: bool = false,
};

pub const DecoderRuntimeEnsureLinearSlotRequest = struct {
    pub const ModelSlot = enum { request, reuse, publish };

    /// Explicit invocation scope. Zero never authorizes reuse of an unknown
    /// source across independent calls. No ambient/TLS preparation state.
    preparation_scope: u64 = 0,
    /// Only cold model preparation can publish an immutable F32 slot.
    model_slot: ModelSlot = .request,
    weight: CT,
    bias: ?CT,
    in_dim: usize,
    out_dim: usize,
    /// Keep a dense half-precision mirror of the weight for multi-row inputs
    /// (Metal: an F16 MPS mirror), as prepared encoder slots do.
    prefer_dense_mirror: bool = false,
    /// A published model slot that only ever projects many rows at once
    /// (Metal: the F32 weight runs the MPS matrix product). Ignored by
    /// request slots and by a reuse of an already published slot.
    many_rows: bool = false,
};

pub const DecoderRuntimeApplyLinearRequest = struct {
    slot: usize,
    input: CT,
    in_dim: usize,
    out_dim: usize,
    /// See DecoderRuntimeApplyRmsNormLinearRequest.use_transformed_lm_head.
    use_transformed_lm_head: bool = false,
};

pub const DecoderRuntimeApplyLinearLayerNormRequest = struct {
    linear_slot: usize,
    layer_norm_slot: usize,
    input: CT,
    residual: CT,
    in_dim: usize,
    hidden_size: usize,
    eps: f32,
};

pub const DecoderRuntimeApplyFfnLayerNormRequest = struct {
    first_linear_slot: usize,
    second_linear_slot: usize,
    layer_norm_slot: usize,
    input: CT,
    residual: CT,
    hidden_size: usize,
    intermediate_size: usize,
    eps: f32,
    activation: DecoderRuntimeActivationKind,
};

pub const DecoderRuntimeApplyLinearArgmaxRequest = struct {
    slot: usize,
    input: CT,
    in_dim: usize,
    out_dim: usize,
};

pub const DecoderRuntimeApplyLinearPairRequest = struct {
    slot_a: usize,
    slot_b: usize,
    input: CT,
    in_dim: usize,
    out_dim: usize,
};

pub const DecoderRuntimeApplyLinearQkvRequest = struct {
    q_slot: usize,
    k_slot: usize,
    v_slot: usize,
    input: CT,
    in_dim: usize,
    q_out_dim: usize,
    kv_out_dim: usize,
};

pub const DecoderRuntimeActivationKind = enum(u8) {
    gelu = 0,
    gelu_new = 1,
    silu = 2,
    relu = 3,
    quick_gelu = 4,
    relu_squared = 5,
    gelu_exact = 17,
};

pub const PlannedLayerContract = struct {
    ops: []const u16 = &.{},
    barriers: []const u8 = &.{},
    quant_dispatches: []const u8 = &.{},
    command_ops: []const PlannedCommandOp = &.{},
    start_index: usize = 0,
};

pub const PlannedCommandOp = extern struct {
    kind: u16 = 0,
    barrier_before: u8 = 0,
    quant_dispatch: u8 = 255,
    operator: u8 = 255,
    format: u8 = 255,
    input_dtype: u8 = 0,
    output_dtype: u8 = 0,
    source: u32 = 0,
    region: u32 = 0,
    scope_index: u32 = 0,
    resource_start: usize = 0,
    resource_count: usize = 0,
};

pub const DecoderRuntimeApplyActivationRequest = struct {
    input: CT,
    kind: DecoderRuntimeActivationKind,
    dim: usize,
};

pub const DecoderRuntimeApplyGeluBackwardRequest = struct {
    input: CT,
    upstream_grad: CT,
    dim: usize,
    exact: bool = false,
};

pub const DecoderRuntimeFfnGeluBackwardChainRequest = struct {
    first_lhs: CT,
    first_rhs: CT,
    first_rhs_contract_axis: u32,
    second_lhs: CT,
    second_rhs: CT,
    second_rhs_contract_axis: u32,
    gelu_input: CT,
    output_rhs: CT,
    output_rhs_contract_axis: u32,
    rows: usize,
    hidden_size: usize,
    intermediate_size: usize,
    first_k: usize,
    second_k: usize,
    exact: bool = false,
};

pub const DecoderRuntimeFfnGeluBackwardChainResult = struct {
    first: CT,
    second_branch: CT,
    upstream: CT,
    gelu: CT,
    output: CT,
};

pub const DecoderRuntimeFfnGeluBackwardOutputResult = struct {
    first: CT,
    gelu: CT,
    output: CT,
};

pub const DecoderRuntimeApplyAddRequest = struct {
    lhs: CT,
    rhs: CT,
    dim: usize,
};

pub const DecoderRuntimeApplyAddScaleRequest = struct {
    /// Exact assigned target; unsupported providers decline before submission.
    output: ?CT = null,
    lhs: CT,
    rhs: CT,
    dim: usize,
    scale: f32,
};

pub const DecoderRuntimeApplyScaledAddScaleRequest = struct {
    /// Exact assigned target; unsupported providers decline before submission.
    output: ?CT = null,
    lhs: CT,
    rhs: CT,
    dim: usize,
    lhs_scale: f32,
    output_scale: f32,
    /// When present, round both scaled operands before addition. Requires a
    /// unit output scale. Providers without this route decline before work.
    rhs_scale: ?f32 = null,
};

pub const DecoderRuntimeApplyMultiplyAddRequest = struct {
    /// Exact assigned target; unsupported providers decline before submission.
    output: ?CT = null,
    lhs: CT,
    rhs: CT,
    addend: CT,
    dim: usize,
};

pub const DecoderRuntimeApplyMultiplyAdd2Request = struct {
    /// Exact assigned target; unsupported providers decline before submission.
    output: ?CT = null,
    lhs0: CT,
    rhs0: CT,
    lhs1: CT,
    rhs1: CT,
    dim: usize,
};

pub const AttentionMode = enum {
    dense_causal,
    paged_prefill,
    paged_decode,
};

pub const KvCacheView = struct {
    sequence_id: runtime.kv.manager.SequenceId,
    pool_id: runtime.kv.block.KvPoolId,
    logical_block_count: usize,
    tail_tokens: u16,
    position_offset: usize = 0,
    max_inflight_tokens: usize = 0,
    allow_swa_ring: bool = false,
    logical_blocks: ?[]const runtime.kv.block.KvBlockId = null,
    kv_storage: ?*runtime.kv.storage_runtime.KvStorageRuntime = null,
};

pub const KvBatchView = struct {
    kv_cache: KvCacheView,
    kv_manager: *runtime.kv.manager.KvManager,
    kv_storage: ?*runtime.kv.storage_runtime.KvStorageRuntime = null,
    /// Per-item overrides for mixed prefill+decode batches.
    /// When set, these override the shared AttentionContext fields for this item.
    per_item_query_len: ?usize = null,
    per_item_total_len: ?usize = null,
    per_item_kv_len: ?usize = null,
    per_item_kv_position_offset: ?usize = null,
    per_item_mode: ?AttentionMode = null,
};

pub const AttentionSinkMetadata = struct {
    /// Backend-owned tensor containing one sink value per attention head.
    per_head_tensor: ?CT = null,
    /// Backend-owned slot handle for a prepared per-head sink tensor.
    slot: ?usize = null,

    pub fn hasMetadata(self: AttentionSinkMetadata) bool {
        return self.per_head_tensor != null or self.slot != null;
    }
};

/// Borrowed synchronous live rows and exact mask for an authored dense-prefix
/// program. The supplying cache and Frame retain the actual K/V capacity CTs.
pub const DenseAttentionPrefixBinding = struct {
    live_key_rows: usize,
    mask: ?[]const i64 = null,
};

pub const DenseAttentionRowsBinding = struct {
    mask: ?[]const i64 = null,
};

/// Lexical same-forward K/V sharing. Resolved at the compute facade before
/// dispatch; never submitted to a device or retained by a backend runtime.
pub const ForwardKvReuse = struct {
    pub const Pair = struct { key: CT, value: CT };
    ptr: *anyopaque,
    resolve_fn: *const fn (*anyopaque, usize, bool, CT, CT) anyerror!Pair,

    pub fn resolve(self: @This(), layer: usize, read_only: bool, key: CT, value: CT) !Pair {
        return self.resolve_fn(self.ptr, layer, read_only, key, value);
    }
};

pub const AttentionContext = struct {
    /// Borrowed backend identity for a read-only donor. Backends compare it
    /// with their verified storage owner and never dereference this field.
    read_only_kv_owner: ?*anyopaque = null,
    forward_kv_reuse: ?ForwardKvReuse = null,
    dense_attention_rows: ?DenseAttentionRowsBinding = null,
    dense_attention_prefix: ?DenseAttentionPrefixBinding = null,
    mode: AttentionMode = .dense_causal,
    total_sequence_len: usize,
    query_sequence_len: usize,
    kv_sequence_len: usize,
    kv_position_offset: usize = 0,
    decoder_runtime_resident_kv_sequence_len: ?usize = null,
    decoder_runtime_resident_kv_position_offset: ?usize = null,
    sliding_window: usize = 0,
    /// Optional square [total_sequence_len, total_sequence_len] mask where a
    /// non-zero entry allows attention to bypass the causal future-token mask.
    /// Used by Gemma 3 multimodal prefill to give image soft tokens
    /// bidirectional attention within the same image block.
    attn_or_mask: ?[]const u8 = null,
    /// Ordered, disjoint `[first, end)` prompt positions whose rows see each
    /// other on a sliding-window layer's prefill (an image's soft tokens):
    /// a causal row inside a span also sees the span's later keys. Carried
    /// with the attention call, so a plan holds it; null on global layers.
    visible_spans: ?[]const [2]u32 = null,
    kv_cache: ?KvCacheView = null,
    kv_manager: ?*runtime.kv.manager.KvManager = null,
    kv_storage: ?*runtime.kv.storage_runtime.KvStorageRuntime = null,
    kv_batch: ?[]const KvBatchView = null,
    layer_index: usize = 0,
    /// When true, skip writing K/V to the cache (shared KV layers read from a donor layer).
    skip_kv_write: bool = false,
    /// Optional attention-sink metadata for models that prepend per-head sinks
    /// to the attention score stream. Backends that do not implement sinks
    /// should leave this empty.
    attention_sink: AttentionSinkMetadata = .{},
};

pub const RunDenseFfnResidualRequest = struct {
    first_linear_slot: usize,
    second_linear_slot: usize,
    input: CT,
    residual: CT,
    hidden_size: usize,
    intermediate_size: usize,
    activation: DecoderRuntimeActivationKind,
};

pub const RunGatedFfnResidualRequest = struct {
    gate_linear_slot: usize,
    up_linear_slot: usize,
    down_linear_slot: usize,
    input: CT,
    residual: CT,
    post_gate_rms_norm_slot: ?usize = null,
    post_gate_rms_norm_weight: ?CT = null,
    post_down_rms_norm_slot: ?usize = null,
    post_down_rms_norm_weight: ?CT = null,
    /// Optional scalar applied after the final post-down norm + residual add.
    /// Backends that cannot fuse it should preserve correctness with a fallback.
    output_scale: ?CT = null,
    hidden_size: usize,
    intermediate_size: usize,
    eps: f32 = 0.0,
    activation: DecoderRuntimeActivationKind,
    planned_layer_contract: PlannedLayerContract = .{},
};

/// Bias-free gated FFN. By default it returns the projection alone, including
/// for parallel branches whose residual is applied after combining them.
pub const GatedFfnNoBiasRequest = struct {
    /// When present, project RMSNorm(input, weight + offset) and add the
    /// original input after the down projection. Decline the entire request
    /// if either boundary cannot be honored. Kept as flat fields so a plan
    /// can carry the request (`preNormResidual` reads them as one).
    pre_norm_weight: ?CT = null,
    pre_norm_eps: f32 = 0,
    pre_norm_offset: f32 = 0,
    input: CT,
    gate_weight: CT,
    up_weight: CT,
    down_weight: CT,
    rows: usize,
    hidden_size: usize,
    intermediate_size: usize,
    activation: DecoderRuntimeActivationKind,

    pub const InputNorm = struct { weight: CT, eps: f32, offset: f32 = 0 };

    pub fn preNormResidual(self: *const GatedFfnNoBiasRequest) ?InputNorm {
        const weight = self.pre_norm_weight orelse return null;
        return .{ .weight = weight, .eps = self.pre_norm_eps, .offset = self.pre_norm_offset };
    }

    pub fn setPreNormResidual(self: *GatedFfnNoBiasRequest, norm: ?InputNorm) void {
        self.pre_norm_weight = if (norm) |value| value.weight else null;
        self.pre_norm_eps = if (norm) |value| value.eps else 0;
        self.pre_norm_offset = if (norm) |value| value.offset else 0;
    }
};

/// One pre-norm causal self-attention sublayer over `batch` right-padded
/// prompts of `seq_len` rows (`rows = batch * seq_len`; row `r` at position
/// `r % seq_len`, or at M-RoPE `positions`): RMSNorm(input), no-bias Q/K/V
/// projections, per-head RMSNorm of Q and K, split-half rotary over the
/// whole head, causal
/// grouped-query attention within each prompt, the output projection, and
/// the input added back. Returns `[rows, hidden_size]` F32. A backend that
/// cannot honor every step declines the whole request.
pub const PreNormCausalAttentionRequest = struct {
    input: CT,
    norm_weight: CT,
    q_weight: CT,
    k_weight: CT,
    v_weight: CT,
    o_weight: CT,
    q_norm_weight: CT,
    k_norm_weight: CT,
    eps: f32,
    rows: usize,
    batch: usize,
    seq_len: usize,
    hidden_size: usize,
    heads: usize,
    kv_heads: usize,
    head_dim: usize,
    rope_theta: f32,
    rope_freq_scale: f32 = 1,
    /// Axis-major M-RoPE positions `[3 * rows]` I32 (Qwen3-VL), with the
    /// height and width sections in rotary pairs; null for `r % seq_len`.
    positions: ?CT = null,
    mrope_section_height: u32 = 0,
    mrope_section_width: u32 = 0,
    /// Packed prompts: `[batch + 1]` I32 row offsets (prompt `i` is rows
    /// `[starts[i], starts[i + 1])`, `seq_len` bounds every prompt's length)
    /// with each row's position in `row_positions` (`[rows]` I32) or
    /// `positions`. Null for the right-padded layout.
    starts: ?CT = null,
    row_positions: ?CT = null,
};

pub const RunAttentionRequest = struct {
    q: CT,
    k: CT,
    v: CT,
    attention: AttentionContext,
    attention_sink: AttentionSinkMetadata = .{},
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
};

pub const DeepSeekV4CompressedAttentionPath = enum(u8) {
    heavily_compressed,
    compressed_sparse,
};

/// DeepSeek V4's model contract for compressed attention. Backend
/// implementations should keep their lower-level kernels generic where the
/// operation is reusable compressed-attention/cache maintenance rather than a
/// DeepSeek-only primitive.
pub const DeepSeekV4CompressedComponentRequest = struct {
    projected: CT,
    gate: CT,
    bias: CT,
    norm: CT,
    row_dim: usize,
    gate_width: usize,
};

pub const DeepSeekV4CompressedAttentionRequest = struct {
    cache_key: usize,
    layer_index: usize,
    path: DeepSeekV4CompressedAttentionPath,
    q: CT,
    local_kv: CT,
    sinks: CT,
    compressor: DeepSeekV4CompressedComponentRequest,
    indexer: ?DeepSeekV4CompressedComponentRequest = null,
    index_query: ?CT = null,
    index_head_weights: ?CT = null,
    query_abs_start: usize,
    query_rows: usize,
    total_tokens: usize,
    num_heads: usize,
    head_dim: usize,
    sliding_window: usize,
    compress_rate: usize,
    top_k: usize,
    index_heads: usize = 0,
    index_head_dim: usize = 0,
    rope_dim: usize,
    rope_theta: f32,
    rope_freq_scale: f32 = 1.0,
    rope_consecutive_pairs: bool = false,
    eps: f32,
};

pub const SeedPagedAttentionSpanRequest = struct {
    k: CT,
    v: CT,
    attention: AttentionContext,
    num_kv_heads: usize,
    head_dim: usize,
};

pub const RunAttentionResidualRequest = struct {
    q: CT,
    k: CT,
    v: CT,
    residual: CT,
    attention: AttentionContext,
    attention_sink: AttentionSinkMetadata = .{},
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
    linear_slot: usize,
    pre_linear_rms_norm_slot: ?usize = null,
    post_linear_rms_norm_slot: ?usize = null,
    hidden_size: usize,
    eps: f32,
};

pub const RunAttentionOutputResidualRequest = struct {
    attention_output: CT,
    residual: CT,
    rows: usize,
    attention_input_size: usize,
    hidden_size: usize,
    linear_slot: usize,
    pre_linear_rms_norm_slot: ?usize = null,
    post_linear_rms_norm_slot: ?usize = null,
    eps: f32,
};

pub const RunDenseDecoderBlockRequest = struct {
    q: ?CT = null,
    k: ?CT = null,
    v: ?CT = null,
    attention_input: ?CT = null,
    residual: CT,
    attention: AttentionContext,
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
    fused_qkv_linear_slot: ?usize = null,
    attention_linear_slot: usize,
    attention_pre_linear_rms_norm_slot: ?usize = null,
    attention_post_linear_rms_norm_slot: ?usize = null,
    hidden_size: usize,
    eps: f32,
    ffn_layer_norm_slot: ?usize = null,
    ffn_rms_norm_slot: ?usize = null,
    first_ffn_linear_slot: usize,
    second_ffn_linear_slot: usize,
    intermediate_size: usize,
    activation: DecoderRuntimeActivationKind,
};

pub const RunGatedDecoderBlockRequest = struct {
    q: ?CT = null,
    k: ?CT = null,
    v: ?CT = null,
    attention_input: ?CT = null,
    residual: CT,
    attention: AttentionContext,
    /// Leading output rows unobserved by the prefill frame. K/V appends retain every input row.
    prefill_output_skip_rows: usize = 0,
    num_heads: usize,
    num_kv_heads: usize,
    head_dim: usize,
    q_linear_slot: ?usize = null,
    k_linear_slot: ?usize = null,
    v_linear_slot: ?usize = null,
    q_head_norm_slot: ?usize = null,
    k_head_norm_slot: ?usize = null,
    rope_active_dim: usize = 0,
    rope_theta: f32 = 10000.0,
    rope_freq_scale: f32 = 1.0,
    rope_consecutive_pairs: bool = false,
    global_head_dim: usize = 0,
    attention_linear_slot: usize,
    attention_pre_linear_rms_norm_slot: ?usize = null,
    attention_post_linear_rms_norm_slot: ?usize = null,
    hidden_size: usize,
    eps: f32,
    ffn_layer_norm_slot: ?usize = null,
    ffn_rms_norm_slot: ?usize = null,
    ffn_post_gate_rms_norm_slot: ?usize = null,
    ffn_post_down_rms_norm_slot: ?usize = null,
    gate_ffn_linear_slot: usize,
    up_ffn_linear_slot: usize,
    down_ffn_linear_slot: usize,
    intermediate_size: usize,
    activation: DecoderRuntimeActivationKind,
    ple: ?CT = null,
    ple_gate_linear_slot: ?usize = null,
    ple_proj_linear_slot: ?usize = null,
    ple_post_norm_slot: ?usize = null,
    ple_hidden_size: usize = 0,
    output_scale: ?CT = null,
    output_scale_value: ?f32 = null,
    planned_setup_contract: PlannedLayerContract = .{},
    planned_layer_contract: PlannedLayerContract = .{},
    planned_frame_contract: PlannedLayerContract = .{},
    planned_frame_layer_window: ?PlannedFrameLayerWindow = null,
    graph_plan_tail_vocab_size: usize = 0,
};

pub const PlannedFrameLayerWindow = struct {
    layer_start: usize = 0,
    setup_start: usize = 0,
    block_start: usize = 0,
    layer_end: usize = 0,
};

pub const PagedKvLayerCacheRows = struct {
    k: []f32,
    v: []f32,
};

pub const DirectFamilyTimingSnapshot = struct {
    project_nanos: u128 = 0,
    span_prep_nanos: u128 = 0,
    quant_attn_nanos: u128 = 0,
    block_apply_nanos: u128 = 0,
    frame_wait_nanos: u128 = 0,
    frame_gpu_nanos: u128 = 0,

    pub fn delta(after: DirectFamilyTimingSnapshot, before: DirectFamilyTimingSnapshot) DirectFamilyTimingSnapshot {
        return .{
            .project_nanos = after.project_nanos - before.project_nanos,
            .span_prep_nanos = after.span_prep_nanos - before.span_prep_nanos,
            .quant_attn_nanos = after.quant_attn_nanos - before.quant_attn_nanos,
            .block_apply_nanos = after.block_apply_nanos - before.block_apply_nanos,
            .frame_wait_nanos = after.frame_wait_nanos - before.frame_wait_nanos,
            .frame_gpu_nanos = after.frame_gpu_nanos - before.frame_gpu_nanos,
        };
    }
};

pub const DecoderRuntimePrepareReuseResult = struct {
    prepared: bool = false,
    reserve_kv_tokens: usize = 0,
    fast_hit: bool = false,
    used_greedy: bool = false,
};

pub const DecoderRuntimeDecodeContract = enum(u8) {
    gemma4_gated_ple_shared_kv,
    /// Qualified Gemma 4 26B-A4B qLen=1 decode. The backend owns the packed
    /// expert descriptors and immutable norm vectors for the full token
    /// frame. This text-only GGUF has no per-layer embedding channel.
    gemma4_a4b_shared_kv,
    gliner_deberta_encoder,
    qwen3_dense_text_prefill,
};

pub const DecoderRuntimeDecodeMode = enum(u8) {
    greedy_argmax,
    /// The frame's LM-head logits are sampled before its command buffer is
    /// committed. Backends must reject unsupported configs during preflight;
    /// they may not replay the frame after submission.
    sampled_nucleus,
};

pub const DecoderRuntimeSamplingRequest = struct {
    temperature: f32,
    top_k: usize,
    top_p: f32,
    min_p: f32,
    repetition_penalty: f32,
    frequency_penalty: f32,
    presence_penalty: f32,
    final_logit_softcap: f32 = 0,
    token_history: []const i64,
};

pub const DecoderRuntimeMoeLayerSpec = struct {
    expert_intermediate_size: usize,
    num_experts: usize,
    top_k: usize,
    router_linear_slot: usize,
    router_logit_scale: f32,
};

pub const DecoderRuntimeLayerSpec = struct {
    kv_heads: usize,
    head_dim: usize,
    intermediate_size: usize,
    kv_layer_index: usize,
    shares_kv: bool,
    /// Key and value consume the same raw projection before their distinct head norms.
    tied_kv_projection: bool = false,
    sliding_window: usize,
    /// Frequency-domain width retained for planning and provenance.
    rope_dim: usize,
    /// Prefix width passed to the backend RoPE operation.
    rope_active_dim: usize,
    /// Effective theta for `rope_active_dim`; model-specific frequency-factor
    /// interpretation must be resolved before constructing this backend spec.
    rope_theta: f32,
    attn_pre_norm_slot: usize,
    attn_post_norm_slot: usize,
    ffn_pre_norm_slot: usize,
    ffn_post_norm_slot: usize,
    q_head_norm_slot: ?usize = null,
    k_head_norm_slot: ?usize = null,
    q_linear_slot: usize,
    k_linear_slot: usize,
    v_linear_slot: usize,
    attention_linear_slot: usize,
    gate_ffn_linear_slot: usize,
    up_ffn_linear_slot: usize,
    down_ffn_linear_slot: usize,
    ple_gate_linear_slot: ?usize = null,
    ple_proj_linear_slot: ?usize = null,
    ple_post_norm_slot: ?usize = null,
    output_scale_value: ?f32 = null,
    moe: ?DecoderRuntimeMoeLayerSpec = null,
};

pub const DecoderRuntimeDecodeItem = struct {
    token_id: i64,
    position: usize,
    seq_len: usize,
    attention: AttentionContext,
};

pub const DecoderRuntimeDecodePhase = enum {
    /// Encode, submit, wait, and read the token in one call (default).
    full,
    /// Encode this request's frame from the host token id and submit it
    /// without waiting. Arms the pipelined decode sequence.
    submit_only,
    /// Encode this request's frame using the device-resident token id
    /// (previous frame's argmax output), then wait the previously submitted
    /// frame and write ITS token to output_token_ids[0]. The new frame stays
    /// active and unsubmitted.
    step,
    /// Submit the active frame encoded by a previous `.step` call.
    submit_pending,
    /// Cancel the active frame encoded by a previous `.step` call.
    cancel_pending,
    /// Wait the previously submitted frame and write its token to
    /// output_token_ids[0] without encoding a new frame.
    await_only,
};

pub const DecoderRuntimeDecodeRequest = struct {
    contract: DecoderRuntimeDecodeContract,
    mode: DecoderRuntimeDecodeMode = .greedy_argmax,
    sampling: ?DecoderRuntimeSamplingRequest = null,
    phase: DecoderRuntimeDecodePhase = .full,
    configured_layer_count: usize,
    layer_count: usize,
    hidden_size: usize,
    vocab_size: usize,
    num_attention_heads: usize,
    norm_eps: f32,
    ple_hidden_size: usize,
    token_embedding_scale: f32,
    global_head_dim: usize,
    rope_freq_scale: f32,
    rope_consecutive_pairs: bool,
    activation: DecoderRuntimeActivationKind,
    final_norm_slot: usize,
    final_lm_head_slot: usize,
    ple_model_proj_slot: ?usize = null,
    ple_proj_norm_slot: ?usize = null,
    layers: []const DecoderRuntimeLayerSpec,
    items: []const DecoderRuntimeDecodeItem,
    token_embedding_weight: ?CT = null,
    ple_token_embedding_weight: ?CT = null,
    /// Token ids excluded from greedy argmax. This is part of the greedy
    /// decode contract because the backend-owned path commits KV before the
    /// token id is handed back to the caller.
    suppress_token_ids: []const i32 = &.{},
    /// Optional backend tensor containing one token id per item. When null,
    /// `items[*].token_id` is authoritative.
    input_token_ids: ?CT = null,
    /// Optional backend tensor containing one position per item. When null,
    /// `items[*].position` is authoritative.
    input_positions: ?CT = null,
    /// Optional backend-owned token-id output tensor for the next decode step.
    /// Backends may leave this null and use host writeback only.
    output_token_ids_tensor: ?*CT = null,
    /// Optional backend-owned final hidden output for single-token decode.
    /// When set, successful calls populate it with the row after final norm.
    output_hidden: ?*?CT = null,
    /// When true, `output_hidden` receives the backbone row BEFORE the final
    /// norm instead — for tails that apply the final norm themselves (fused
    /// norm+lm-head sampling).
    output_hidden_pre_norm: bool = false,
    /// Host-visible token writeback for each item. Backends may keep token ids
    /// device-owned internally, but successful calls must populate this slice.
    output_token_ids: []i64,
};

pub const DecoderRuntimePrefillFramePlanRequest = struct {
    contract: DecoderRuntimeDecodeContract,
    layer_count: usize,
    rows: usize,
    batch: usize = 1,
    seq_len: usize = 0,
    hidden_size: usize,
    vocab_size: usize,
    num_attention_heads: usize,
    global_head_dim: usize,
    ple_hidden_size: usize,
    final_norm_slot: usize,
    final_lm_head_slot: usize,
    include_tail: bool = true,
    layers: []const DecoderRuntimeLayerSpec,
};

pub const DecoderRuntimeGraphCommandPlanFrameRequest = struct {
    /// Borrowed per synchronous call only; never saved in a prepared plan.
    cleanup: ?*const @import("../execution/cleanup_context.zig").Context = null,
    contract: DecoderRuntimeDecodeContract,
    layer_count: usize,
    rows: usize,
    batch: usize = 1,
    seq_len: usize = 0,
    hidden_size: usize,
    vocab_size: usize,
    num_attention_heads: usize,
    global_head_dim: usize,
    ple_hidden_size: usize,
    final_norm_slot: usize = 0,
    norm_eps: f32,
    rope_freq_scale: f32,
    rope_consecutive_pairs: bool,
    activation: DecoderRuntimeActivationKind,
    attention: AttentionContext,
    hidden: CT,
    ple_vectors: ?CT = null,
    layers: []const DecoderRuntimeLayerSpec,
    include_tail: bool = true,
    /// Keep the trailing hidden rows after the last K/V owner. A boundary at
    /// layer_count denotes a cache-only frame with no read-only layers.
    shared_suffix: ?struct { first_layer: usize, skip_rows: usize } = null,
    output_hidden: *?CT,
    /// Borrowed synchronous request control; check between encoded layers.
    execution_control: ?@import("../execution_control.zig").InferenceExecutionControl = null,
};

pub const DebertaEncoderLayerSpec = struct {
    q_linear_slot: usize,
    k_linear_slot: usize,
    v_linear_slot: usize,
    attention_output_linear_slot: usize,
    intermediate_linear_slot: usize,
    output_linear_slot: usize,
    attention_layer_norm_slot: usize,
    output_layer_norm_slot: usize,
};

pub const DebertaRelativeEmbeddingRequest = struct {
    weight: CT,
    layer_norm_weight: CT,
    layer_norm_bias: CT,
    bucket_ids: []const i64,
    hidden_size: usize,
    norm_eps: f32,
};

pub const DebertaEncoderFramePlanRequest = struct {
    contract: DecoderRuntimeDecodeContract = .gliner_deberta_encoder,
    layer_count: usize,
    batch: usize,
    seq_len: usize,
    hidden_size: usize,
    intermediate_size: usize,
    num_attention_heads: usize,
    position_buckets: usize,
    max_position_embeddings: usize,
    norm_eps: f32,
    layers: []const DebertaEncoderLayerSpec,
    packed_qkv_cache_bytes: ?usize = null,
    attention_scratch_bytes: ?usize = null,
};

pub const DebertaEncoderLayerRequest = struct {
    contract: DecoderRuntimeDecodeContract = .gliner_deberta_encoder,
    layer: DebertaEncoderLayerSpec,
    hidden: CT,
    relative_embeddings: CT,
    relative_full_to_unique: ?[]const i64 = null,
    relative_unique_count: usize,
    relative_full_count: usize,
    attention_mask: []const i64,
    batch: usize,
    seq_len: usize,
    hidden_size: usize,
    intermediate_size: usize,
    num_attention_heads: usize,
    head_dim: usize,
    norm_eps: f32,
    activation: DecoderRuntimeActivationKind = .gelu,
};

/// Prepared-slot layout for one NomicBERT encoder layer. Nomic's attention
/// uses one packed QKV projection and its post-norm SwiGLU MLP has two input
/// projections, so it does not share DeBERTa's six-linear layout.
pub const NomicBertEncoderLayerSpec = struct {
    qkv_linear_slot: usize,
    attention_output_linear_slot: usize,
    fc11_linear_slot: usize,
    fc12_linear_slot: usize,
    fc2_linear_slot: usize,
    attention_layer_norm_slot: usize,
    ffn_layer_norm_slot: usize,
};

/// Execute a NomicBERT encoder layer from backend-owned dense slots.
///
/// Backends return null before encoding when the prepared layout or device
/// path is unavailable. Callers retain the generic attention + SwiGLU
/// sequence as the correctness fallback.
pub const NomicBertEncoderLayerRequest = struct {
    layer_index: usize,
    layer: NomicBertEncoderLayerSpec,
    hidden: CT,
    attention_mask: []const i64,
    batch: usize,
    seq_len: usize,
    hidden_size: usize,
    intermediate_size: usize,
    num_attention_heads: usize,
    head_dim: usize,
    rope_theta: f32,
    norm_eps: f32,
};

pub const MaskedMeanNormalizeRequest = struct {
    hidden: CT,
    attention_mask: []const i64,
    batch: usize,
    seq_len: usize,
    hidden_size: usize,
    normalize: bool,
};

/// Historical source compatibility; geometry and semantics are model neutral.
pub const NomicBertPoolNormalizeRequest = MaskedMeanNormalizeRequest;

test "tensor storage classes classify host and device residency" {
    try std.testing.expect(TensorStorageClass.host_f32.isHost());
    try std.testing.expect(TensorStorageClass.host_packed_quant.isHost());
    try std.testing.expect(!TensorStorageClass.host_f32.isDevice());
    try std.testing.expect(TensorStorageClass.metal_buffer.isDevice());
    try std.testing.expect(TensorStorageClass.webgpu_buffer.isDevice());
    try std.testing.expect(TensorStorageClass.cuda_buffer.isDevice());
    try std.testing.expect(!TensorStorageClass.metadata_view.isHost());
    try std.testing.expect(TensorStorageClass.metadata_view.isViewMetadata());
}

test "tensor descriptors preserve view and quant metadata" {
    const dense = TensorDesc.init(ml.graph.Shape.init(.f32, &.{ 2, 4 }), .host_f32);
    try std.testing.expect(dense.isHostResident());
    try std.testing.expect(!dense.isView());
    try std.testing.expect(!dense.isPackedQuant());

    const strides = TensorStrides.init(&.{ 4, 1 });
    const view_desc = TensorDesc.view(ml.graph.Shape.init(.f32, &.{ 2, 4 }), 7, strides, .metal, 2);
    try std.testing.expect(view_desc.isView());
    try std.testing.expectEqual(@as(?ml.graph.NodeId, 7), view_desc.view_source);
    try std.testing.expectEqualSlices(i64, &.{ 4, 1 }, view_desc.strides.asSlice());
    try std.testing.expectEqual(@as(?BackendKind, .metal), view_desc.resident_backend);
    try std.testing.expectEqual(@as(u32, 2), view_desc.device_id);

    const quant = TensorDesc.packedQuant(ml.graph.Shape.init(.f32, &.{ 8, 32 }), .q4_0);
    try std.testing.expect(quant.isHostResident());
    try std.testing.expect(quant.isPackedQuant());
    try std.testing.expectEqual(@as(?quant_matmul.Format, .q4_0), quant.quant_format);

    const kv = TensorDesc.attentionKv(
        ml.graph.Shape.init(.f32, &.{ 1, 2, 4 }),
        .metal_buffer,
        .polar4,
        .paged,
        .metal,
        1,
    );
    try std.testing.expect(kv.isAttentionKv());
    try std.testing.expect(kv.isDeviceResident());
    try std.testing.expectEqual(@as(?quant_matmul.AttentionKvFormat, .polar4), kv.attention_kv_format);
    try std.testing.expectEqual(@as(?quant_matmul.AttentionStorage, .paged), kv.attention_storage);
}

test "gguf quant tensor types map to graph quant formats" {
    try std.testing.expectEqual(@as(?quant_matmul.Format, .q4_0), quantFormatFromGgufTensorType(.{ .known = .Q4_0 }));
    try std.testing.expectEqual(@as(?quant_matmul.Format, .q8_k), quantFormatFromGgufTensorType(.{ .known = .Q8_K }));
    try std.testing.expectEqual(@as(?quant_matmul.Format, .mxfp4), quantFormatFromGgufTensorType(.{ .known = .MXFP4 }));
    try std.testing.expectEqual(@as(?quant_matmul.Format, .tl2), quantFormatFromGgufTensorType(.bitnet_tl2));
    try std.testing.expectEqual(@as(?quant_matmul.Format, null), quantFormatFromGgufTensorType(.{ .known = .F32 }));
}

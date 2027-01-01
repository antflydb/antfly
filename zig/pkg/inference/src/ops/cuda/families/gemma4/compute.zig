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

//! Gemma 4 paths of `CudaCompute` (A4B experts, per-layer embeddings, MTP drafting).
//!
//! Only Gemma 4-specific dispatch, caches and their tests live here. The
//! model-independent backend stays in `cuda_compute.zig`, which aliases the
//! entry points that the vtable and other files reach.

const CacheQuota = @import("../../cache_quota.zig").Quota;
const RoutedQ8Workspace = @import("../../routed_block_scaled_projection.zig").Q8FfnLayout;
const backend_contracts = @import("../../../../graph/backend_contracts.zig");
const buffer_mod = @import("../../buffer.zig");
const c_file = @import("../../../../util/c_file.zig");
const cuda_artifact = @import("../../artifact.zig");
const driver_mod = @import("../../driver.zig");
const gpt_arch = @import("../../../../architectures/gpt.zig");
const gpt_model = @import("../../../../models/gpt.zig");
const kernels_mod = @import("../../kernels.zig");
const dense_q4_0_i8_tiles_mod = @import("../../dense_q4_0_i8_tiles.zig");
const kv_block_mod = @import("../../../../runtime/kv/block.zig");
const load_plan = @import("../../load_plan.zig");
const native_compute_mod = @import("../../../native_compute.zig");
const ops = @import("../../../ops.zig");
const platform = @import("antfly_platform");
const quant_codec = @import("../../../../gguf/quant_codec.zig");
const run_memory = @import("../../../../runtime/tier/memory.zig");
const std = @import("std");
const tensor_mod = @import("../../../../backends/tensor.zig");
const weight_source_mod = @import("../../../../models/weight_source.zig");
const cuda_compute = @import("../../cuda_compute.zig");
const CudaCompute = cuda_compute.CudaCompute;
const CT = cuda_compute.CT;
const CudaA4bSourceLoad = cuda_compute.CudaA4bSourceLoad;
const CudaA4bSourceLoadPlan = cuda_compute.CudaA4bSourceLoadPlan;
const CudaDecodeGraphReplayMode = cuda_compute.CudaDecodeGraphReplayMode;
const CudaKvDeviceStorage = cuda_compute.CudaKvDeviceStorage;
const CudaTensor = cuda_compute.CudaTensor;
const PageablePlane = cuda_compute.PageablePlane;
const TestEnvGuard = cuda_compute.TestEnvGuard;
const a4bSourceLoadLessThan = cuda_compute.a4bSourceLoadLessThan;
const acceptsPhysicalImplementation = cuda_compute.acceptsPhysicalImplementation;
const allocDeviceBuffer = cuda_compute.allocDeviceBuffer;
const allocRetainedDeviceBuffer = cuda_compute.allocRetainedDeviceBuffer;
const allocShape2 = cuda_compute.allocShape2;
const allocTokenTransferScratch = cuda_compute.allocTokenTransferScratch;
const automaticNativeDecodeReplayQualified = cuda_compute.automaticNativeDecodeReplayQualified;
const beginRequest = cuda_compute.beginRequest;
const canUseF16TensorCoreWeights = cuda_compute.canUseF16TensorCoreWeights;
const checkTokenHostBoundary = cuda_compute.checkTokenHostBoundary;
const checkedAdd = cuda_compute.checkedAdd;
const checkedMul = cuda_compute.checkedMul;
const copyFromHostTracked = cuda_compute.copyFromHostTracked;
const copyToHostTrackedAndSync = cuda_compute.copyToHostTrackedAndSync;
const createTensor = cuda_compute.createTensor;
const createTensorWithDType = cuda_compute.createTensorWithDType;
const cudaDebugGraphCaptureDeviceScalarsEnabled = cuda_compute.cudaDebugGraphCaptureDeviceScalarsEnabled;
const cudaDebugGraphForcedKvReplayCapacityTokens = cuda_compute.cudaDebugGraphForcedKvReplayCapacityTokens;
const cudaDebugGraphPersistentReplayEnabled = cuda_compute.cudaDebugGraphPersistentReplayEnabled;
const cudaDecodeGraphReplayEnabled = cuda_compute.cudaDecodeGraphReplayEnabled;
const cudaDecodeGraphReplayMode = cuda_compute.cudaDecodeGraphReplayMode;
const cudaEffectiveTempSlotPeriod = cuda_compute.cudaEffectiveTempSlotPeriod;
const cudaRequestDecodeGraphReplayMode = cuda_compute.cudaRequestDecodeGraphReplayMode;
const cudaShouldKeepGemma4PleF16 = cuda_compute.cudaShouldKeepGemma4PleF16;
const cudaTempCacheBudgetBytes = cuda_compute.cudaTempCacheBudgetBytes;
const cudaTensorCoreQuantRequested = cuda_compute.cudaTensorCoreQuantRequested;
const discardUnpublishedDeviceBuffer = cuda_compute.discardUnpublishedDeviceBuffer;
const dupeShape = cuda_compute.dupeShape;
const elapsedNsSince = cuda_compute.elapsedNsSince;
const ensureCount = cuda_compute.ensureCount;
const ensureF32 = cuda_compute.ensureF32;
const f32ToBf16BitsRoundNearestEven = cuda_compute.f32ToBf16BitsRoundNearestEven;
const linearNoBiasArgmaxRowsSuppressDevice = cuda_compute.linearNoBiasArgmaxRowsSuppressDevice;
const max_a4b_prefill_rows = cuda_compute.max_a4b_prefill_rows;
const releaseDeviceBuffer = cuda_compute.releaseDeviceBuffer;
const allocOperationScratch = cuda_compute.allocOperationScratch;
const releaseDeviceBufferLease = cuda_compute.releaseDeviceBufferLease;
const setenv = cuda_compute.setenv;
const synchronizeAndDrainDeferredDeviceFrees = cuda_compute.synchronizeAndDrainDeferredDeviceFrees;
const tensorFromCt = cuda_compute.tensorFromCt;
const unsetenv = cuda_compute.unsetenv;
const a4bApplyPreparedPack = CudaCompute.a4bApplyPreparedPack;
const loadA4bPreparedPackForConfig = CudaCompute.loadA4bPreparedPackForConfig;

/// Match the resident decoder operands before reserving any speculative
/// rows. A Q4_0 tensor elsewhere (for example in a projector) says nothing
/// about the attention and FFN matrices. Unknown layouts use ordered decode.
pub fn beginPromptLookupBatch(cb: *const ops.ComputeBackend, config: gpt_model.Config, rows: usize, head: CT) ?CudaCompute.CausalDecodeScope {
    if (!acceptsPhysicalImplementation(cb.vtable)) return null;
    const compute: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    if (!hasLookupProjections(compute, config)) return null;
    return CudaCompute.CausalDecodeScope.begin(cb, rows, head);
}

fn lookupProjectionIsQ4(compute: *const CudaCompute, name: *[128]u8, offset: usize, suffix: []const u8, optional: bool) bool {
    const end = offset + suffix.len;
    @memcpy(name[offset..end], suffix);
    const weight = compute.resident_weights.getPtr(name[0..end]) orelse return optional;
    return cuda_compute.isKnownQuant(weight, .Q4_0);
}

fn hasLookupProjections(compute: *const CudaCompute, config: gpt_model.Config) bool {
    if (config.family != .gemma or config.num_hidden_layers == 0 or config.usesMoe() or
        config.num_kv_shared_layers > config.num_hidden_layers) return false;
    // Only the canonical resident GGUF names have been qualified. Do not
    // silently inspect a fallback if a prefixed weight could take precedence.
    if (config.weight_prefix.len != 0 and !std.mem.eql(u8, config.weight_prefix, "model")) return false;
    if (config.hasPle()) {
        const dense = compute.resident_weights.getPtr("model.per_layer_input.per_layer_model_proj.weight") orelse return false;
        if (dense.quant_type != null or dense.dtype != .f32) return false;
    }
    for (0..config.num_hidden_layers) |layer| {
        var buf: [128]u8 = undefined;
        const prefix = std.fmt.bufPrint(&buf, "model.layers.{d}.", .{layer}) catch return false;
        for ([_][]const u8{ "self_attn.q_proj.weight", "self_attn.o_proj.weight", "mlp.gate_proj.weight", "mlp.up_proj.weight", "mlp.down_proj.weight" }) |suffix| {
            if (!lookupProjectionIsQ4(compute, &buf, prefix.len, suffix, false)) return false;
        }
        if (!config.layerSharesKv(layer)) {
            if (!lookupProjectionIsQ4(compute, &buf, prefix.len, "self_attn.k_proj.weight", false) or
                !lookupProjectionIsQ4(compute, &buf, prefix.len, "self_attn.v_proj.weight", config.layerOmitsVProj(layer))) return false;
        }
        if (config.hasPle()) {
            if (!lookupProjectionIsQ4(compute, &buf, prefix.len, "per_layer_input.inp_gate.weight", false) or
                !lookupProjectionIsQ4(compute, &buf, prefix.len, "per_layer_input.proj.weight", false)) return false;
        }
    }
    return true;
}

test "CUDA prompt lookup requires complete Q4_0 projections including shared and per-layer paths" {
    try built_architectures.skipUnless(.gpt);
    const a = std.testing.allocator;
    var compute = cuda_compute.metadataOnlyTestCompute();
    defer compute.resident_weights.deinit(a);
    var shape = [_]i64{ 1, 256 };
    const q4 = CudaTensor{ .buffer = .{}, .dtype = .u8, .shape = &shape, .elem_count = 256, .quant_type = .{ .known = .Q4_0 } };
    var config = gpt_model.Config{ .family = .gemma, .num_hidden_layers = 1 };
    try compute.resident_weights.put(a, "unrelated.weight", q4);
    try std.testing.expect(!hasLookupProjections(&compute, config));
    inline for (.{ "self_attn.q_proj", "self_attn.k_proj", "self_attn.v_proj", "self_attn.o_proj", "mlp.gate_proj", "mlp.up_proj", "mlp.down_proj" }) |key| {
        try compute.resident_weights.put(a, "model.layers.0." ++ key ++ ".weight", q4);
    }
    try std.testing.expect(hasLookupProjections(&compute, config));
    try std.testing.expect(compute.resident_weights.remove("model.layers.0.self_attn.v_proj.weight"));
    try std.testing.expect(!hasLookupProjections(&compute, config));
    config.attention_k_eq_v = true;
    config.global_head_dim = 512;
    config.sliding_window = 512;
    config.sliding_window_pattern = 1;
    try std.testing.expect(hasLookupProjections(&compute, config));
    const down = compute.resident_weights.getPtr("model.layers.0.mlp.down_proj.weight").?;
    down.quant_type = .{ .known = .Q4_K };
    try std.testing.expect(!hasLookupProjections(&compute, config));
    down.quant_type = .{ .known = .Q6_K };
    try std.testing.expect(!hasLookupProjections(&compute, config));
    down.* = q4;
    config.num_hidden_layers = 2;
    config.num_kv_shared_layers = 1;
    try std.testing.expect(!hasLookupProjections(&compute, config));
    inline for (.{ "self_attn.q_proj", "self_attn.o_proj", "mlp.gate_proj", "mlp.up_proj", "mlp.down_proj" }) |key| {
        try compute.resident_weights.put(a, "model.layers.1." ++ key ++ ".weight", q4);
    }
    try std.testing.expect(hasLookupProjections(&compute, config));
    config.ple_hidden_size = 256;
    try compute.resident_weights.put(a, "model.per_layer_input.per_layer_model_proj.weight", .{ .buffer = .{}, .dtype = .f32, .shape = &shape, .elem_count = 256 });
    try std.testing.expect(!hasLookupProjections(&compute, config));
    inline for (.{ "0", "1" }) |layer| {
        try compute.resident_weights.put(a, "model.layers." ++ layer ++ ".per_layer_input.inp_gate.weight", q4);
        try compute.resident_weights.put(a, "model.layers." ++ layer ++ ".per_layer_input.proj.weight", q4);
    }
    try std.testing.expect(hasLookupProjections(&compute, config));
    compute.resident_weights.getPtr("model.layers.1.per_layer_input.proj.weight").?.quant_type = .{ .known = .Q6_K };
    try std.testing.expect(!hasLookupProjections(&compute, config));
}

/// Gemma 4 state carried by `CudaCompute.gemma4`.
pub const State = struct {
    native_plan: ?@import("../../../../execution/gemma4_native_plan.zig").Plan = null,
    raw_q4_prefill: bool = false,
    ple_host_lease: ?@import("../../../../runtime/tier/memory.zig").AdmissionLease = null,
    ple_host_enabled: bool = false,
    ple_host: buffer_mod.MappedHostBuffer = .{},
    request_replay_capacity: ?usize = null,
    request_replay_disabled: bool = false,
    request_a4b_replay: bool = false,
    dense_qualified: bool = false,
    e4b_sm89_qualified: bool = false,
    chunked_upload: bool = false,
    temp_lru: bool = false,
    projector_cache_enabled: bool = false,
    /// A model outside the Gemma 4 profile that runs the Gemma 4 vision
    /// tower (DiffusionGemma) and keeps its projector for its lifetime:
    /// the tower's weights stay resident as projector constants, so each
    /// request borrows them and the planned tower replays.
    projector_residency: bool = false,
    projector_lossless_f16: bool = false,
    projector_precision: enum { standard, qualified, range_safe } = .standard,
    projector_residual_terms: usize = 3,
    projector_weights: std.StringHashMapUnmanaged(*CudaTensor) = .empty,
    projector_weight_bytes: usize = 0,
    projector_weight_count: usize = 0,
    projector_weight_hits: usize = 0,
    projector_weight_misses: usize = 0,
    /// Frozen load-time contract for the qualified resident Gemma 4 A4B path.
    /// A non-null value is fail-closed: generic MoE fallback is not permitted.
    a4b_inference: ?backend_contracts.A4bInferenceConfig = null,
    /// The resident envelope carries the prefill weight share, so dense
    /// Q4_0 projections keep a BF16 mirror for the vendor GEMM.
    prefill_weight_mirrors: bool = false,
    a4b_runtime: ?CudaA4bRuntime = null,
    ple_gate_prefill_profile: PleGatePrefillProfile = .off,
};

const max_a4b_layers = 256;

const CudaA4bProjection = struct {
    source: buffer_mod.DeviceBuffer,
    base_offset: usize,
    expert_stride: usize,

    fn view(self: CudaA4bProjection) !buffer_mod.DeviceBuffer {
        if (self.base_offset > self.source.len) return error.InvalidPackedExpertTensor;
        return .{
            .ptr = self.source.ptr + @as(u64, @intCast(self.base_offset)),
            .len = self.source.len - self.base_offset,
        };
    }
};

const CudaA4bLayer = struct {
    pageable_plane: ?PageablePlane = null,
    prefill_planes: kernels_mod.KernelModule.RoutedPlaneBank = .{},
    gate: CudaA4bProjection,
    up: CudaA4bProjection,
    down: CudaA4bProjection,
};

const CudaA4bSource = struct {
    name: []u8,
    buffer: buffer_mod.DeviceBuffer,
};

const A4bExpertCopies = struct {
    inputs: []const CudaA4bSourceLoad,
    outputs: []const CudaA4bSource,
    next: std.atomic.Value(usize) = .init(0),

    fn copy(self: *A4bExpertCopies) void {
        while (true) {
            const i = self.next.fetchAdd(1, .monotonic);
            if (i >= self.inputs.len) return;
            const src = self.inputs[i].raw_bytes;
            const dest: [*]u8 = @ptrFromInt(self.outputs[i].buffer.ptr);
            @memcpy(dest[0..src.len], src);
        }
    }
};

const CudaA4bLoadChunk = struct {
    source_index: usize,
    source_offset: usize,
    len: usize,
};

const CudaA4bLoadSlotState = enum(u8) {
    empty,
    filling,
    ready,
    in_flight,
};

const CudaA4bLoadSlot = struct {
    host: buffer_mod.HostBuffer = .{},
    event: driver_mod.CUevent = null,
    state: CudaA4bLoadSlotState = .empty,
    task_index: usize = 0,
};

const CudaA4bLoadPipelineState = struct {
    io: std.Io = std.Io.Threaded.global_single_threaded.io(),
    mutex: std.Io.Mutex = .init,
    changed: std.Io.Condition = .init,
    plan: *const CudaA4bSourceLoadPlan,
    tasks: []const CudaA4bLoadChunk,
    slots: []CudaA4bLoadSlot,
    next_task: usize = 0,
    workers_done: usize = 0,
    stop: bool = false,
    worker_copy_ns: u64 = 0,
    /// Drop each file-mapped chunk's pages once it is staged (`releaseUploadedPages`).
    release_mapped_pages: bool = false,

    fn lock(self: *CudaA4bLoadPipelineState) void {
        self.mutex.lockUncancelable(self.io);
    }

    const Observation = struct {
        ready_index: ?usize = null,
        in_flight_index: ?usize = null,
        workers_done: usize,
    };

    /// Take one ready slot and observe completion under one lock acquisition.
    /// A worker may publish its final ready slot immediately before incrementing
    /// workers_done; keeping these observations atomic prevents the consumer
    /// from declaring an incomplete pipeline while completed work is waiting.
    fn observe(self: *CudaA4bLoadPipelineState) Observation {
        self.lock();
        defer self.mutex.unlock(self.io);
        var result = Observation{ .workers_done = self.workers_done };
        for (self.slots, 0..) |slot, index| {
            switch (slot.state) {
                .ready => if (result.ready_index == null) {
                    self.slots[index].state = .in_flight;
                    result.ready_index = index;
                },
                .in_flight => if (result.in_flight_index == null) {
                    result.in_flight_index = index;
                },
                else => {},
            }
        }
        return result;
    }

    fn waitForProgress(self: *CudaA4bLoadPipelineState, worker_count: usize) void {
        self.lock();
        defer self.mutex.unlock(self.io);
        while (!self.stop and self.workers_done != worker_count) {
            for (self.slots) |slot| {
                if (slot.state == .ready or slot.state == .in_flight) return;
            }
            self.changed.waitUncancelable(self.io, &self.mutex);
        }
    }

    fn startWorkers(self: *CudaA4bLoadPipelineState, futures: []std.Io.Future(void)) !void {
        var started: usize = 0;
        errdefer self.stopWorkers(futures[0..started]);
        for (futures) |*future| {
            future.* = self.io.concurrent(workerMain, .{self}) catch
                return error.A4bCudaLoadWorkersUnavailable;
            started += 1;
        }
    }

    fn stopWorkers(self: *CudaA4bLoadPipelineState, futures: []std.Io.Future(void)) void {
        self.lock();
        self.stop = true;
        self.changed.broadcast(self.io);
        self.mutex.unlock(self.io);
        for (futures) |*future| future.await(self.io);
    }

    fn workerMain(self: *CudaA4bLoadPipelineState) void {
        while (true) {
            self.lock();
            if (self.stop or self.next_task >= self.tasks.len) {
                self.workers_done += 1;
                self.changed.broadcast(self.io);
                self.mutex.unlock(self.io);
                return;
            }
            var slot_index: ?usize = null;
            for (self.slots, 0..) |slot, index| {
                if (slot.state == .empty) {
                    slot_index = index;
                    break;
                }
            }
            if (slot_index == null) {
                self.changed.waitUncancelable(self.io, &self.mutex);
                self.mutex.unlock(self.io);
                continue;
            }
            const task_index = self.next_task;
            self.next_task += 1;
            const slot = &self.slots[slot_index.?];
            slot.state = .filling;
            slot.task_index = task_index;
            self.mutex.unlock(self.io);

            const started_ns = platform.time.monotonicNs();
            const task = self.tasks[task_index];
            stageA4bChunk(slot.host.bytes()[0..task.len], self.plan.sources.items[task.source_index], task.source_offset, self.release_mapped_pages);
            const elapsed_ns = platform.time.monotonicNs() -| started_ns;

            self.lock();
            if (self.stop) {
                slot.state = .empty;
                self.workers_done += 1;
                self.changed.broadcast(self.io);
                self.mutex.unlock(self.io);
                return;
            }
            self.worker_copy_ns +|= elapsed_ns;
            slot.state = .ready;
            self.changed.broadcast(self.io);
            self.mutex.unlock(self.io);
        }
    }
};

/// Copy one load chunk into its staging slot. A file-mapped source then
/// drops the chunk's page-table entries (`releaseUploadedPages`): the bytes
/// are clean file pages, so the page cache keeps them and any later reader,
/// including a neighbouring chunk sharing an edge page, faults them back.
fn stageA4bChunk(dest: []u8, load: CudaA4bSourceLoad, offset: usize, release: bool) void {
    const chunk = load.raw_bytes[offset..][0..dest.len];
    @memcpy(dest, chunk);
    if (release and load.file_mapped) c_file.MmapRegion.adviseBytesDontNeed(chunk);
}

fn testPagesPresent(bytes: []const u8) !usize {
    const page = std.heap.pageSize();
    const file = try std.Io.Dir.openFileAbsolute(std.testing.io, "/proc/self/pagemap", .{});
    defer file.close(std.testing.io);
    var present: usize = 0;
    var address = std.mem.alignBackward(usize, @intFromPtr(bytes.ptr), page);
    while (address < @intFromPtr(bytes.ptr) + bytes.len) : (address += page) {
        var entry: [8]u8 = undefined;
        if (try file.readPositionalAll(std.testing.io, &entry, address / page * 8) != entry.len) return error.TestUnexpectedResult;
        if (std.mem.readInt(u64, &entry, .little) >> 63 != 0) present += 1;
    }
    return present;
}

test "CUDA A4B staging releases only file-mapped chunk pages and keeps their bytes" {
    try built_architectures.skipUnless(.gpt);
    if (comptime @import("builtin").os.tag != .linux) return error.SkipZigTest;
    const a = std.testing.allocator;
    const io = std.testing.io;
    const page = std.heap.pageSize();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const payload = try a.alloc(u8, 16 * page);
    defer a.free(payload);
    for (payload, 0..) |*byte, index| byte.* = @truncate(index ^ (index >> 9));
    {
        const file = try tmp.dir.createFile(io, "experts.bin", .{});
        defer file.close(io);
        try file.writeStreamingAll(io, payload);
    }
    const file = try tmp.dir.openFile(io, "experts.bin", .{});
    defer file.close(io);
    var region = try c_file.MmapRegion.initFromFile(file, payload.len);
    defer region.deinit();
    var sum: usize = 0;
    for (region.data) |byte| sum +%= byte;
    std.mem.doNotOptimizeAway(sum);
    try std.testing.expectEqual(@as(usize, 16), try testPagesPresent(region.data));

    const staged = try a.alloc(u8, 8 * page);
    defer a.free(staged);
    const mapped: CudaA4bSourceLoad = .{ .name = @constCast("mapped"), .raw_bytes = region.data, .mmap_offset = 0, .load_order = 0, .file_mapped = true };
    // Without the switch the chunk stays mapped.
    stageA4bChunk(staged, mapped, 4 * page, false);
    try std.testing.expectEqualSlices(u8, payload[4 * page ..][0 .. 8 * page], staged);
    try std.testing.expectEqual(@as(usize, 16), try testPagesPresent(region.data));
    stageA4bChunk(staged, mapped, 4 * page, true);
    try std.testing.expectEqualSlices(u8, payload[4 * page ..][0 .. 8 * page], staged);
    try std.testing.expectEqual(@as(usize, 0), try testPagesPresent(region.data[4 * page ..][0 .. 8 * page]));
    try std.testing.expectEqual(@as(usize, 8), try testPagesPresent(region.data));
    // The released range reads back from the file.
    try std.testing.expectEqualSlices(u8, payload, region.data);

    // Heap sources are never advised: their bytes would be lost.
    const heap = try a.dupe(u8, payload);
    defer a.free(heap);
    const owned: CudaA4bSourceLoad = .{ .name = @constCast("heap"), .raw_bytes = heap, .mmap_offset = null, .load_order = 0 };
    stageA4bChunk(staged, owned, 0, true);
    try std.testing.expectEqualSlices(u8, payload, heap);
    try std.testing.expectEqualSlices(u8, payload[0 .. 8 * page], staged);
}

test "CUDA A4B pipeline drains a final ready slot after workers finish" {
    try built_architectures.skipUnless(.gpt);
    var slots = [_]CudaA4bLoadSlot{
        .{ .state = .empty },
        .{ .state = .ready, .task_index = 7 },
        .{ .state = .in_flight, .task_index = 6 },
    };
    var state = CudaA4bLoadPipelineState{
        .plan = undefined,
        .tasks = &.{},
        .slots = &slots,
        .workers_done = 4,
    };
    const observation = state.observe();
    try std.testing.expectEqual(@as(?usize, 1), observation.ready_index);
    try std.testing.expectEqual(@as(?usize, 2), observation.in_flight_index);
    try std.testing.expectEqual(@as(usize, 4), observation.workers_done);
    try std.testing.expectEqual(CudaA4bLoadSlotState.in_flight, slots[1].state);
}

test "CUDA mapped expert population copies each extent to its own range" {
    try built_architectures.skipUnless(.gpt);
    const inputs = [_]CudaA4bSourceLoad{
        .{ .name = @constCast("gates"), .raw_bytes = "abcd", .mmap_offset = 9, .load_order = 9 },
        .{ .name = @constCast("down"), .raw_bytes = "ef", .mmap_offset = 3, .load_order = 3 },
    };
    var bytes: [10]u8 = @splat(0xcc);
    const outputs = [_]CudaA4bSource{
        .{ .name = inputs[0].name, .buffer = .{ .ptr = @intFromPtr(&bytes[0]), .len = 4, .borrowed = true } },
        .{ .name = inputs[1].name, .buffer = .{ .ptr = @intFromPtr(&bytes[7]), .len = 2, .borrowed = true } },
    };
    var work = A4bExpertCopies{ .inputs = &inputs, .outputs = &outputs };
    work.copy();
    try std.testing.expectEqualSlices(u8, "abcd\xcc\xcc\xccef\xcc", &bytes);
}

const A4bPackedProjectionLayout = struct {
    base_offset: usize,
    expert_stride: usize,
};

fn a4bPackedProjectionLayout(
    storage: *const weight_source_mod.QuantizedStorage,
    expected_experts: usize,
    in_dim: usize,
    out_dim: usize,
) !A4bPackedProjectionLayout {
    const packed_view = storage.packed_expert orelse return error.InvalidPackedExpertTensor;
    if (!storage.tensor_type.eql(.{ .known = .Q4_0 }) or
        @as(usize, packed_view.expert_count) != expected_experts)
    {
        return error.A4bCudaUnsupportedPackedWeight;
    }
    const meta = try quant_codec.packedExpertLinearMeta(
        storage.shape,
        @intCast(packed_view.expert_axis),
        0,
        in_dim,
        out_dim,
        storage.tensor_type,
    );
    const base_blocks = try quant_codec.packedExpertLinearRowBlockBase(
        meta,
        0,
        0,
        @intCast(packed_view.row_offset),
    );
    const base_offset = try checkedMul(base_blocks, meta.block_size);
    const projection_bytes = try checkedMul(
        out_dim,
        try checkedMul(meta.row_blocks, meta.block_size),
    );
    const expert_stride = if (packed_view.expert_count > 1) blk: {
        const next_blocks = try quant_codec.packedExpertLinearRowBlockBase(
            meta,
            1,
            0,
            @intCast(packed_view.row_offset),
        );
        const next_offset = try checkedMul(next_blocks, meta.block_size);
        if (next_offset <= base_offset) return error.InvalidPackedExpertTensor;
        break :blk next_offset - base_offset;
    } else projection_bytes;
    const last_expert: usize = @intCast(packed_view.expert_count - 1);
    const last_offset = try checkedAdd(base_offset, try checkedMul(last_expert, expert_stride));
    if (last_offset > storage.raw_bytes.len or projection_bytes > storage.raw_bytes.len - last_offset)
        return error.InvalidPackedExpertTensor;
    return .{ .base_offset = base_offset, .expert_stride = expert_stride };
}

/// Weight uploads drop the page-table entries of the file-mapped bytes they
/// have copied, so loading a checkpoint does not leave the whole file in the
/// process's resident set until the store closes (14.5 GB for A4B on the
/// GB10, where that is the same memory the device copy uses). The clean
/// pages stay in the page cache; a later reader of the same bytes faults
/// them back from it. `ANTFLY_INFERENCE_CUDA_RELEASE_UPLOADED_PAGES=0` keeps
/// them mapped.
pub fn releaseUploadedPages() bool {
    return true;
}

const MappedA4bExperts = struct {
    bytes: []align(std.heap.page_size_min) u8,
    charged_bytes: usize,

    const Budget = @import("../../allocation_budget.zig").Budget;

    fn open(length: usize, charged_bytes: usize, fd: ?std.posix.fd_t, device: *Budget, process: *Budget) !MappedA4bExperts {
        try device.reserve(charged_bytes);
        errdefer device.release(charged_bytes);
        try process.reserve(charged_bytes);
        errdefer process.release(charged_bytes);
        const bytes = if (fd) |file|
            try std.posix.mmap(null, length, .{ .READ = true }, .{ .TYPE = .SHARED }, file, 0)
        else
            try std.posix.mmap(null, length, .{ .READ = true, .WRITE = true }, .{ .TYPE = .PRIVATE, .ANONYMOUS = true }, -1, 0);
        device.allocatedWithPurpose(charged_bytes, .model_cache);
        process.allocatedWithPurpose(charged_bytes, .model_cache);
        return .{ .bytes = bytes, .charged_bytes = charged_bytes };
    }

    fn close(self: MappedA4bExperts, device: *Budget, process: *Budget) void {
        std.posix.munmap(self.bytes);
        process.freedWithPurpose(self.charged_bytes, .model_cache);
        device.freedWithPurpose(self.charged_bytes, .model_cache);
    }
};

test "CUDA mapped A4B experts honor process capacity until retirement" {
    try built_architectures.skipUnless(.gpt);
    if (comptime @import("builtin").os.tag != .linux and @import("builtin").os.tag != .macos) return error.SkipZigTest;
    var device: MappedA4bExperts.Budget = .{};
    var process: MappedA4bExperts.Budget = .{};
    const bytes = std.heap.pageSize();
    try process.setLimit(bytes - 1);
    try std.testing.expectError(error.CudaMemoryLimitExceeded, MappedA4bExperts.open(bytes, bytes, null, &device, &process));
    try std.testing.expectEqual(@as(usize, 0), device.snapshot().live);
    try process.setLimit(bytes);
    const map = try MappedA4bExperts.open(bytes, bytes, null, &device, &process);
    {
        defer map.close(&device, &process);
        try std.testing.expectEqual(bytes, device.snapshot().physical_live);
        try std.testing.expectEqual(bytes, process.snapshot().physical_live);
    }
    try std.testing.expectEqual(@as(usize, 0), device.snapshot().live);
    try std.testing.expectEqual(@as(usize, 0), process.snapshot().live);
}

pub const CudaA4bRuntime = struct {
    packed_gate_up_min_rows: usize = 0,
    /// Packets below this many rows keep the raw GGUF layout on both
    /// projections even when packed planes are resident.
    plane_min_rows: usize = 0,
    /// Packets from this many rows take the block projections on the GGUF
    /// expert banks when no packed plane serves them; zero disables them.
    block_min_rows: usize = 0,
    config: backend_contracts.A4bInferenceConfig,
    sources: std.ArrayListUnmanaged(CudaA4bSource) = .empty,
    source_backing: buffer_mod.DeviceBuffer = .{},
    /// Owns the GPU-readable backing after the model loader releases its store.
    mapped_experts: ?MappedA4bExperts = null,
    packed_markers: std.StringHashMapUnmanaged(CudaTensor) = .empty,
    layers: [max_a4b_layers]?CudaA4bLayer = @as([max_a4b_layers]?CudaA4bLayer, @splat(null)),
    workspace: buffer_mod.DeviceBuffer = .{},
    scratch: RoutedQ8Workspace.Views = undefined,
    loaded_source_bytes: usize = 0,
    route_calls: u64 = 0,
    decode_calls: u64 = 0,
    prefill_calls: u64 = 0,

    pub fn deinit(self: *CudaA4bRuntime, compute: *CudaCompute) void {
        const drained = if (compute.ctx.synchronize()) true else |_| false;
        // The driver cannot retire a borrowed host mapping on our behalf.
        if (!drained and self.mapped_experts != null) platform.inference_process_supervisor.restartWorker();
        self.workspace.free(&compute.ctx);
        for (&self.layers) |*slot| {
            if (slot.*) |*layer| {
                if (layer.pageable_plane) |*mapped| {
                    // The driver does not own these pages. Do not unmap while
                    // an outstanding pack or projection could still use them.
                    if (!drained) platform.inference_process_supervisor.restartWorker();
                    mapped.release(&compute.ctx.device_allocations, &@import("../../allocation_budget.zig").process_device_allocations);
                } else layer.prefill_planes.buffer.free(&compute.ctx);
            }
        }
        for (self.sources.items) |*source| {
            source.buffer.free(&compute.ctx);
            compute.allocator.free(source.name);
        }
        self.sources.deinit(compute.allocator);
        self.source_backing.free(&compute.ctx);
        if (self.mapped_experts) |mapping| {
            mapping.close(&compute.ctx.device_allocations, &@import("../../allocation_budget.zig").process_device_allocations);
        }
        var marker_it = self.packed_markers.iterator();
        while (marker_it.next()) |entry| {
            compute.allocator.free(entry.key_ptr.*);
            compute.allocator.free(entry.value_ptr.shape);
        }
        self.packed_markers.deinit(compute.allocator);
        self.* = undefined;
    }

    fn sourceByName(self: *CudaA4bRuntime, name: []const u8) ?buffer_mod.DeviceBuffer {
        for (self.sources.items) |source| {
            if (std.mem.eql(u8, source.name, name)) return source.buffer;
        }
        return null;
    }
};

/// Candidate route for Gemma 4 E2B's per-layer-input gate during prefill.
///
/// The existing fused PLE kernel quantizes the activation to Q8_1 and reads
/// the Q4_0 weight directly. When hybrid residency has already admitted a BF16
/// mirror, the generic PLE fallback can instead use the existing BF16
/// cuBLASLt linear, then the existing activation/slice operation. Keep this a
/// typed, default-off profile until locked end-to-end qualification promotes
/// it; the exact model and SM89 checks prevent an experimental E2B decision
/// from silently widening to other Gemma variants.
pub const PleGatePrefillProfile = enum {
    off,
    mirror_first_sm89_e2b,

    fn parse(value: []const u8) ?PleGatePrefillProfile {
        if (std.mem.eql(u8, value, "off")) return .off;
        if (std.mem.eql(u8, value, "mirror-first-sm89-e2b")) return .mirror_first_sm89_e2b;
        return null;
    }

    pub fn name(self: PleGatePrefillProfile) []const u8 {
        return switch (self) {
            .off => "off",
            .mirror_first_sm89_e2b => "mirror-first-sm89-e2b",
        };
    }

    pub fn resolve(compute_major: i32, compute_minor: i32) driver_mod.Error!PleGatePrefillProfile {
        const raw = platform.env.getenv("ANTFLY_INFERENCE_CUDA_PLE_GATE_PREFILL_PROFILE") orelse
            return .off;
        const profile = parse(raw) orelse {
            std.log.err(
                "cuda_ple_gate_prefill: status=invalid value={s} expected=off|mirror-first-sm89-e2b",
                .{raw},
            );
            return error.InvalidCudaState;
        };
        if (profile == .mirror_first_sm89_e2b and
            (compute_major != 8 or compute_minor != 9))
        {
            std.log.err(
                "cuda_ple_gate_prefill: status=unsupported profile={s} compute={d}.{d}",
                .{ profile.name(), compute_major, compute_minor },
            );
            return error.InvalidCudaState;
        }
        std.log.info(
            "cuda_ple_gate_prefill: status=configured profile={s} compute={d}.{d}",
            .{ profile.name(), compute_major, compute_minor },
        );
        return profile;
    }

    pub fn eligibleFor(
        self: PleGatePrefillProfile,
        compute_major: i32,
        compute_minor: i32,
        model_is_e2b: bool,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
        bf16_mirror_admitted: bool,
        cublaslt_available: bool,
    ) bool {
        return self == .mirror_first_sm89_e2b and
            compute_major == 8 and compute_minor == 9 and model_is_e2b and
            rows > 1 and in_dim == 1536 and out_dim == 256 and
            bf16_mirror_admitted and cublaslt_available;
    }
};

test "CUDA PLE gate mirror-first profile is typed default-safe and E2B bounded" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expectEqual(PleGatePrefillProfile.off, PleGatePrefillProfile.parse("off").?);
    try std.testing.expectEqual(
        PleGatePrefillProfile.mirror_first_sm89_e2b,
        PleGatePrefillProfile.parse("mirror-first-sm89-e2b").?,
    );
    try std.testing.expect(PleGatePrefillProfile.parse("MIRROR-FIRST-SM89-E2B") == null);
    try std.testing.expect(PleGatePrefillProfile.parse("mirror_first_sm89_e2b") == null);

    const candidate = PleGatePrefillProfile.mirror_first_sm89_e2b;
    try std.testing.expect(candidate.eligibleFor(8, 9, true, 3, 1536, 256, true, true));
    try std.testing.expect(candidate.eligibleFor(8, 9, true, 512, 1536, 256, true, true));
    try std.testing.expect(!PleGatePrefillProfile.off.eligibleFor(8, 9, true, 512, 1536, 256, true, true));
    try std.testing.expect(!candidate.eligibleFor(8, 9, true, 1, 1536, 256, true, true));
    try std.testing.expect(!candidate.eligibleFor(8, 6, true, 512, 1536, 256, true, true));
    try std.testing.expect(!candidate.eligibleFor(8, 9, false, 512, 1536, 256, true, true));
    try std.testing.expect(!candidate.eligibleFor(8, 9, true, 512, 2560, 256, true, true));
    try std.testing.expect(!candidate.eligibleFor(8, 9, true, 512, 1536, 2560, true, true));
    try std.testing.expect(!candidate.eligibleFor(8, 9, true, 512, 1536, 256, false, true));
    try std.testing.expect(!candidate.eligibleFor(8, 9, true, 512, 1536, 256, true, false));
}

/// Retain the completed upload itself: no second GPU copy and no request
/// allocator ownership escapes. The map and each borrower hold a reference;
/// the last reference retires the allocation and its independent weight lease.
pub fn retainGemma4ProjectorWeight(self: *CudaCompute, key: []const u8, value: CT) void {
    if (!self.gemma4.projector_cache_enabled or key.len > 384 or
        self.gemma4.projector_weights.contains(key) or
        self.ctx.prepared_cache_funding != null or self.managed_derived_weight_publication or
        self.shared_operation_owner != null or
        self.resident_training_cache or self.execution_scope != null or
        self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active or
        cudaEffectiveTempSlotPeriod(self) != 0) return;
    const source = tensorFromCt(value);
    if (!source.owned_by_tensor or !source.owns_buffer or !source.owns_shape or source.buffer.borrowed or
        source.resident_parent != null or source.resident_references.load(.acquire) != 1 or
        source.storage_retirement != null or source.physical_lease != null or source.physical_storage_base or
        source.foreign_payload_owner != null or source.foreign_clone_owner != null or source.foreign_header_allocator != null or
        source.model_constant or source.quant_type != null or
        source.tc_quant != null or source.bf16_mirror.ptr != 0 or source.q8_1_mirror.ptr != 0 or
        (source.dtype != .f32 and source.dtype != .f16 and source.dtype != .bf16)) return;
    for (source.auxiliary_leases) |lease| if (lease != null) return;
    const bytes = std.math.mul(usize, source.elem_count, source.dtype.byteSize()) catch return;
    const ceiling = 1024 * 1024 * 1024;
    if (bytes == 0 or bytes != source.buffer.len or bytes != source.buffer.allocation_bytes or
        source.buffer.allocation_token == null or self.gemma4.projector_weight_bytes > ceiling or
        bytes > ceiling - self.gemma4.projector_weight_bytes or self.gemma4.projector_weight_count >= 2048) return;
    var lease: ?@import("../../../../runtime/tier/memory.zig").AdmissionLease = null;
    if (self.ctx.video_cache_budget.admission) |admission| {
        lease = admission.controller.tryAcquire(.gpu, admission.limits, .{ .backend_weight_bytes = bytes }, admission.check_live_memory) catch return;
    }
    var published = false;
    defer if (!published) if (lease) |*held| held.release();
    const name = self.allocator.dupe(u8, key) catch return;
    defer if (!published) self.allocator.free(name);
    self.gemma4.projector_weights.ensureUnusedCapacity(self.allocator, 1) catch return;
    // Upload paths are already synchronous; keep the publication boundary
    // explicit for transposes and future callers as well.
    self.ctx.synchronize() catch return;
    source.model_constant = true;
    source.gemma4_projector_constant = true;
    // This compatibility producer owns an independently acquired raw
    // weight lease. Managed callers use the prepared constant publisher;
    // they must never acquire raw quota inside an execution boundary.
    source.retained_quota = CacheQuota.fromRawAdmission(lease);
    _ = source.resident_references.fetchAdd(1, .acq_rel);
    self.gemma4.projector_weight_bytes += bytes;
    self.gemma4.projector_weight_count += 1;
    self.gemma4.projector_weights.putAssumeCapacityNoClobber(name, source);
    published = true;
    // A retained media tower replaces temporary weight storage. Bound the
    // remaining idle pool too, rather than accumulating both full caches.
    while (!self.temp_buffer_mutex.tryLock()) std.atomic.spinLoopHint();
    defer self.temp_buffer_mutex.unlock();
    const budget = cudaTempCacheBudgetBytes(self);
    while (self.temp_buffers.bytes > budget) {
        var idle = self.temp_buffers.orderedRemove(0);
        self.stats.temp_buffer_evictions += 1;
        self.stats.device_free_calls += 1;
        idle.free(&self.ctx);
    }
}

pub fn configureGemma4Dense(self: *CudaCompute, qualified: bool, e4b: bool) !void {
    self.gemma4.dense_qualified = qualified;
    self.gemma4.ple_host_enabled = qualified and e4b and @import("ple_host.zig").requested();
    self.gemma4.e4b_sm89_qualified = qualified and e4b and self.ctx.info.compute_major == 8 and self.ctx.info.compute_minor == 9;
    self.kernels.small_q4_q8_decode = self.gemma4.e4b_sm89_qualified and !self.resident_training_cache and
        false;
    self.gemma4.chunked_upload = self.gemma4.e4b_sm89_qualified;
    self.gemma4.temp_lru = self.gemma4.e4b_sm89_qualified and platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_GEMMA4_TEMP_LRU", true);
    try self.configureGemma4Projector(if (self.gemma4.e4b_sm89_qualified) .sm89 else .disabled);
    self.gemma4.raw_q4_prefill = qualified and cudaTensorCoreQuantRequested() and
        self.kernels.linear_q4_0_raw_bf16_m64n32 != null and
        self.gemma4.e4b_sm89_qualified;
    // Model-scoped defaults: unrelated decoder/encoder profiles retain
    // their existing selection, as do explicit diagnostic overrides.
    if (!self.gemma4.e4b_sm89_qualified) return;
    // Diverse prompt lengths need distinct shape/alignment descriptors.
    // Once a small cache fills, uncached projections rediscover their
    // algorithm in every layer. Retain a bounded larger set without
    // evicting descriptors that a captured/asynchronous caller may borrow.
    if (self.cublaslt) |*blas| try blas.setPlanCacheCapacity(
        1024,
    );
    self.tuned_route_gates.q4_0_cublas_prefill = true;
    // The qualified 80-token audio prompt benefits below the general
    // 128-row threshold. Singleton decode retains its GEMV contract.
    self.tuned_route_gates.q4_0_cublas_prefill_min_rows = 64;
    if (self.kernels.gqa_prefill_profile == .automatic)
        self.kernels.gqa_prefill_profile = .flash_f16_sm89;
    // Split attention avoids serial per-key decode at long contexts. Its
    // F16 storage and exact E4B geometry are checked again at dispatch.
    self.kernels.f16_gqa_warp_split_enabled = self.kernels.gqa_attention_decode_f16_warp_stage1_f32 != null;
    if (self.runtime_policy.split_attention == null) self.runtime_policy.split_attention = true;
    if (self.runtime_policy.split_attention_chunk == null) self.runtime_policy.split_attention_chunk = 64;
    // Exact-size reuse prevents small decoder temporaries from occupying
    // the much larger buffers needed by the next prefill chunk. Keep the
    // existing byte ceiling while admitting more small cached buffers.
    self.configureBoundedTemporaryReuse();
    if (self.kernels.gqa_score_prework_mode == .automatic)
        self.kernels.gqa_score_prework_mode = .disabled;
    std.log.info("cuda_gemma4_e4b_policy raw_q4={} cublas_prefill={} cublas_min_rows={d} prefill={s} decode_scores={s} decode_consumer={s} warp_split={}", .{
        self.gemma4.raw_q4_prefill,              self.tuned_route_gates.q4_0_cublas_prefill,    self.tuned_route_gates.q4_0_cublas_prefill_min_rows,
        self.kernels.gqa_prefill_profile.name(), @tagName(self.kernels.gqa_score_prework_mode), self.kernels.gqa_score_prework_consumer_mode.name(),
        self.kernels.f16_gqa_warp_split_enabled,
    });
}

/// Any request the bounded replay capacity covers (a context of
/// `max_request_replay_tokens` in all): a served request's prompt and output
/// length are the caller's, not a qualification lane's.
fn a4bRequestReplayShape(prompt: usize, output: usize) bool {
    return gemma4RequestReplayCapacity(prompt, output) != null;
}

fn a4bRequestReplayEligible(self: *const CudaCompute, prompt: usize, output: usize) bool {
    if (!a4bRequestReplayShape(prompt, output) or self.ctx.info.compute_major != 12 or
        self.ctx.info.compute_minor != 1) return false;
    const runtime = if (self.gemma4.a4b_runtime) |*resident| resident else return false;
    // The geometry's qualified envelope or a larger one: the device-sized
    // envelope grows only the KV cache, with the same resident weights.
    const qualified_mb = runtime.config.geometry.cuda_resident_budget_mb;
    if (qualified_mb == 0) return false;
    const budget: u64 = @as(u64, qualified_mb) * 1024 * 1024;
    return runtime.config.residency_mode == .resident and runtime.config.memory_budget_bytes >= budget and
        runtime.config.kv_budget_bytes >= backend_contracts.A4bInferenceConfig.kvBudgetBytesForBudget(budget) and
        self.kernels.value_contiguous_f16_cols4_prefetch32_warp_prefix != null;
}

test "A4B request replay admits every request the replay capacity bounds" {
    try built_architectures.skipUnless(.gpt);
    for ([_]usize{ 1, 16, 127, 128, 129, 512 }) |output| {
        try std.testing.expect(a4bRequestReplayShape(16, output));
        try std.testing.expect(a4bRequestReplayShape(33, output));
        try std.testing.expect(a4bRequestReplayShape(871, output));
    }
    try std.testing.expect(a4bRequestReplayShape(29, 513));
    try std.testing.expect(a4bRequestReplayShape(29, 2048));
    try std.testing.expect(a4bRequestReplayShape(3750, 512));
    try std.testing.expect(a4bRequestReplayShape(262144 - 64, 64));
    try std.testing.expect(!a4bRequestReplayShape(262144, 64));
    try std.testing.expect(!a4bRequestReplayShape(0, 64));
}

/// Only the serialized, request-owned generation path calls this after
/// rendering the full multimodal prompt. Explicit diagnostic capacity wins.
/// The same bound is installed in NativeDecodeState before any KV write.
/// allow_default additionally requires the caller's pure-greedy contract.
pub fn configureGemma4RequestReplayCapacity(cb: *const ops.ComputeBackend, prompt: usize, output: usize, allow_default: bool) !?usize {
    if (!acceptsPhysicalImplementation(cb.vtable) or cb.execution_owner != 0) return null;
    const self: *CudaCompute = @ptrCast(@alignCast(cb.ptr));
    const explicit_mode = platform.env.getenv("ANTFLY_INFERENCE_CUDA_DECODE_GRAPH_REPLAY") != null;
    // Installed artifact-qualified automatic plans and explicit experiments
    // share the same bounded paged-KV contract. Default promotion still
    // requires pure greedy generation and every capture/storage safety gate.
    const planned_replay = self.gemma4.dense_qualified and self.gemma4.native_plan != null and (explicit_mode or automaticNativeDecodeReplayQualified(self));
    const bounded_a4b = allow_default and a4bRequestReplayEligible(self, prompt, output);
    const dense_q16_replay = explicit_mode and self.gemma4.dense_qualified and self.kernels.f16_gqa16_warp_split_enabled;
    if ((!self.gemma4.e4b_sm89_qualified and !planned_replay and !bounded_a4b and !dense_q16_replay) or (explicit_mode and !cudaDecodeGraphReplayEnabled()) or
        (!explicit_mode and (!allow_default or
            !cuda_artifact.hasBf16WmmaCodeFor(self.ctx.info.compute_major, self.ctx.info.compute_minor) or
            !self.capture_gates.persistent_replay or !self.capture_gates.device_scalars or
            (!self.temp_slot_config.autoplan_enabled and self.temp_slot_config.configured_period == 0))) or
        !platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_GEMMA4_ADAPTIVE_REPLAY_CAPACITY", true) or
        platform.env.getenv("ANTFLY_INFERENCE_CUDA_CAPTURE_FORCE_KV_CAPACITY") != null or
        self.resident_training_cache or self.execution_scope != null or
        self.debug_cuda_graph_capture_active or self.ctx.debug_graph_capture_active) return null;
    self.gemma4.request_replay_disabled = false;
    const capacity = gemma4RequestReplayCapacity(prompt, output) orelse {
        // Automatic promotion is bounded, including explicit "auto".
        // Only required replay fails closed outside the qualified envelope.
        if (cudaDecodeGraphReplayMode() == .required) return error.CudaGraphReplayRequired;
        // An explicit automatic policy otherwise still reaches the graph
        // probes through the architecture's process setting. Without the
        // bounded KV reserve, force this request to stay eager as it grows.
        self.gemma4.request_replay_disabled = explicit_mode;
        return null;
    };
    self.gemma4.request_replay_capacity = capacity;
    self.gemma4.request_a4b_replay = bounded_a4b;
    return capacity;
}

fn a4bPackedStorage(
    store: *native_compute_mod.WeightStore,
    key: []const u8,
) !weight_source_mod.QuantizedStorage {
    const tensor_store = store.tensor_store orelse return error.A4bCudaPackedStoreUnavailable;
    const entry = store.lazy_weights.getPtr(key) orelse return error.A4bCudaMissingPackedWeight;
    return (try tensor_store.loadQuantizedStorageRef(&entry.tensor_ref)) orelse
        error.A4bCudaPackedWeightNotQuantized;
}

pub fn a4bProjectionFromStorage(
    self: *CudaCompute,
    runtime: *CudaA4bRuntime,
    marker_name: []const u8,
    storage: *const weight_source_mod.QuantizedStorage,
    in_dim: usize,
    out_dim: usize,
) !CudaA4bProjection {
    const layout = try a4bPackedProjectionLayout(
        storage,
        runtime.config.geometry.expert_count,
        in_dim,
        out_dim,
    );
    const source_name = storage.source_name orelse return error.A4bCudaMissingPackedSource;

    const source = runtime.sourceByName(source_name) orelse
        return error.A4bCudaMissingResidentSource;

    if (runtime.packed_markers.contains(marker_name)) return error.A4bCudaDuplicatePackedWeight;
    const owned_marker_name = try self.allocator.dupe(u8, marker_name);
    errdefer self.allocator.free(owned_marker_name);
    const marker_shape = try self.allocator.dupe(i64, storage.shape);
    errdefer self.allocator.free(marker_shape);
    var elem_count: usize = 1;
    for (marker_shape) |dim| {
        if (dim <= 0) return error.InvalidPackedExpertTensor;
        elem_count = try checkedMul(elem_count, @intCast(dim));
    }
    try runtime.packed_markers.put(self.allocator, owned_marker_name, .{
        .buffer = source,
        .dtype = .u8,
        .shape = marker_shape,
        .elem_count = elem_count,
        .quant_type = storage.tensor_type,
        .owns_buffer = false,
        .owns_shape = false,
        .owned_by_tensor = false,
    });
    return .{ .source = source, .base_offset = layout.base_offset, .expert_stride = layout.expert_stride };
}

pub fn a4bSourceLoadPlan(
    allocator: std.mem.Allocator,
    store: *native_compute_mod.WeightStore,
    config: backend_contracts.A4bInferenceConfig,
) !CudaA4bSourceLoadPlan {
    var plan = CudaA4bSourceLoadPlan{};
    errdefer plan.deinit(allocator);
    var source_indices = std.StringHashMapUnmanaged(usize){};
    defer {
        var it = source_indices.keyIterator();
        while (it.next()) |name| allocator.free(name.*);
        source_indices.deinit(allocator);
    }
    var key_buf: [160]u8 = undefined;
    for (0..config.geometry.moe_layer_count) |layer| {
        inline for (.{ "w1", "w3", "w2" }) |projection| {
            const key = try std.fmt.bufPrint(&key_buf, "model.layers.{d}.block_sparse_moe.packed.{s}.weight", .{ layer, projection });
            var storage = try a4bPackedStorage(store, key);
            defer storage.deinit();
            const source_name = storage.source_name orelse return error.A4bCudaMissingPackedSource;
            const mmap_offset = if (storage.raw_mmap_backed)
                if (storage.raw_mmap_source_bytes) |full|
                    c_file.mappedSliceOffset(full, storage.raw_bytes)
                else
                    null
            else
                null;
            if (source_indices.get(source_name)) |source_index| {
                const existing = plan.sources.items[source_index];
                if (@intFromPtr(existing.raw_bytes.ptr) != @intFromPtr(storage.raw_bytes.ptr) or
                    existing.raw_bytes.len != storage.raw_bytes.len or
                    existing.mmap_offset != mmap_offset)
                {
                    return error.A4bCudaAmbiguousPackedSource;
                }
            } else {
                const map_name = try allocator.dupe(u8, source_name);
                source_indices.put(allocator, map_name, plan.sources.items.len) catch |err| {
                    allocator.free(map_name);
                    return err;
                };
                const plan_name = try allocator.dupe(u8, source_name);
                plan.sources.append(allocator, .{
                    .name = plan_name,
                    .raw_bytes = storage.raw_bytes,
                    .mmap_offset = mmap_offset,
                    .file_mapped = mmap_offset != null,
                    // Heap-backed sources follow file-backed ranges in
                    // stable discovery order. Qualified GGUF sources are
                    // mmap-backed, but fallback ordering remains explicit.
                    .load_order = mmap_offset orelse std.math.maxInt(usize) / 2 + plan.sources.items.len,
                }) catch |err| {
                    allocator.free(plan_name);
                    return err;
                };
                plan.total_bytes = try checkedAdd(plan.total_bytes, storage.raw_bytes.len);
                if (mmap_offset != null) plan.mmap_source_count += 1;
            }
        }
    }
    std.mem.sort(CudaA4bSourceLoad, plan.sources.items, {}, a4bSourceLoadLessThan);
    return plan;
}

pub fn a4bResolvedSourceLoadPlan(
    self: *CudaCompute,
    store: *native_compute_mod.WeightStore,
    config: backend_contracts.A4bInferenceConfig,
    model_path: []const u8,
    source_artifact_path: []const u8,
) !CudaA4bSourceLoadPlan {
    var plan = try a4bSourceLoadPlan(self.allocator, store, config);
    errdefer plan.deinit(self.allocator);
    if (config.prepared_pack != .off) {
        if (try loadA4bPreparedPackForConfig(
            self.allocator,
            model_path,
            source_artifact_path,
            config,
        )) |loaded| {
            try a4bApplyPreparedPack(&plan, loaded);
            self.stats.a4b_load_prepared_pack_hits +|= 1;
        } else if (config.prepared_pack == .required) {
            return error.A4bPreparedPackRequired;
        } else {
            self.stats.a4b_load_prepared_pack_misses +|= 1;
        }
    }
    return plan;
}

pub fn tryMapA4bResidentSources(
    self: *CudaCompute,
    runtime: *CudaA4bRuntime,
    plan: *const CudaA4bSourceLoadPlan,
    store: *native_compute_mod.WeightStore,
) !bool {
    if (comptime @import("builtin").os.tag != .linux) return false;
    if (runtime.config.load_strategy != .auto or plan.prepared_pack != null or plan.total_bytes == 0) return false;
    const option = platform.env.getenv("ANTFLY_INFERENCE_CUDA_MAPPED_EXPERT_WEIGHTS") orelse return false;
    const copy = std.mem.eql(u8, option, "copy");
    if (!copy and !platform.env.truthy(option)) return false;
    if (!self.supportsPageableWeightAddresses()) return false;
    const tensor_store = store.tensor_store orelse return false;
    const model = tensor_store.primaryGgufMapping() orelse return false;
    var compact_bytes: usize = 0;
    for (plan.sources.items) |source| {
        const offset = c_file.mappedSliceOffset(model.bytes, source.raw_bytes) orelse return false;
        if (source.mmap_offset != offset) return false;
        if (copy) {
            const padded = try std.math.add(usize, compact_bytes, 255);
            const start = std.mem.alignBackward(usize, padded, 256);
            compact_bytes = try std.math.add(usize, start, source.raw_bytes.len);
        }
    }

    try runtime.sources.ensureTotalCapacity(self.allocator, plan.sources.items.len);
    const charge = if (copy) compact_bytes else plan.total_bytes;
    const process_budget = &@import("../../allocation_budget.zig").process_device_allocations;
    const mapped = try MappedA4bExperts.open(
        if (copy) compact_bytes else model.bytes.len,
        charge,
        if (copy) null else model.fd,
        &self.ctx.device_allocations,
        process_budget,
    );
    errdefer mapped.close(&self.ctx.device_allocations, process_budget);
    const mapping = mapped.bytes;
    var next_offset: usize = 0;
    for (plan.sources.items) |source| {
        const name = try self.allocator.dupe(u8, source.name);
        const offset = if (copy) std.mem.alignForward(usize, next_offset, 256) else source.mmap_offset.?;
        runtime.sources.appendAssumeCapacity(.{
            .name = name,
            .buffer = .{ .ptr = @intFromPtr(mapping.ptr + offset), .len = source.raw_bytes.len, .borrowed = true },
        });
        next_offset = offset + source.raw_bytes.len;
    }
    if (copy) {
        std.posix.madvise(mapping.ptr, mapping.len, std.posix.MADV.HUGEPAGE) catch {};
        var work = A4bExpertCopies{ .inputs = plan.sources.items, .outputs = runtime.sources.items };
        var workers: [3]std.Thread = undefined;
        const count = @min(workers.len, runtime.config.load_workers -| 1, work.inputs.len -| 1);
        var spawned: usize = 0;
        for (workers[0..count]) |*worker| {
            worker.* = std.Thread.spawn(.{}, A4bExpertCopies.copy, .{&work}) catch break;
            spawned += 1;
        }
        work.copy();
        for (workers[0..spawned]) |worker| worker.join();
        if (std.os.linux.errno(std.os.linux.mprotect(mapping.ptr, mapping.len, .{ .READ = true })) != .SUCCESS)
            return error.InvalidCudaState;
    }
    runtime.loaded_source_bytes = plan.total_bytes;
    runtime.mapped_experts = mapped;
    std.log.info("cuda_a4b: mapped expert weights sources={d} bytes={d} backing={s}", .{ runtime.sources.items.len, plan.total_bytes, if (copy) "anonymous" else "file" });
    return true;
}

pub fn loadA4bResidentSourcesLegacy(
    self: *CudaCompute,
    runtime: *CudaA4bRuntime,
    plan: *const CudaA4bSourceLoadPlan,
) !void {
    for (plan.sources.items) |source| {
        var device = try allocRetainedDeviceBuffer(self, source.raw_bytes.len);
        errdefer discardUnpublishedDeviceBuffer(self, &device);
        if (source.mmap_offset != null) {
            c_file.MmapRegion.adviseBytesSequential(source.raw_bytes);
        }
        try copyFromHostTracked(self, device, source.raw_bytes);
        if (source.file_mapped and releaseUploadedPages()) c_file.MmapRegion.adviseBytesDontNeed(source.raw_bytes);
        const owned_name = try self.allocator.dupe(u8, source.name);
        errdefer self.allocator.free(owned_name);
        try runtime.sources.append(self.allocator, .{ .name = owned_name, .buffer = device });
        runtime.loaded_source_bytes = try checkedAdd(runtime.loaded_source_bytes, source.raw_bytes.len);
    }
}

pub fn prepareA4bResidentSourceDestinations(
    self: *CudaCompute,
    plan: *const CudaA4bSourceLoadPlan,
    backing: buffer_mod.DeviceBuffer,
) !std.ArrayListUnmanaged(CudaA4bSource) {
    var sources = std.ArrayListUnmanaged(CudaA4bSource).empty;
    errdefer {
        for (sources.items) |*source| {
            source.buffer.free(&self.ctx);
            self.allocator.free(source.name);
        }
        sources.deinit(self.allocator);
    }
    try sources.ensureTotalCapacity(self.allocator, plan.sources.items.len);
    var offset: usize = 0;
    for (plan.sources.items) |source| {
        var device = if (backing.ptr == 0)
            try allocRetainedDeviceBuffer(self, source.raw_bytes.len)
        else
            try backing.borrowRange(offset, source.raw_bytes.len);
        errdefer discardUnpublishedDeviceBuffer(self, &device);
        const owned_name = try self.allocator.dupe(u8, source.name);
        sources.appendAssumeCapacity(.{ .name = owned_name, .buffer = device });
        offset += source.raw_bytes.len;
    }
    return sources;
}

pub fn buildA4bLoadChunks(
    self: *CudaCompute,
    plan: *const CudaA4bSourceLoadPlan,
    chunk_bytes: usize,
) !std.ArrayListUnmanaged(CudaA4bLoadChunk) {
    if (chunk_bytes == 0) return error.A4bCudaInvalidLoadStaging;
    var chunks = std.ArrayListUnmanaged(CudaA4bLoadChunk).empty;
    errdefer chunks.deinit(self.allocator);
    if (plan.parallel_lanes <= 1) {
        for (plan.sources.items, 0..) |source, source_index| {
            var offset: usize = 0;
            while (offset < source.raw_bytes.len) {
                const len = @min(chunk_bytes, source.raw_bytes.len - offset);
                try chunks.append(self.allocator, .{
                    .source_index = source_index,
                    .source_offset = offset,
                    .len = len,
                });
                offset += len;
            }
        }
        return chunks;
    }

    // Prepared shards are independent sequential files. Interleave one
    // chunk from each source/lane so workers can keep all backing devices
    // busy instead of draining an entire shard before opening the next.
    const offsets = try self.allocator.alloc(usize, plan.sources.items.len);
    defer self.allocator.free(offsets);
    @memset(offsets, 0);
    var remaining = plan.sources.items.len;
    while (remaining > 0) {
        for (0..plan.parallel_lanes) |lane| {
            for (plan.sources.items, 0..) |source, source_index| {
                if (source.lane != lane or offsets[source_index] >= source.raw_bytes.len) continue;
                const offset = offsets[source_index];
                const len = @min(chunk_bytes, source.raw_bytes.len - offset);
                try chunks.append(self.allocator, .{
                    .source_index = source_index,
                    .source_offset = offset,
                    .len = len,
                });
                offsets[source_index] += len;
                if (offsets[source_index] == source.raw_bytes.len) remaining -= 1;
            }
        }
    }
    return chunks;
}

pub fn loadA4bResidentSourcesPipeline(
    self: *CudaCompute,
    runtime: *CudaA4bRuntime,
    plan: *const CudaA4bSourceLoadPlan,
    config: backend_contracts.A4bInferenceConfig,
) !void {
    const worker_count: usize = config.load_workers;
    if (worker_count == 0 or worker_count > backend_contracts.A4bInferenceConfig.max_load_workers)
        return error.A4bCudaInvalidLoadWorkers;
    const staging_bytes: usize = @intCast(config.load_staging_bytes);
    const slot_count = worker_count * 2;
    if (slot_count == 0 or staging_bytes < slot_count) return error.A4bCudaInvalidLoadStaging;
    const page_size = std.heap.page_size_min;
    const raw_chunk_bytes = staging_bytes / slot_count;
    const chunk_bytes = std.mem.alignBackward(usize, raw_chunk_bytes, page_size);
    if (chunk_bytes == 0) return error.A4bCudaInvalidLoadStaging;

    var chunks = try self.buildA4bLoadChunks(plan, chunk_bytes);
    defer chunks.deinit(self.allocator);
    if (chunks.items.len == 0) return;

    var slots = try self.allocator.alloc(CudaA4bLoadSlot, slot_count);
    defer self.allocator.free(slots);
    @memset(slots, .{});
    var slots_initialized: usize = 0;
    defer {
        for (slots[0..slots_initialized]) |*slot| {
            if (slot.event != null) self.ctx.destroyEvent(slot.event);
            slot.host.free(&self.ctx);
        }
    }
    for (slots) |*slot| {
        slot.host = buffer_mod.HostBuffer.alloc(&self.ctx, chunk_bytes) catch |err| switch (err) {
            error.CudaSymbolMissing, error.CudaHostAllocationFailed => return error.A4bCudaPinnedStagingUnavailable,
            else => return err,
        };
        slot.event = try self.ctx.createStreamEvent();
        slots_initialized += 1;
    }

    const shared_source_bank = shared: {
        if (!platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_A4B_PIPELINE_SOURCE_BANK")) break :shared false;
        // Natural alignment avoids padding the admitted source budget.
        for (plan.sources.items) |source| {
            if (source.raw_bytes.len % buffer_mod.DeviceBuffer.allocation_alignment != 0) break :shared false;
        }
        break :shared true;
    };
    var backing = if (shared_source_bank)
        try allocRetainedDeviceBuffer(self, plan.total_bytes)
    else
        buffer_mod.DeviceBuffer{};
    defer backing.free(&self.ctx);

    var sources = try self.prepareA4bResidentSourceDestinations(plan, backing);
    defer sources.deinit(self.allocator);
    errdefer for (sources.items) |*source| {
        source.buffer.free(&self.ctx);
        self.allocator.free(source.name);
    };

    try self.ctx.makeCurrent();
    var upload_stream: driver_mod.CUstream = null;
    try self.ctx.driver.check(self.ctx.driver.fns.cuStreamCreate(&upload_stream, 1));
    if (upload_stream == null) return error.InvalidCudaState;
    // Worker teardown runs first (its defer is registered below), then this
    // synchronization retires every submitted DMA before source buffers or
    // pinned slots are released by their outer defers. cuStreamDestroy is
    // not a completion fence and cannot provide this lifetime guarantee.
    defer {
        self.ctx.makeCurrent() catch {};
        _ = self.ctx.synchronizeStreamResult(upload_stream);
        _ = self.ctx.driver.fns.cuStreamDestroy(upload_stream);
    }

    for (plan.sources.items) |source| {
        if (source.mmap_offset != null) c_file.MmapRegion.adviseBytesSequential(source.raw_bytes);
    }

    // Staging producers depend on the upload consumer. Reserve their
    // capacity independently of request work and retain it through drain.
    var worker_io = std.Io.Threaded.init(self.allocator, .{
        .async_limit = .nothing,
        .concurrent_limit = .limited(worker_count),
    });
    defer worker_io.deinit();
    var state = CudaA4bLoadPipelineState{
        .io = worker_io.io(),
        .plan = plan,
        .tasks = chunks.items,
        .slots = slots,
        .release_mapped_pages = releaseUploadedPages(),
    };
    const futures = try self.allocator.alloc(std.Io.Future(void), worker_count);
    defer self.allocator.free(futures);
    try state.startWorkers(futures);
    defer state.stopWorkers(futures);

    const transfer_started_ns = platform.time.monotonicNs();
    var completed: usize = 0;
    while (completed < chunks.items.len) {
        const observation = state.observe();
        if (observation.ready_index) |slot_index| {
            const slot = &state.slots[slot_index];
            const task = chunks.items[slot.task_index];
            const destination = sources.items[task.source_index].buffer;
            if (task.source_offset > destination.len or
                task.len > destination.len - task.source_offset)
            {
                return error.InvalidPackedExpertTensor;
            }
            try self.ctx.makeCurrent();
            try self.ctx.driver.check(self.ctx.driver.fns.cuMemcpyHtoDAsync(
                destination.ptr + @as(u64, @intCast(task.source_offset)),
                slot.host.ptr,
                task.len,
                upload_stream,
            ));
            try self.ctx.driver.check(self.ctx.driver.fns.cuEventRecord(slot.event, upload_stream));
            self.stats.h2d_bytes = try checkedAdd(self.stats.h2d_bytes, task.len);
            continue;
        }

        if (observation.in_flight_index) |slot_index| {
            const slot = &state.slots[slot_index];
            try self.ctx.driver.check(self.ctx.synchronizeEventResult(slot.event));
            state.lock();
            slot.state = .empty;
            state.changed.broadcast(state.io);
            state.mutex.unlock(state.io);
            completed += 1;
            continue;
        }

        if (observation.workers_done == worker_count)
            return error.A4bCudaIncompleteLoadPipeline;
        state.waitForProgress(worker_count);
    }
    try self.ctx.driver.check(self.ctx.synchronizeStreamResult(upload_stream));
    self.stats.a4b_load_host_stage_ns +|= state.worker_copy_ns;
    self.stats.a4b_load_h2d_ns +|= platform.time.monotonicNs() -| transfer_started_ns;
    self.stats.a4b_load_workers = worker_count;
    self.stats.a4b_load_staging_bytes = staging_bytes;
    self.stats.a4b_load_chunks = chunks.items.len;

    const loaded_source_bytes = try checkedAdd(runtime.loaded_source_bytes, plan.total_bytes);
    try runtime.sources.appendSlice(self.allocator, sources.items);
    runtime.loaded_source_bytes = loaded_source_bytes;
    if (backing.ptr != 0) {
        runtime.source_backing = backing;
        backing = .{};
        std.log.info("cuda_a4b: contiguous expert upload backing bytes={d} sources={d}", .{ plan.total_bytes, sources.items.len });
    }
}

pub fn loadA4bResidentSources(
    self: *CudaCompute,
    runtime: *CudaA4bRuntime,
    plan: *const CudaA4bSourceLoadPlan,
    config: backend_contracts.A4bInferenceConfig,
) !void {
    switch (config.load_strategy) {
        .legacy => try self.loadA4bResidentSourcesLegacy(runtime, plan),
        .pipeline => {
            self.stats.a4b_load_pipeline_attempts +|= 1;
            try self.loadA4bResidentSourcesPipeline(runtime, plan, config);
            self.stats.a4b_load_pipeline_successes +|= 1;
        },
        .auto => {
            self.stats.a4b_load_pipeline_attempts +|= 1;
            self.loadA4bResidentSourcesPipeline(runtime, plan, config) catch |err| switch (err) {
                error.A4bCudaPinnedStagingUnavailable,
                error.A4bCudaLoadWorkersUnavailable,
                error.OutOfMemory,
                => {
                    self.stats.a4b_load_pipeline_fallbacks +|= 1;
                    std.log.warn("cuda_a4b: load pipeline unavailable error={s}; using legacy mmap upload", .{@errorName(err)});
                    try self.loadA4bResidentSourcesLegacy(runtime, plan);
                    return;
                },
                else => return err,
            };
            self.stats.a4b_load_pipeline_successes +|= 1;
        },
    }
}

pub fn loadA4bResidentFromHostStore(
    self: *CudaCompute,
    store: *native_compute_mod.WeightStore,
    model_path: []const u8,
    source_artifact_path: []const u8,
    plane_host_admission: ?load_plan.PlaneHostAdmission,
) !void {
    const total_started_ns = platform.time.monotonicNs();
    const config = self.gemma4.a4b_inference orelse return;
    if (self.gemma4.a4b_runtime != null) return error.A4bCudaAlreadyLoaded;
    if (config.residency_mode != .resident) return error.A4bCudaStreamingUnsupported;
    if (!self.kernels.hasGemma4A4BResidentQ4_0Primitives()) return error.A4bCudaKernelUnavailable;

    const plan_started_ns = platform.time.monotonicNs();
    var source_plan = try self.a4bResolvedSourceLoadPlan(store, config, model_path, source_artifact_path);
    defer source_plan.deinit(self.allocator);
    self.stats.a4b_load_plan_ns +|= platform.time.monotonicNs() -| plan_started_ns;
    const source_bytes = source_plan.total_bytes;
    const hidden: usize = config.geometry.hidden_size;
    const intermediate: usize = config.geometry.expert_intermediate_size;
    const layout = try RoutedQ8Workspace.plan(max_a4b_prefill_rows, config.geometry.top_k, hidden, intermediate);
    const workspace_bytes = layout.bytes;
    // Packed planes are a second resident copy of every expert (12 GiB for
    // the qualified geometry), so they are opt-in:
    // `ANTFLY_INFERENCE_CUDA_ROUTED_Q4_PREFILL_PLANES=both` (or `down`).
    // The default projects prefill packets with the block kernels on the
    // GGUF banks, which give the planes' sums from the one resident copy.
    const plane_scope: kernels_mod.KernelModule.RoutedPlaneScope = if (platform.env.getenv("ANTFLY_INFERENCE_CUDA_ROUTED_Q4_PREFILL_PLANES")) |name|
        std.meta.stringToEnum(kernels_mod.KernelModule.RoutedPlaneScope, name) orelse return error.InvalidRoutedPlaneScope
    else
        .off;
    if (plane_scope != .off and (self.ctx.info.compute_major != 12 or self.ctx.info.compute_minor != 1 or
        hidden != 2816 or intermediate != 704 or config.geometry.expert_count != 128 or config.geometry.top_k != 8 or
        !self.kernels.supportsRoutedPlanes(plane_scope))) return error.A4bCudaKernelUnavailable;
    const gate_up_start: usize = if (platform.env.getenv("ANTFLY_INFERENCE_CUDA_ROUTED_Q4_GATE_UP_START_LAYER")) |value| start: {
        const layer = std.fmt.parseInt(usize, value, 10) catch return error.InvalidRoutedPlaneScope;
        if (plane_scope != .both or layer > config.geometry.moe_layer_count) return error.InvalidRoutedPlaneScope;
        break :start layer;
    } else 0;
    const down_only: kernels_mod.KernelModule.RoutedPlaneScope = .down;
    const plane_bytes = try checkedAdd(
        try checkedMul(gate_up_start, down_only.layerBytes()),
        try checkedMul(config.geometry.moe_layer_count - gate_up_start, plane_scope.layerBytes()),
    );
    const auxiliary_bytes = try checkedAdd(workspace_bytes, plane_bytes);
    const projected_weight_bytes = try checkedAdd(self.stats.resident_weight_bytes, try checkedAdd(source_bytes, auxiliary_bytes));
    const weight_limit: usize = @intCast(config.memory_budget_bytes -| config.kv_budget_bytes -| config.safety_reserve_bytes);
    if (projected_weight_bytes > weight_limit) {
        std.log.err("resident experts: weights exceed the configured budget ({d} layers x {d} experts, top {d}, hidden {d}) weights_bytes={d} weight_limit_bytes={d} dense_bytes={d} expert_source_bytes={d} routed_plane_bytes={d} workspace_bytes={d} kv_reserve_bytes={d} safety_reserve_bytes={d} memory_budget_bytes={d}", .{
            config.geometry.moe_layer_count,
            config.geometry.expert_count,
            config.geometry.top_k,
            config.geometry.hidden_size,
            projected_weight_bytes,
            weight_limit,
            self.stats.resident_weight_bytes,
            source_bytes,
            plane_bytes,
            workspace_bytes,
            config.kv_budget_bytes,
            config.safety_reserve_bytes,
            config.memory_budget_bytes,
        });
        return error.ResidentExpertBudgetExceeded;
    }

    const packed_gate_up_min_rows = if (platform.env.getenv("ANTFLY_INFERENCE_CUDA_ROUTED_Q4_GATE_UP_MIN_ROWS")) |value| rows: {
        if (plane_scope != .both) return error.InvalidRoutedPlaneScope;
        break :rows std.fmt.parseInt(usize, value, 10) catch return error.InvalidRoutedPlaneScope;
    } else 0;
    // The single-MMA planes round differently from the row kernels. Below
    // 128 rows that buys little time and flipped one near-tie first token in
    // the short-prompt comparison with llama.cpp, so shorter packets keep
    // the bit-identical tiles unless the scope was asked for explicitly.
    const plane_min_rows: usize = platform.env.getenvUsize("ANTFLY_INFERENCE_CUDA_ROUTED_Q4_PREFILL_PLANES_MIN_ROWS") orelse
        if (platform.env.getenv("ANTFLY_INFERENCE_CUDA_ROUTED_Q4_PREFILL_PLANES") == null) 128 else 0;
    // Without planes, the same sums come from the GGUF banks: four route
    // tiles of an expert share each weight fragment. Shorter packets keep
    // the tiles that reproduce the row kernels.
    // `ANTFLY_INFERENCE_CUDA_ROUTED_Q4_PREFILL_BLOCKS_MIN_ROWS=0` disables them.
    const block_min_rows: usize = if (self.ctx.info.compute_major == 12 and self.ctx.info.compute_minor == 1 and
        hidden == 2816 and intermediate == 704 and config.geometry.expert_count == 128 and config.geometry.top_k == 8 and
        self.kernels.supportsRoutedBlocks())
        platform.env.getenvUsize("ANTFLY_INFERENCE_CUDA_ROUTED_Q4_PREFILL_BLOCKS_MIN_ROWS") orelse 128
    else
        0;
    var runtime = CudaA4bRuntime{ .config = config, .packed_gate_up_min_rows = packed_gate_up_min_rows, .plane_min_rows = plane_min_rows, .block_min_rows = block_min_rows };
    self.kernels.routed_tile_min_rows = kernels_mod.routedTileMinRows();
    // The resident path attends with the Q16 flash kernels from 512 rows.
    // It changes greedy continuations and was requalified against llama.cpp
    // (docs/design/inference/plan-execution.md).
    self.kernels.q16_flash_prefill = .both;
    // The dense BF16 mirrors serve the vendor GEMM from 128 rows, where it
    // already ran on per-chunk dequantized weights with the same sums. Below
    // that a mirror would move the projections off the Q4_0 tensor-core
    // kernel: 75 against 118 ms at 35 tokens, but 8 of 16 short prompts
    // matching llama.cpp for 64 tokens where the Q4_0 kernel matches 13.
    // `ANTFLY_INFERENCE_CUDA_A4B_BF16_MIRROR_MIN_ROWS=2` takes the speed.
    if (self.gemma4.prefill_weight_mirrors)
        self.bf16_mirror_row_selector = .{ .diagnostic_min_rows = @max(@as(usize, 2), platform.env.getenvUsize("ANTFLY_INFERENCE_CUDA_A4B_BF16_MIRROR_MIN_ROWS") orelse 128) };
    var runtime_live = true;
    errdefer if (runtime_live) runtime.deinit(self);
    runtime.workspace = try allocRetainedDeviceBuffer(self, workspace_bytes);
    runtime.scratch = try layout.bind(runtime.workspace);

    std.log.info("cuda_a4b: resident upload start sources={d} source_mib={d} mmap_sources={d} access=offset_sorted_sequential", .{
        source_plan.sources.items.len,
        source_plan.total_bytes / (1024 * 1024),
        source_plan.mmap_source_count,
    });
    const upload_start_ns = platform.time.monotonicNs();
    // With file-backed originals and packed planes, an SM121 prefill
    // failed with an illegal address. Keep plane sources on the tested
    // device upload path until other backings pass the combined workload.
    if (plane_scope != .off or !try self.tryMapA4bResidentSources(&runtime, &source_plan, store))
        try self.loadA4bResidentSources(&runtime, &source_plan, config);
    if (!config.drop_host_cache_after_load) {
        if (source_plan.prepared_pack) |*pack| pack.preserveFileCacheOnDeinit();
    }

    const finalize_started_ns = platform.time.monotonicNs();
    const allow_pageable_planes = plane_scope != .off and
        platform.env.getenvBool("ANTFLY_INFERENCE_CUDA_PAGEABLE_EXPERT_PLANES") and
        self.ctx.info.compute_major == 12 and self.ctx.info.compute_minor == 1 and self.supportsPageableWeightAddresses();
    var pageable_plane_bytes: usize = 0;
    var key_buf: [160]u8 = undefined;
    for (0..config.geometry.moe_layer_count) |layer| {
        var projections: [3]CudaA4bProjection = undefined;
        inline for (.{ "w1", "w3", "w2" }, 0..) |projection, index| {
            const key = try std.fmt.bufPrint(&key_buf, "model.layers.{d}.block_sparse_moe.packed.{s}.weight", .{ layer, projection });
            var storage = try a4bPackedStorage(store, key);
            defer storage.deinit();
            projections[index] = try self.a4bProjectionFromStorage(
                &runtime,
                key,
                &storage,
                if (index == 2) intermediate else hidden,
                if (index == 2) hidden else intermediate,
            );
        }
        runtime.layers[layer] = .{ .gate = projections[0], .up = projections[1], .down = projections[2] };
        if (plane_scope != .off) {
            const plane = &runtime.layers[layer].?.prefill_planes;
            const layer_scope = if (layer < gate_up_start) down_only else plane_scope;
            const bytes = layer_scope.layerBytes();
            const mapped = if (allow_pageable_planes) try PageablePlane.allocate(&self.ctx.device_allocations, &@import("../../allocation_budget.zig").process_device_allocations, bytes, plane_host_admission) else null;
            runtime.layers[layer].?.pageable_plane = mapped;
            plane.* = .{ .scope = layer_scope, .buffer = if (mapped) |m| blk: {
                pageable_plane_bytes += bytes;
                break :blk .{ .ptr = @intFromPtr(m.bytes.ptr), .len = bytes, .borrowed = true };
            } else try allocRetainedDeviceBuffer(self, bytes) };
            try self.kernels.packRoutedPlanes(&self.ctx, plane.*, .{ try projections[0].view(), try projections[1].view(), try projections[2].view() }, .{ projections[0].expert_stride, projections[1].expert_stride, projections[2].expert_stride });
        }
    }
    try synchronizeAndDrainDeferredDeviceFrees(self);
    self.stats.a4b_load_finalize_ns +|= platform.time.monotonicNs() -| finalize_started_ns;
    self.stats.a4b_load_total_ns +|= platform.time.monotonicNs() -| total_started_ns;
    const upload_elapsed_ms = elapsedNsSince(upload_start_ns) / std.time.ns_per_ms;
    std.log.info("cuda_a4b: resident upload complete sources={d} source_mib={d} elapsed_ms={d}", .{
        runtime.sources.items.len,
        runtime.loaded_source_bytes / (1024 * 1024),
        upload_elapsed_ms,
    });
    self.stats.resident_weight_bytes = try checkedAdd(self.stats.resident_weight_bytes, try checkedAdd(runtime.loaded_source_bytes, auxiliary_bytes));
    if (plane_bytes > 0) std.log.info("cuda_a4b: packed expert prefill planes scope={s} bytes={d} down_only_prefix_layers={d} pageable_bytes={d}", .{ @tagName(plane_scope), plane_bytes, gate_up_start, pageable_plane_bytes });
    std.log.info("cuda_a4b: resident load complete layers={d} sources={d} source_mib={d} workspace_mib={d} budget_mib={d} strategy={s} workers={d} staging_mib={d} chunks={d} plan_ms={d} host_stage_worker_ms={d} h2d_wall_ms={d} finalize_ms={d} total_ms={d}", .{
        config.geometry.moe_layer_count,
        runtime.sources.items.len,
        runtime.loaded_source_bytes / (1024 * 1024),
        workspace_bytes / (1024 * 1024),
        config.memory_budget_bytes / (1024 * 1024),
        @tagName(config.load_strategy),
        self.stats.a4b_load_workers,
        self.stats.a4b_load_staging_bytes / (1024 * 1024),
        self.stats.a4b_load_chunks,
        self.stats.a4b_load_plan_ns / std.time.ns_per_ms,
        self.stats.a4b_load_host_stage_ns / std.time.ns_per_ms,
        self.stats.a4b_load_h2d_ns / std.time.ns_per_ms,
        self.stats.a4b_load_finalize_ns / std.time.ns_per_ms,
        self.stats.a4b_load_total_ns / std.time.ns_per_ms,
    });
    self.gemma4.a4b_runtime = runtime;
    runtime_live = false;
    // Prompt rows of the resident model take the vendor GEMM on a
    // dequantized BF16 copy of each Q4_0 projection (GB10, 3,617 tokens:
    // 5.1 against 2.9 s; a 291-token image prompt: 393 against 187 ms).
    if (residentA4bHd72VisionDefaults(self))
        self.tuned_route_gates.q4_0_cublas_prefill = true;
}

fn cudaMtpVerifyDeviceResultEnabled() bool {
    return platform.env.getenvBoolDefault("ANTFLY_GEMMA4_MTP_VERIFY_DEVICE_RESULT", false);
}

fn cudaMtpPreprojectFusionEnabled() bool {
    return platform.env.getenvBoolDefault("ANTFLY_GEMMA4_MTP_PREPROJECT_FUSION", true);
}

/// The longest request a decode replay reserves for: the largest Gemma 4
/// context window (A4B's; E2B and E4B stop at 131072 and the server refuses
/// a prompt past the model's own).
const max_request_replay_tokens: usize = 262144;

// The replay reserves the request's whole KV (prompt plus output). Outputs
// past 512 take the same captured route as shorter ones: A4B gives the same
// tokens with replay on and off at 513-2048 tokens; E2B and E4B replay was
// already its own qualified route below 512. The bound was 4096 tokens, and
// a request past it decoded launch by launch: on a GB10 an E2B step at 7,943
// tokens of context took 24.1 ms against 18.4 at 3,481. E2B and E4B give
// the same 64 tokens with replay on and off at 7,935, 31,763 and 130,893
// prompt tokens (docs/design/inference/plan-execution.md, "Gemma 4 at
// maximum context on CUDA").
fn gemma4RequestReplayCapacity(prompt: usize, output: usize) ?usize {
    if (prompt == 0 or output == 0) return null;
    const total = std.math.add(usize, prompt, output) catch return null;
    if (total > max_request_replay_tokens) return null;
    return std.mem.alignForward(usize, total, 16);
}

test "Gemma4 CUDA request replay capacity covers the admitted decode tail" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expectEqual(@as(?usize, 288), gemma4RequestReplayCapacity(32, 256));
    try std.testing.expectEqual(@as(?usize, 560), gemma4RequestReplayCapacity(419, 128));
    try std.testing.expectEqual(@as(?usize, 1840), gemma4RequestReplayCapacity(1775, 64));
    try std.testing.expectEqual(@as(?usize, 352), gemma4RequestReplayCapacity(278, 64));
    try std.testing.expectEqual(@as(?usize, 144), gemma4RequestReplayCapacity(80, 64));
    try std.testing.expectEqual(@as(?usize, 4096), gemma4RequestReplayCapacity(4095, 1));
    try std.testing.expectEqual(@as(?usize, 4112), gemma4RequestReplayCapacity(4096, 1));
    try std.testing.expectEqual(@as(?usize, 528), gemma4RequestReplayCapacity(1, 513));
    try std.testing.expectEqual(@as(?usize, 2080), gemma4RequestReplayCapacity(29, 2048));
    try std.testing.expectEqual(@as(?usize, 4112), gemma4RequestReplayCapacity(100, 4000));
    try std.testing.expectEqual(@as(?usize, 130976), gemma4RequestReplayCapacity(130901, 64));
    try std.testing.expectEqual(@as(?usize, 262144), gemma4RequestReplayCapacity(262080, 64));
    try std.testing.expect(gemma4RequestReplayCapacity(262144, 1) == null);
    try std.testing.expect(gemma4RequestReplayCapacity(0, 64) == null);
    try std.testing.expect(gemma4RequestReplayCapacity(32, 0) == null);
    try std.testing.expect(gemma4RequestReplayCapacity(std.math.maxInt(usize), 64) == null);
}

pub fn gemma4MtpPreproject(ctx: *anyopaque, request: *const ops.Gemma4MtpPreprojectRequest) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (!cudaMtpPreprojectFusionEnabled()) {
        self.stats.mtp_preproject_fused_fallbacks += 1;
        return null;
    }
    const target_embedding_tensor = tensorFromCt(request.target_embedding);
    const activation_tensor = tensorFromCt(request.activation);
    const weight_tensor = tensorFromCt(request.weight);
    try ensureF32(target_embedding_tensor);
    try ensureF32(activation_tensor);
    if (request.backbone_hidden == 0 or request.draft_hidden == 0) return error.InvalidShape;
    try ensureCount(target_embedding_tensor, request.backbone_hidden);
    try ensureCount(activation_tensor, request.backbone_hidden);
    if (weight_tensor.quant_type != null) {
        self.stats.mtp_preproject_fused_fallbacks += 1;
        return null;
    }
    const weight_dtype_code: u32 = switch (weight_tensor.dtype) {
        .f32 => 0,
        .bf16 => 1,
        .f16 => 2,
        else => {
            self.stats.mtp_preproject_fused_fallbacks += 1;
            return null;
        },
    };
    try ensureCount(weight_tensor, try checkedMul(request.draft_hidden, try checkedMul(request.backbone_hidden, 2)));

    const elem_count = request.draft_hidden;
    var output_device = try allocDeviceBuffer(self, try checkedMul(elem_count, @sizeOf(f32)));
    errdefer releaseDeviceBuffer(self, &output_device);
    const launched = try self.kernels.launchGemma4MtpPreprojectF32(
        &self.ctx,
        output_device,
        target_embedding_tensor.buffer,
        activation_tensor.buffer,
        weight_tensor.buffer,
        request.backbone_hidden,
        request.draft_hidden,
        @backingInt(request.concat_order),
        weight_dtype_code,
    );
    if (!launched) {
        self.stats.mtp_preproject_fused_fallbacks += 1;
        return null;
    }

    const shape = try allocShape2(self.allocator, 1, request.draft_hidden);
    errdefer self.allocator.free(shape);
    self.stats.launch_linear += 1;
    self.stats.mtp_preproject_fused_hits += 1;
    switch (weight_dtype_code) {
        0 => self.stats.mtp_preproject_fused_f32_weight_hits += 1,
        1 => self.stats.mtp_preproject_fused_bf16_weight_hits += 1,
        2 => self.stats.mtp_preproject_fused_f16_weight_hits += 1,
        else => {},
    }
    return createTensorWithDType(self, output_device, shape, elem_count, .f32);
}

const mtp_verify_commit_result_words = 12;

pub fn gemma4MtpVerifyCommitDeviceResult(
    self: *CudaCompute,
    request: *const ops.Gemma4MtpVerifyCommitRequest,
    verify_len: usize,
) anyerror!?ops.Gemma4MtpVerifyCommitResult {
    if (!cudaMtpVerifyDeviceResultEnabled()) return null;

    try checkTokenHostBoundary(self);
    var target_choices_device = (try linearNoBiasArgmaxRowsSuppressDevice(
        self,
        request.input,
        request.weight,
        verify_len,
        request.in_dim,
        request.out_dim,
        request.suppress_token_ids,
        false,
    )) orelse {
        self.stats.mtp_verify_commit_device_fallbacks += 1;
        return null;
    };
    defer releaseDeviceBufferLease(self, &target_choices_device);

    // i64 drafts lead the bank so all three kernel inputs retain natural
    // alignment, including an odd number of EOS words. Only the bank retires.
    const drafts = std.mem.sliceAsBytes(request.draft_tokens);
    const eos = std.mem.sliceAsBytes(request.eos_token_ids);
    const result_offset = try std.math.add(usize, drafts.len, eos.len);
    const result_bytes = mtp_verify_commit_result_words * @sizeOf(u32);
    var bank = try allocTokenTransferScratch(self, try std.math.add(usize, result_offset, result_bytes));
    defer releaseDeviceBuffer(self, &bank);
    const draft_tokens_device = try bank.borrowRange(0, drafts.len);
    const eos_token_ids_device = if (eos.len > 0) try bank.borrowRange(drafts.len, eos.len) else buffer_mod.DeviceBuffer{};
    const result_device = try bank.borrowRange(result_offset, result_bytes);
    try copyFromHostTracked(self, draft_tokens_device, drafts);
    if (eos.len > 0) try copyFromHostTracked(self, eos_token_ids_device, eos);
    const launched = try self.kernels.launchGemma4MtpVerifyCommitU32(
        &self.ctx,
        result_device,
        target_choices_device.buffer,
        draft_tokens_device,
        eos_token_ids_device,
        request.draft_tokens.len,
        request.eos_token_ids.len,
        request.accept_bonus,
    );
    if (!launched) {
        self.stats.mtp_verify_commit_device_fallbacks += 1;
        return null;
    }
    self.stats.launch_other += 1;

    var words: [mtp_verify_commit_result_words]u32 = undefined;
    try copyToHostTrackedAndSync(self, result_device, std.mem.sliceAsBytes(&words));
    self.stats.mtp_verify_commit_result_downloads += 1;
    if (words[11] != 0) return error.InvalidModelOutput;

    self.stats.mtp_verify_commit_device_hits += 1;
    return .{
        .target_choices = &.{},
        .target_choices_owned = false,
        .compact_device_result = true,
        .correction_token = if (words[2] != 0) words[9] else null,
        .bonus_token = if (words[3] != 0) words[10] else null,
        .matched_drafts = @intCast(words[0]),
        .accepted = @intCast(words[1]),
        .correction_added = words[2] != 0,
        .had_bonus = words[3] != 0,
        .bonus_skipped = words[4] != 0,
        .hit_eos = words[5] != 0,
        .commit_forward_required = words[6] != 0,
        .accepted_hidden_row = if (words[7] != 0) @intCast(words[8]) else null,
    };
}

pub fn residentA4bHd72VisionDefaults(self: *const CudaCompute) bool {
    if (self.ctx.info.compute_major != 12 or self.ctx.info.compute_minor != 1) return false;
    const runtime = self.gemma4.a4b_runtime orelse return false;
    return runtime.config.residency_mode == .resident;
}

/// Whether the projector's weights stay on the device between media
/// requests: one copy, held as backend model constants keyed by projector
/// and layout, so a planned forward and the eager ops reach the same copy.
/// On by default for every Gemma 4 model: without it each A4B image request
/// uploaded the 1.1 GB tower again (GB10: about 700 ms of a 1.27 s first
/// token). `ANTFLY_INFERENCE_CUDA_PROJECTOR_RESIDENCY=0` turns it off for
/// models without a native plan; models with one keep it regardless.
pub fn projectorResidencyRequested(self: *const CudaCompute) bool {
    return platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_PROJECTOR_RESIDENCY", self.capability_profile == .gemma4 or self.gemma4.projector_residency);
}

pub fn gemma4VisionNormRope(ctx: *anyopaque, input: CT, weight: CT, params: ops.VisionNormRopeParams) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    if (!platform.env.getenvBoolDefault("ANTFLY_INFERENCE_CUDA_GEMMA4_VISION_NORM_ROPE", true)) return null;
    // The kernels index the grid per row (`row % grid_x`, `row / grid_x %
    // grid_y`), so any image size and any number of equal images fit; a
    // largest-budget image (9,882 patches) takes the fused op too, where it
    // used to fall back to a norm, four transposes and a rotary per q and k.
    const supported = switch (params.head_dim) {
        64 => params.hidden == 768 and self.kernels.head_rms_rope_two_axis_d64_f32 != null,
        72 => params.hidden == 1152 and self.kernels.spatial_rms_rope_f32_hd72 != null,
        else => false,
    };
    if (!supported or params.rows == 0 or
        params.stride != 0 or params.start != 0 or params.rotate != 1 or params.weighted != 1 or params.cached_rotary != 0 or
        params.grid_x == 0 or params.grid_y == 0 or
        params.rows % (@as(u64, params.grid_x) * params.grid_y) != 0 or
        !std.math.isFinite(params.eps) or params.eps <= 0 or
        !std.math.isFinite(params.theta) or params.theta <= 0 or !std.math.isFinite(params.scale)) return null;
    const source = tensorFromCt(input);
    const w = tensorFromCt(weight);
    if (source.dtype != .f32 or source.quant_type != null or w.dtype != .f32 or w.quant_type != null) return null;
    const count = try checkedMul(params.rows, params.hidden);
    try ensureCount(source, count);
    try ensureCount(w, params.head_dim);
    const shape = try dupeShape(self.allocator, source.shape);
    errdefer self.allocator.free(shape);
    var output = try allocDeviceBuffer(self, try checkedMul(count, @sizeOf(f32)));
    errdefer releaseDeviceBuffer(self, &output);
    try self.kernels.launchSpatialRmsRopeF32(&self.ctx, output, source.buffer, w.buffer, params.rows, params.head_dim, params.grid_x, params.grid_y, params.eps, params.theta, params.scale);
    self.stats.gemma4_vision_norm_rope_calls += 1;
    return createTensor(self, output, shape, count);
}

const A4bRequestShape = struct { layer_index: usize, total: usize, hidden_size: usize, inter_size: usize, num_experts: usize, top_k: usize, activation: ops.DecoderRuntimeActivationKind };

fn a4bRuntimeFor(self: *CudaCompute, shape: A4bRequestShape) !?*CudaA4bRuntime {
    const runtime = if (self.gemma4.a4b_runtime) |*value| value else {
        if (self.gemma4.a4b_inference != null) return error.A4bCudaRuntimeUnavailable;
        return null;
    };
    const config = runtime.config;
    if (shape.layer_index >= config.geometry.moe_layer_count or
        shape.total == 0 or shape.total > max_a4b_prefill_rows or
        shape.hidden_size != config.geometry.hidden_size or
        shape.inter_size != config.geometry.expert_intermediate_size or
        shape.num_experts != config.geometry.expert_count or
        shape.top_k != config.geometry.top_k or
        shape.activation != .gelu_new)
    {
        return error.A4bCudaUnsupportedRequest;
    }
    return runtime;
}

fn expertScaleBuffer(scale_ct: ?CT, num_experts: usize) !?buffer_mod.DeviceBuffer {
    const scale = tensorFromCt(scale_ct orelse return null);
    try ensureF32(scale);
    if (scale.elem_count < num_experts) return error.InvalidShape;
    return scale.buffer;
}

/// Routes into `ids` and `weights`; CUDA folds the per-expert scale into the
/// route weights here, so the routed experts apply none.
fn launchA4bTopK(self: *CudaCompute, ids: buffer_mod.DeviceBuffer, weights: buffer_mod.DeviceBuffer, router_logits_ct: CT, expert_scale_ct: ?CT, total: usize, num_experts: usize, top_k: usize, logit_scale: f32) !void {
    const router_logits = tensorFromCt(router_logits_ct);
    try ensureF32(router_logits);
    try ensureCount(router_logits, try checkedMul(total, num_experts));
    try self.kernels.launchMoeTopKRowsF32(&self.ctx, ids, weights, router_logits.buffer, try expertScaleBuffer(expert_scale_ct, num_experts), total, num_experts, top_k, logit_scale);
}

/// Device route selection under the qualified A4B schedule, or null.
pub fn a4bScheduleSelectRoutes(ctx: *anyopaque, request: *const ops.MoeSelectRoutesTensorRequest) anyerror!?ops.MoeRoutes {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const runtime = self.gemma4.a4b_runtime orelse return null;
    const config = runtime.config;
    if (request.layer_index >= config.geometry.moe_layer_count or request.total == 0 or request.total > max_a4b_prefill_rows or
        request.num_experts != config.geometry.expert_count or request.top_k != config.geometry.top_k or
        request.scoring != .softmax or request.bf16_logits) return null;
    const routes = try checkedMul(request.total, request.top_k);
    var ids = try allocDeviceBuffer(self, try checkedMul(routes, @sizeOf(u32)));
    errdefer discardUnpublishedDeviceBuffer(self, &ids);
    var weights = try allocDeviceBuffer(self, try checkedMul(routes, @sizeOf(f32)));
    errdefer discardUnpublishedDeviceBuffer(self, &weights);
    try launchA4bTopK(self, ids, weights, request.router_logits, request.expert_scale, request.total, request.num_experts, request.top_k, request.router_logit_scale);
    const ids_shape = try allocShape2(self.allocator, request.total, request.top_k);
    errdefer self.allocator.free(ids_shape);
    const weights_shape = try allocShape2(self.allocator, request.total, request.top_k);
    errdefer self.allocator.free(weights_shape);
    const ids_ct = try createTensorWithDType(self, ids, ids_shape, routes, .i32);
    return .{ .ids = ids_ct, .weights = try createTensor(self, weights, weights_shape, routes) };
}

/// The routed experts under the qualified A4B schedule, or null.
pub fn a4bScheduleRoutedExperts(ctx: *anyopaque, request: *const ops.MoeRoutedExpertsRequest) anyerror!?CT {
    const self: *CudaCompute = @ptrCast(@alignCast(ctx));
    const shape: A4bRequestShape = .{ .layer_index = request.layer_index, .total = request.total, .hidden_size = request.hidden_size, .inter_size = request.inter_size, .num_experts = request.num_experts, .top_k = request.top_k, .activation = request.activation };
    const runtime = (a4bRuntimeFor(self, shape) catch return null) orelse return null;
    const routes = try checkedMul(request.total, request.top_k);
    const ids = tensorFromCt(request.route_ids);
    const weights = tensorFromCt(request.route_weights);
    if (ids.elem_count != routes or weights.elem_count != routes) return null;
    return try a4bRoutedExperts(self, runtime, shape, request.input, ids.buffer, weights.buffer);
}

/// Rows from which the A4B down projection reads gathered q8_1 records.
/// GB10, 26B-A4B, uniform routes, ms with the gather against the GGUF block
/// projection: 768 rows 1.57 / 1.47, 896 1.65 / 1.61, 1,024 1.72-1.77 /
/// 1.76-1.78, 1,280 1.88 / 2.31, 1,536 2.01-2.11 / 2.89, 2,048 2.33 / 4.13.
/// Below it the block projection stays.
pub const a4b_record_down_min_rows: usize = 1024;

fn a4bRecordDown(self: *CudaCompute, routes: kernels_mod.KernelModule.RoutedQ4Q8Rows, request: A4bRequestShape) bool {
    return routes.blocks == .wide and routes.tile_count != null and routes.planes.scope == .off and request.total >= a4b_record_down_min_rows and
        request.top_k == 8 and request.inter_size == 704 and request.hidden_size == 2816 and dense_q4_0_i8_tiles_mod.supportsDevice(&self.ctx.info);
}

fn a4bRoutedExperts(self: *CudaCompute, runtime: *CudaA4bRuntime, request: A4bRequestShape, input_ct: CT, route_ids: buffer_mod.DeviceBuffer, route_weights: buffer_mod.DeviceBuffer) !?CT {
    const layer = runtime.layers[request.layer_index] orelse return error.A4bCudaLayerUnavailable;
    const input = tensorFromCt(input_ct);
    try ensureF32(input);
    try ensureCount(input, try checkedMul(request.total, request.hidden_size));
    const routes = try checkedMul(request.total, request.top_k);
    try self.kernels.launchQuantizeF32Q8_1Rows(&self.ctx, runtime.scratch.encoded, input.buffer, request.total, request.hidden_size);
    const gate = try layer.gate.view();
    const up = try layer.up.view();
    const shape = try allocShape2(self.allocator, request.total, request.hidden_size);
    errdefer self.allocator.free(shape);
    var output_buffer = try allocDeviceBuffer(self, try checkedMul(try checkedMul(request.total, request.hidden_size), @sizeOf(f32)));
    errdefer discardUnpublishedDeviceBuffer(self, &output_buffer);
    const planes: kernels_mod.KernelModule.RoutedPlaneBank = if (request.total >= runtime.plane_min_rows) layer.prefill_planes else .{};
    const blocks: kernels_mod.KernelModule.RoutedBlocks = if (planes.scope == .off and runtime.block_min_rows != 0 and request.total >= runtime.block_min_rows and request.total >= self.kernels.routed_tile_min_rows)
        .forRows(request.total)
    else
        .off;
    var projection_routes = try self.kernels.prepareRoutedQ4Q8Tiles(&self.ctx, route_ids, output_buffer, request.total, request.num_experts, request.top_k, request.hidden_size, request.inter_size, blocks);
    projection_routes.planes = planes;
    // A short final chunk can use GGUF gate/up arithmetic while down still
    // needs the original packed bank layout and expert stride.
    var gate_routes = projection_routes;
    if (request.total < runtime.packed_gate_up_min_rows) gate_routes.planes = .{};
    try self.kernels.launchRoutedGateUpQ4_0Q8_1F32(
        &self.ctx,
        runtime.scratch.dense,
        runtime.scratch.encoded,
        gate,
        up,
        gate_routes,
        layer.gate.expert_stride,
        layer.up.expert_stride,
        request.total,
        request.top_k,
        request.hidden_size,
        request.inter_size,
        @backingInt(request.activation),
    );
    try self.kernels.launchQuantizeF32Q8_1Rows(&self.ctx, runtime.scratch.encoded, runtime.scratch.dense, routes, request.inter_size);
    const down = try layer.down.view();
    if (request.total == 1) {
        const launched_compact = blk: {
            self.kernels.launchGemma4A4BDownRowsQ4_0Q8_1F32Compact(
                &self.ctx,
                runtime.scratch.dense,
                runtime.scratch.encoded,
                down,
                route_ids,
                layer.down.expert_stride,
                request.total,
                request.top_k,
                request.inter_size,
                request.hidden_size,
            ) catch |err| switch (err) {
                error.CudaKernelUnavailable, error.InvalidCudaState => break :blk false,
                else => return err,
            };
            break :blk true;
        };
        if (launched_compact) {
            self.stats.a4b_compact_down_hits +|= 1;
        } else {
            self.stats.a4b_compact_down_fallbacks +|= 1;
            try self.kernels.launchGemma4A4BDownRowsQ4_0Q8_1F32(
                &self.ctx,
                runtime.scratch.dense,
                runtime.scratch.encoded,
                down,
                route_ids,
                layer.down.expert_stride,
                request.total,
                request.top_k,
                request.inter_size,
                request.hidden_size,
            );
        }
    } else if (a4bRecordDown(self, projection_routes, request)) {
        // The routes' q8_1 rows gathered into int8 fragment records: the
        // block projection's sums, bit for bit, with each record read once
        // per 128 output columns instead of once per weight fragment.
        const tile_count = projection_routes.tile_count.?;
        var records = try allocOperationScratch(self, try dense_q4_0_i8_tiles_mod.routedRecordBytes(tile_count, request.inter_size));
        defer releaseDeviceBuffer(self, &records);
        try self.dense_q4_0_i8_tiles.routedRecords(&self.ctx, records, runtime.scratch.encoded, projection_routes.ids, tile_count, request.inter_size, request.top_k, false);
        try self.dense_q4_0_i8_tiles.routedProject(&self.ctx, runtime.scratch.dense, records, down, projection_routes.ids, layer.down.expert_stride, tile_count, request.inter_size, request.hidden_size);
        self.stats.a4b_record_down_calls +|= 1;
    } else {
        try self.kernels.launchRoutedDownQ4_0Q8_1F32(
            &self.ctx,
            runtime.scratch.dense,
            runtime.scratch.encoded,
            down,
            projection_routes,
            layer.down.expert_stride,
            request.total,
            request.top_k,
            request.inter_size,
            request.hidden_size,
        );
    }

    try self.kernels.launchMoeCombineRowsF32(
        &self.ctx,
        output_buffer,
        runtime.scratch.dense,
        route_weights,
        request.total,
        request.top_k,
        request.hidden_size,
    );
    if (projection_routes.tile_count != null and projection_routes.planes.scope != .off) self.stats.a4b_prefill_plane_calls +|= 1;
    runtime.route_calls +|= 1;
    if (request.total == 1) runtime.decode_calls +|= 1 else runtime.prefill_calls +|= 1;
    self.stats.launch_linear += 2;
    self.stats.launch_other += 4;
    return try createTensor(self, output_buffer, shape, try checkedMul(request.total, request.hidden_size));
}

test "cuda A4B packed projection layout preserves fused source offsets" {
    try built_architectures.skipUnless(.gpt);
    var raw = @as([2 * 8 * 18]u8, @splat(0));
    const shape = [_]i64{ 2, 8, 32 };
    const base = weight_source_mod.QuantizedStorage{
        .tensor_type = .{ .known = .Q4_0 },
        .raw_bytes = &raw,
        .shape = &shape,
        .packed_expert = .{
            .expert_index = 0,
            .expert_count = 2,
            .expert_axis = 0,
            .row_offset = 0,
        },
        .raw_owned = false,
        .allocator = std.testing.allocator,
    };
    const gate = try a4bPackedProjectionLayout(&base, 2, 32, 4);
    try std.testing.expectEqual(@as(usize, 0), gate.base_offset);
    try std.testing.expectEqual(@as(usize, 8 * 18), gate.expert_stride);

    var up_storage = base;
    up_storage.packed_expert.?.row_offset = 4;
    const up = try a4bPackedProjectionLayout(&up_storage, 2, 32, 4);
    try std.testing.expectEqual(@as(usize, 4 * 18), up.base_offset);
    try std.testing.expectEqual(gate.expert_stride, up.expert_stride);

    var truncated = up_storage;
    truncated.raw_bytes = raw[0 .. raw.len - 1];
    try std.testing.expectError(
        error.InvalidPackedExpertTensor,
        a4bPackedProjectionLayout(&truncated, 2, 32, 4),
    );
}

test "CUDA A4B record down projection gives the GGUF block projection's bits" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    if (compute.ctx.info.compute_major != 12 or compute.ctx.info.compute_minor != 1 or !compute.kernels.supportsRoutedBlocks()) return error.SkipZigTest;
    const experts = 128;
    const top_k = 8;
    const inter = 704;
    const hidden = 2816;
    const blocks = inter / 32;
    var prng = std.Random.DefaultPrng.init(0x5eed);
    const random = prng.random();
    const bank = try a.alloc(u8, experts * hidden * blocks * 18);
    defer a.free(bank);
    for (0..bank.len / 18) |b| {
        const block = bank[b * 18 ..][0..18];
        std.mem.writeInt(u16, block[0..2], @bitCast(@as(f16, @floatCast(0.001 + random.float(f32) * 0.01))), .little);
        random.bytes(block[2..]);
    }
    var bank_dev = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, bank.len);
    defer bank_dev.free(&compute.ctx);
    try bank_dev.copyFromHost(&compute.ctx, bank);
    // One token count at the threshold and one past a 16,384-route group.
    for ([_]usize{ a4b_record_down_min_rows, 2085 }) |rows| {
        const routes = rows * top_k;
        const ids = try a.alloc(u32, routes);
        defer a.free(ids);
        for (0..rows) |token| {
            var chosen: [top_k]u32 = undefined;
            var count: usize = 0;
            while (count < top_k) {
                const e = random.uintLessThan(u32, experts);
                if (std.mem.indexOfScalar(u32, chosen[0..count], e) == null) {
                    chosen[count] = e;
                    count += 1;
                }
            }
            @memcpy(ids[token * top_k ..][0..top_k], &chosen);
        }
        const q8 = try a.alloc(u8, routes * blocks * 36);
        defer a.free(q8);
        for (0..q8.len / 36) |b| {
            const block = q8[b * 36 ..][0..36];
            std.mem.writeInt(u16, block[0..2], @bitCast(@as(f16, @floatCast(0.002 + random.float(f32) * 0.01))), .little);
            std.mem.writeInt(u16, block[2..4], 0, .little);
            random.bytes(block[4..]);
        }
        var ids_dev = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, routes * 4);
        defer ids_dev.free(&compute.ctx);
        try ids_dev.copyFromHost(&compute.ctx, std.mem.sliceAsBytes(ids));
        var q8_dev = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, q8.len);
        defer q8_dev.free(&compute.ctx);
        try q8_dev.copyFromHost(&compute.ctx, q8);
        const tag_bytes = (routes + (routes / 16384 + 1) * experts * 63 + 63) / 64 * 4 * 16 * 4;
        var tags_dev = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, tag_bytes);
        defer tags_dev.free(&compute.ctx);
        const layout = try compute.kernels.prepareRoutedQ4Q8Tiles(&compute.ctx, ids_dev, tags_dev, rows, experts, top_k, hidden, inter, .wide);
        if (layout.tile_count == null or layout.blocks != .wide) return error.SkipZigTest;
        const tile_count = layout.tile_count.?;
        var expected_dev = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, routes * hidden * 4);
        defer expected_dev.free(&compute.ctx);
        var actual_dev = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, routes * hidden * 4);
        defer actual_dev.free(&compute.ctx);
        try compute.kernels.launchRoutedDownQ4_0Q8_1F32(&compute.ctx, expected_dev, q8_dev, bank_dev, layout, hidden * blocks * 18, rows, top_k, inter, hidden);
        var records = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, try dense_q4_0_i8_tiles_mod.routedRecordBytes(tile_count, inter));
        defer records.free(&compute.ctx);
        try compute.dense_q4_0_i8_tiles.routedRecords(&compute.ctx, records, q8_dev, layout.ids, tile_count, inter, top_k, false);
        try compute.dense_q4_0_i8_tiles.routedProject(&compute.ctx, actual_dev, records, bank_dev, layout.ids, hidden * blocks * 18, tile_count, inter, hidden);
        const expected = try a.alloc(u32, routes * hidden);
        defer a.free(expected);
        const actual = try a.alloc(u32, routes * hidden);
        defer a.free(actual);
        try expected_dev.copyToHost(&compute.ctx, std.mem.sliceAsBytes(expected));
        try actual_dev.copyToHost(&compute.ctx, std.mem.sliceAsBytes(actual));
        var differing: usize = 0;
        var nonzero: usize = 0;
        for (expected, actual) |x, y| {
            differing += @intFromBool(x != y);
            nonzero += @intFromBool(x != 0);
        }
        std.debug.print("a4b_record_down rows={d} tiles={d} differing={d} nonzero={d}\n", .{ rows, tile_count, differing, nonzero });
        try std.testing.expectEqual(@as(usize, 0), differing);
        try std.testing.expect(nonzero > routes * hidden / 2);
    }
}

test "CUDA A4B pipeline notification observes ready slots and stop" {
    try built_architectures.skipUnless(.gpt);
    const Waiter = struct {
        fn run(state: *CudaA4bLoadPipelineState, entered: *std.Io.Event, done: *std.Io.Event) void {
            entered.set(std.testing.io);
            state.waitForProgress(1);
            done.set(std.testing.io);
        }
    };
    for ([_]bool{ false, true }) |stop| {
        var slots = [_]CudaA4bLoadSlot{.{}};
        var state = CudaA4bLoadPipelineState{ .plan = undefined, .tasks = &.{}, .slots = &slots };
        var entered: std.Io.Event = .unset;
        var done: std.Io.Event = .unset;
        var future = try std.testing.io.concurrent(Waiter.run, .{ &state, &entered, &done });
        defer {
            state.lock();
            state.stop = true;
            state.changed.broadcast(state.io);
            state.mutex.unlock(state.io);
            future.await(std.testing.io);
        }
        entered.waitUncancelable(std.testing.io);
        state.lock();
        if (stop) state.stop = true else slots[0].state = .ready;
        state.changed.broadcast(state.io);
        state.mutex.unlock(state.io);
        try done.waitTimeout(std.testing.io, .{ .duration = .{ .raw = .fromSeconds(5), .clock = .awake } });
        future.await(std.testing.io);
    }
}

test "CUDA A4B pipeline rolls back partial worker startup and drains blocked producers" {
    try built_architectures.skipUnless(.gpt);
    for (0..3) |capacity| {
        var io_impl = std.Io.Threaded.init(std.testing.allocator, .{
            .async_limit = .nothing,
            .concurrent_limit = .limited(capacity),
        });
        defer io_impl.deinit();
        // A full slot parks producers before they can access source data or
        // GPU buffers, exercising the real startup/stop path without a device.
        var slots = [_]CudaA4bLoadSlot{.{ .state = .in_flight }};
        const tasks = [_]CudaA4bLoadChunk{.{ .source_index = 0, .source_offset = 0, .len = 1 }};
        var state = CudaA4bLoadPipelineState{
            .io = io_impl.io(),
            .plan = undefined,
            .tasks = &tasks,
            .slots = &slots,
        };
        var futures: [2]std.Io.Future(void) = undefined;
        if (capacity < futures.len) {
            try std.testing.expectError(error.A4bCudaLoadWorkersUnavailable, state.startWorkers(&futures));
        } else {
            try state.startWorkers(&futures);
            state.stopWorkers(&futures);
        }
        try std.testing.expect(state.stop);
        try std.testing.expectEqual(capacity, state.workers_done);
    }
}

test "Gemma4 CUDA dense defaults preserve explicit rollbacks and unrelated models" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    var compute = CudaCompute.init(std.testing.allocator) catch |err| return @import("../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    compute.kernels.gqa_prefill_profile = .off;
    compute.kernels.gqa_score_prework_mode = .disabled;
    compute.runtime_policy.split_attention = false;
    compute.runtime_policy.split_attention_chunk = 0;
    compute.runtime_policy.max_temp_buffers = 0;
    try compute.configureGemma4Dense(true, true);
    try std.testing.expectEqual(@as(?bool, false), compute.runtime_policy.split_attention);
    try std.testing.expectEqual(@as(?usize, 0), compute.runtime_policy.split_attention_chunk);
    try std.testing.expectEqual(@as(?usize, 0), compute.runtime_policy.max_temp_buffers);
    compute.runtime_policy.split_attention = null;
    compute.runtime_policy.split_attention_chunk = null;
    compute.runtime_policy.max_temp_buffers = null;
    compute.runtime_policy.stable_temp_reuse = false;
    try std.testing.expect(compute.gemma4.dense_qualified);
    try std.testing.expectEqual(.off, compute.kernels.gqa_prefill_profile);
    try std.testing.expectEqual(.disabled, compute.kernels.gqa_score_prework_mode);
    compute.kernels.gqa_prefill_profile = .automatic;
    compute.kernels.gqa_score_prework_mode = .automatic;
    try compute.configureGemma4Dense(false, false);
    try std.testing.expect(!compute.gemma4.dense_qualified);
    try std.testing.expect(!compute.gemma4.raw_q4_prefill);
    try std.testing.expectEqual(@as(?bool, null), compute.runtime_policy.split_attention);
    try std.testing.expectEqual(@as(?usize, null), compute.runtime_policy.split_attention_chunk);
    try std.testing.expectEqual(@as(?usize, null), compute.runtime_policy.max_temp_buffers);
    try std.testing.expect(!compute.runtime_policy.stable_temp_reuse);
    const cb = compute.computeBackend();
    try std.testing.expect(!CudaCompute.gemma4SharedKvPrefillEnabled(&cb));
    try std.testing.expectEqual(.automatic, compute.kernels.gqa_prefill_profile);
    try std.testing.expectEqual(.automatic, compute.kernels.gqa_score_prework_mode);
    try compute.configureGemma4Dense(true, true);
    if (compute.ctx.info.compute_major == 8 and compute.ctx.info.compute_minor == 9) {
        try std.testing.expectEqual(.flash_f16_sm89, compute.kernels.gqa_prefill_profile);
        try std.testing.expectEqual(.disabled, compute.kernels.gqa_score_prework_mode);
        try std.testing.expect(compute.kernels.f16_gqa_warp_split_enabled);
        try std.testing.expectEqual(@as(?bool, true), compute.runtime_policy.split_attention);
        try std.testing.expectEqual(@as(?usize, 64), compute.runtime_policy.split_attention_chunk);
        try std.testing.expectEqual(@as(?usize, 2048), compute.runtime_policy.max_temp_buffers);
        try std.testing.expect(compute.runtime_policy.stable_temp_reuse);
    } else {
        try std.testing.expectEqual(.automatic, compute.kernels.gqa_prefill_profile);
        try std.testing.expectEqual(.automatic, compute.kernels.gqa_score_prework_mode);
    }
    const actual_device = compute.ctx.info;
    defer compute.ctx.info = actual_device;
    compute.ctx.info.compute_major = 12;
    compute.ctx.info.compute_minor = 1;
    try compute.configureGemma4Dense(true, true);
    try std.testing.expect(!compute.gemma4.e4b_sm89_qualified);
    try std.testing.expect(!compute.gemma4.raw_q4_prefill);
    try std.testing.expect(!compute.gemma4.temp_lru);
    try std.testing.expect(!compute.gemma4.projector_cache_enabled);
    compute.ctx.info = actual_device;
    try compute.configureGemma4Dense(true, false);
    try std.testing.expect(!compute.gemma4.raw_q4_prefill);
}

test "Gemma4 CUDA varied prompt GEMM plans remain bounded and reusable" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    if (compute.ctx.info.compute_major != 8 or compute.ctx.info.compute_minor != 9 or compute.cublaslt == null) return error.SkipZigTest;
    const blas = &compute.cublaslt.?;
    try compute.configureGemma4Dense(false, false);
    try std.testing.expectEqual(@as(usize, 256), blas.plan_cache_capacity);
    try compute.configureGemma4Dense(true, false);
    try std.testing.expectEqual(@as(usize, 256), blas.plan_cache_capacity);
    try blas.setPlanCacheCapacity(4);

    var weights: [64 * 64]f16 = @splat(0);
    for (0..64) |i| weights[i * 64 + i] = 1;
    const weight_source = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(&weights), .dtype = .f16, .shape = &.{ 64, 64 }, .name = "identity", .allocator = a, .owns_data = false, .owns_shape = false };
    const weight = try compute.uploadProjectorWeight(&weight_source);
    const cb = compute.computeBackend();
    defer cb.free(weight);
    for (0..3) |pass| {
        if (pass == 1) {
            try compute.configureGemma4Dense(true, true);
            try std.testing.expectEqual(@as(usize, 1024), blas.plan_cache_capacity);
            try std.testing.expectEqual(@as(usize, 4), blas.tensor_core_plans.count());
        }
        const uncached_before = blas.uncached_plans;
        const hits_before = blas.plan_cache_hits;
        for (2..14) |rows| {
            const inputs = try a.alloc(f16, rows * 64);
            defer a.free(inputs);
            for (inputs, 0..) |*value, i| value.* = @as(f16, @floatFromInt(@as(i32, @intCast(i % 17)) - 8)) / 8;
            const shape = [_]i64{ @intCast(rows), 64 };
            const source = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(inputs), .dtype = .f16, .shape = &shape, .name = "input", .allocator = a, .owns_data = false, .owns_shape = false };
            const input = try compute.uploadProjectorWeight(&source);
            defer cb.free(input);
            var output = try buffer_mod.DeviceBuffer.alloc(&compute.ctx, inputs.len * @sizeOf(f32));
            defer output.free(&compute.ctx);
            try blas.matmulF16WeightF32Out(&compute.ctx, output, tensorFromCt(input).buffer, tensorFromCt(weight).buffer, .{}, rows, 64, 64);
            try compute.ctx.synchronize();
            const actual = try a.alloc(f32, inputs.len);
            defer a.free(actual);
            try output.copyToHost(&compute.ctx, std.mem.sliceAsBytes(actual));
            for (actual, inputs) |got, want| try std.testing.expectEqual(@as(f32, want), got);
        }
        if (pass == 0) {
            try std.testing.expectEqual(@as(usize, 4), blas.tensor_core_plans.count());
            try std.testing.expect(blas.uncached_plans > uncached_before);
        } else {
            try std.testing.expectEqual(@as(usize, 12), blas.tensor_core_plans.count());
            try std.testing.expectEqual(uncached_before, blas.uncached_plans);
            if (pass == 2) try std.testing.expectEqual(hits_before + 12, blas.plan_cache_hits);
        }
    }
}

test "Gemma4 CUDA projector qualification shares GB10 weights without enabling SM89 serving routes" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var residual = try TestEnvGuard.captureAndClear(a, "ANTFLY_INFERENCE_CUDA_GEMMA4_PROJECTOR_RESIDUAL");
    defer residual.restore(a);
    var cache = try TestEnvGuard.captureAndClear(a, "ANTFLY_INFERENCE_CUDA_GEMMA4_PROJECTOR_CACHE");
    defer cache.restore(a);
    var lossless = try TestEnvGuard.captureAndClear(a, "ANTFLY_INFERENCE_CUDA_GEMMA4_PROJECTOR_LOSSLESS_F16");
    defer lossless.restore(a);
    var compute = CudaCompute.initWithKernelJitForProfile(a, .{}, .gemma4) catch |err| return @import("../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    if (compute.ctx.info.compute_major != 12 or compute.ctx.info.compute_minor != 1) return error.SkipZigTest;
    try compute.configureGemma4Dense(true, true);
    try std.testing.expect(!compute.gemma4.projector_cache_enabled);
    try std.testing.expectEqual(@as(c_int, 0), setenv(residual.name.ptr, "1", 1));
    try compute.configureGemma4Dense(true, true);
    try std.testing.expect(compute.gemma4.projector_precision == .standard and !compute.gemma4.projector_cache_enabled);
    try compute.configureGemma4Projector(.sm89);
    try std.testing.expect(compute.gemma4.projector_precision == .qualified);
    try compute.configureGemma4Projector(.qualification);
    try std.testing.expect(compute.gemma4.projector_precision == .range_safe and compute.gemma4.projector_cache_enabled);
    try std.testing.expect(compute.kernels.q4_q8_gate_up_k2560_n10240 == null and compute.kernels.q4_q8_down_k10240_n2560 == null and compute.kernels.q4_q8_projection_k2560_n256 == null and compute.kernels.q4_q8_projection_k256_n2560 == null);
    try std.testing.expectEqual(@as(c_int, 0), setenv(cache.name.ptr, "0", 1));
    try compute.configureGemma4Projector(.qualification);
    try std.testing.expect(compute.gemma4.projector_precision == .range_safe and !compute.gemma4.projector_cache_enabled);
}

test "Gemma4 CUDA projector cache preserves compact dtype and independent admission through borrowers" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var controller = @import("../../../../runtime/tier/memory.zig").AdmissionController{};
    var replacement = @import("../../../../runtime/tier/memory.zig").AdmissionController{};
    var compute = CudaCompute.init(a) catch |err| return @import("../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    // Ordinary request budgeting is not a managed numerical boundary. Keep
    // the existing independently admitted zero-copy cache available to these
    // callers; actual managed/funded/scoped execution remains rejected below.
    var request_budget = run_memory.RunBudget.init(.{ .backend_limit_bytes = 1024 * 1024 });
    compute.configureRunBudget(&request_budget);
    defer compute.configureRunBudget(null);
    compute.capability_profile = .gemma4;
    compute.gemma4.projector_cache_enabled = true;
    const cb = compute.computeBackend();
    const values = [_]f32{ 0.25, -0.5, 1, 2 };
    inline for ([_]tensor_mod.DType{ .f32, .f16, .bf16 }) |dtype| {
        try compute.configureCacheAdmission(.{ .controller = &controller, .limits = .{ .backend_limit_bytes = 64 }, .check_live_memory = false });
        var bits: [4]u16 = undefined;
        for (&bits, values) |*bit, value| bit.* = if (dtype == .f16) @bitCast(@as(f16, @floatCast(value))) else f32ToBf16BitsRoundNearestEven(value);
        const source = tensor_mod.Tensor{ .data = if (dtype == .f32) @constCast(std.mem.sliceAsBytes(&values)) else std.mem.sliceAsBytes(&bits), .dtype = dtype, .shape = &.{4}, .name = "projector-fixture", .allocator = a, .owns_data = false, .owns_shape = false };
        const weight = try compute.uploadProjectorWeight(&source);
        defer cb.free(weight);
        // A cache cannot extend borrowed shape metadata beyond its caller.
        // Restore this fixture's real ownership before either exit path.
        tensorFromCt(weight).owns_shape = false;
        compute.retainGemma4ProjectorWeight("borrowed-shape", weight);
        tensorFromCt(weight).owns_shape = true;
        try std.testing.expectEqual(@as(usize, 0), controller.snapshot().backend_weight_bytes);
        try std.testing.expectEqual(@as(usize, 0), compute.gemma4.projector_weight_count);
        // Optional cache metadata failure neither fails the request nor leaks a lease.
        compute.allocator = std.testing.failing_allocator;
        compute.retainGemma4ProjectorWeight("failed-key", weight);
        compute.allocator = a;
        try std.testing.expectEqual(@as(usize, 0), controller.snapshot().backend_weight_bytes);
        try std.testing.expectEqual(@as(usize, 0), compute.gemma4.projector_weight_count);
        compute.retainGemma4ProjectorWeight("fixture", weight);
        const bytes = 4 * dtype.byteSize();
        try std.testing.expectEqual(bytes, controller.snapshot().backend_weight_bytes);
        try std.testing.expectEqual(@as(usize, 1), compute.gemma4.projector_weight_count);
        // A managed cleanup without its prepared raw carrier must fail before
        // removing keys or changing the independent reservation.
        try std.testing.expectError(error.CacheRetirementCleanupAuthorityRequired, compute.clearGemma4ProjectorWeightsWithCleanup(false, .{}));
        try std.testing.expectEqual(@as(usize, 1), compute.gemma4.projector_weights.count());
        try std.testing.expectEqual(bytes, controller.snapshot().backend_weight_bytes);
        const borrowed = (try compute.borrowGemma4ProjectorWeight("fixture")).?;
        var borrowed_owned = true;
        defer if (borrowed_owned) cb.free(borrowed);
        try std.testing.expectEqual(dtype, tensorFromCt(borrowed).dtype);
        try std.testing.expect(tensorFromCt(weight).gemma4_projector_weight);
        try std.testing.expect(tensorFromCt(borrowed).gemma4_projector_weight);
        try std.testing.expectEqual(tensorFromCt(weight).buffer.ptr, tensorFromCt(borrowed).buffer.ptr);
        try std.testing.expect(try compute.borrowGemma4ProjectorWeight("different-owner") == null);
        // Replacing admission removes cache ownership but leaves live aliases
        // and their old-controller reservation valid until their last release.
        try compute.configureCacheAdmission(.{ .controller = &replacement, .limits = .{ .backend_limit_bytes = 64 }, .check_live_memory = false });
        try std.testing.expect(try compute.borrowGemma4ProjectorWeight("fixture") == null);
        try std.testing.expectEqual(bytes, controller.snapshot().backend_weight_bytes);
        const actual = try cb.toFloat32(borrowed, a);
        defer a.free(actual);
        try std.testing.expectEqualSlices(f32, &values, actual);
        cb.free(borrowed);
        borrowed_owned = false;
        // The original request still owns weight until this loop iteration ends.
        try std.testing.expectEqual(bytes, controller.snapshot().backend_weight_bytes);
    }
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().backend_weight_bytes);
    try std.testing.expectEqual(@as(usize, 0), compute.gemma4.projector_weight_bytes);
    // A managed publication cannot silently fall back to raw admission. The
    // original request tensor remains usable when optional retention declines.
    const managed = try cb.fromFloat32Shape(&values, &.{4});
    defer cb.free(managed);
    compute.managed_derived_weight_publication = true;
    compute.retainGemma4ProjectorWeight("managed", managed);
    try std.testing.expect(try compute.borrowGemma4ProjectorWeight("managed") == null);
    try std.testing.expectEqual(@as(usize, 0), replacement.snapshot().backend_weight_bytes);
    compute.managed_derived_weight_publication = false;
    try compute.configureCacheAdmission(.{ .controller = &controller, .limits = .{ .backend_limit_bytes = 1 }, .check_live_memory = false });
    const denied = try cb.fromFloat32Shape(&values, &.{4});
    defer cb.free(denied);
    compute.retainGemma4ProjectorWeight("denied", denied);
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().backend_weight_bytes);
    try std.testing.expect(try compute.borrowGemma4ProjectorWeight("denied") == null);
    const unchanged = try cb.toFloat32(denied, a);
    defer a.free(unchanged);
    try std.testing.expectEqualSlices(f32, &values, unchanged);
}

test "Gemma4 CUDA spatial norm rope matches independent F32 pairs and rejects other towers" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    const gb10 = compute.ctx.info.compute_major == 12 and compute.ctx.info.compute_minor == 1;
    if (!gb10 and (compute.ctx.info.compute_major != 8 or compute.ctx.info.compute_minor != 9)) return error.SkipZigTest;
    try std.testing.expect(compute.kernels.head_rms_rope_two_axis_d64_f32 != null);
    try compute.configureGemma4Dense(true, true);
    if (gb10) compute.gemma4.native_plan = .{ .projection = .packed_q4, .geometry = .{ .donor_layers = 24 } };
    const cb = compute.computeBackend();
    const weights: [64]f32 = blk: {
        var data: [64]f32 = undefined;
        for (&data, 0..) |*value, i| value.* = 0.5 + @as(f32, @floatFromInt(i)) / 64;
        break :blk data;
    };
    const weight = try cb.fromFloat32Shape(&weights, &.{64});
    defer cb.free(weight);
    // Past the 3,136-patch grid: the largest image budget (9,882 patches) and
    // a batch of equal grids beyond four.
    for ([_][3]usize{ .{ 1, 1, 1 }, .{ 7, 5, 2 }, .{ 48, 48, 1 }, .{ 56, 56, 1 }, .{ 99, 100, 1 }, .{ 5, 3, 7 } }) |geometry| {
        const rows = geometry[0] * geometry[1] * geometry[2];
        const input = try a.alloc(f32, rows * 768);
        defer a.free(input);
        for (input, 0..) |*value, i| value.* = if (i / 64 % 17 == 0) 0 else @as(f32, @floatFromInt(@as(i32, @intCast(i % 131)) - 65)) / 23;
        const tensor = try cb.fromFloat32Shape(input, &.{ @intCast(rows), 768 });
        defer cb.free(tensor);
        for ([_]f32{ 1, 8 }) |scale| {
            const params = ops.VisionNormRopeParams{ .rows = @intCast(rows), .hidden = 768, .head_dim = 64, .grid_x = @intCast(geometry[0]), .grid_y = @intCast(geometry[1]), .eps = 1e-6, .theta = 10000, .scale = scale };
            const output = (try cb.visionNormRope(tensor, weight, params)) orelse return error.MissingFusedVisionRope;
            defer cb.free(output);
            const actual = try cb.toFloat32(output, a);
            defer a.free(actual);
            var max_error: f32 = 0;
            for (0..rows * 12) |head| {
                const base = head * 64;
                // Independent sequential F64 norm, spatial pairing and trig.
                var squares: f64 = 0;
                for (input[base..][0..64]) |value| squares += @as(f64, value) * value;
                const inverse = 1 / @sqrt(squares / 64 + @as(f64, params.eps));
                const row = head / 12;
                for (0..2) |axis| for (0..16) |j| {
                    const position = if (axis == 0) row % geometry[0] else row / geometry[0] % geometry[1];
                    const angle = @as(f64, @floatFromInt(position)) / std.math.pow(f64, params.theta, @as(f64, @floatFromInt(j * 2)) / 32);
                    const ai = axis * 32 + j;
                    const bi = ai + 16;
                    const x = @as(f64, input[base + ai]) * inverse * weights[ai];
                    const y = @as(f64, input[base + bi]) * inverse * weights[bi];
                    const expected_a: f32 = @floatCast((x * @cos(angle) - y * @sin(angle)) * scale);
                    const expected_b: f32 = @floatCast((y * @cos(angle) + x * @sin(angle)) * scale);
                    max_error = @max(max_error, @abs(actual[base + ai] - expected_a));
                    max_error = @max(max_error, @abs(actual[base + bi] - expected_b));
                };
            }
            try std.testing.expect(max_error < 0.0001);
            std.debug.print("gemma4_spatial_norm_rope rows={d} scale={d} max_abs={d}\n", .{ rows, scale, max_error });
            var other = params;
            other.hidden = 1024;
            try std.testing.expect((try cb.visionNormRope(tensor, weight, other)) == null);
            other = params;
            other.grid_x = 0;
            try std.testing.expect((try cb.visionNormRope(tensor, weight, other)) == null);
            other = params;
            other.stride = 1;
            try std.testing.expect((try cb.visionNormRope(tensor, weight, other)) == null);
            const original_kernel = compute.kernels.head_rms_rope_two_axis_d64_f32;
            compute.kernels.head_rms_rope_two_axis_d64_f32 = null;
            try std.testing.expect((try cb.visionNormRope(tensor, weight, params)) == null);
            compute.kernels.head_rms_rope_two_axis_d64_f32 = original_kernel;
            // F32 throughout: no plan or qualification flag is needed.
            const plan = compute.gemma4.native_plan;
            const legacy = compute.gemma4.e4b_sm89_qualified;
            compute.gemma4.native_plan = null;
            compute.gemma4.e4b_sm89_qualified = false;
            const unplanned = (try cb.visionNormRope(tensor, weight, params)) orelse return error.MissingFusedVisionRope;
            cb.free(unplanned);
            compute.gemma4.native_plan = plan;
            compute.gemma4.e4b_sm89_qualified = legacy;
        }
    }
}

test "CUDA clipped linear gives the bits of clamp, F16- or BF16-weight linear, clamp" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    const cb = compute.computeBackend();
    // A vision projection shape and a small one; every bound combination.
    for ([_][3]usize{ .{ 9_882, 768, 768 }, .{ 37, 64, 96 } }) |shape| {
        const rows = shape[0];
        const in_dim = shape[1];
        const out_dim = shape[2];
        const input = try a.alloc(f32, rows * in_dim);
        defer a.free(input);
        for (input, 0..) |*value, i| value.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 211)) - 105)) / 19;
        const weights = try a.alloc(u16, out_dim * in_dim);
        defer a.free(weights);
        const x = try cb.fromFloat32Shape(input, &.{ @intCast(rows), @intCast(in_dim) });
        defer cb.free(x);
        // F16 weights, then BF16 ones (the compact vision tower's matrices).
        for ([_]bool{ false, true }) |bf16| for ([_]u32{ 0, 1, 2, 3, 4, 8, 12, 15 }) |flags| {
            for (weights, 0..) |*bits, i| {
                const value = @as(f32, @floatFromInt(@as(i32, @intCast(i % 23)) - 11)) / 64;
                bits.* = if (!bf16) @bitCast(@as(f16, @floatCast(value))) else f32ToBf16BitsRoundNearestEven(value);
            }
            const w = (try cb.fromConstantBytes(std.mem.sliceAsBytes(weights), if (bf16) .bf16 else .f16, &.{ @intCast(out_dim), @intCast(in_dim) })) orelse return error.SkipZigTest;
            defer cb.free(w);
            const params: ops.ClippedLinearParams = .{ .rows = @intCast(rows), .in_dim = @intCast(in_dim), .out_dim = @intCast(out_dim), .flags = flags, .input_min = -3.5, .input_max = 2.25, .output_min = -1.5, .output_max = 4 };
            const fused = (try cb.clippedLinear(x, w, params)) orelse {
                if (compute.cublaslt == null) return error.SkipZigTest;
                return error.ClippedLinearDeclined;
            };
            defer cb.free(fused);
            const lower_in: ?f32 = if (flags & 1 != 0) params.input_min else null;
            const upper_in: ?f32 = if (flags & 2 != 0) params.input_max else null;
            const clamped = if (lower_in != null or upper_in != null) (try cb.clampScalar(x, lower_in, upper_in)).? else x;
            defer if (clamped != x) cb.free(clamped);
            const product = try cb.linearNoBias(clamped, w, rows, in_dim, out_dim);
            defer cb.free(product);
            const lower_out: ?f32 = if (flags & 4 != 0) params.output_min else null;
            const upper_out: ?f32 = if (flags & 8 != 0) params.output_max else null;
            const reference = if (lower_out != null or upper_out != null) (try cb.clampScalar(product, lower_out, upper_out)).? else product;
            defer if (reference != product) cb.free(reference);
            const got = try cb.toFloat32(fused, a);
            defer a.free(got);
            const want = try cb.toFloat32(reference, a);
            defer a.free(want);
            for (want, got) |expected, actual| try std.testing.expectEqual(@as(u32, @bitCast(expected)), @as(u32, @bitCast(actual)));
        };
    }
}

test "CUDA RMS norm rows up to 1024 wide match an F64 reference, one warp a row" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    const cb = compute.computeBackend();
    // Head norms (64, 72), an odd width without four-wide loads (70), the
    // encoder widths (768, 1024) and the vision v norm's row count.
    for ([_][2]usize{ .{ 3, 64 }, .{ 118_584, 64 }, .{ 9, 72 }, .{ 5, 70 }, .{ 9_882, 768 }, .{ 2, 1024 } }) |shape| {
        const rows = shape[0];
        const dim = shape[1];
        const input = try a.alloc(f32, rows * dim);
        defer a.free(input);
        for (input, 0..) |*value, i| value.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 197)) - 98)) / 37;
        const weights = try a.alloc(f32, dim);
        defer a.free(weights);
        for (weights, 0..) |*value, i| value.* = 0.25 + @as(f32, @floatFromInt(i % 29)) / 16;
        const x = try cb.fromFloat32Shape(input, &.{ @intCast(rows), @intCast(dim) });
        defer cb.free(x);
        const w = try cb.fromFloat32Shape(weights, &.{@intCast(dim)});
        defer cb.free(w);
        const y = try cb.rmsNorm(x, w, dim, 1e-6);
        defer cb.free(y);
        const actual = try cb.toFloat32(y, a);
        defer a.free(actual);
        var worst: f64 = 0;
        for (0..rows) |row| {
            var squares: f64 = 0;
            for (input[row * dim ..][0..dim]) |value| squares += @as(f64, value) * value;
            const inverse = 1 / @sqrt(squares / @as(f64, @floatFromInt(dim)) + 1e-6);
            for (0..dim) |i| {
                const expected = @as(f64, input[row * dim + i]) * inverse * weights[i];
                worst = @max(worst, @abs(actual[row * dim + i] - expected) / @max(@abs(expected), 1e-3));
            }
        }
        std.debug.print("cuda_rms_norm rows={d} dim={d} worst_relative={e}\n", .{ rows, dim, worst });
        // A few F32 roundings of the sum, the inverse and two products.
        try std.testing.expect(worst < 4e-6);
    }
}

test "Gemma4 CUDA adaptive replay binds reserved page tables and resets request ownership" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var graph = try TestEnvGuard.captureAndClear(a, "ANTFLY_INFERENCE_CUDA_DECODE_GRAPH_REPLAY");
    defer graph.restore(a);
    var adaptive = try TestEnvGuard.captureAndClear(a, "ANTFLY_INFERENCE_CUDA_GEMMA4_ADAPTIVE_REPLAY_CAPACITY");
    defer adaptive.restore(a);
    var forced = try TestEnvGuard.captureAndClear(a, "ANTFLY_INFERENCE_CUDA_CAPTURE_FORCE_KV_CAPACITY");
    defer forced.restore(a);
    var compute = CudaCompute.init(a) catch |err| return @import("../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    try compute.configureGemma4Dense(true, true);
    const native_automatic = compute.ctx.info.compute_major == 12 and compute.ctx.info.compute_minor == 1;
    if (native_automatic) {
        compute.gemma4.native_plan = .{ .projection = .bf16_donors, .automatic = true, .geometry = .{ .donor_layers = 24 } };
    } else if (!compute.gemma4.e4b_sm89_qualified) return error.SkipZigTest;
    if (native_automatic) {
        try std.testing.expect(automaticNativeDecodeReplayQualified(&compute));
        compute.gemma4.native_plan.?.automatic = false;
        try std.testing.expect(!automaticNativeDecodeReplayQualified(&compute));
        compute.gemma4.native_plan.?.automatic = true;
        compute.gemma4.native_plan.?.projection = .packed_q4;
        try std.testing.expect(!automaticNativeDecodeReplayQualified(&compute));
        compute.gemma4.native_plan.?.projection = .bf16_donors;
    }
    var cb = compute.computeBackend();
    const default_qualified = cuda_artifact.hasBf16WmmaCodeFor(compute.ctx.info.compute_major, compute.ctx.info.compute_minor) and
        compute.capture_gates.persistent_replay and compute.capture_gates.device_scalars and
        (compute.temp_slot_config.autoplan_enabled or compute.temp_slot_config.configured_period != 0);
    try std.testing.expectEqual(if (default_qualified) @as(?usize, 144) else null, try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 64, true));
    try std.testing.expectEqual(if (default_qualified) CudaDecodeGraphReplayMode.auto else .off, cudaRequestDecodeGraphReplayMode(&compute));
    try std.testing.expectEqual(default_qualified, cb.debugCudaGraphReplayRequested());
    try std.testing.expectEqual(default_qualified, gpt_arch.cudaDecodeGraphReplayPrefersGraph(&cb));
    cb.execution_owner = 7;
    try std.testing.expect(!cb.debugCudaGraphReplayRequested());
    cb.execution_owner = 0;
    try beginRequest(&compute);
    try std.testing.expectEqual(CudaDecodeGraphReplayMode.off, cudaRequestDecodeGraphReplayMode(&compute));
    try std.testing.expect(!cb.debugCudaGraphReplayRequested());
    const gates = compute.capture_gates;
    compute.capture_gates.persistent_replay = false;
    try std.testing.expect((try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 64, true)) == null);
    compute.capture_gates = gates;
    compute.capture_gates.device_scalars = false;
    try std.testing.expect((try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 64, true)) == null);
    compute.capture_gates = gates;
    try std.testing.expect((try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 262144, 1, true)) == null);
    _ = setenv("ANTFLY_INFERENCE_CUDA_DECODE_GRAPH_REPLAY", "off", 1);
    try std.testing.expect((try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 64, true)) == null);
    _ = unsetenv("ANTFLY_INFERENCE_CUDA_DECODE_GRAPH_REPLAY");
    _ = setenv("ANTFLY_INFERENCE_CUDA_GEMMA4_ADAPTIVE_REPLAY_CAPACITY", "0", 1);
    try std.testing.expect((try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 64, true)) == null);
    _ = unsetenv("ANTFLY_INFERENCE_CUDA_GEMMA4_ADAPTIVE_REPLAY_CAPACITY");
    try std.testing.expect((try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 64, false)) == null);
    _ = setenv("ANTFLY_INFERENCE_CUDA_GEMMA4_ADAPTIVE_REPLAY_CAPACITY", "1", 1);
    try std.testing.expect((try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 64, false)) == null);
    _ = setenv("ANTFLY_INFERENCE_CUDA_DECODE_GRAPH_REPLAY", "required", 1);
    try std.testing.expectEqual(@as(?usize, 144), (try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 64, false)));
    try std.testing.expectEqual(@as(?usize, 144), cudaDebugGraphForcedKvReplayCapacityTokens(&compute));
    const replay_capacity = cudaDebugGraphForcedKvReplayCapacityTokens(&compute);
    const blocks = [_]kv_block_mod.KvBlockId{ 0, 1, 2, 3, 4, 5, 6, 7, 8 };
    try std.testing.expectEqual(@as(usize, 9), try CudaKvDeviceStorage.plannedBlockTableUploadCount(80, 16, &blocks, replay_capacity));
    try std.testing.expectEqual(@as(usize, 5), try CudaKvDeviceStorage.plannedBlockTableUploadCount(80, 16, blocks[0..5], replay_capacity));
    try std.testing.expectError(error.CudaGraphReplayRequired, CudaCompute.configureGemma4RequestReplayCapacity(&cb, 262144, 1, false));
    try beginRequest(&compute);
    try std.testing.expect(compute.gemma4.request_replay_capacity == null);
    cb.execution_owner = 7;
    try std.testing.expect((try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 64, false)) == null);
    cb.execution_owner = 0;
    compute.resident_training_cache = true;
    try std.testing.expect((try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 64, false)) == null);
    compute.resident_training_cache = false;
    _ = setenv("ANTFLY_INFERENCE_CUDA_CAPTURE_FORCE_KV_CAPACITY", "512", 1);
    try std.testing.expect((try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 64, false)) == null);
    try std.testing.expectEqual(@as(?usize, 512), cudaDebugGraphForcedKvReplayCapacityTokens(&compute));
    _ = setenv("ANTFLY_INFERENCE_CUDA_CAPTURE_FORCE_KV_CAPACITY", "0", 1);
    try std.testing.expect((try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 64, false)) == null);
    try std.testing.expect(cudaDebugGraphForcedKvReplayCapacityTokens(&compute) == null);
    _ = unsetenv("ANTFLY_INFERENCE_CUDA_CAPTURE_FORCE_KV_CAPACITY");
    compute.gemma4.e4b_sm89_qualified = false;
    compute.gemma4.native_plan = null; // unknown profile has neither qualification
    try std.testing.expect((try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 64, false)) == null);
    // Explicit native plans on other architectures need the same request-wide
    // capacity; otherwise every page crossing invalidates the captured graph.
    compute.gemma4.dense_qualified = true;
    compute.gemma4.native_plan = .{ .projection = .bf16_donors, .geometry = .{ .donor_layers = 24 } };
    try std.testing.expectEqual(@as(?usize, 144), try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 64, false));
    try std.testing.expect(cb.debugCudaGraphReplayRequested());
    try beginRequest(&compute);
    _ = setenv("ANTFLY_INFERENCE_CUDA_DECODE_GRAPH_REPLAY", "off", 1);
    try std.testing.expect((try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 64, false)) == null);
    _ = unsetenv("ANTFLY_INFERENCE_CUDA_DECODE_GRAPH_REPLAY");
    try std.testing.expect((try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 64, true)) == null);
}

test "Gemma4 CUDA explicit auto replay falls back outside qualified capacity" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var graph = try TestEnvGuard.captureAndClear(a, "ANTFLY_INFERENCE_CUDA_DECODE_GRAPH_REPLAY");
    defer graph.restore(a);
    var adaptive = try TestEnvGuard.captureAndClear(a, "ANTFLY_INFERENCE_CUDA_GEMMA4_ADAPTIVE_REPLAY_CAPACITY");
    defer adaptive.restore(a);
    var forced = try TestEnvGuard.captureAndClear(a, "ANTFLY_INFERENCE_CUDA_CAPTURE_FORCE_KV_CAPACITY");
    defer forced.restore(a);
    var compute = CudaCompute.init(a) catch |err| return @import("../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    try compute.configureGemma4Dense(true, true);
    if (!compute.gemma4.e4b_sm89_qualified) return error.SkipZigTest;
    const cb = compute.computeBackend();

    for ([_][:0]const u8{ "auto", "required" }) |mode| {
        _ = setenv("ANTFLY_INFERENCE_CUDA_DECODE_GRAPH_REPLAY", mode, 1);
        // The exact output and total-token limits remain replay-eligible.
        try std.testing.expectEqual(@as(?usize, 592), try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 512, false));
        try beginRequest(&compute);
        try std.testing.expectEqual(@as(?usize, 4096), try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 4095, 1, false));
        try beginRequest(&compute);
        try std.testing.expectEqual(@as(?usize, 608), try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 513, false));
        try beginRequest(&compute);
        for ([_][2]usize{
            .{ 262144, 1 },
            .{ 0, 64 },
            .{ 32, 0 },
            .{ std.math.maxInt(usize), 64 },
        }) |request| {
            if (std.mem.eql(u8, mode, "required")) {
                try std.testing.expectError(error.CudaGraphReplayRequired, CudaCompute.configureGemma4RequestReplayCapacity(&cb, request[0], request[1], false));
            } else {
                try std.testing.expect((try CudaCompute.configureGemma4RequestReplayCapacity(&cb, request[0], request[1], false)) == null);
                try std.testing.expect(compute.gemma4.request_replay_disabled);
                try std.testing.expectEqual(CudaDecodeGraphReplayMode.off, cudaRequestDecodeGraphReplayMode(&compute));
                try std.testing.expect(!cudaDebugGraphPersistentReplayEnabled(&compute));
                try std.testing.expect(!cudaDebugGraphCaptureDeviceScalarsEnabled(&compute));
                try std.testing.expect(!try cb.debugCudaGraphCaptureBegin("outside-qualified-capacity"));
            }
            try std.testing.expect(compute.gemma4.request_replay_capacity == null);
            try beginRequest(&compute);
            try std.testing.expect(!compute.gemma4.request_replay_disabled);
        }
        // A following admitted request can replay after an eager fallback.
        try std.testing.expectEqual(@as(?usize, 144), try CudaCompute.configureGemma4RequestReplayCapacity(&cb, 80, 64, false));
        try std.testing.expect(!compute.gemma4.request_replay_disabled);
        try std.testing.expect(cudaDebugGraphPersistentReplayEnabled(&compute));
        try std.testing.expect(cudaDebugGraphCaptureDeviceScalarsEnabled(&compute));
        try beginRequest(&compute);
    }
}

test "Gemma4 CUDA native F16 PLE preserves checkpoint bytes and exact F32 singleton arithmetic" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    try compute.configureGemma4Dense(true, true);
    if (!compute.gemma4.e4b_sm89_qualified or !canUseF16TensorCoreWeights(&compute)) return error.SkipZigTest;
    const cb = compute.computeBackend();
    const in_dim = 2560;
    const out_dim = 10752;
    const half = try a.alloc(f16, in_dim * out_dim);
    defer a.free(half);
    const full = try a.alloc(f32, half.len);
    defer a.free(full);
    for (half, full, 0..) |*h, *f, i| {
        h.* = @floatCast(@as(f32, @floatFromInt(@as(i32, @intCast(i % 29)) - 14)) / 257);
        f.* = h.*;
    }
    const shape = [_]i64{ out_dim, in_dim };
    const name = "model.per_layer_input.per_layer_model_proj.weight";
    const source = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(half), .dtype = .f16, .shape = &shape, .name = name, .allocator = a, .owns_data = false, .owns_shape = false };
    try std.testing.expect(cudaShouldKeepGemma4PleF16(&compute, name, &source));
    var full_precision = source;
    full_precision.dtype = .f32;
    try std.testing.expect(!cudaShouldKeepGemma4PleF16(&compute, name, &full_precision));
    var transposed = source;
    transposed.shape = &.{ in_dim, out_dim };
    try std.testing.expect(!cudaShouldKeepGemma4PleF16(&compute, name, &transposed));
    compute.gemma4.e4b_sm89_qualified = false;
    try std.testing.expect(!cudaShouldKeepGemma4PleF16(&compute, name, &source));
    compute.gemma4.e4b_sm89_qualified = true;
    try std.testing.expect(cudaShouldKeepGemma4PleF16(&compute, name, &source));
    try std.testing.expect(!cudaShouldKeepGemma4PleF16(&compute, "unrelated.weight", &source));
    const loaded = weight_source_mod.LoadedWeight{ .tensor = source };
    try compute.insertWeightFromLoaded(try a.dupe(u8, name), &loaded);
    const weight = try cb.getWeight(name);
    defer cb.free(weight);
    try std.testing.expectEqual(tensor_mod.DType.f16, tensorFromCt(weight).dtype);
    try std.testing.expectEqual(half.len * 2, tensorFromCt(weight).buffer.len);
    const check = try a.alloc(f16, half.len);
    defer a.free(check);
    try tensorFromCt(weight).buffer.copyToHost(&compute.ctx, std.mem.sliceAsBytes(check));
    try compute.ctx.synchronize();
    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(half), std.mem.sliceAsBytes(check));
    const fp32_source = tensor_mod.Tensor{ .data = std.mem.sliceAsBytes(full), .dtype = .f32, .shape = &shape, .name = "f32-reference", .allocator = a, .owns_data = false, .owns_shape = false };
    try compute.insertWeightFromTensor(try a.dupe(u8, fp32_source.name), &fp32_source);
    const reference_weight = try cb.getWeight(fp32_source.name);
    defer cb.free(reference_weight);
    for ([_]usize{ 1, 17, 80 }) |rows| {
        const values = try a.alloc(f32, rows * in_dim);
        defer a.free(values);
        for (values, 0..) |*v, i| v.* = @as(f32, @floatFromInt(@as(i32, @intCast(i % 23)) - 11)) / 251;
        const input = try cb.fromFloat32Shape(values, &.{ @intCast(rows), in_dim });
        defer cb.free(input);
        const before = compute.stats.f16_cublaslt_linear_calls;
        const actual = try cb.linearNoBias(input, weight, rows, in_dim, out_dim);
        defer cb.free(actual);
        const reference = try cb.linearNoBias(input, reference_weight, rows, in_dim, out_dim);
        defer cb.free(reference);
        const got = try cb.toFloat32(actual, a);
        defer a.free(got);
        const expected = try cb.toFloat32(reference, a);
        defer a.free(expected);
        if (rows == 1) {
            try std.testing.expectEqual(before, compute.stats.f16_cublaslt_linear_calls);
            try std.testing.expectEqualSlices(f32, expected, got);
        } else {
            try std.testing.expect(compute.stats.f16_cublaslt_linear_calls > before);
            for (got, expected) |x, y| try std.testing.expectApproxEqAbs(y, x, 0.0002);
        }
    }
}

test "Gemma4 CUDA prepared shared prefill consumes owned embeddings on pruned and fallback errors" {
    try built_architectures.skipUnless(.gpt);
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    const a = std.testing.allocator;
    var compute = CudaCompute.init(a) catch |err| return @import("../../testing/device.zig").unavailable(err);
    defer compute.deinit();
    try compute.configureGemma4Dense(true, true);
    const cb = compute.computeBackend();
    const cfg: gpt_model.Config = .{
        .family = .gemma,
        .hidden_size = 2560,
        .intermediate_size = 10240,
        .num_hidden_layers = 42,
        .num_kv_shared_layers = 18,
        .num_attention_heads = 8,
        .num_key_value_heads = 2,
        .attention_head_dim = 256,
        .global_head_dim = 512,
        .position_encoding = .rope,
        .sliding_window = 512,
        .sliding_window_pattern = 6,
    };
    const context: gpt_arch.DecodeContext = .{
        .attention_mode = .paged_prefill,
        .total_sequence_len = 3,
        .query_sequence_len = 3,
        .kv_sequence_len = 3,
        .kv_cache = .{ .sequence_id = 1, .pool_id = 0, .logical_block_count = 1, .tail_tokens = 3 },
    };
    const values: [3 * 2560]f32 = @splat(0.125);
    {
        const input = try cb.fromFloat32Shape(&values, &.{ 3, 2560 });
        // The public API consumes input even when a missing model weight
        // aborts before layer zero. Allocator leak checks own the CT header.
        try std.testing.expectError(error.WeightNotFound, gpt_arch.forwardLastLogitsLastRowFromEmbeddingsWithLayer0Overrides(
            &cb,
            a,
            cfg,
            input,
            .{},
            1,
            3,
            &context,
            null,
        ));
    }
}

const built_architectures = @import("../../../../architectures/built.zig");

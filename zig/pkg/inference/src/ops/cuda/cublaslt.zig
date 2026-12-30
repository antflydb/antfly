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
const platform = @import("antfly_platform");
const buffer_mod = @import("buffer.zig");
const context_mod = @import("context.zig");
const driver_mod = @import("driver.zig");

const Status = c_int;
const Handle = ?*anyopaque;
const MatmulDesc = ?*anyopaque;
const MatrixLayout = ?*anyopaque;
const MatmulPreference = ?*anyopaque;

const CUBLAS_STATUS_SUCCESS: Status = 0;
const CUBLAS_STATUS_NOT_SUPPORTED: Status = 15;
const CUBLAS_OP_N: c_int = 0;
const CUBLAS_OP_T: c_int = 1;
const CUDA_R_32F: c_int = 0;
const CUDA_R_16F: c_int = 2;
const CUDA_R_16BF: c_int = 14;
const CUBLAS_COMPUTE_32F: c_int = 68;
const CUBLAS_COMPUTE_32F_FAST_TF32: c_int = 77;
const CUBLASLT_MATMUL_DESC_TRANSA: c_int = 3;
const CUBLASLT_MATMUL_DESC_TRANSB: c_int = 4;
const CUBLASLT_MATMUL_DESC_EPILOGUE: c_int = 7;
const CUBLASLT_MATMUL_DESC_BIAS_POINTER: c_int = 8;
const CUBLASLT_MATMUL_DESC_BIAS_DATA_TYPE: c_int = 26;
const CUBLASLT_EPILOGUE_BIAS: c_int = 4;
const CUBLASLT_MATMUL_PREF_MAX_WORKSPACE_BYTES: c_int = 1;
const CUBLASLT_MATMUL_PREF_REDUCTION_SCHEME_MASK: c_int = 3;
const CUBLASLT_REDUCTION_SCHEME_COMPUTE_TYPE: u32 = 2;
const CUBLASLT_MATMUL_PREF_MIN_ALIGNMENT_A_BYTES: c_int = 5;
const CUBLASLT_MATMUL_PREF_MIN_ALIGNMENT_B_BYTES: c_int = 6;
const CUBLASLT_MATMUL_PREF_MIN_ALIGNMENT_C_BYTES: c_int = 7;
const CUBLASLT_MATMUL_PREF_MIN_ALIGNMENT_D_BYTES: c_int = 8;
const CUBLASLT_MATRIX_LAYOUT_ORDER: c_int = 1;
const CUBLASLT_ORDER_ROW: c_int = 1;
const CUBLASLT_MATRIX_LAYOUT_BATCH_COUNT: c_int = 5;
const CUBLASLT_MATRIX_LAYOUT_STRIDED_BATCH_OFFSET: c_int = 6;

pub const Error = error{
    OutOfMemory,
    CublasLtUnavailable,
    CublasLtSymbolMissing,
    CublasLtError,
    CublasLtUnsupported,
    CublasLtTuningInsufficientCandidates,
};

const MatmulAlgo = extern struct {
    data: [8]u64,
};

const MatmulHeuristicResult = extern struct {
    algo: MatmulAlgo,
    workspace_size: usize,
    state: Status,
    waves_count: f32,
    reserved: [4]c_int,
};

const TensorCorePlanKind = enum(u8) {
    dense,
    training_projection,
    /// Input-gradient contraction for a frozen row-major weight:
    /// [rows, out_dim] * [out_dim, in_dim] -> [rows, in_dim].
    dense_input_gradient,
    dense_bias,
    strided_batched,
};

// SM121 BF16 training plans use column-major cuBLASLt tile names.
// Forward has its own cache key so the training policy cannot change
// an inference plan for the same shape and type.
const Bf16TrainingPlan = struct {
    tile: Tile,
    custom: c_int,
    stage: Stage,

    const Tile = enum(c_int) { m64n96 = 26, m128n160 = 29, m128n96 = 33, m128n48 = 397, m256n96 = 495, m256n160 = 502 };
    const Stage = enum(c_int) { k32 = 34, k64 = 35, k128 = 36 };
    const GetAttribute = *const fn (*const MatmulAlgo, c_int, *anyopaque, usize, *usize) callconv(.c) Status;
    const SetAttribute = *const fn (*MatmulAlgo, c_int, *const anyopaque, usize) callconv(.c) Status;

    fn select(kind: TensorCorePlanKind, rows: usize, input: usize, output: usize) ?Bf16TrainingPlan {
        if (rows < 257 or rows > 320) return null;
        if (kind != .dense_input_gradient and kind != .training_projection) return null;
        if (kind == .dense_input_gradient and input == 2560 and (output == 4096 or output == 8192 or output == 9216))
            return .{ .tile = .m128n160, .custom = 22, .stage = .k32 };
        // Above 288 rows the next two 96-column tiles need a fourth tile column.
        if (rows > 288) return null;
        if (kind == .dense_input_gradient and input == 4096 and output == 2560)
            return .{ .tile = .m128n96, .custom = 22, .stage = .k64 };
        if (kind == .training_projection and input == 2560 and output == 4096)
            return .{ .tile = .m256n96, .custom = 23, .stage = .k64 };
        if (rows < 272) return null;
        const wide = input == 5120 and (output == 10240 or output == 12288 or output == 17408);
        const middle = (input == 5120 and output == 6144) or (input == 6144 and output == 5120);
        if (kind == .dense_input_gradient) {
            if (wide) return .{ .tile = .m256n160, .custom = 31, .stage = .k32 };
            if (middle) return .{ .tile = .m128n48, .custom = 31, .stage = .k64 };
            if (input == 17408 and output == 5120)
                return .{ .tile = .m128n96, .custom = 22, .stage = .k64 };
        } else {
            if (wide) return .{ .tile = .m64n96, .custom = 22, .stage = .k128 };
            if (middle) return .{ .tile = .m64n96, .custom = 31, .stage = .k128 };
        }
        return null;
    }

    fn matches(get: GetAttribute, algo: *const MatmulAlgo, attribute: c_int, expected: c_int) bool {
        var actual: c_int = undefined;
        var written: usize = 0;
        return get(algo, attribute, &actual, @sizeOf(c_int), &written) == CUBLAS_STATUS_SUCCESS and
            written == @sizeOf(c_int) and actual == expected;
    }

    // Modify a private heuristic copy through public attributes only.
    // Re-read the algorithm ID, tile, split-K, reduction, custom option
    // and stages. AlgoCheck still has to accept the exact descriptors.
    fn configure(plan: Bf16TrainingPlan, get: GetAttribute, set: SetAttribute, algo: *MatmulAlgo) bool {
        if (!matches(get, algo, 0, 67) or !matches(get, algo, 2, 1) or !matches(get, algo, 3, 0)) return false;
        const attrs = [_]c_int{ 1, 5, 6 };
        const values = [_]c_int{ @backingInt(plan.tile), plan.custom, @backingInt(plan.stage) };
        for (attrs, &values) |attr, *value| {
            if (set(algo, attr, value, @sizeOf(c_int)) != CUBLAS_STATUS_SUCCESS) return false;
        }
        for (attrs, values) |attr, value| if (!matches(get, algo, attr, value)) return false;
        return matches(get, algo, 0, 67) and matches(get, algo, 2, 1) and matches(get, algo, 3, 0);
    }
};

test "Decider CUDA BF16 training plans isolate forward and require unsplit algorithms" {
    const Fake = struct {
        fn read(algo: *const MatmulAlgo, attr: c_int, out: *anyopaque, size: usize, written: *usize) callconv(.c) Status {
            const value: *c_int = @ptrCast(@alignCast(out));
            value.* = @intCast(algo.data[@intCast(attr)]);
            written.* = size;
            return CUBLAS_STATUS_SUCCESS;
        }
        fn write(algo: *MatmulAlgo, attr: c_int, in: *const anyopaque, _: usize) callconv(.c) Status {
            const value: *const c_int = @ptrCast(@alignCast(in));
            algo.data[@intCast(attr)] = @intCast(value.*);
            return CUBLAS_STATUS_SUCCESS;
        }
        fn ignore(_: *MatmulAlgo, _: c_int, _: *const anyopaque, _: usize) callconv(.c) Status {
            return CUBLAS_STATUS_SUCCESS;
        }
    };
    const select = Bf16TrainingPlan.select;
    for ([_]usize{ 257, 288 }) |rows| {
        try std.testing.expect(select(.training_projection, rows, 2560, 4096).?.tile == .m256n96);
        try std.testing.expect(select(.dense_input_gradient, rows, 4096, 2560).?.tile == .m128n96);
    }
    for ([_]usize{ 256, 289, 320 }) |rows| {
        try std.testing.expect(select(.training_projection, rows, 2560, 4096) == null);
        try std.testing.expect(select(.dense_input_gradient, rows, 4096, 2560) == null);
    }
    try std.testing.expect(select(.dense_input_gradient, 320, 2560, 4096).?.tile == .m128n160);
    try std.testing.expect(select(.dense_input_gradient, 321, 2560, 4096) == null);
    const plan = select(.dense_input_gradient, 275, 5120, 17408).?;
    try std.testing.expect(select(.dense, 275, 5120, 17408) == null);
    try std.testing.expect(select(.training_projection, 275, 5120, 17408).?.tile != plan.tile);
    try std.testing.expect(select(.dense_input_gradient, 271, 5120, 17408) == null);
    try std.testing.expect(select(.dense_input_gradient, 289, 5120, 17408) == null);
    try std.testing.expect(select(.dense_input_gradient, 275, 5120, 48) == null);
    var algo = MatmulAlgo{ .data = .{ 67, 0, 1, 0, 0, 0, 0, 0 } };
    try std.testing.expect(!plan.configure(Fake.read, Fake.ignore, &algo));
    try std.testing.expect(plan.configure(Fake.read, Fake.write, &algo));
    for ([_]usize{ 0, 2, 3 }) |index| {
        algo.data[index] += 1;
        try std.testing.expect(!plan.configure(Fake.read, Fake.write, &algo));
        algo.data[index] -= 1;
    }
}

const maximum_matmul_heuristics: u8 = 16;
const maximum_matmul_tuning_warmups: u8 = 4;
const maximum_matmul_tuning_iterations: u8 = 10;

/// Bounded first-use tuning for tensor-core GEMMs. Candidate counts are
/// normalized to 1...16, warmups to 0...4, and timed iterations to 1...10.
/// The default preserves single-heuristic behavior. Enabled tuning can
/// synchronize the GPU on every unseen exact shape, even after warmup; reserve
/// it for controlled tuning campaigns. GLiNER serving uses the default so new
/// sequence lengths and microbatches do not run timing trials in the lane.
pub const MatmulTuning = struct {
    enabled: bool = false,
    candidate_count: u8 = 8,
    warmups: u8 = 1,
    iterations: u8 = 3,
    /// Keep BF16-output split-K partial sums in the compute type.
    bf16_compute_type_reduction: bool = false,
    allow_tf32: bool = false,

    fn withoutTiming(self: MatmulTuning) MatmulTuning {
        return .{ .bf16_compute_type_reduction = self.bf16_compute_type_reduction, .allow_tf32 = self.allow_tf32 };
    }

    fn normalized(self: MatmulTuning) MatmulTuning {
        if (!self.enabled) return self.withoutTiming();
        return .{
            .enabled = true,
            .candidate_count = @max(@min(self.candidate_count, maximum_matmul_heuristics), 1),
            .warmups = @min(self.warmups, maximum_matmul_tuning_warmups),
            .iterations = @max(@min(self.iterations, maximum_matmul_tuning_iterations), 1),
            .bf16_compute_type_reduction = self.bf16_compute_type_reduction,
            .allow_tf32 = self.allow_tf32,
        };
    }

    fn fingerprint(self: MatmulTuning) u32 {
        if (!self.enabled) return 0;
        const effective = self.normalized();
        return @as(u32, effective.candidate_count) |
            (@as(u32, effective.warmups) << 8) |
            (@as(u32, effective.iterations) << 16);
    }
};

/// How the cached algorithm used by an invocation was selected. Callers use
/// this to attest that an experimental tuning profile actually timed more
/// than one admissible algorithm instead of silently exercising the ordinary
/// heuristic path.
pub const MatmulSelection = enum {
    heuristic,
    tuned,
};

const TensorCorePlanKey = struct {
    kind: TensorCorePlanKind,
    input_type: c_int,
    output_type: c_int,
    batch_count: u32,
    rows: u32,
    in_dim: u32,
    out_dim: u32,
    workspace_bytes: usize,
    alignment_a_bytes: u32,
    alignment_b_bytes: u32,
    alignment_c_bytes: u32,
    alignment_d_bytes: u32,
    tuning_fingerprint: u32,
    canonical_rows: u32 = 0,
    bf16_compute_type_reduction: bool = false,
    allow_tf32: bool = false,
};

const TensorCorePlan = struct {
    algo: MatmulAlgo,
    workspace_size: usize,
    op_desc: MatmulDesc,
    a_desc: MatrixLayout,
    b_desc: MatrixLayout,
    c_desc: MatrixLayout,
    d_desc: MatrixLayout,
    selection: MatmulSelection,
};

const CachedTensorCorePlan = struct {
    plan: TensorCorePlan,
    borrowers: usize = 0,
    last_used: u64 = 0,
    // Captured graphs may outlive a host invocation. Only an explicit
    // exclusive refresh after graph retirement may discard these entries.
    capture_pinned: bool = false,
};

const TensorCorePlanLease = struct {
    plan: TensorCorePlan,
    owns_descriptors: bool,
    pending_key: ?TensorCorePlanKey = null,
    cached_key: ?TensorCorePlanKey = null,
    owns_tuning_mutex: bool = false,
    deferred_tuning: ?*CublasLt.DeferredTuning = null,

    /// Publish only after a real submission succeeds. Replace the least recent
    /// idle, uncaptured plan; outstanding host leases keep their descriptors.
    fn publish(self: *TensorCorePlanLease, cublas: *CublasLt) bool {
        const key = self.pending_key orelse return true;
        const allocator = cublas.allocator orelse return false;
        spinLock(&cublas.tensor_core_plans_mutex);
        if (cublas.plan_cache_cleanup_pending) {
            cublas.tensor_core_plans_mutex.unlock();
            return false;
        }
        if (cublas.tensor_core_plans.contains(key)) {
            cublas.tensor_core_plans_mutex.unlock();
            self.pending_key = null;
            return true;
        }
        cublas.tensor_core_plans.ensureUnusedCapacity(allocator, 1) catch {
            cublas.tensor_core_plans_mutex.unlock();
            return false;
        };
        var retired: ?TensorCorePlan = null;
        if (cublas.tensor_core_plans.count() >= cublas.plan_cache_capacity) {
            const victim = cublas.tensorCoreEvictionCandidate() orelse {
                cublas.uncached_plans += 1;
                cublas.tensor_core_plans_mutex.unlock();
                return false;
            };
            retired = cublas.tensor_core_plans.fetchRemove(victim).?.value.plan;
            cublas.plan_cache_evictions += 1;
        }
        cublas.plan_cache_clock +%= 1;
        cublas.tensor_core_plans.putAssumeCapacityNoClobber(key, .{
            .plan = self.plan,
            .borrowers = 1,
            .last_used = cublas.plan_cache_clock,
        });
        self.pending_key = null;
        self.cached_key = key;
        self.owns_descriptors = false;
        cublas.tensor_core_plans_mutex.unlock();
        // cuBLASLt consumes host descriptors during submission, as for an
        // uncached lease. No GPU fence is needed once all host borrowers left.
        // NVIDIA's LtSgemm sample likewise destroys descriptors after enqueue.
        if (retired) |plan| cublas.destroyTensorCorePlan(plan);
        return true;
    }

    pub fn deinit(self: *TensorCorePlanLease, cublas: *CublasLt) void {
        if (self.cached_key) |key| {
            spinLock(&cublas.tensor_core_plans_mutex);
            const entry = cublas.tensor_core_plans.getPtr(key).?;
            std.debug.assert(entry.borrowers > 0);
            entry.borrowers -= 1;
            cublas.tensor_core_plans_mutex.unlock();
        }
        if (self.deferred_tuning) |metadata| {
            metadata.baseline.deinit(cublas);
            metadata.allocator.destroy(metadata);
        }
        if (self.owns_descriptors) cublas.destroyTensorCorePlan(self.plan);
        if (self.owns_tuning_mutex) cublas.tensor_core_tuning_mutex.unlock();
        self.* = undefined;
    }
};

pub const TensorCoreInvocation = struct {
    dst: buffer_mod.DeviceBuffer,
    input: buffer_mod.DeviceBuffer,
    weight: buffer_mod.DeviceBuffer,
    workspace: buffer_mod.DeviceBuffer,
    bias: ?buffer_mod.DeviceBuffer = null,
};

const TimedSelection = struct {
    index: usize,
    timed_candidate_count: usize,
    elapsed_us: u64,
};

const CandidateSubmission = enum {
    submitted,
    unsupported,
};

// Shape diversity is small for a loaded model, but untrusted request shapes
// must not be able to grow this process-lifetime cache without bound.
// A planned forward's projections find their plans in its unframed
// recording; its captured frames then only look them up, and plans a
// capture used stay pinned. Every distinct row count (a recognizer's
// windows) is a plan, so the default holds a long request's.
pub const default_tensor_core_plans = 1024;
const maximum_tensor_core_plans = 4096;

const maximum_attention_plans = 64;

const AttentionPlanKey = struct {
    rows: usize,
    n: usize,
    k: usize,
    lda: usize,
    ldb: usize,
    ldd: usize,
    batches: usize,
    stride_a: usize,
    stride_b: usize,
    stride_d: usize,
    workspace: usize,
    transpose_a: bool,
    transpose_b: bool,
    input_type: c_int,
    output_f32: bool,
    alignments: [3]u32,
};
fn attentionPlanKey(dst: buffer_mod.DeviceBuffer, a: buffer_mod.DeviceBuffer, b: buffer_mod.DeviceBuffer, workspace: buffer_mod.DeviceBuffer, rows: usize, n: usize, k: usize, lda: usize, ldb: usize, ldd: usize, batches: usize, stride_a: usize, stride_b: usize, stride_d: usize, transpose_a: bool, transpose_b: bool, input_type: c_int, output_f32: bool) AttentionPlanKey {
    const input_bytes: usize = if (input_type == CUDA_R_32F) 4 else 2;
    return .{ .rows = rows, .n = n, .k = k, .lda = lda, .ldb = ldb, .ldd = ldd, .batches = batches, .stride_a = stride_a, .stride_b = stride_b, .stride_d = stride_d, .workspace = workspace.len, .transpose_a = transpose_a, .transpose_b = transpose_b, .input_type = input_type, .output_f32 = output_f32, .alignments = .{ stridedPointerAlignment(a.ptr, stride_a, input_bytes, batches), stridedPointerAlignment(b.ptr, stride_b, input_bytes, batches), stridedPointerAlignment(dst.ptr, stride_d, if (output_f32) 4 else input_bytes, batches) } };
}

const AttentionPlan = struct {
    last_used: u64 = 0,
    op: MatmulDesc,
    a: MatrixLayout,
    b: MatrixLayout,
    d: MatrixLayout,
    algo: MatmulAlgo,
    workspace: usize,
};

/// Supported LightOn projection selection. Unknown devices/models retain
/// the ordinary exact-shape heuristic through the caller's .off profile.
pub const LightOnProjectionProfile = enum { off, sm121 };

const MemorillaF32Projection = enum { ordinary, probe256, second_heuristic };

fn memorillaF32Projection(enabled: bool, kind: TensorCorePlanKind, input_type: c_int, output_type: c_int, batch: usize, rows: usize, in_dim: usize, out_dim: usize, tuning: MatmulTuning) MemorillaF32Projection {
    if (!enabled or kind != .dense or input_type != CUDA_R_32F or output_type != CUDA_R_32F or
        batch != 1 or rows < 33 or rows > 128 or tuning.enabled) return .ordinary;
    // GB10's exact-shape first SGEMM heuristic rereads these wide F32
    // projections unnecessarily. These are descriptor preferences only:
    // AlgoCheck and every launch still use the real, unpadded matrix layouts.
    if (out_dim == 4096 and (in_dim == 4096 or in_dim == 12288)) return .probe256;
    if (in_dim == 4096 and out_dim == 12288) return .second_heuristic;
    return .ordinary;
}

pub const CublasLt = struct {
    pub const ClassicBf16Schedule = struct {
        blas: *@import("libraries.zig").Cublas,
        arithmetic: @import("libraries.zig").MatmulArithmetic,
        workspace: buffer_mod.DeviceBuffer,
    };

    training_classic_bf16: ?ClassicBf16Schedule = null,
    // Immutable serving policy, scoped by the owning CUDA model profile.
    memorilla_f32_prefill: bool = false,
    memorilla_f32_probe_calls: usize = 0,
    memorilla_f32_probe_plans: usize = 0,
    memorilla_f32_ffn_plans: usize = 0,
    florence_canonical_f16_decode: bool = false,
    lighton_projection_profile: LightOnProjectionProfile = .off,
    lighton_projection_probe_calls: usize = 0,
    lighton_projection_probe_plans: usize = 0,
    canonical_gdn_calls: usize = 0,
    canonical_gdn_plans: usize = 0,
    canonical_f16_calls: usize = 0,
    canonical_f16_plans: usize = 0,
    canonical_f16_declines: usize = 0,
    attention_plan_cache_enabled: bool = false,
    attention_plans: std.AutoHashMapUnmanaged(AttentionPlanKey, AttentionPlan) = .empty,
    attention_plans_mutex: std.atomic.Mutex = .unlocked,
    attention_plan_cache_hits: usize = 0,
    attention_plan_cache_misses: usize = 0,
    attention_plan_cache_evictions: usize = 0,
    attention_plan_clock: u64 = 0,
    allocator: ?std.mem.Allocator = null,
    lib: std.DynLib,
    handle: Handle,
    owner_context: driver_mod.CUcontext,
    owner_device: driver_mod.CUdevice,
    version: ?usize = null,
    fns: Table,
    tensor_core_plans: std.AutoHashMapUnmanaged(TensorCorePlanKey, CachedTensorCorePlan) = .empty,
    tensor_core_plans_mutex: std.atomic.Mutex = .unlocked,
    plan_cache_capacity: usize = default_tensor_core_plans,
    plan_cache_hits: usize = 0,
    plan_cache_misses: usize = 0,
    /// Plan lookups that missed during a stream capture, where a plan
    /// cannot be discovered.
    capture_plan_misses: usize = 0,
    uncached_plans: usize = 0,
    plan_cache_refreshes: usize = 0,
    plan_cache_evictions: usize = 0,
    plan_cache_clock: u64 = 0,
    /// GPU-timed algorithm searches, including searches that fail.
    matmul_tuning_searches: usize = 0,
    plan_cache_cleanup_pending: bool = false,
    // Bias pointers are invocation data in a cached descriptor. Serialize
    // biased submissions through the API call that consumes that descriptor;
    // ordinary serving plans never share this descriptor kind.
    bias_submission_mutex: std.atomic.Mutex = .unlocked,
    // Tuning synchronizes CUDA events and can take much longer than the plan
    // map critical section. Serialize tuned cache misses separately and yield
    // while waiting so duplicate first-use requests cannot distort timings or
    // pin a host core.
    tensor_core_tuning_mutex: std.atomic.Mutex = .unlocked,

    /// A fixed OCR profile has up to 64 decode row counts plus a small set
    /// of admitted prefill/vision shapes. Keep other providers at 256 entries;
    /// replacement skips active host leases and graph-pinned descriptors.
    pub fn setPlanCacheCapacity(self: *CublasLt, capacity: usize) Error!void {
        if (capacity == 0 or capacity > maximum_tensor_core_plans) return error.CublasLtUnsupported;
        spinLock(&self.tensor_core_plans_mutex);
        defer self.tensor_core_plans_mutex.unlock();
        if (capacity < self.tensor_core_plans.count()) return error.CublasLtUnsupported;
        self.plan_cache_capacity = capacity;
    }

    /// Caller owns the complete backend execution lane: no host invocation may
    /// still borrow a cached descriptor. cuBLASLt consumes these host-side
    /// descriptors during submission; captured graph nodes own copied launch
    /// arguments, not the descriptors. Matrix/workspace addresses and the
    /// library/context lifetime remain owned independently by the graph.
    /// Refresh refuses active capture and drains prior submissions. The cache
    /// retains failed SDK handles so a checked retry can finish destruction.
    pub fn reserveTensorCorePlanSlots(self: *CublasLt, ctx: *context_mod.CudaContext, slots: usize) Error!bool {
        if (slots == 0 or slots > self.plan_cache_capacity or self.allocator == null) return false;
        spinLock(&self.tensor_core_plans_mutex);
        const refresh = self.plan_cache_cleanup_pending or self.tensor_core_plans.count() > self.plan_cache_capacity - slots;
        self.tensor_core_plans_mutex.unlock();
        if (!refresh) return false;
        if (ctx.streamCaptureActive() catch return error.CublasLtError) return error.CublasLtUnsupported;
        ctx.synchronize() catch return error.CublasLtError;
        spinLock(&self.tensor_core_plans_mutex);
        defer self.tensor_core_plans_mutex.unlock();
        var entries = self.tensor_core_plans.valueIterator();
        while (entries.next()) |entry| if (entry.borrowers != 0) return error.CublasLtUnsupported;
        self.plan_cache_cleanup_pending = true;
        try self.clearTensorCorePlansChecked();
        self.plan_cache_cleanup_pending = false;
        self.plan_cache_refreshes += 1;
        return true;
    }

    const Table = struct {
        cublasLtCreate: *const fn (*Handle) callconv(.c) Status,
        cublasLtDestroy: *const fn (Handle) callconv(.c) Status,
        cublasLtMatmul: *const fn (
            Handle,
            MatmulDesc,
            ?*const anyopaque,
            ?*const anyopaque,
            MatrixLayout,
            ?*const anyopaque,
            MatrixLayout,
            ?*const anyopaque,
            ?*const anyopaque,
            MatrixLayout,
            ?*anyopaque,
            MatrixLayout,
            ?*const MatmulAlgo,
            ?*anyopaque,
            usize,
            driver_mod.CUstream,
        ) callconv(.c) Status,
        cublasLtMatmulDescCreate: *const fn (*MatmulDesc, c_int, c_int) callconv(.c) Status,
        cublasLtMatmulDescDestroy: *const fn (MatmulDesc) callconv(.c) Status,
        cublasLtMatmulDescSetAttribute: *const fn (MatmulDesc, c_int, ?*const anyopaque, usize) callconv(.c) Status,
        cublasLtMatrixLayoutCreate: *const fn (*MatrixLayout, c_int, u64, u64, i64) callconv(.c) Status,
        cublasLtMatrixLayoutDestroy: *const fn (MatrixLayout) callconv(.c) Status,
        cublasLtMatrixLayoutSetAttribute: *const fn (MatrixLayout, c_int, ?*const anyopaque, usize) callconv(.c) Status,
        cublasLtMatmulPreferenceCreate: *const fn (*MatmulPreference) callconv(.c) Status,
        cublasLtMatmulPreferenceDestroy: *const fn (MatmulPreference) callconv(.c) Status,
        cublasLtMatmulPreferenceSetAttribute: *const fn (MatmulPreference, c_int, ?*const anyopaque, usize) callconv(.c) Status,
        cublasLtMatmulAlgoConfigSetAttribute: ?Bf16TrainingPlan.SetAttribute = null,
        cublasLtMatmulAlgoConfigGetAttribute: ?Bf16TrainingPlan.GetAttribute = null,
        cublasLtMatmulAlgoGetHeuristic: *const fn (
            Handle,
            MatmulDesc,
            MatrixLayout,
            MatrixLayout,
            MatrixLayout,
            MatrixLayout,
            MatmulPreference,
            c_int,
            [*]MatmulHeuristicResult,
            *c_int,
        ) callconv(.c) Status,
        cublasLtMatmulAlgoCheck: *const fn (
            Handle,
            MatmulDesc,
            MatrixLayout,
            MatrixLayout,
            MatrixLayout,
            MatrixLayout,
            *const MatmulAlgo,
            *MatmulHeuristicResult,
        ) callconv(.c) Status,
    };

    pub fn open(ctx: *context_mod.CudaContext) Error!CublasLt {
        return openWithAllocator(null, ctx);
    }

    pub fn openWithAllocator(allocator: ?std.mem.Allocator, ctx: *context_mod.CudaContext) Error!CublasLt {
        ctx.makeCurrent() catch return error.CublasLtUnavailable;
        var lib = @import("libraries.zig").openCublasLt(&.{
            "libcublasLt.so.13", "libcublasLt.so", "libcublasLt.so.11", "libcublasLt.so.12",
        }) catch return error.CublasLtUnavailable;
        errdefer lib.close();
        const fns = Table{
            .cublasLtCreate = lookup(&lib, @TypeOf(@as(Table, undefined).cublasLtCreate), "cublasLtCreate") catch return error.CublasLtSymbolMissing,
            .cublasLtDestroy = lookup(&lib, @TypeOf(@as(Table, undefined).cublasLtDestroy), "cublasLtDestroy") catch return error.CublasLtSymbolMissing,
            .cublasLtMatmul = lookup(&lib, @TypeOf(@as(Table, undefined).cublasLtMatmul), "cublasLtMatmul") catch return error.CublasLtSymbolMissing,
            .cublasLtMatmulDescCreate = lookup(&lib, @TypeOf(@as(Table, undefined).cublasLtMatmulDescCreate), "cublasLtMatmulDescCreate") catch return error.CublasLtSymbolMissing,
            .cublasLtMatmulDescDestroy = lookup(&lib, @TypeOf(@as(Table, undefined).cublasLtMatmulDescDestroy), "cublasLtMatmulDescDestroy") catch return error.CublasLtSymbolMissing,
            .cublasLtMatmulDescSetAttribute = lookup(&lib, @TypeOf(@as(Table, undefined).cublasLtMatmulDescSetAttribute), "cublasLtMatmulDescSetAttribute") catch return error.CublasLtSymbolMissing,
            .cublasLtMatrixLayoutCreate = lookup(&lib, @TypeOf(@as(Table, undefined).cublasLtMatrixLayoutCreate), "cublasLtMatrixLayoutCreate") catch return error.CublasLtSymbolMissing,
            .cublasLtMatrixLayoutDestroy = lookup(&lib, @TypeOf(@as(Table, undefined).cublasLtMatrixLayoutDestroy), "cublasLtMatrixLayoutDestroy") catch return error.CublasLtSymbolMissing,
            .cublasLtMatrixLayoutSetAttribute = lookup(&lib, @TypeOf(@as(Table, undefined).cublasLtMatrixLayoutSetAttribute), "cublasLtMatrixLayoutSetAttribute") catch return error.CublasLtSymbolMissing,
            .cublasLtMatmulPreferenceCreate = lookup(&lib, @TypeOf(@as(Table, undefined).cublasLtMatmulPreferenceCreate), "cublasLtMatmulPreferenceCreate") catch return error.CublasLtSymbolMissing,
            .cublasLtMatmulPreferenceDestroy = lookup(&lib, @TypeOf(@as(Table, undefined).cublasLtMatmulPreferenceDestroy), "cublasLtMatmulPreferenceDestroy") catch return error.CublasLtSymbolMissing,
            .cublasLtMatmulPreferenceSetAttribute = lookup(&lib, @TypeOf(@as(Table, undefined).cublasLtMatmulPreferenceSetAttribute), "cublasLtMatmulPreferenceSetAttribute") catch return error.CublasLtSymbolMissing,
            .cublasLtMatmulAlgoConfigSetAttribute = lib.lookup(Bf16TrainingPlan.SetAttribute, "cublasLtMatmulAlgoConfigSetAttribute"),
            .cublasLtMatmulAlgoConfigGetAttribute = lib.lookup(Bf16TrainingPlan.GetAttribute, "cublasLtMatmulAlgoConfigGetAttribute"),
            .cublasLtMatmulAlgoGetHeuristic = lookup(&lib, @TypeOf(@as(Table, undefined).cublasLtMatmulAlgoGetHeuristic), "cublasLtMatmulAlgoGetHeuristic") catch return error.CublasLtSymbolMissing,
            .cublasLtMatmulAlgoCheck = lookup(&lib, @TypeOf(@as(Table, undefined).cublasLtMatmulAlgoCheck), "cublasLtMatmulAlgoCheck") catch return error.CublasLtSymbolMissing,
        };
        var handle: Handle = null;
        if (fns.cublasLtCreate(&handle) != CUBLAS_STATUS_SUCCESS) return error.CublasLtUnavailable;
        return .{
            .allocator = allocator,
            .lib = lib,
            .handle = handle,
            .owner_context = ctx.ctx,
            .owner_device = ctx.device,
            .version = if (lib.lookup(*const fn () callconv(.c) usize, "cublasLtGetVersion")) |get_version| get_version() else null,
            .fns = fns,
        };
    }

    /// Requires the owning model's execution lane and completed device work.
    /// Retain the library/handle but release shape-dependent host descriptors.
    pub fn clearCachedPlans(self: *CublasLt) void {
        self.clearAttentionPlans();
        if (self.allocator) |allocator| self.attention_plans.deinit(allocator);
        self.attention_plans = .empty;

        // Like other allocator/driver objects in this backend, deinit requires
        // exclusive ownership. CudaCompute destroys it only after model
        // execution has quiesced; concurrent deinit and matmul is unsupported.
        if (self.allocator) |allocator| {
            var plans = self.tensor_core_plans.valueIterator();
            while (plans.next()) |entry| {
                std.debug.assert(entry.borrowers == 0);
                self.destroyTensorCorePlan(entry.plan);
            }
            self.tensor_core_plans.deinit(allocator);
        }
        self.tensor_core_plans = .empty;
    }

    pub fn deinit(self: *CublasLt) void {
        self.clearCachedPlans();
        if (self.handle != null) {
            _ = self.fns.cublasLtDestroy(self.handle);
            self.handle = null;
        }
        self.lib.close();
    }

    pub fn matmulBf16WeightF32Out(
        self: *CublasLt,
        ctx: *context_mod.CudaContext,
        dst: buffer_mod.DeviceBuffer,
        input_bf16: buffer_mod.DeviceBuffer,
        weight_bf16: buffer_mod.DeviceBuffer,
        workspace: buffer_mod.DeviceBuffer,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
    ) Error!void {
        _ = try self.matmulBf16WeightF32OutWithTuning(ctx, dst, input_bf16, weight_bf16, workspace, rows, in_dim, out_dim, .{});
    }

    pub fn matmulBf16WeightF32OutWithTuning(
        self: *CublasLt,
        ctx: *context_mod.CudaContext,
        dst: buffer_mod.DeviceBuffer,
        input_bf16: buffer_mod.DeviceBuffer,
        weight_bf16: buffer_mod.DeviceBuffer,
        workspace: buffer_mod.DeviceBuffer,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
        tuning: MatmulTuning,
    ) Error!MatmulSelection {
        return self.matmulWeightOut(ctx, dst, input_bf16, weight_bf16, workspace, rows, in_dim, out_dim, CUDA_R_16BF, CUDA_R_32F, tuning, .dense, null);
    }

    /// Return false only before submission. The caller can still issue its
    /// original GEMM if this library lacks the measured, non-split tile.
    pub fn tryBf16TrainingProjection(self: *CublasLt, ctx: *context_mod.CudaContext, invocation: TensorCoreInvocation, rows: usize, in_dim: usize, out_dim: usize, gradient: bool) Error!bool {
        const kind: TensorCorePlanKind = if (gradient) .dense_input_gradient else .training_projection;
        // Algorithm IDs and custom options are library-version specific.
        if (ctx.info.compute_major != 12 or ctx.info.compute_minor != 1 or self.version != 130101 or
            self.fns.cublasLtMatmulAlgoConfigGetAttribute == null or invocation.bias != null or
            self.fns.cublasLtMatmulAlgoConfigSetAttribute == null or Bf16TrainingPlan.select(kind, rows, in_dim, out_dim) == null) return false;
        try self.validateContext(ctx);
        try validateWeightOutInvocation(kind, CUDA_R_16BF, CUDA_R_16BF, rows, in_dim, out_dim, invocation, null);
        var lease = self.tensorCorePlanFor(kind, CUDA_R_16BF, CUDA_R_16BF, 1, rows, in_dim, out_dim, invocation.workspace.len, .{}, ctx, invocation, false) catch |err| switch (err) {
            error.CublasLtUnsupported => return false,
            else => return err,
        };
        defer lease.deinit(self);
        try self.submitMatmulPlan(ctx, lease.plan, invocation, null);
        _ = lease.publish(self);
        return true;
    }

    pub fn matmulBf16WeightBf16Out(self: *CublasLt, ctx: *context_mod.CudaContext, dst: buffer_mod.DeviceBuffer, input: buffer_mod.DeviceBuffer, weight: buffer_mod.DeviceBuffer, workspace: buffer_mod.DeviceBuffer, rows: usize, in_dim: usize, out_dim: usize) Error!void {
        _ = try self.matmulWeightOut(ctx, dst, input, weight, workspace, rows, in_dim, out_dim, CUDA_R_16BF, CUDA_R_16BF, .{}, .dense, null);
    }

    pub fn matmulBf16WeightBiasF32Out(self: *CublasLt, ctx: *context_mod.CudaContext, dst: buffer_mod.DeviceBuffer, input: buffer_mod.DeviceBuffer, weight: buffer_mod.DeviceBuffer, bias: buffer_mod.DeviceBuffer, workspace: buffer_mod.DeviceBuffer, rows: usize, in_dim: usize, out_dim: usize) Error!void {
        _ = try self.matmulWeightOut(ctx, dst, input, weight, workspace, rows, in_dim, out_dim, CUDA_R_16BF, CUDA_R_32F, .{}, .dense_bias, bias);
    }

    /// Explicit offline BF16 profiles may time bounded candidates during warmup.
    /// Bias submission remains locked and participates in the cached plan key.
    pub fn matmulBf16WeightBiasF32OutWithTuning(self: *CublasLt, ctx: *context_mod.CudaContext, dst: buffer_mod.DeviceBuffer, input: buffer_mod.DeviceBuffer, weight: buffer_mod.DeviceBuffer, bias: buffer_mod.DeviceBuffer, workspace: buffer_mod.DeviceBuffer, rows: usize, in_dim: usize, out_dim: usize, tuning: MatmulTuning) Error!MatmulSelection {
        return self.matmulWeightOut(ctx, dst, input, weight, workspace, rows, in_dim, out_dim, CUDA_R_16BF, CUDA_R_32F, tuning, .dense_bias, bias);
    }

    /// BF16 activations and checkpoint bias retain their BF16 storage. The
    /// output type in the plan key keeps this descriptor separate from F32.
    pub fn matmulBf16WeightBiasBf16Out(self: *CublasLt, ctx: *context_mod.CudaContext, dst: buffer_mod.DeviceBuffer, input: buffer_mod.DeviceBuffer, weight: buffer_mod.DeviceBuffer, bias: buffer_mod.DeviceBuffer, workspace: buffer_mod.DeviceBuffer, rows: usize, in_dim: usize, out_dim: usize) Error!void {
        _ = try self.matmulWeightOutResidualScopedBias(ctx, dst, input, weight, workspace, rows, in_dim, out_dim, CUDA_R_16BF, CUDA_R_16BF, .{}, .dense_bias, bias, null, true);
    }

    pub fn matmulBf16WeightBiasBf16OutWithTuning(self: *CublasLt, ctx: *context_mod.CudaContext, dst: buffer_mod.DeviceBuffer, input: buffer_mod.DeviceBuffer, weight: buffer_mod.DeviceBuffer, bias: buffer_mod.DeviceBuffer, workspace: buffer_mod.DeviceBuffer, rows: usize, in_dim: usize, out_dim: usize, tuning: MatmulTuning) Error!MatmulSelection {
        return self.matmulWeightOut(ctx, dst, input, weight, workspace, rows, in_dim, out_dim, CUDA_R_16BF, CUDA_R_16BF, tuning, .dense_bias, bias);
    }

    /// Shape/alignment/workspace-specific bounded tuning, cached for replay.
    pub fn matmulBf16WeightBf16OutWithTuning(self: *CublasLt, ctx: *context_mod.CudaContext, dst: buffer_mod.DeviceBuffer, input: buffer_mod.DeviceBuffer, weight: buffer_mod.DeviceBuffer, workspace: buffer_mod.DeviceBuffer, rows: usize, in_dim: usize, out_dim: usize, tuning: MatmulTuning) Error!MatmulSelection {
        return self.matmulWeightOut(ctx, dst, input, weight, workspace, rows, in_dim, out_dim, CUDA_R_16BF, CUDA_R_16BF, tuning, .dense, null);
    }

    /// Tensor-core input-gradient contraction for a frozen row-major BF16
    /// weight. `grad_output_bf16` is [rows, out_dim], `weight_bf16` is
    /// [out_dim, in_dim], and the F32 result is [rows, in_dim].
    pub fn matmulBf16WeightInputGradientF32OutWithTuning(
        self: *CublasLt,
        ctx: *context_mod.CudaContext,
        dst: buffer_mod.DeviceBuffer,
        grad_output_bf16: buffer_mod.DeviceBuffer,
        weight_bf16: buffer_mod.DeviceBuffer,
        workspace: buffer_mod.DeviceBuffer,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
        tuning: MatmulTuning,
    ) Error!MatmulSelection {
        return self.matmulWeightOut(
            ctx,
            dst,
            grad_output_bf16,
            weight_bf16,
            workspace,
            rows,
            in_dim,
            out_dim,
            CUDA_R_16BF,
            CUDA_R_32F,
            tuning,
            .dense_input_gradient,
            null,
        );
    }

    /// Tensor-core matmul for FP16 GGUF weights. Activations are staged from
    /// the F32 graph representation, while accumulation and the output stay
    /// in F32 so this is numerically compatible with the existing encoder
    /// execution contract.
    pub fn matmulF16WeightF32Out(
        self: *CublasLt,
        ctx: *context_mod.CudaContext,
        dst: buffer_mod.DeviceBuffer,
        input_f16: buffer_mod.DeviceBuffer,
        weight_f16: buffer_mod.DeviceBuffer,
        workspace: buffer_mod.DeviceBuffer,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
    ) Error!void {
        _ = try self.matmulWeightOut(ctx, dst, input_f16, weight_f16, workspace, rows, in_dim, out_dim, CUDA_R_16F, CUDA_R_32F, .{}, .dense, null);
    }

    pub fn matmulF16WeightInputGradientF32Out(self: *CublasLt, ctx: *context_mod.CudaContext, dst: buffer_mod.DeviceBuffer, gradient: buffer_mod.DeviceBuffer, weight: buffer_mod.DeviceBuffer, workspace: buffer_mod.DeviceBuffer, rows: usize, in_dim: usize, out_dim: usize) Error!void {
        _ = try self.matmulWeightOut(ctx, dst, gradient, weight, workspace, rows, in_dim, out_dim, CUDA_R_16F, CUDA_R_32F, .{}, .dense_input_gradient, null);
    }

    pub fn matmulF16WeightBiasF32Out(self: *CublasLt, ctx: *context_mod.CudaContext, dst: buffer_mod.DeviceBuffer, input: buffer_mod.DeviceBuffer, weight: buffer_mod.DeviceBuffer, bias: buffer_mod.DeviceBuffer, workspace: buffer_mod.DeviceBuffer, rows: usize, in_dim: usize, out_dim: usize) Error!void {
        _ = try self.matmulWeightOut(ctx, dst, input, weight, workspace, rows, in_dim, out_dim, CUDA_R_16F, CUDA_R_32F, .{}, .dense_bias, bias);
    }

    fn matmulWeightOut(
        self: *CublasLt,
        ctx: *context_mod.CudaContext,
        dst: buffer_mod.DeviceBuffer,
        input: buffer_mod.DeviceBuffer,
        weight: buffer_mod.DeviceBuffer,
        workspace: buffer_mod.DeviceBuffer,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
        input_type: c_int,
        output_type: c_int,
        tuning: MatmulTuning,
        kind: TensorCorePlanKind,
        bias: ?buffer_mod.DeviceBuffer,
    ) Error!MatmulSelection {
        return self.matmulWeightOutResidual(ctx, dst, input, weight, workspace, rows, in_dim, out_dim, input_type, output_type, tuning, kind, bias, null);
    }

    /// F32 accumulation/output plus an independent F32 residual. This uses the
    /// existing dense plan with beta=1; the residual is never overwritten.
    pub fn matmulBf16WeightResidualF32Out(self: *CublasLt, ctx: *context_mod.CudaContext, dst: buffer_mod.DeviceBuffer, input: buffer_mod.DeviceBuffer, weight: buffer_mod.DeviceBuffer, residual: buffer_mod.DeviceBuffer, workspace: buffer_mod.DeviceBuffer, rows: usize, in_dim: usize, out_dim: usize) Error!void {
        _ = try self.matmulWeightOutResidual(ctx, dst, input, weight, workspace, rows, in_dim, out_dim, CUDA_R_16BF, CUDA_R_32F, .{}, .dense, null, residual);
    }

    pub fn matmulF16WeightResidualF32Out(self: *CublasLt, ctx: *context_mod.CudaContext, dst: buffer_mod.DeviceBuffer, input: buffer_mod.DeviceBuffer, weight: buffer_mod.DeviceBuffer, residual: buffer_mod.DeviceBuffer, workspace: buffer_mod.DeviceBuffer, rows: usize, in_dim: usize, out_dim: usize) Error!void {
        _ = try self.matmulWeightOutResidual(ctx, dst, input, weight, workspace, rows, in_dim, out_dim, CUDA_R_16F, CUDA_R_32F, .{}, .dense, null, residual);
    }

    fn matmulWeightOutResidual(
        self: *CublasLt,
        ctx: *context_mod.CudaContext,
        dst: buffer_mod.DeviceBuffer,
        input: buffer_mod.DeviceBuffer,
        weight: buffer_mod.DeviceBuffer,
        workspace: buffer_mod.DeviceBuffer,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
        input_type: c_int,
        output_type: c_int,
        tuning: MatmulTuning,
        kind: TensorCorePlanKind,
        bias: ?buffer_mod.DeviceBuffer,
        residual: ?buffer_mod.DeviceBuffer,
    ) Error!MatmulSelection {
        return self.matmulWeightOutResidualScopedBias(ctx, dst, input, weight, workspace, rows, in_dim, out_dim, input_type, output_type, tuning, kind, bias, residual, false);
    }

    fn matmulWeightOutResidualScopedBias(
        self: *CublasLt,
        ctx: *context_mod.CudaContext,
        dst: buffer_mod.DeviceBuffer,
        input: buffer_mod.DeviceBuffer,
        weight: buffer_mod.DeviceBuffer,
        workspace: buffer_mod.DeviceBuffer,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
        input_type: c_int,
        output_type: c_int,
        tuning: MatmulTuning,
        kind: TensorCorePlanKind,
        bias: ?buffer_mod.DeviceBuffer,
        residual: ?buffer_mod.DeviceBuffer,
        scoped_bias: bool,
    ) Error!MatmulSelection {
        const canonical_decode = input_type == CUDA_R_16F and self.canonicalDecodeRows(kind, input_type, output_type, 1, rows, in_dim, out_dim, tuning) != 0;
        // Count the entire invocation's failure, including validation, capture
        // misses, descriptor/probe discovery and a rejected actual submission.
        // Nested descriptor-only probes do not represent another invocation.
        errdefer if (canonical_decode) {
            self.canonical_f16_declines += 1;
        };
        if (residual != null and (tuning.enabled or bias != null or kind != .dense or (input_type != CUDA_R_16BF and input_type != CUDA_R_16F) or output_type != CUDA_R_32F)) return error.CublasLtUnsupported;
        if (bias != null) {
            if ((input_type != CUDA_R_32F and input_type != CUDA_R_16F and input_type != CUDA_R_16BF) or (output_type != CUDA_R_32F and !(input_type == CUDA_R_16BF and output_type == CUDA_R_16BF)) or (tuning.enabled and input_type != CUDA_R_16BF)) return error.CublasLtUnsupported;
            spinLock(&self.bias_submission_mutex);
        }
        defer if (bias != null) self.bias_submission_mutex.unlock();
        try self.validateContext(ctx);
        if (rows == 0 or in_dim == 0 or out_dim == 0) return .heuristic;
        const invocation = TensorCoreInvocation{
            .dst = dst,
            .input = input,
            .weight = weight,
            .workspace = workspace,
            .bias = bias,
        };
        try validateWeightOutInvocation(kind, input_type, output_type, rows, in_dim, out_dim, invocation, residual);
        if (self.training_classic_bf16) |schedule| {
            if (kind == .dense and input_type == CUDA_R_16BF and output_type == CUDA_R_16BF and bias == null and residual == null) {
                schedule.blas.linearBf16(ctx.stream, @ptrFromInt(dst.ptr), @ptrFromInt(input.ptr), @ptrFromInt(weight.ptr), rows, in_dim, out_dim, schedule.arithmetic, @ptrFromInt(schedule.workspace.ptr), schedule.workspace.len, ctx.info.compute_major, .{}) catch return error.CublasLtError;
                return .heuristic;
            }
        }
        var plan_lease = try self.tensorCorePlanFor(kind, input_type, output_type, 1, rows, in_dim, out_dim, workspace.len, tuning, ctx, invocation, false);
        defer plan_lease.deinit(self);
        const plan = plan_lease.plan;
        try checkRawBytes(workspace, plan.workspace_size);
        const binding: ?BorrowedBiasBinding = if (scoped_bias and bias != null) try BorrowedBiasBinding.bind(self, plan.op_desc, bias.?, output_type) else null;
        defer if (binding) |held| held.deinit();
        if (!scoped_bias) if (bias) |value| try self.setBias(plan.op_desc, value, output_type);

        try self.submitMatmulPlan(ctx, plan, invocation, residual);
        if (!plan_lease.publish(self) and tuning.normalized().enabled) {
            // A tuned request promises reusable measured inference. If cache
            // publication fails, drain the accepted launch before returning
            // an error so caller-owned buffers are no longer in flight.
            ctx.synchronize() catch {};
            return error.CublasLtUnsupported;
        }
        return plan.selection;
    }

    fn validateWeightOutInvocation(kind: TensorCorePlanKind, input_type: c_int, output_type: c_int, rows: usize, in_dim: usize, out_dim: usize, invocation: TensorCoreInvocation, residual: ?buffer_mod.DeviceBuffer) Error!void {
        const dst = invocation.dst;
        const input = invocation.input;
        const weight = invocation.weight;
        const workspace = invocation.workspace;
        const bias = invocation.bias;
        if (rows > std.math.maxInt(u32) or in_dim > std.math.maxInt(u32) or out_dim > std.math.maxInt(u32)) return error.CublasLtUnsupported;
        if (kind == .strided_batched) return error.CublasLtUnsupported;
        const input_cols = if (kind == .dense_input_gradient) out_dim else in_dim;
        const output_cols = if (kind == .dense_input_gradient) in_dim else out_dim;
        const element_bytes: usize = if (input_type == CUDA_R_32F) @sizeOf(f32) else @sizeOf(u16);
        const input_bytes = try checkedMatrixBytes(rows, input_cols, element_bytes);
        const weight_bytes = try checkedMatrixBytes(out_dim, in_dim, element_bytes);
        const dst_bytes = try checkedMatrixBytes(rows, output_cols, if (output_type == CUDA_R_32F) @sizeOf(f32) else @sizeOf(u16));
        try checkRawBytes(input, input_bytes);
        try checkRawBytes(weight, weight_bytes);
        try checkRawBytes(dst, dst_bytes);
        try requireDisjoint(dst, dst_bytes, input, input_bytes);
        try requireDisjoint(dst, dst_bytes, weight, weight_bytes);
        try requireDisjoint(workspace, workspace.len, input, input_bytes);
        try requireDisjoint(workspace, workspace.len, weight, weight_bytes);
        try requireDisjoint(workspace, workspace.len, dst, dst_bytes);
        if (bias) |value| {
            const bias_bytes = try checkedMatrixBytes(1, out_dim, if (output_type == CUDA_R_32F) @sizeOf(f32) else @sizeOf(u16));
            try checkRawBytes(value, bias_bytes);
            try requireDisjoint(dst, dst_bytes, value, bias_bytes);
            try requireDisjoint(workspace, workspace.len, value, bias_bytes);
        }

        if (residual) |value| {
            try checkRawBytes(value, dst_bytes);
            try requireDisjoint(dst, dst_bytes, value, dst_bytes);
            try requireDisjoint(workspace, workspace.len, value, dst_bytes);
        }

        try validateWorkspaceAlignment(workspace);
    }

    fn validateDenseInvocation(_: *const CublasLt, request: DenseRequest, invocation: TensorCoreInvocation, residual: ?buffer_mod.DeviceBuffer) Error!void {
        if (request.rows == 0 or request.in_dim == 0 or request.out_dim == 0 or request.with_bias != (invocation.bias != null) or
            (request.input_gradient and (request.with_bias or request.output_precision != .f32)) or
            (request.output_precision != .f32 and (request.output_precision != .bf16 or request.precision != .bf16))) return error.CublasLtUnsupported;
        try validateWeightOutInvocation(request.kind(), request.precision.native(), request.output_precision.native(), request.rows, request.in_dim, request.out_dim, invocation, residual);
    }

    inline fn submitMatmulPlan(self: *CublasLt, ctx: *context_mod.CudaContext, plan: TensorCorePlan, invocation: TensorCoreInvocation, residual: ?buffer_mod.DeviceBuffer) Error!void {
        const dst = invocation.dst;
        const input = invocation.input;
        const weight = invocation.weight;
        const workspace = invocation.workspace;
        var alpha: f32 = 1.0;
        var beta: f32 = if (residual != null) 1.0 else 0.0;
        const workspace_ptr: ?*anyopaque = if (workspace.ptr != 0 and plan.workspace_size > 0)
            try devicePointer(workspace.ptr)
        else
            null;
        ctx.makeCurrent() catch return error.CublasLtError;
        const submit_status = self.fns.cublasLtMatmul(
            self.handle,
            plan.op_desc,
            &alpha,
            try devicePointer(weight.ptr),
            plan.a_desc,
            try devicePointer(input.ptr),
            plan.b_desc,
            &beta,
            try devicePointer(if (residual) |value| value.ptr else dst.ptr),
            plan.c_desc,
            try devicePointer(dst.ptr),
            plan.d_desc,
            &plan.algo,
            workspace_ptr,
            plan.workspace_size,
            ctx.stream,
        );
        self.check(submit_status) catch |err| {
            ctx.synchronize() catch {};
            return err;
        };
    }

    fn lightOnProjectionRows(rows: usize, in_dim: usize, out_dim: usize) u32 {
        if (rows == 0 or rows > 128) return 0;
        // Preserve the existing selected 0.8B GDN tile, including M128.
        if (in_dim == 1024 and out_dim == 6144 and rows >= 65) return 128;
        // Selected with cold weights on GB10; other projection shapes retain
        // the ordinary heuristic. These descriptors never add compute rows.
        const query: u32 = if (in_dim == 2560 and out_dim == 248320)
            16
        else if (in_dim == 1024 and out_dim == 6144 and rows >= 17 and rows <= 32)
            96
        else if (in_dim == 1024 and out_dim == 248320 and rows >= 33 and rows <= 64)
            32
        else
            0;
        return if (query == rows) 0 else query;
    }

    fn originalLightOnGdnProbe(key: TensorCorePlanKey) bool {
        return key.in_dim == 1024 and key.out_dim == 6144 and key.rows >= 65 and key.rows <= 128;
    }

    fn canonicalDecodeRows(self: *const CublasLt, kind: TensorCorePlanKind, input_type: c_int, output_type: c_int, batch_count: usize, rows: usize, in_dim: usize, out_dim: usize, tuning: MatmulTuning) u32 {
        if (memorillaF32Projection(self.memorilla_f32_prefill, kind, input_type, output_type, batch_count, rows, in_dim, out_dim, tuning) == .probe256) return 256;
        // Only the CPU heuristic descriptor changes. AlgoCheck validates the
        // original layouts, and launches still read/write exactly real rows.
        if (self.lighton_projection_profile == .sm121 and kind == .dense and input_type == CUDA_R_16BF and
            output_type == CUDA_R_32F and batch_count == 1 and !tuning.enabled) return lightOnProjectionRows(rows, in_dim, out_dim);
        return if (self.florence_canonical_f16_decode and input_type == CUDA_R_16F and output_type == CUDA_R_32F and
            (kind == .dense or kind == .dense_bias) and batch_count == 1 and rows >= 1 and rows <= 64 and !tuning.enabled) 32 else 0;
    }

    fn tensorCoreEvictionCandidate(self: *CublasLt) ?TensorCorePlanKey {
        var oldest: u64 = std.math.maxInt(u64);
        var victim: ?TensorCorePlanKey = null;
        var entries = self.tensor_core_plans.iterator();
        while (entries.next()) |entry| {
            const value = entry.value_ptr;
            if (value.borrowers != 0 or value.capture_pinned) continue;
            if (victim == null or value.last_used < oldest) {
                oldest = value.last_used;
                victim = entry.key_ptr.*;
            }
        }
        return victim;
    }

    fn borrowTensorCorePlan(self: *CublasLt, key: TensorCorePlanKey, capturing: bool) ?TensorCorePlanLease {
        const entry = self.tensor_core_plans.getPtr(key) orelse return null;
        self.plan_cache_clock +%= 1;
        entry.last_used = self.plan_cache_clock;
        entry.borrowers += 1;
        entry.capture_pinned = entry.capture_pinned or capturing;
        return .{ .plan = entry.plan, .owns_descriptors = false, .cached_key = key };
    }

    fn tensorCoreKey(self: *const CublasLt, kind: TensorCorePlanKind, input_type: c_int, output_type: c_int, batch_count: usize, rows: usize, in_dim: usize, out_dim: usize, workspace_bytes: usize, effective_tuning: MatmulTuning, invocation: TensorCoreInvocation) TensorCorePlanKey {
        return TensorCorePlanKey{
            .kind = kind,
            .input_type = input_type,
            .output_type = output_type,
            .batch_count = @intCast(batch_count),
            .rows = @intCast(rows),
            .in_dim = @intCast(in_dim),
            .out_dim = @intCast(out_dim),
            .workspace_bytes = workspace_bytes,
            // cublasLt's default heuristic preference assumes 256-byte
            // matrix alignment. Subviews are not guaranteed to satisfy that
            // contract, so make the actual A/B/C/D pointer alignments part of
            // both the preference and the cache identity.
            .alignment_a_bytes = cappedPointerAlignment(invocation.weight.ptr),
            .alignment_b_bytes = cappedPointerAlignment(invocation.input.ptr),
            .alignment_c_bytes = cappedPointerAlignment(invocation.dst.ptr),
            .alignment_d_bytes = @min(cappedPointerAlignment(invocation.dst.ptr), cappedPointerAlignment(if (invocation.bias) |value| value.ptr else invocation.dst.ptr)),
            .tuning_fingerprint = effective_tuning.fingerprint(),
            .canonical_rows = self.canonicalDecodeRows(kind, input_type, output_type, batch_count, rows, in_dim, out_dim, effective_tuning),
            .bf16_compute_type_reduction = effective_tuning.bf16_compute_type_reduction and output_type == CUDA_R_16BF,
            .allow_tf32 = effective_tuning.allow_tf32,
        };
    }

    fn createTensorCoreDescriptors(self: *CublasLt, key: TensorCorePlanKey, invocation: TensorCoreInvocation) Error!TensorCorePlan {
        return self.createTensorCoreDescriptorsFacts(key, invocation.bias, false);
    }

    fn createTensorCoreDescriptorsFacts(self: *CublasLt, key: TensorCorePlanKey, bias: ?buffer_mod.DeviceBuffer, comptime cold: bool) Error!TensorCorePlan {
        var plan = TensorCorePlan{
            .algo = undefined,
            .workspace_size = 0,
            .op_desc = null,
            .a_desc = null,
            .b_desc = null,
            .c_desc = null,
            .d_desc = null,
            .selection = .heuristic,
        };
        errdefer self.destroyTensorCorePlan(plan);

        if (key.allow_tf32 and (key.kind != .dense or key.input_type != CUDA_R_32F or key.output_type != CUDA_R_32F)) return error.CublasLtUnsupported;
        const compute_type = if (key.allow_tf32) CUBLAS_COMPUTE_32F_FAST_TF32 else CUBLAS_COMPUTE_32F;
        try self.checkDiscovery(self.fns.cublasLtMatmulDescCreate(&plan.op_desc, compute_type, CUDA_R_32F), cold);
        var transa: c_int = undefined;
        var transb: c_int = undefined;
        switch (key.kind) {
            .dense, .training_projection, .dense_bias => {
                transa = CUBLAS_OP_T;
                transb = CUBLAS_OP_N;
                try self.checkDiscovery(self.fns.cublasLtMatrixLayoutCreate(&plan.a_desc, key.input_type, key.in_dim, key.out_dim, key.in_dim), cold);
                try self.checkDiscovery(self.fns.cublasLtMatrixLayoutCreate(&plan.b_desc, key.input_type, key.in_dim, key.rows, key.in_dim), cold);
            },
            .dense_input_gradient => {
                // Row-major W[out, in] is column-major [in, out] in-place;
                // row-major dY[rows, out] is column-major [out, rows]. Their
                // ordinary column-major product is the row-major dX result.
                transa = CUBLAS_OP_N;
                transb = CUBLAS_OP_N;
                try self.checkDiscovery(self.fns.cublasLtMatrixLayoutCreate(&plan.a_desc, key.input_type, key.in_dim, key.out_dim, key.in_dim), cold);
                try self.checkDiscovery(self.fns.cublasLtMatrixLayoutCreate(&plan.b_desc, key.input_type, key.out_dim, key.rows, key.out_dim), cold);
            },
            .strided_batched => {
                if (key.batch_count > std.math.maxInt(i32)) return error.CublasLtUnsupported;
                transa = CUBLAS_OP_N;
                transb = CUBLAS_OP_T;
                try self.checkDiscovery(self.fns.cublasLtMatrixLayoutCreate(&plan.a_desc, key.input_type, key.out_dim, key.in_dim, key.in_dim), cold);
                try self.checkDiscovery(self.fns.cublasLtMatrixLayoutCreate(&plan.b_desc, key.input_type, key.rows, key.in_dim, key.in_dim), cold);
            },
        }
        try self.checkDiscovery(self.fns.cublasLtMatmulDescSetAttribute(plan.op_desc, CUBLASLT_MATMUL_DESC_TRANSA, &transa, @sizeOf(c_int)), cold);
        try self.checkDiscovery(self.fns.cublasLtMatmulDescSetAttribute(plan.op_desc, CUBLASLT_MATMUL_DESC_TRANSB, &transb, @sizeOf(c_int)), cold);
        const output_dim = if (key.kind == .dense_input_gradient) key.in_dim else key.out_dim;
        try self.checkDiscovery(self.fns.cublasLtMatrixLayoutCreate(&plan.c_desc, key.output_type, output_dim, key.rows, output_dim), cold);
        try self.checkDiscovery(self.fns.cublasLtMatrixLayoutCreate(&plan.d_desc, key.output_type, output_dim, key.rows, output_dim), cold);
        if (key.kind == .dense_bias) try self.setBiasFacts(plan.op_desc, bias orelse return error.CublasLtUnsupported, key.output_type, cold);

        if (key.kind == .strided_batched) {
            var row_order = CUBLASLT_ORDER_ROW;
            try self.checkDiscovery(self.fns.cublasLtMatrixLayoutSetAttribute(plan.a_desc, CUBLASLT_MATRIX_LAYOUT_ORDER, &row_order, @sizeOf(c_int)), cold);
            try self.checkDiscovery(self.fns.cublasLtMatrixLayoutSetAttribute(plan.b_desc, CUBLASLT_MATRIX_LAYOUT_ORDER, &row_order, @sizeOf(c_int)), cold);
            const batch_i32: i32 = @intCast(key.batch_count);
            const weight_stride = try checkedI64Product(key.out_dim, key.in_dim);
            const input_stride = try checkedI64Product(key.rows, key.in_dim);
            const output_stride = try checkedI64Product(key.rows, key.out_dim);
            try self.configureStridedBatch(plan.a_desc, batch_i32, weight_stride);
            try self.configureStridedBatch(plan.b_desc, batch_i32, input_stride);
            try self.configureStridedBatch(plan.c_desc, batch_i32, output_stride);
            try self.configureStridedBatch(plan.d_desc, batch_i32, output_stride);
        }

        return plan;
    }

    /// A vendor algorithm and its descriptors owned by one prepared frame.
    /// Cache eviction cannot retire these descriptors; backend lifetime is
    /// retained by the containing executable/frame, never by a process cache.
    pub const PreparedDense = struct {
        owner: *CublasLt,
        plan: TensorCorePlan,
        key: TensorCorePlanKey,
        tuning: MatmulTuning,
        precision: DensePrecision,
        with_bias: bool,

        pub fn deinitChecked(self: *PreparedDense) Error!void {
            try self.owner.destroyTensorCorePlanChecked(&self.plan);
            self.* = undefined;
        }
        pub fn deinit(self: *PreparedDense) void {
            self.deinitChecked() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        }

        /// Binding validation is metadata-only and precedes submission. The
        /// selected physical precision, geometry, alignment and workspace
        /// remain exact; a mismatch cannot silently discover another plan.
        pub fn validate(self: *const PreparedDense, invocation: TensorCoreInvocation) Error!void {
            const specification = self.request();
            _ = try self.owner.validateDenseInvocation(specification, invocation, null);
            const actual = self.owner.tensorCoreKey(
                if (self.with_bias) .dense_bias else .dense,
                self.precision.native(),
                self.key.output_type,
                1,
                self.key.rows,
                self.key.in_dim,
                self.key.out_dim,
                invocation.workspace.len,
                self.tuning,
                invocation,
            );
            if (!std.meta.eql(self.key, actual)) return error.CublasLtUnsupported;
        }

        fn request(self: *const PreparedDense) DenseRequest {
            return .{ .precision = self.precision, .output_precision = if (self.key.output_type == CUDA_R_16BF) .bf16 else .f32, .rows = self.key.rows, .in_dim = self.key.in_dim, .out_dim = self.key.out_dim, .with_bias = self.with_bias, .tuning = self.tuning };
        }

        pub fn submit(self: *PreparedDense, ctx: *context_mod.CudaContext, invocation: TensorCoreInvocation) Error!MatmulSelection {
            try self.validate(invocation);
            try self.owner.validateContext(ctx);
            if (invocation.bias) |bias| try self.owner.setBias(self.plan.op_desc, bias, CUDA_R_32F);
            try self.owner.submitMatmulPlan(ctx, self.plan, invocation, null);
            return self.plan.selection;
        }
    };

    pub const DensePrecision = enum {
        f32,
        f16,
        bf16,
        fn native(self: DensePrecision) c_int {
            return switch (self) {
                .f32 => CUDA_R_32F,
                .f16 => CUDA_R_16F,
                .bf16 => CUDA_R_16BF,
            };
        }
    };
    pub const DenseRequest = struct {
        precision: DensePrecision,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
        with_bias: bool = false,
        tuning: MatmulTuning = .{},
        output_precision: DensePrecision = .f32,
        input_gradient: bool = false,
        fn kind(self: DenseRequest) TensorCorePlanKind {
            return if (self.input_gradient) .dense_input_gradient else if (self.with_bias) .dense_bias else .dense;
        }
    };

    /// Exact immutable layout/alignment facts for cold SDK metadata discovery.
    /// No pointer, allocation, staging, numerical probe or stream submission is
    /// permitted here. Fused pointer-bearing epilogues remain bound-only.
    pub const DenseLayout = struct {
        request: DenseRequest,
        workspace_bytes: usize,
        alignments: [4]u32 = @splat(256), // A(weight), B(input), C/D(output)
        fn key(self: DenseLayout, owner: *const CublasLt) Error!TensorCorePlanKey {
            const r = self.request;
            if (r.with_bias or r.input_gradient or (r.output_precision != .f32 and (r.output_precision != .bf16 or r.precision != .bf16)) or r.rows == 0 or r.in_dim == 0 or r.out_dim == 0 or r.rows > std.math.maxInt(u32) or r.in_dim > std.math.maxInt(u32) or r.out_dim > std.math.maxInt(u32)) return error.CublasLtUnsupported;
            const element_bytes: usize = if (r.precision == .f32) 4 else 2;
            _ = try checkedMatrixBytes(r.rows, r.in_dim, element_bytes);
            _ = try checkedMatrixBytes(r.out_dim, r.in_dim, element_bytes);
            _ = try checkedMatrixBytes(r.rows, r.out_dim, if (r.output_precision == .f32) 4 else 2);
            for (self.alignments) |alignment| if (alignment == 0 or alignment > 256 or !std.math.isPowerOfTwo(alignment)) return error.CublasLtUnsupported;
            const tuning = r.tuning.normalized();
            return .{
                .kind = .dense,
                .input_type = r.precision.native(),
                .output_type = r.output_precision.native(),
                .batch_count = 1,
                .rows = @intCast(r.rows),
                .in_dim = @intCast(r.in_dim),
                .out_dim = @intCast(r.out_dim),
                .workspace_bytes = self.workspace_bytes,
                .alignment_a_bytes = self.alignments[0],
                .alignment_b_bytes = self.alignments[1],
                .alignment_c_bytes = self.alignments[2],
                .alignment_d_bytes = self.alignments[3],
                .tuning_fingerprint = tuning.fingerprint(),
                .canonical_rows = owner.canonicalDecodeRows(.dense, r.precision.native(), r.output_precision.native(), 1, r.rows, r.in_dim, r.out_dim, tuning),
                .bf16_compute_type_reduction = tuning.bf16_compute_type_reduction and r.output_precision == .bf16,
                .allow_tf32 = tuning.allow_tf32,
            };
        }
    };
    /// Algorithms are copied by value in the existing cache/clone protocol.
    /// This recipe owns no SDK object/buffer/model/Io/allocator. Only a later
    /// bound PreparedDense owns descriptors through its actual frame/capture.
    pub const DenseRecipe = struct {
        // Borrowed identity only; the containing route/program retains its
        // actual compute/library lifetime, as for PreparedDense today.
        owner: *CublasLt,
        key: TensorCorePlanKey,
        algo: MatmulAlgo,
        workspace_size: usize,
        selection: MatmulSelection,
        precision: DensePrecision,
        tuning: MatmulTuning,
        pub fn matchesLayout(self: *const DenseRecipe, layout: DenseLayout) bool {
            const current = layout.key(self.owner) catch return false;
            return self.precision == layout.request.precision and std.meta.eql(current, self.key);
        }
        pub fn validate(self: *const DenseRecipe, invocation: TensorCoreInvocation) Error!void {
            const prepared = PreparedDense{ .owner = self.owner, .plan = undefined, .key = self.key, .tuning = self.tuning, .precision = self.precision, .with_bias = false };
            try prepared.validate(invocation);
            try checkRawBytes(invocation.workspace, self.workspace_size);
        }
    };
    /// Metadata-only readiness for an unchanged eager invocation. This does
    /// not create SDK descriptors, probe algorithms or reserve a cache slot.
    /// The model execution owner excludes other plan-cache users between its
    /// complete preflight and the original eager projection sequence.
    pub fn hasDenseLayout(self: *CublasLt, layout: DenseLayout) bool {
        const key = layout.key(self) catch return false;
        spinLock(&self.tensor_core_plans_mutex);
        defer self.tensor_core_plans_mutex.unlock();
        return !self.plan_cache_cleanup_pending and self.tensor_core_plans.contains(key);
    }

    pub fn prepareDenseLayout(self: *CublasLt, ctx: *context_mod.CudaContext, layout: DenseLayout) Error!DenseRecipe {
        const key = try layout.key(self); // Refuse malformed declarations before SDK.
        try self.validateContext(ctx);
        if (ctx.streamCaptureActive() catch return error.CublasLtError) return error.CublasLtUnsupported;
        spinLock(&self.tensor_core_plans_mutex);
        if (self.plan_cache_cleanup_pending) {
            self.tensor_core_plans_mutex.unlock();
            return error.CublasLtError;
        }
        const cached = if (self.tensor_core_plans.get(key)) |entry| entry.plan else null;
        self.tensor_core_plans_mutex.unlock();
        const tuning = layout.request.tuning.normalized();
        if (cached) |plan| return .{ .owner = self, .key = key, .algo = plan.algo, .workspace_size = plan.workspace_size, .selection = plan.selection, .precision = layout.request.precision, .tuning = tuning };
        // A cold tuned miss needs real admitted probe buffers. Preserve its
        // ordinary compatibility path rather than downgrade or invent data.
        if (tuning.enabled) return error.CublasLtUnsupported;
        const plan = try self.createTensorCorePlanFacts(key, tuning, ctx, null, true);
        defer self.destroyTensorCorePlan(plan);
        return .{ .owner = self, .key = key, .algo = plan.algo, .workspace_size = plan.workspace_size, .selection = plan.selection, .precision = layout.request.precision, .tuning = tuning };
    }
    pub fn bindDenseRecipe(self: *CublasLt, ctx: *context_mod.CudaContext, recipe: *const DenseRecipe, invocation: TensorCoreInvocation) Error!PreparedDense {
        if (recipe.owner != self) return error.CublasLtUnsupported;
        try recipe.validate(invocation); // Exact binding before any SDK mutation.
        try self.validateContext(ctx);
        if (ctx.streamCaptureActive() catch return error.CublasLtError) return error.CublasLtUnsupported;
        var plan = try self.createTensorCoreDescriptors(recipe.key, invocation);
        plan.algo = recipe.algo;
        plan.workspace_size = recipe.workspace_size;
        plan.selection = recipe.selection;
        return .{ .owner = self, .key = recipe.key, .plan = plan, .tuning = recipe.tuning, .precision = recipe.precision, .with_bias = false };
    }

    /// Prepare after assigned storage exists and before recording a graph.
    /// Algorithm probes use only the caller's declared unpublished output
    /// and workspace. Reuse a cached algorithm by value, with new independently
    /// owned descriptors; no pointer into an evictable cache escapes.
    pub fn prepareDense(self: *CublasLt, ctx: *context_mod.CudaContext, request: DenseRequest, invocation: TensorCoreInvocation) Error!PreparedDense {
        if (request.input_gradient or request.output_precision != .f32) return error.CublasLtUnsupported;
        try self.validateContext(ctx);
        if (ctx.streamCaptureActive() catch return error.CublasLtUnsupported) return error.CublasLtUnsupported;
        _ = try self.validateDenseInvocation(request, invocation, null);
        const tuning = request.tuning.normalized();
        const key = self.tensorCoreKey(if (request.with_bias) .dense_bias else .dense, request.precision.native(), CUDA_R_32F, 1, request.rows, request.in_dim, request.out_dim, invocation.workspace.len, tuning, invocation);
        if (tuning.enabled) lockYielding(&self.tensor_core_tuning_mutex);
        defer if (tuning.enabled) self.tensor_core_tuning_mutex.unlock();
        spinLock(&self.tensor_core_plans_mutex);
        if (self.plan_cache_cleanup_pending) {
            self.tensor_core_plans_mutex.unlock();
            return error.CublasLtError;
        }
        const cached = if (self.tensor_core_plans.get(key)) |entry| entry.plan else null;
        self.tensor_core_plans_mutex.unlock();
        const plan = if (cached) |selected|
            try self.cloneTensorCorePlan(key, invocation, selected)
        else
            try self.createTensorCorePlan(key, tuning, ctx, invocation);
        errdefer self.destroyTensorCorePlan(plan);
        try checkRawBytes(invocation.workspace, plan.workspace_size);
        return .{ .owner = self, .plan = plan, .key = key, .tuning = tuning, .precision = request.precision, .with_bias = request.with_bias };
    }

    fn cloneTensorCorePlan(self: *CublasLt, key: TensorCorePlanKey, invocation: TensorCoreInvocation, selected: TensorCorePlan) Error!TensorCorePlan {
        var owned = try self.createTensorCoreDescriptors(key, invocation);
        owned.algo = selected.algo;
        owned.workspace_size = selected.workspace_size;
        owned.selection = selected.selection;
        return owned;
    }

    /// Synchronous borrowed binding. All owned descriptors are held through
    /// submission; no plan-map pointer or caller buffer ownership escapes.
    /// Unlike tuned preparation this entry never submits numerical probes.
    // Compatibility names for the original dense projection API.
    pub const DenseDispatch = MatmulDispatch;
    pub const UntunedDenseDispatch = MatmulDispatch;
    pub const MatmulDispatch = struct {
        owner: *CublasLt,
        lease: TensorCorePlanLease,
        invocation: TensorCoreInvocation,
        canonical_decode: bool,
        submitted: bool = false,
        output_type: c_int = CUDA_R_32F,
        tuning: MatmulTuning = .{},
        tuning_fallback: bool = false,

        pub fn deinit(self: *MatmulDispatch) void {
            self.lease.deinit(self.owner);
            self.* = undefined;
        }
        pub fn submit(self: *MatmulDispatch, ctx: *context_mod.CudaContext) Error!void {
            _ = try self.submitSelection(ctx);
        }
        pub fn submitSelection(self: *MatmulDispatch, ctx: *context_mod.CudaContext) Error!MatmulSelection {
            if (self.submitted) return error.CublasLtUnsupported;
            self.submitted = true;
            errdefer if (self.canonical_decode) {
                self.owner.canonical_f16_declines += 1;
            };
            try self.owner.validateContextIdentity(ctx);
            var tuning_locked = false;
            defer if (tuning_locked) self.owner.tensor_core_tuning_mutex.unlock();
            errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
            if (self.lease.deferred_tuning) |metadata| {
                lockYielding(&self.owner.tensor_core_tuning_mutex);
                tuning_locked = true;
                spinLock(&self.owner.tensor_core_plans_mutex);
                if (self.owner.plan_cache_cleanup_pending) {
                    self.owner.tensor_core_plans_mutex.unlock();
                    return error.CublasLtError;
                }
                const cached = self.owner.borrowTensorCorePlan(metadata.key, false);
                self.owner.tensor_core_plans_mutex.unlock();
                if (cached) |lease| {
                    self.owner.destroyTensorCorePlan(self.lease.plan);
                    self.lease.plan = lease.plan;
                    self.lease.owns_descriptors = false;
                    self.lease.pending_key = null;
                    self.lease.cached_key = lease.cached_key;
                } else {
                    self.lease.plan = self.owner.finishTensorCorePlanFacts(metadata.key, self.tuning, ctx, self.invocation, &metadata.candidates, true) catch |err| fallback: {
                        if (err != error.CublasLtTuningInsufficientCandidates) return err;
                        // Preserve the existing ordinary vendor compatibility
                        // choice, but its exact metadata already precedes math.
                        ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
                        self.owner.destroyTensorCorePlan(self.lease.plan);
                        const baseline = metadata.baseline;
                        metadata.baseline = .{ .plan = undefined, .owns_descriptors = false };
                        self.lease.owns_descriptors = baseline.owns_descriptors;
                        self.lease.pending_key = baseline.pending_key;
                        self.lease.cached_key = baseline.cached_key;
                        self.tuning_fallback = true;
                        break :fallback baseline.plan;
                    };
                }
            }
            if (self.invocation.bias != null) spinLock(&self.owner.bias_submission_mutex);
            defer if (self.invocation.bias != null) self.owner.bias_submission_mutex.unlock();
            errdefer ctx.synchronize() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
            if (self.invocation.bias) |bias| try self.owner.setBias(self.lease.plan.op_desc, bias, self.output_type);
            try self.owner.submitMatmulPlan(ctx, self.lease.plan, self.invocation, null);
            if (!self.lease.publish(self.owner) and self.tuning.enabled and !self.tuning_fallback) return error.CublasLtUnsupported;
            return self.lease.plan.selection;
        }
    };

    /// Validate real unpublished storage and discover its exact untuned plan
    /// before any activation conversion or first member of a grouped matmul.
    /// Unsupported is a metadata-only decline; other SDK errors are fatal.
    pub fn preflightUntunedDense(self: *CublasLt, ctx: *context_mod.CudaContext, request: DenseRequest, invocation: TensorCoreInvocation) Error!UntunedDenseDispatch {
        if (request.tuning.enabled) return error.CublasLtUnsupported;
        return self.preflightDense(ctx, request, invocation);
    }

    pub fn preflightDense(self: *CublasLt, ctx: *context_mod.CudaContext, request: DenseRequest, invocation: TensorCoreInvocation) Error!MatmulDispatch {
        if (request.with_bias and request.tuning.enabled) return error.CublasLtUnsupported;
        const canonical_decode = request.precision == .f16 and self.canonicalDecodeRows(request.kind(), CUDA_R_16F, CUDA_R_32F, 1, request.rows, request.in_dim, request.out_dim, .{}) != 0;
        errdefer if (canonical_decode) {
            self.canonical_f16_declines += 1;
        };
        try self.validateDenseInvocation(request, invocation, null);
        try self.validateContext(ctx);
        var lease = try self.tensorCorePlanFor(request.kind(), request.precision.native(), request.output_precision.native(), 1, request.rows, request.in_dim, request.out_dim, invocation.workspace.len, request.tuning, ctx, invocation, true);
        errdefer lease.deinit(self);
        try checkRawBytes(invocation.workspace, lease.plan.workspace_size);
        return .{ .owner = self, .lease = lease, .invocation = invocation, .canonical_decode = canonical_decode, .output_type = request.output_precision.native(), .tuning = request.tuning.normalized() };
    }

    /// Borrow one cache lease for a sequence of independent dense projections.
    /// Weight and output addresses may change, but every binding must retain
    /// the exact layout, alignment and workspace of the first invocation.
    pub const DenseSeries = struct {
        owner: *CublasLt,
        lease: TensorCorePlanLease,
        key: TensorCorePlanKey,
        precision: DensePrecision,

        pub fn deinit(self: *DenseSeries) void {
            self.lease.deinit(self.owner);
            self.* = undefined;
        }

        pub fn submit(self: *DenseSeries, ctx: *context_mod.CudaContext, invocation: TensorCoreInvocation) Error!void {
            // The lease owns the descriptors. Use the prepared path's exact
            // binding checks without cloning descriptors or probing again.
            var binding = PreparedDense{ .owner = self.owner, .plan = self.lease.plan, .key = self.key, .precision = self.precision, .tuning = .{}, .with_bias = false };
            _ = try binding.submit(ctx, invocation);
            _ = self.lease.publish(self.owner);
        }
    };

    pub fn borrowDenseSeries(self: *CublasLt, ctx: *context_mod.CudaContext, request: DenseRequest, first: TensorCoreInvocation) Error!DenseSeries {
        if (request.with_bias or request.input_gradient or !std.meta.eql(request.tuning, MatmulTuning{})) return error.CublasLtUnsupported;
        const dispatch = try self.preflightUntunedDense(ctx, request, first);
        const key = self.tensorCoreKey(.dense, request.precision.native(), request.output_precision.native(), 1, request.rows, request.in_dim, request.out_dim, first.workspace.len, .{}, first);
        return .{ .owner = self, .lease = dispatch.lease, .key = key, .precision = request.precision };
    }

    const DeferredTuning = struct {
        allocator: std.mem.Allocator,
        candidates: TensorCoreCandidates,
        key: TensorCorePlanKey,
        baseline: TensorCorePlanLease,
    };

    fn tensorCorePlanFor(
        self: *CublasLt,
        kind: TensorCorePlanKind,
        input_type: c_int,
        output_type: c_int,
        batch_count: usize,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
        workspace_bytes: usize,
        tuning: MatmulTuning,
        ctx: *context_mod.CudaContext,
        invocation: TensorCoreInvocation,
        comptime metadata_only: bool,
    ) Error!TensorCorePlanLease {
        if (batch_count == 0 or batch_count > std.math.maxInt(u32)) return error.CublasLtUnsupported;
        if (rows == 0 or rows > std.math.maxInt(u32) or in_dim == 0 or in_dim > std.math.maxInt(u32) or out_dim == 0 or out_dim > std.math.maxInt(u32)) return error.CublasLtUnsupported;
        const effective_tuning = tuning.normalized();
        const key = self.tensorCoreKey(kind, input_type, output_type, batch_count, rows, in_dim, out_dim, workspace_bytes, effective_tuning, invocation);
        if (key.canonical_rows != 0) {
            if (key.input_type == CUDA_R_32F) {
                self.memorilla_f32_probe_calls += 1;
            } else if (key.input_type == CUDA_R_16BF) {
                if (originalLightOnGdnProbe(key)) self.canonical_gdn_calls += 1 else self.lighton_projection_probe_calls += 1;
            } else self.canonical_f16_calls += 1;
        }

        // Authoritative capture state also protects cached hits: a graph may
        // retain this plan long after its host lease has been released.
        const capturing = ctx.streamCaptureActive() catch return error.CublasLtUnsupported;
        spinLock(&self.tensor_core_plans_mutex);
        if (self.plan_cache_cleanup_pending) {
            self.tensor_core_plans_mutex.unlock();
            return error.CublasLtError;
        }
        const cached_plan = self.borrowTensorCorePlan(key, capturing);
        if (cached_plan != null) self.plan_cache_hits += 1 else self.plan_cache_misses += 1;
        self.tensor_core_plans_mutex.unlock();
        if (cached_plan) |lease| return lease;

        // Discovery and descriptor creation remain forbidden during capture.
        // A plan frame that missed fails instead of keeping the caller's
        // fallback kernel (`plan_frame.zig`): its segment runs uncaptured,
        // where the plan is found.
        if (capturing) {
            _ = @atomicRmw(usize, &self.capture_plan_misses, .Add, 1, .monotonic);
            return error.CublasLtUnsupported;
        }

        // An enabled tuning request is useful only when its result can be
        // cached. Otherwise every invocation would repeat synchronous timing.
        if (effective_tuning.enabled and self.allocator == null) return error.CublasLtUnsupported;
        var owns_tuning_mutex = false;
        if (effective_tuning.enabled) {
            lockYielding(&self.tensor_core_tuning_mutex);
            owns_tuning_mutex = true;
        }
        errdefer if (owns_tuning_mutex) self.tensor_core_tuning_mutex.unlock();

        spinLock(&self.tensor_core_plans_mutex);
        if (self.plan_cache_cleanup_pending) {
            self.tensor_core_plans_mutex.unlock();
            return error.CublasLtError;
        }
        const cached_after_tuning_wait = self.borrowTensorCorePlan(key, false);
        const cache_has_capacity = self.tensor_core_plans.count() < self.plan_cache_capacity or self.tensorCoreEvictionCandidate() != null;
        self.tensor_core_plans_mutex.unlock();
        if (cached_after_tuning_wait) |lease| {
            if (owns_tuning_mutex) self.tensor_core_tuning_mutex.unlock();
            return lease;
        }
        if (effective_tuning.enabled and !cache_has_capacity) return error.CublasLtUnsupported;

        if (metadata_only and effective_tuning.enabled) {
            const candidates = try self.discoverTensorCorePlanFacts(key, effective_tuning, ctx, invocation, true);
            errdefer self.destroyTensorCorePlan(candidates.plan);
            var baseline = try self.tensorCorePlanFor(kind, input_type, output_type, batch_count, rows, in_dim, out_dim, workspace_bytes, effective_tuning.withoutTiming(), ctx, invocation, true);
            errdefer baseline.deinit(self);
            const allocator = self.allocator orelse return error.CublasLtUnsupported;
            const metadata = try allocator.create(DeferredTuning);
            metadata.* = .{ .allocator = allocator, .candidates = candidates, .key = key, .baseline = baseline };
            if (owns_tuning_mutex) self.tensor_core_tuning_mutex.unlock();
            owns_tuning_mutex = false;
            return .{ .plan = candidates.plan, .owns_descriptors = true, .pending_key = key, .deferred_tuning = metadata };
        }
        const candidate = if (metadata_only)
            try self.createTensorCorePlanFacts(key, effective_tuning, ctx, invocation, true)
        else
            try self.createTensorCorePlan(key, effective_tuning, ctx, invocation);
        return .{
            .plan = candidate,
            .owns_descriptors = true,
            .pending_key = if (self.allocator != null) key else null,
            .owns_tuning_mutex = owns_tuning_mutex,
        };
    }

    fn createTensorCorePlan(
        self: *CublasLt,
        key: TensorCorePlanKey,
        tuning: MatmulTuning,
        ctx: *context_mod.CudaContext,
        invocation: TensorCoreInvocation,
    ) Error!TensorCorePlan {
        return self.createTensorCorePlanFacts(key, tuning, ctx, invocation, false);
    }

    fn createTensorCorePlanFacts(self: *CublasLt, key: TensorCorePlanKey, tuning: MatmulTuning, ctx: *context_mod.CudaContext, binding: ?TensorCoreInvocation, comptime cold: bool) Error!TensorCorePlan {
        if (cold and tuning.enabled) return error.CublasLtUnsupported;
        const discovered = try self.discoverTensorCorePlanFacts(key, tuning, ctx, binding, cold);
        errdefer self.destroyTensorCorePlan(discovered.plan);
        return self.finishTensorCorePlanFacts(key, tuning, ctx, binding, &discovered, false);
    }

    const TensorCoreCandidates = struct {
        plan: TensorCorePlan,
        heuristics: [maximum_matmul_heuristics]MatmulHeuristicResult,
        count: usize,
        fallback: usize,
    };
    fn discoverTensorCorePlanFacts(self: *CublasLt, key: TensorCorePlanKey, tuning: MatmulTuning, ctx: *context_mod.CudaContext, binding: ?TensorCoreInvocation, comptime cold: bool) Error!TensorCoreCandidates {
        const plan = try self.createTensorCoreDescriptorsFacts(key, if (binding) |value| value.bias else null, cold);
        errdefer self.destroyTensorCorePlan(plan);

        var pref: MatmulPreference = null;
        try self.checkDiscovery(self.fns.cublasLtMatmulPreferenceCreate(&pref), cold);
        defer _ = self.fns.cublasLtMatmulPreferenceDestroy(pref);
        var max_workspace = key.workspace_bytes;
        try self.checkDiscovery(self.fns.cublasLtMatmulPreferenceSetAttribute(pref, CUBLASLT_MATMUL_PREF_MAX_WORKSPACE_BYTES, &max_workspace, @sizeOf(usize)), cold);
        if (key.bf16_compute_type_reduction) {
            const reduction = CUBLASLT_REDUCTION_SCHEME_COMPUTE_TYPE;
            try self.checkDiscovery(self.fns.cublasLtMatmulPreferenceSetAttribute(pref, CUBLASLT_MATMUL_PREF_REDUCTION_SCHEME_MASK, &reduction, @sizeOf(u32)), cold);
        }
        var alignment_a = key.alignment_a_bytes;
        var alignment_b = key.alignment_b_bytes;
        var alignment_c = key.alignment_c_bytes;
        var alignment_d = key.alignment_d_bytes;
        try self.checkDiscovery(self.fns.cublasLtMatmulPreferenceSetAttribute(pref, CUBLASLT_MATMUL_PREF_MIN_ALIGNMENT_A_BYTES, &alignment_a, @sizeOf(u32)), cold);
        try self.checkDiscovery(self.fns.cublasLtMatmulPreferenceSetAttribute(pref, CUBLASLT_MATMUL_PREF_MIN_ALIGNMENT_B_BYTES, &alignment_b, @sizeOf(u32)), cold);
        try self.checkDiscovery(self.fns.cublasLtMatmulPreferenceSetAttribute(pref, CUBLASLT_MATMUL_PREF_MIN_ALIGNMENT_C_BYTES, &alignment_c, @sizeOf(u32)), cold);
        try self.checkDiscovery(self.fns.cublasLtMatmulPreferenceSetAttribute(pref, CUBLASLT_MATMUL_PREF_MIN_ALIGNMENT_D_BYTES, &alignment_d, @sizeOf(u32)), cold);

        var heuristics: [maximum_matmul_heuristics]MatmulHeuristicResult = undefined;
        var returned: c_int = 0;
        const lighton_probe = key.canonical_rows != 0 and key.input_type == CUDA_R_16BF;
        const memorilla_probe = key.canonical_rows != 0 and key.input_type == CUDA_R_32F and self.memorilla_f32_prefill;
        const projection_probe = lighton_probe or memorilla_probe;
        const memorilla_projection = memorillaF32Projection(self.memorilla_f32_prefill, key.kind, key.input_type, key.output_type, key.batch_count, key.rows, key.in_dim, key.out_dim, tuning);
        const training_plan = if ((key.kind == .dense_input_gradient or key.kind == .training_projection) and key.input_type == CUDA_R_16BF and key.output_type == CUDA_R_16BF)
            Bf16TrainingPlan.select(key.kind, key.rows, key.in_dim, key.out_dim) orelse return error.CublasLtUnsupported
        else
            null;
        const requested: c_int = if (training_plan != null) maximum_matmul_heuristics else if (tuning.enabled)
            @intCast(tuning.candidate_count)
        else if ((projection_probe and key.rows != key.canonical_rows) or memorilla_projection == .second_heuristic) 2 else 1;
        if (key.canonical_rows != 0 and key.rows != key.canonical_rows) {
            // Query only descriptors at the canonical row count. No probe
            // GEMM executes and no extra device storage is allocated. The
            // original invocation may have fewer rows than the probe layout.
            var probe_key = key;
            probe_key.rows = key.canonical_rows;
            probe_key.canonical_rows = 0;
            const probe = self.createTensorCorePlanFacts(probe_key, .{}, ctx, binding, cold) catch |err| {
                if (!projection_probe or err != error.CublasLtUnsupported) return err;
                // A library may decline the descriptor probe while supporting
                // the real shape. Preserve its ordinary cuBLAS route.
                var ordinary_key = key;
                ordinary_key.canonical_rows = 0;
                const ordinary = try self.discoverTensorCorePlanFacts(ordinary_key, tuning, ctx, binding, cold);
                self.destroyTensorCorePlan(plan);
                return ordinary;
            };
            defer self.destroyTensorCorePlan(probe);
            heuristics[0] = .{ .algo = probe.algo, .workspace_size = probe.workspace_size, .state = CUBLAS_STATUS_SUCCESS, .waves_count = 0, .reserved = @splat(0) };
            returned = 1;
            if (projection_probe) {
                // Keep the ordinary exact-shape heuristic as a fallback when
                // the preferred tile cannot execute these actual buffers.
                var ordinary_count: c_int = 0;
                try self.checkDiscovery(self.fns.cublasLtMatmulAlgoGetHeuristic(self.handle, plan.op_desc, plan.a_desc, plan.b_desc, plan.c_desc, plan.d_desc, pref, 1, heuristics[1..].ptr, &ordinary_count), cold);
                if (ordinary_count == 1) returned = 2;
            }
        } else {
            try self.checkDiscovery(self.fns.cublasLtMatmulAlgoGetHeuristic(self.handle, plan.op_desc, plan.a_desc, plan.b_desc, plan.c_desc, plan.d_desc, pref, requested, &heuristics, &returned), cold);
        }
        const result_count = try checkedHeuristicResultCount(returned, requested, heuristics.len);
        var checked_heuristics: [maximum_matmul_heuristics]MatmulHeuristicResult = undefined;
        var checked_count: usize = 0;
        for (heuristics[0..result_count]) |heuristic| {
            if (cold and heuristic.state != CUBLAS_STATUS_SUCCESS and heuristic.state != CUBLAS_STATUS_NOT_SUPPORTED) try self.checkDiscovery(heuristic.state, cold);
            if (heuristic.state != CUBLAS_STATUS_SUCCESS or
                heuristic.workspace_size > key.workspace_bytes)
            {
                continue;
            }
            var candidate = heuristic.algo;
            if (training_plan) |plan_choice| {
                const get = self.fns.cublasLtMatmulAlgoConfigGetAttribute orelse return error.CublasLtUnsupported;
                const set = self.fns.cublasLtMatmulAlgoConfigSetAttribute orelse return error.CublasLtUnsupported;
                if (heuristic.workspace_size != 0 or !plan_choice.configure(get, set, &candidate)) continue;
            }
            // Heuristic results are recommendations, not an execution
            // guarantee. Revalidate every configured algorithm against the
            // exact operation/layout descriptors and current device before it
            // can become either the fallback or a timed candidate.
            var checked = heuristic;
            const check_status = self.fns.cublasLtMatmulAlgoCheck(
                self.handle,
                plan.op_desc,
                plan.a_desc,
                plan.b_desc,
                plan.c_desc,
                plan.d_desc,
                &candidate,
                &checked,
            );
            if (check_status != CUBLAS_STATUS_SUCCESS) {
                if (cold and check_status != CUBLAS_STATUS_NOT_SUPPORTED) try self.checkDiscovery(check_status, cold);
                continue;
            }
            if (cold and checked.state != CUBLAS_STATUS_SUCCESS and checked.state != CUBLAS_STATUS_NOT_SUPPORTED) try self.checkDiscovery(checked.state, cold);
            if (checked.state != CUBLAS_STATUS_SUCCESS or
                (training_plan != null and checked.workspace_size != 0) or
                checked.workspace_size > key.workspace_bytes)
            {
                continue;
            }
            // The API documents that AlgoCheck does not update the algo field.
            checked.algo = candidate;
            checked_heuristics[checked_count] = checked;
            checked_count += 1;
            if (training_plan != null) break;
        }
        const fallback = firstUsableHeuristicIndex(checked_heuristics[0..checked_count], key.workspace_bytes) orelse {
            return error.CublasLtUnsupported;
        };
        if (key.canonical_rows != 0) {
            if (memorilla_probe) {
                self.memorilla_f32_probe_plans += 1;
            } else if (lighton_probe) {
                if (originalLightOnGdnProbe(key)) self.canonical_gdn_plans += 1 else self.lighton_projection_probe_plans += 1;
            } else self.canonical_f16_plans += 1;
        }

        return .{ .plan = plan, .heuristics = checked_heuristics, .count = checked_count, .fallback = fallback };
    }

    fn finishTensorCorePlanFacts(self: *CublasLt, key: TensorCorePlanKey, tuning: MatmulTuning, ctx: *context_mod.CudaContext, binding: ?TensorCoreInvocation, discovered: *const TensorCoreCandidates, comptime strict_submission: bool) Error!TensorCorePlan {
        var plan = discovered.plan;
        const candidates = discovered.heuristics[0..discovered.count];
        const checked_count = discovered.count;
        const fallback = discovered.fallback;
        var selected = fallback;
        const memorilla_projection = memorillaF32Projection(self.memorilla_f32_prefill, key.kind, key.input_type, key.output_type, key.batch_count, key.rows, key.in_dim, key.out_dim, tuning);
        if (memorilla_projection == .second_heuristic and checked_count > 1) {
            // The second zero-workspace FP32 recommendation selects the
            // measured GB10 FFN tile. A declined/absent recommendation keeps
            // the ordinary validated candidate; no timing runs in requests.
            selected = 1;
            self.memorilla_f32_ffn_plans += 1;
        }
        var timed_selection = false;
        var timed_candidate_count: usize = 0;
        var selected_elapsed_us: u64 = 0;
        if (tuning.enabled and checked_count > 1) {
            self.matmul_tuning_searches += 1;
            const fastest = try self.selectFastestTensorCoreAlgorithm(
                ctx,
                plan,
                candidates,
                binding orelse return error.CublasLtUnsupported,
                tuning,
                strict_submission,
            );
            selected = fastest.index;
            timed_candidate_count = fastest.timed_candidate_count;
            selected_elapsed_us = fastest.elapsed_us;
            timed_selection = true;
        }
        plan.algo = candidates[selected].algo;
        plan.workspace_size = candidates[selected].workspace_size;
        plan.selection = if (timed_selection) .tuned else .heuristic;
        if (tuning.enabled) {
            std.log.info(
                "cuda_cublaslt_bf16_tuning: status={s} rows={d} in_dim={d} out_dim={d} candidates={d} timed_candidates={d} selected_index={d} selected_elapsed_us={d} workspace_bytes={d} warmups={d} iterations={d}",
                .{
                    if (timed_selection) "selected" else "heuristic-fallback",
                    key.rows,
                    key.in_dim,
                    key.out_dim,
                    checked_count,
                    timed_candidate_count,
                    selected,
                    selected_elapsed_us,
                    plan.workspace_size,
                    tuning.warmups,
                    tuning.iterations,
                },
            );
        }
        return plan;
    }

    fn selectFastestTensorCoreAlgorithm(
        self: *CublasLt,
        ctx: *context_mod.CudaContext,
        plan: TensorCorePlan,
        heuristics: []const MatmulHeuristicResult,
        invocation: TensorCoreInvocation,
        tuning: MatmulTuning,
        comptime strict_submission: bool,
    ) Error!TimedSelection {
        const iterations: usize = tuning.iterations;
        var fastest_index: ?usize = null;
        var fastest_us: u64 = std.math.maxInt(u64);
        var timed_candidate_count: usize = 0;

        for (heuristics, 0..) |heuristic, index| {
            if (heuristic.state != CUBLAS_STATUS_SUCCESS) continue;
            if (heuristic.workspace_size > invocation.workspace.len) continue;

            var warmup_succeeded = true;
            var warmup: usize = 0;
            while (warmup < tuning.warmups) : (warmup += 1) {
                const submission = self.submitTensorCoreCandidate(
                    ctx,
                    plan,
                    heuristic.algo,
                    heuristic.workspace_size,
                    invocation,
                    strict_submission,
                ) catch |err| {
                    // Earlier warmups may already be queued. Drain them before
                    // propagating a fatal status so an Error return transfers
                    // buffer ownership back to the caller unambiguously.
                    ctx.synchronize() catch {};
                    return err;
                };
                if (submission == .unsupported) {
                    warmup_succeeded = false;
                    break;
                }
            }
            // Drain every submitted warmup before creating timing events. In
            // addition to isolating the measured loop, this gives the public
            // error path a strict ownership guarantee: once this function
            // returns, no untracked warmup may still reference caller-owned
            // buffers. A synchronization failure can represent an
            // asynchronous device error and must abort plan publication.
            ctx.synchronize() catch return error.CublasLtError;
            if (!warmup_succeeded) continue;

            // Event allocation/recording failed before any timed launch. It
            // is safe to try another warm request through the caller's
            // baseline fallback, but there is no trustworthy selection to
            // cache in this request.
            const event_pair = ctx.beginProfileEventPair() catch
                return error.CublasLtTuningInsufficientCandidates;
            var launched: usize = 0;
            while (launched < iterations) : (launched += 1) {
                const submission = self.submitTensorCoreCandidate(
                    ctx,
                    plan,
                    heuristic.algo,
                    heuristic.workspace_size,
                    invocation,
                    strict_submission,
                ) catch |err| {
                    // Finish/destroy the event pair exactly once and drain any
                    // earlier timed submissions before returning the fatal
                    // candidate error.
                    _ = ctx.endProfileEventPairUs(event_pair) catch {};
                    ctx.synchronize() catch {};
                    return err;
                };
                if (submission == .unsupported) break;
            }
            // endProfileEventPairUs owns and destroys both events on success
            // and error. Call it exactly once after every successful begin.
            // A failure here may report an asynchronous device error from one
            // of the candidate launches. Do not continue on a potentially
            // poisoned stream or publish any plan selected by this run.
            const elapsed_us = ctx.endProfileEventPairUs(event_pair) catch {
                // endProfileEventPairUs normally synchronizes the end event;
                // make one best-effort stream drain before returning so its
                // buffer-lifetime contract also holds on a driver error.
                ctx.synchronize() catch {};
                return error.CublasLtError;
            };
            if (launched != iterations) continue;
            timed_candidate_count += 1;
            if (elapsed_us < fastest_us) {
                fastest_us = elapsed_us;
                fastest_index = index;
            }
        }
        if (timed_candidate_count < 2) return error.CublasLtTuningInsufficientCandidates;
        return .{
            .index = fastest_index orelse return error.CublasLtTuningInsufficientCandidates,
            .timed_candidate_count = timed_candidate_count,
            .elapsed_us = fastest_us,
        };
    }

    fn submitTensorCoreCandidate(
        self: *CublasLt,
        ctx: *context_mod.CudaContext,
        plan: TensorCorePlan,
        algo: MatmulAlgo,
        workspace_size: usize,
        invocation: TensorCoreInvocation,
        comptime strict_submission: bool,
    ) Error!CandidateSubmission {
        try checkRawBytes(invocation.workspace, workspace_size);
        var alpha: f32 = 1.0;
        var beta: f32 = 0.0;
        const workspace_ptr: ?*anyopaque = if (invocation.workspace.ptr != 0 and workspace_size > 0)
            try devicePointer(invocation.workspace.ptr)
        else
            null;
        ctx.makeCurrent() catch return error.CublasLtError;
        const status = self.fns.cublasLtMatmul(
            self.handle,
            plan.op_desc,
            &alpha,
            try devicePointer(invocation.weight.ptr),
            plan.a_desc,
            try devicePointer(invocation.input.ptr),
            plan.b_desc,
            &beta,
            try devicePointer(invocation.dst.ptr),
            plan.c_desc,
            try devicePointer(invocation.dst.ptr),
            plan.d_desc,
            &algo,
            workspace_ptr,
            workspace_size,
            ctx.stream,
        );
        if (status == CUBLAS_STATUS_SUCCESS) return .submitted;
        if (status == CUBLAS_STATUS_NOT_SUPPORTED and !strict_submission) return .unsupported;
        // AlgoCheck already accepted this exact descriptor/algo combination.
        // INVALID_VALUE/ARCH_MISMATCH are invariant violations; execution,
        // mapping, allocation, and internal failures may poison the stream or
        // reflect global resource pressure. None are safe to skip as though
        // they were an ordinary unsupported candidate.
        return error.CublasLtError;
    }

    /// Destruction updates the actual owner only after each SDK success.
    /// Partially destroyed records remain valid for cleanup retry, never reuse.
    fn destroyTensorCorePlanChecked(self: *CublasLt, plan: *TensorCorePlan) Error!void {
        inline for (.{ "a_desc", "b_desc", "c_desc", "d_desc" }) |field| {
            if (@field(plan, field)) |handle| {
                try self.check(self.fns.cublasLtMatrixLayoutDestroy(handle));
                @field(plan, field) = null;
            }
        }
        if (plan.op_desc) |handle| {
            try self.check(self.fns.cublasLtMatmulDescDestroy(handle));
            plan.op_desc = null;
        }
    }
    fn destroyTensorCorePlan(self: *CublasLt, value: TensorCorePlan) void {
        var plan = value;
        self.destroyTensorCorePlanChecked(&plan) catch @import("antfly_platform").inference_process_supervisor.restartWorker();
    }
    /// Requires tensor_core_plans_mutex and exclusive host submission custody.
    fn clearTensorCorePlansChecked(self: *CublasLt) Error!void {
        var plans = self.tensor_core_plans.valueIterator();
        while (plans.next()) |entry| if (entry.borrowers != 0) return error.CublasLtUnsupported;
        plans = self.tensor_core_plans.valueIterator();
        while (plans.next()) |entry| try self.destroyTensorCorePlanChecked(&entry.plan);
        self.tensor_core_plans.clearRetainingCapacity();
    }

    /// Tensor-core strided-batched row-major GEMM. The logical operation is
    /// `dst[batch, rows, out_dim] = input[batch, rows, in_dim] *
    /// weight[batch, out_dim, in_dim]^T`; F16 inputs accumulate and store F32.
    pub fn matmulF16StridedBatchedF32Out(
        self: *CublasLt,
        ctx: *context_mod.CudaContext,
        dst: buffer_mod.DeviceBuffer,
        input_f16: buffer_mod.DeviceBuffer,
        weight_f16: buffer_mod.DeviceBuffer,
        workspace: buffer_mod.DeviceBuffer,
        batch_count: usize,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
    ) Error!void {
        var dispatch = try self.preflightF16StridedBatched(ctx, .{ .dst = dst, .input = input_f16, .weight = weight_f16, .workspace = workspace }, batch_count, rows, in_dim, out_dim);
        defer dispatch.deinit();
        try dispatch.submit(ctx);
    }

    /// Acquire the original strided plan using real storage, before any
    /// producer kernel. Submission shares the same held-plan owner as dense
    /// projections and never discovers metadata or declines after commitment.
    pub fn preflightF16StridedBatched(self: *CublasLt, ctx: *context_mod.CudaContext, invocation: TensorCoreInvocation, batch_count: usize, rows: usize, in_dim: usize, out_dim: usize) Error!MatmulDispatch {
        if (invocation.bias != null) return error.CublasLtUnsupported;
        if (batch_count == 0 or batch_count > std.math.maxInt(i32) or rows == 0 or in_dim == 0 or out_dim == 0) return error.CublasLtUnsupported;
        if (rows > std.math.maxInt(u32) or in_dim > std.math.maxInt(u32) or out_dim > std.math.maxInt(u32)) return error.CublasLtUnsupported;
        const input_stride = std.math.mul(usize, rows, in_dim) catch return error.CublasLtUnsupported;
        const weight_stride = std.math.mul(usize, out_dim, in_dim) catch return error.CublasLtUnsupported;
        const output_stride = std.math.mul(usize, rows, out_dim) catch return error.CublasLtUnsupported;
        const input_count = std.math.mul(usize, batch_count, input_stride) catch return error.CublasLtUnsupported;
        const weight_count = std.math.mul(usize, batch_count, weight_stride) catch return error.CublasLtUnsupported;
        const output_count = std.math.mul(usize, batch_count, output_stride) catch return error.CublasLtUnsupported;
        try checkRawBytes(invocation.input, std.math.mul(usize, input_count, @sizeOf(u16)) catch return error.CublasLtUnsupported);
        try checkRawBytes(invocation.weight, std.math.mul(usize, weight_count, @sizeOf(u16)) catch return error.CublasLtUnsupported);
        try checkRawBytes(invocation.dst, std.math.mul(usize, output_count, @sizeOf(f32)) catch return error.CublasLtUnsupported);
        const input_bytes = std.math.mul(usize, input_count, @sizeOf(u16)) catch return error.CublasLtUnsupported;
        const weight_bytes = std.math.mul(usize, weight_count, @sizeOf(u16)) catch return error.CublasLtUnsupported;
        const dst_bytes = std.math.mul(usize, output_count, @sizeOf(f32)) catch return error.CublasLtUnsupported;
        try requireDisjoint(invocation.dst, dst_bytes, invocation.input, input_bytes);
        try requireDisjoint(invocation.dst, dst_bytes, invocation.weight, weight_bytes);
        try requireDisjoint(invocation.workspace, invocation.workspace.len, invocation.input, input_bytes);
        try requireDisjoint(invocation.workspace, invocation.workspace.len, invocation.weight, weight_bytes);
        try requireDisjoint(invocation.workspace, invocation.workspace.len, invocation.dst, dst_bytes);
        try validateWorkspaceAlignment(invocation.workspace);

        try self.validateContext(ctx);
        var lease = try self.tensorCorePlanFor(.strided_batched, CUDA_R_16F, CUDA_R_32F, batch_count, rows, in_dim, out_dim, invocation.workspace.len, .{}, ctx, invocation, true);
        errdefer lease.deinit(self);
        try checkRawBytes(invocation.workspace, lease.plan.workspace_size);
        return .{ .owner = self, .lease = lease, .invocation = invocation, .canonical_decode = false };
    }

    fn configureStridedBatch(self: *CublasLt, layout: MatrixLayout, batch_count: i32, stride: i64) Error!void {
        try self.check(self.fns.cublasLtMatrixLayoutSetAttribute(layout, CUBLASLT_MATRIX_LAYOUT_BATCH_COUNT, &batch_count, @sizeOf(i32)));
        try self.check(self.fns.cublasLtMatrixLayoutSetAttribute(layout, CUBLASLT_MATRIX_LAYOUT_STRIDED_BATCH_OFFSET, &stride, @sizeOf(i64)));
    }

    /// Bounded attention tile GEMM over strided BSHD views. This intentionally
    /// uses bounded exact-shape descriptors: query tail rows and sequence
    /// strides vary across requests.
    /// Read-only capture preflight. ordinary cold/warm submissions populate the bounded LRU cache.
    /// Capture submissions refuse a cold miss before descriptor discovery.
    /// No descriptor creation, heuristic selection, allocation or submission.
    pub fn hasBf16AttentionPlan(
        self: *CublasLt,
        ctx: *context_mod.CudaContext,
        dst: buffer_mod.DeviceBuffer,
        a: buffer_mod.DeviceBuffer,
        b: buffer_mod.DeviceBuffer,
        workspace: buffer_mod.DeviceBuffer,
        rows: usize,
        n: usize,
        k: usize,
        lda: usize,
        ldb: usize,
        ldd: usize,
        batches: usize,
        stride_a: usize,
        stride_b: usize,
        stride_d: usize,
        transpose_a: bool,
        transpose_b: bool,
        output_f32: bool,
    ) Error!bool {
        try self.validateContextIdentity(ctx);
        if (!self.attention_plan_cache_enabled or self.allocator == null) return false;
        const key = attentionPlanKey(dst, a, b, workspace, rows, n, k, lda, ldb, ldd, batches, stride_a, stride_b, stride_d, transpose_a, transpose_b, CUDA_R_16BF, output_f32);
        spinLock(&self.attention_plans_mutex);
        defer self.attention_plans_mutex.unlock();
        return self.attention_plans.contains(key);
    }

    pub fn matmulEmbeddingGemma2Attention(
        self: *CublasLt,
        ctx: *context_mod.CudaContext,
        dst: buffer_mod.DeviceBuffer,
        a: buffer_mod.DeviceBuffer,
        b: buffer_mod.DeviceBuffer,
        workspace: buffer_mod.DeviceBuffer,
        rows: usize,
        n: usize,
        k: usize,
        lda: usize,
        ldb: usize,
        ldd: usize,
        batch_count_usize: usize,
        stride_a_usize: usize,
        stride_b_usize: usize,
        stride_d_usize: usize,
        transpose_a: bool,
        transpose_b: bool,
        output_f32: bool,
        alpha_value: f32,
    ) Error!void {
        return self.matmulAttentionStrided(ctx, dst, a, b, workspace, rows, n, k, lda, ldb, ldd, batch_count_usize, stride_a_usize, stride_b_usize, stride_d_usize, transpose_a, transpose_b, output_f32, alpha_value, false);
    }

    pub fn matmulAttentionStrided(
        self: *CublasLt,
        ctx: *context_mod.CudaContext,
        dst: buffer_mod.DeviceBuffer,
        a: buffer_mod.DeviceBuffer,
        b: buffer_mod.DeviceBuffer,
        workspace: buffer_mod.DeviceBuffer,
        rows: usize,
        n: usize,
        k: usize,
        lda: usize,
        ldb: usize,
        ldd: usize,
        batch_count_usize: usize,
        stride_a_usize: usize,
        stride_b_usize: usize,
        stride_d_usize: usize,
        transpose_a: bool,
        transpose_b: bool,
        output_f32: bool,
        alpha_value: f32,
        input_f16: bool,
    ) Error!void {
        return self.matmulAttentionStridedTyped(ctx, dst, a, b, workspace, rows, n, k, lda, ldb, ldd, batch_count_usize, stride_a_usize, stride_b_usize, stride_d_usize, transpose_a, transpose_b, output_f32, alpha_value, if (input_f16) .f16 else .bf16);
    }

    /// Shared strided attention GEMM with explicit operand precision. F32
    /// retains CUBLAS_COMPUTE_32F; it never opts into FAST_TF32 or BF16 inputs.
    pub fn matmulAttentionStridedTyped(
        self: *CublasLt,
        ctx: *context_mod.CudaContext,
        dst: buffer_mod.DeviceBuffer,
        a: buffer_mod.DeviceBuffer,
        b: buffer_mod.DeviceBuffer,
        workspace: buffer_mod.DeviceBuffer,
        rows: usize,
        n: usize,
        k: usize,
        lda: usize,
        ldb: usize,
        ldd: usize,
        batch_count_usize: usize,
        stride_a_usize: usize,
        stride_b_usize: usize,
        stride_d_usize: usize,
        transpose_a: bool,
        transpose_b: bool,
        output_f32: bool,
        alpha_value: f32,
        precision: DensePrecision,
    ) Error!void {
        try self.validateContext(ctx);
        if (rows == 0 or n == 0 or k == 0 or batch_count_usize == 0 or batch_count_usize > std.math.maxInt(i32))
            return error.CublasLtUnsupported;
        const a_rows = if (transpose_a) k else rows;
        const a_cols = if (transpose_a) rows else k;
        const b_rows = if (transpose_b) n else k;
        const b_cols = if (transpose_b) k else n;
        if (lda < a_cols or ldb < b_cols or ldd < n) return error.CublasLtUnsupported;
        const lda_i64 = std.math.cast(i64, lda) orelse return error.CublasLtUnsupported;
        const ldb_i64 = std.math.cast(i64, ldb) orelse return error.CublasLtUnsupported;
        const ldd_i64 = std.math.cast(i64, ldd) orelse return error.CublasLtUnsupported;
        const batch_count: i32 = @intCast(batch_count_usize);
        const stride_a: i64 = std.math.cast(i64, stride_a_usize) orelse return error.CublasLtUnsupported;
        const stride_b: i64 = std.math.cast(i64, stride_b_usize) orelse return error.CublasLtUnsupported;
        const stride_d: i64 = std.math.cast(i64, stride_d_usize) orelse return error.CublasLtUnsupported;
        const input_type = precision.native();
        const input_bytes_per_element: usize = if (precision == .f32) 4 else 2;
        const output_type = if (output_f32) CUDA_R_32F else input_type;
        const output_bytes_per_element: usize = if (output_f32) 4 else input_bytes_per_element;
        const a_last_batch = std.math.mul(usize, batch_count_usize - 1, stride_a_usize) catch return error.CublasLtUnsupported;
        const a_last_row = std.math.mul(usize, a_rows - 1, lda) catch return error.CublasLtUnsupported;
        const a_elements = std.math.add(usize, std.math.add(usize, a_last_batch, a_last_row) catch return error.CublasLtUnsupported, a_cols) catch return error.CublasLtUnsupported;
        const b_last_batch = std.math.mul(usize, batch_count_usize - 1, stride_b_usize) catch return error.CublasLtUnsupported;
        const b_last_row = std.math.mul(usize, b_rows - 1, ldb) catch return error.CublasLtUnsupported;
        const b_elements = std.math.add(usize, std.math.add(usize, b_last_batch, b_last_row) catch return error.CublasLtUnsupported, b_cols) catch return error.CublasLtUnsupported;
        const d_last_batch = std.math.mul(usize, batch_count_usize - 1, stride_d_usize) catch return error.CublasLtUnsupported;
        const d_last_row = std.math.mul(usize, rows - 1, ldd) catch return error.CublasLtUnsupported;
        const d_elements = std.math.add(usize, std.math.add(usize, d_last_batch, d_last_row) catch return error.CublasLtUnsupported, n) catch return error.CublasLtUnsupported;
        const a_bytes = std.math.mul(usize, a_elements, input_bytes_per_element) catch return error.CublasLtUnsupported;
        const b_bytes = std.math.mul(usize, b_elements, input_bytes_per_element) catch return error.CublasLtUnsupported;
        const d_bytes = std.math.mul(usize, d_elements, output_bytes_per_element) catch return error.CublasLtUnsupported;
        try checkRawBytes(a, a_bytes);
        try checkRawBytes(b, b_bytes);
        try checkRawBytes(dst, d_bytes);
        try validateWorkspaceAlignment(workspace);
        try requireDisjoint(dst, d_bytes, a, a_bytes);
        try requireDisjoint(dst, d_bytes, b, b_bytes);
        try requireDisjoint(workspace, workspace.len, a, a_bytes);
        try requireDisjoint(workspace, workspace.len, b, b_bytes);
        try requireDisjoint(workspace, workspace.len, dst, d_bytes);
        if (!std.math.isFinite(alpha_value)) return error.CublasLtUnsupported;
        const use_cache = self.attention_plan_cache_enabled and self.allocator != null;
        const key = attentionPlanKey(dst, a, b, workspace, rows, n, k, lda, ldb, ldd, batch_count_usize, stride_a_usize, stride_b_usize, stride_d_usize, transpose_a, transpose_b, input_type, output_f32);
        // Hold the lock through submission, discovery and replacement: no
        // caller may still be borrowing a descriptor when it is evicted.
        // cuBLAS consumes host descriptors during submission; device buffers
        // and workspace retain their separate stream/graph lifetimes.
        if (use_cache) spinLock(&self.attention_plans_mutex);
        defer if (use_cache) self.attention_plans_mutex.unlock();
        if (use_cache) {
            self.attention_plan_clock +%= 1;
            if (self.attention_plans.getPtr(key)) |plan| {
                self.attention_plan_cache_hits += 1;
                plan.last_used = self.attention_plan_clock;
                return self.submitAttentionPlan(ctx, plan.*, dst, a, b, workspace, alpha_value);
            }
            self.attention_plan_cache_misses += 1;
        }
        if (use_cache and (ctx.streamCaptureActive() catch return error.CublasLtUnsupported)) return error.CublasLtUnsupported;
        var retained = false;
        var op: MatmulDesc = null;
        var ad: MatrixLayout = null;
        var bd: MatrixLayout = null;
        var dd: MatrixLayout = null;
        var pref: MatmulPreference = null;
        try self.check(self.fns.cublasLtMatmulDescCreate(&op, CUBLAS_COMPUTE_32F, CUDA_R_32F));
        defer {
            if (!retained) _ = self.fns.cublasLtMatmulDescDestroy(op);
        }
        var ta: c_int = if (transpose_a) CUBLAS_OP_T else CUBLAS_OP_N;
        var tb: c_int = if (transpose_b) CUBLAS_OP_T else CUBLAS_OP_N;
        try self.check(self.fns.cublasLtMatmulDescSetAttribute(op, CUBLASLT_MATMUL_DESC_TRANSA, &ta, @sizeOf(c_int)));
        try self.check(self.fns.cublasLtMatmulDescSetAttribute(op, CUBLASLT_MATMUL_DESC_TRANSB, &tb, @sizeOf(c_int)));
        try self.check(self.fns.cublasLtMatrixLayoutCreate(&ad, input_type, a_rows, a_cols, lda_i64));
        defer {
            if (!retained) _ = self.fns.cublasLtMatrixLayoutDestroy(ad);
        }
        try self.check(self.fns.cublasLtMatrixLayoutCreate(&bd, input_type, b_rows, b_cols, ldb_i64));
        defer {
            if (!retained) _ = self.fns.cublasLtMatrixLayoutDestroy(bd);
        }
        try self.check(self.fns.cublasLtMatrixLayoutCreate(&dd, output_type, rows, n, ldd_i64));
        defer {
            if (!retained) _ = self.fns.cublasLtMatrixLayoutDestroy(dd);
        }
        var row_order: c_int = CUBLASLT_ORDER_ROW;
        for ([_]MatrixLayout{ ad, bd, dd }) |layout|
            try self.check(self.fns.cublasLtMatrixLayoutSetAttribute(layout, CUBLASLT_MATRIX_LAYOUT_ORDER, &row_order, @sizeOf(c_int)));
        try self.configureStridedBatch(ad, batch_count, stride_a);
        try self.configureStridedBatch(bd, batch_count, stride_b);
        try self.configureStridedBatch(dd, batch_count, stride_d);
        try self.check(self.fns.cublasLtMatmulPreferenceCreate(&pref));
        defer _ = self.fns.cublasLtMatmulPreferenceDestroy(pref);
        var max_workspace = workspace.len;
        try self.check(self.fns.cublasLtMatmulPreferenceSetAttribute(pref, CUBLASLT_MATMUL_PREF_MAX_WORKSPACE_BYTES, &max_workspace, @sizeOf(usize)));
        var alignment_a = key.alignments[0];
        var alignment_b = key.alignments[1];
        var alignment_d = key.alignments[2];
        try self.check(self.fns.cublasLtMatmulPreferenceSetAttribute(pref, CUBLASLT_MATMUL_PREF_MIN_ALIGNMENT_A_BYTES, &alignment_a, @sizeOf(u32)));
        try self.check(self.fns.cublasLtMatmulPreferenceSetAttribute(pref, CUBLASLT_MATMUL_PREF_MIN_ALIGNMENT_B_BYTES, &alignment_b, @sizeOf(u32)));
        try self.check(self.fns.cublasLtMatmulPreferenceSetAttribute(pref, CUBLASLT_MATMUL_PREF_MIN_ALIGNMENT_C_BYTES, &alignment_d, @sizeOf(u32)));
        try self.check(self.fns.cublasLtMatmulPreferenceSetAttribute(pref, CUBLASLT_MATMUL_PREF_MIN_ALIGNMENT_D_BYTES, &alignment_d, @sizeOf(u32)));
        var heuristic: MatmulHeuristicResult = undefined;
        var returned: c_int = 0;
        try self.check(self.fns.cublasLtMatmulAlgoGetHeuristic(self.handle, op, ad, bd, dd, dd, pref, 1, @ptrCast(&heuristic), &returned));
        if (returned != 1) return error.CublasLtUnsupported;
        try self.check(heuristic.state);
        if (heuristic.workspace_size > workspace.len) return error.CublasLtUnsupported;
        const plan = AttentionPlan{ .op = op, .a = ad, .b = bd, .d = dd, .algo = heuristic.algo, .workspace = heuristic.workspace_size, .last_used = self.attention_plan_clock };
        try self.submitAttentionPlan(ctx, plan, dst, a, b, workspace, alpha_value);
        if (use_cache) {
            if (self.attention_plans.count() == maximum_attention_plans) {
                var entries = self.attention_plans.iterator();
                var oldest = entries.next().?;
                while (entries.next()) |entry| {
                    if (entry.value_ptr.last_used < oldest.value_ptr.last_used) oldest = entry;
                }
                const evicted = self.attention_plans.fetchRemove(oldest.key_ptr.*).?;
                self.destroyAttentionPlan(evicted.value);
                self.attention_plan_cache_evictions += 1;
            }
            // A metadata-allocation failure preserves the successful result;
            // ordinary transient descriptor cleanup is still safe after submit.
            self.attention_plans.put(self.allocator.?, key, plan) catch return;
            retained = true;
        }
    }

    fn destroyAttentionPlan(self: *CublasLt, plan: AttentionPlan) void {
        _ = self.fns.cublasLtMatmulDescDestroy(plan.op);
        for ([_]MatrixLayout{ plan.a, plan.b, plan.d }) |layout| _ = self.fns.cublasLtMatrixLayoutDestroy(layout);
    }

    fn clearAttentionPlans(self: *CublasLt) void {
        var plans = self.attention_plans.valueIterator();
        while (plans.next()) |plan| self.destroyAttentionPlan(plan.*);
        self.attention_plans.clearRetainingCapacity();
    }

    fn submitAttentionPlan(self: *CublasLt, ctx: *context_mod.CudaContext, plan: AttentionPlan, dst: buffer_mod.DeviceBuffer, a: buffer_mod.DeviceBuffer, b: buffer_mod.DeviceBuffer, workspace: buffer_mod.DeviceBuffer, alpha_value: f32) Error!void {
        var alpha = alpha_value;
        var beta: f32 = 0;
        const workspace_ptr: ?*anyopaque = if (plan.workspace > 0) try devicePointer(workspace.ptr) else null;
        ctx.makeCurrent() catch return error.CublasLtError;
        try self.check(self.fns.cublasLtMatmul(self.handle, plan.op, &alpha, try devicePointer(a.ptr), plan.a, try devicePointer(b.ptr), plan.b, &beta, try devicePointer(dst.ptr), plan.d, try devicePointer(dst.ptr), plan.d, &plan.algo, workspace_ptr, plan.workspace, ctx.stream));
    }

    pub fn matmulF32WeightF32Out(
        self: *CublasLt,
        ctx: *context_mod.CudaContext,
        dst: buffer_mod.DeviceBuffer,
        input_f32: buffer_mod.DeviceBuffer,
        weight_f32: buffer_mod.DeviceBuffer,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
    ) Error!void {
        // Reuse the bounded, alignment-aware plan cache used by F16/BF16.
        // FP32 is part of the key, and the compute mode remains strict FP32.
        try self.matmulF32WeightF32OutWithWorkspace(ctx, dst, input_f32, weight_f32, .{}, rows, in_dim, out_dim);
    }

    pub fn matmulF32WeightF32OutWithWorkspace(
        self: *CublasLt,
        ctx: *context_mod.CudaContext,
        dst: buffer_mod.DeviceBuffer,
        input_f32: buffer_mod.DeviceBuffer,
        weight_f32: buffer_mod.DeviceBuffer,
        workspace: buffer_mod.DeviceBuffer,
        rows: usize,
        in_dim: usize,
        out_dim: usize,
    ) Error!void {
        _ = try self.matmulWeightOut(ctx, dst, input_f32, weight_f32, workspace, rows, in_dim, out_dim, CUDA_R_32F, CUDA_R_32F, .{}, .dense, null);
    }

    pub fn matmulF32BiasF32Out(self: *CublasLt, ctx: *context_mod.CudaContext, dst: buffer_mod.DeviceBuffer, input: buffer_mod.DeviceBuffer, weight: buffer_mod.DeviceBuffer, bias: buffer_mod.DeviceBuffer, workspace: buffer_mod.DeviceBuffer, rows: usize, in_dim: usize, out_dim: usize) Error!void {
        _ = try self.matmulWeightOut(ctx, dst, input, weight, workspace, rows, in_dim, out_dim, CUDA_R_32F, CUDA_R_32F, .{}, .dense_bias, bias);
    }

    const BorrowedBiasBinding = struct {
        owner: *const CublasLt,
        descriptor: MatmulDesc,
        fn bind(owner: *const CublasLt, descriptor: MatmulDesc, bias: buffer_mod.DeviceBuffer, output_type: c_int) Error!@This() {
            const binding = @This(){ .owner = owner, .descriptor = descriptor };
            // Even a failing SDK publication may have touched descriptor state.
            errdefer binding.deinit();
            try owner.setBias(descriptor, bias, output_type);
            return binding;
        }
        fn deinit(binding: *const @This()) void {
            const pointer: ?*const anyopaque = null;
            binding.owner.check(binding.owner.fns.cublasLtMatmulDescSetAttribute(binding.descriptor, CUBLASLT_MATMUL_DESC_BIAS_POINTER, @ptrCast(&pointer), @sizeOf(@TypeOf(pointer)))) catch
                @import("antfly_platform").inference_process_supervisor.restartWorker();
        }
    };

    fn setBias(self: *const CublasLt, desc: MatmulDesc, bias: buffer_mod.DeviceBuffer, output_type: c_int) Error!void {
        return self.setBiasFacts(desc, bias, output_type, false);
    }

    fn setBiasFacts(self: *const CublasLt, desc: MatmulDesc, bias: buffer_mod.DeviceBuffer, output_type: c_int, comptime cold: bool) Error!void {
        const epilogue: c_int = CUBLASLT_EPILOGUE_BIAS;
        const pointer: *const anyopaque = try devicePointer(bias.ptr);
        try self.checkDiscovery(self.fns.cublasLtMatmulDescSetAttribute(desc, CUBLASLT_MATMUL_DESC_BIAS_DATA_TYPE, &output_type, @sizeOf(c_int)), cold);
        try self.checkDiscovery(self.fns.cublasLtMatmulDescSetAttribute(desc, CUBLASLT_MATMUL_DESC_EPILOGUE, &epilogue, @sizeOf(c_int)), cold);
        try self.checkDiscovery(self.fns.cublasLtMatmulDescSetAttribute(desc, CUBLASLT_MATMUL_DESC_BIAS_POINTER, @ptrCast(&pointer), @sizeOf(@TypeOf(pointer))), cold);
    }

    fn checkDiscovery(self: *const CublasLt, status: Status, comptime cold: bool) Error!void {
        if (cold and status == CUBLAS_STATUS_NOT_SUPPORTED) return error.CublasLtUnsupported;
        // Allocation/driver/policy failures must never masquerade as a harmless
        // unsupported-algorithm decline. The legacy error adapter is unchanged.
        return self.check(status);
    }

    fn check(self: *const CublasLt, status: Status) Error!void {
        _ = self;
        // Unsupported library configurations decline to the caller's fallback.
        // Allocation, initialization and execution failures must still surface.
        return switch (status) {
            CUBLAS_STATUS_SUCCESS => {},
            CUBLAS_STATUS_NOT_SUPPORTED => error.CublasLtUnsupported,
            else => error.CublasLtError,
        };
    }

    fn validateContextIdentity(self: *const CublasLt, ctx: *const context_mod.CudaContext) Error!void {
        if (ctx.ctx != self.owner_context or ctx.device != self.owner_device) return error.CublasLtUnsupported;
    }
    fn validateContext(self: *const CublasLt, ctx: *context_mod.CudaContext) Error!void {
        try self.validateContextIdentity(ctx);
        ctx.makeCurrent() catch return error.CublasLtError;
    }
};

// Exercise the real descriptor, discovery, submission and cache paths without
// CUDA. Any unexpected driver/library call still fails through an undefined
// table entry, rather than silently bypassing the production path.
const AttentionTest = struct {
    const Stage = enum { none, op_create, op_attribute, layout_create, layout_attribute, preference_create, preference_attribute, heuristic, heuristic_state, submit };
    var stage: Stage = .none;
    var status: Status = CUBLAS_STATUS_NOT_SUPPORTED;
    var descriptors: usize = 0;
    var destroyed: usize = 0;
    var heuristics: usize = 0;
    var submissions: usize = 0;

    fn reset() void {
        stage = .none;
        status = CUBLAS_STATUS_NOT_SUPPORTED;
        descriptors = 0;
        destroyed = 0;
        heuristics = 0;
        submissions = 0;
    }
    fn at(point: Stage) Status {
        return if (stage == point) status else CUBLAS_STATUS_SUCCESS;
    }
    fn create(out: *?*anyopaque, point: Stage) Status {
        if (at(point) != CUBLAS_STATUS_SUCCESS) return status;
        descriptors += 1;
        out.* = @ptrFromInt(descriptors * 256);
        return CUBLAS_STATUS_SUCCESS;
    }
    fn destroy(_: ?*anyopaque) callconv(.c) Status {
        destroyed += 1;
        return CUBLAS_STATUS_SUCCESS;
    }
    fn opCreate(out: *MatmulDesc, _: c_int, _: c_int) callconv(.c) Status {
        return create(out, .op_create);
    }
    fn opAttribute(_: MatmulDesc, _: c_int, _: ?*const anyopaque, _: usize) callconv(.c) Status {
        return at(.op_attribute);
    }
    fn layoutCreate(out: *MatrixLayout, _: c_int, _: u64, _: u64, _: i64) callconv(.c) Status {
        return create(out, .layout_create);
    }
    fn layoutAttribute(_: MatrixLayout, _: c_int, _: ?*const anyopaque, _: usize) callconv(.c) Status {
        return at(.layout_attribute);
    }
    fn preferenceCreate(out: *MatmulPreference) callconv(.c) Status {
        return create(out, .preference_create);
    }
    fn preferenceAttribute(_: MatmulPreference, _: c_int, _: ?*const anyopaque, _: usize) callconv(.c) Status {
        return at(.preference_attribute);
    }
    fn heuristic(_: Handle, _: MatmulDesc, _: MatrixLayout, _: MatrixLayout, _: MatrixLayout, _: MatrixLayout, _: MatmulPreference, _: c_int, out: [*]MatmulHeuristicResult, count: *c_int) callconv(.c) Status {
        heuristics += 1;
        if (at(.heuristic) != CUBLAS_STATUS_SUCCESS) return status;
        out[0] = std.mem.zeroes(MatmulHeuristicResult);
        out[0].state = at(.heuristic_state);
        count.* = 1;
        return CUBLAS_STATUS_SUCCESS;
    }
    fn submit(_: Handle, _: MatmulDesc, _: ?*const anyopaque, _: ?*const anyopaque, _: MatrixLayout, _: ?*const anyopaque, _: MatrixLayout, _: ?*const anyopaque, _: ?*const anyopaque, _: MatrixLayout, _: ?*anyopaque, _: MatrixLayout, _: ?*const MatmulAlgo, _: ?*anyopaque, _: usize, _: driver_mod.CUstream) callconv(.c) Status {
        submissions += 1;
        return at(.submit);
    }
    fn setCurrent(_: driver_mod.CUcontext) callconv(.c) driver_mod.CUresult {
        return driver_mod.CUDA_SUCCESS;
    }
    fn context() context_mod.CudaContext {
        var ctx: context_mod.CudaContext = undefined;
        ctx.ctx = @ptrFromInt(256);
        ctx.device = 0;
        ctx.stream = null;
        ctx.driver.fns.cuCtxSetCurrent = setCurrent;
        ctx.driver.fns.cuStreamIsCapturing = null;
        ctx.debug_graph_capture_active = false;
        return ctx;
    }
    fn blas(ctx: *context_mod.CudaContext) CublasLt {
        var result = CublasLt{
            .lib = undefined,
            .handle = null,
            .owner_context = ctx.ctx,
            .owner_device = ctx.device,
            .fns = undefined,
            .allocator = std.testing.allocator,
            .attention_plan_cache_enabled = true,
        };
        result.fns.cublasLtMatmulDescCreate = opCreate;
        result.fns.cublasLtMatmulDescDestroy = destroy;
        result.fns.cublasLtMatmulDescSetAttribute = opAttribute;
        result.fns.cublasLtMatrixLayoutCreate = layoutCreate;
        result.fns.cublasLtMatrixLayoutDestroy = destroy;
        result.fns.cublasLtMatrixLayoutSetAttribute = layoutAttribute;
        result.fns.cublasLtMatmulPreferenceCreate = preferenceCreate;
        result.fns.cublasLtMatmulPreferenceDestroy = destroy;
        result.fns.cublasLtMatmulPreferenceSetAttribute = preferenceAttribute;
        result.fns.cublasLtMatmulAlgoGetHeuristic = heuristic;
        result.fns.cublasLtMatmul = submit;
        return result;
    }
    fn deinit(cublas: *CublasLt) void {
        cublas.clearAttentionPlans();
        cublas.attention_plans.deinit(std.testing.allocator);
    }
    fn qk(cublas: *CublasLt, ctx: *context_mod.CudaContext, sequence: usize) !void {
        const rows: usize = if (sequence >= 4096) 128 else 256;
        try cublas.matmulEmbeddingGemma2Attention(ctx, .{ .ptr = 0x10000000, .len = 4 * rows * sequence * 4 }, .{ .ptr = 0x20000000, .len = 4 * rows * 512 * 2 }, .{ .ptr = 0x30000000, .len = sequence * 512 * 2 }, .{}, rows, sequence, 512, 512, 512, sequence, 4, rows * 512, 0, rows * sequence, false, true, true, 1);
    }
    fn pv(cublas: *CublasLt, ctx: *context_mod.CudaContext, sequence: usize) !void {
        const rows: usize = if (sequence >= 4096) 128 else 256;
        try cublas.matmulEmbeddingGemma2Attention(ctx, .{ .ptr = 0x10000000, .len = 4 * rows * 512 * 2 }, .{ .ptr = 0x20000000, .len = 4 * rows * sequence * 2 }, .{ .ptr = 0x30000000, .len = sequence * 512 * 2 }, .{}, rows, 512, sequence, sequence, 512, 512, 4, rows * sequence, 0, rows * 512, false, false, false, 1);
    }
};

test "global MQA cuBLAS unsupported faults decline and execution faults propagate" {
    for (std.enums.values(AttentionTest.Stage)) |stage| {
        if (stage == .none) continue;
        for ([_]Status{ CUBLAS_STATUS_NOT_SUPPORTED, 13 }) |status| {
            AttentionTest.reset();
            var ctx = AttentionTest.context();
            var blas = AttentionTest.blas(&ctx);
            defer AttentionTest.deinit(&blas);
            AttentionTest.stage = stage;
            AttentionTest.status = status;
            const expected = if (status == CUBLAS_STATUS_NOT_SUPPORTED) error.CublasLtUnsupported else error.CublasLtError;
            try std.testing.expectError(expected, AttentionTest.qk(&blas, &ctx, 512));
            try std.testing.expectEqual(@as(usize, 0), blas.attention_plans.count());
            try std.testing.expectEqual(AttentionTest.descriptors, AttentionTest.destroyed);
        }
    }
    // Cover submission faults on the cached-plan fast path as well.
    AttentionTest.reset();
    var ctx = AttentionTest.context();
    var blas = AttentionTest.blas(&ctx);
    defer AttentionTest.deinit(&blas);
    try AttentionTest.qk(&blas, &ctx, 512);
    AttentionTest.stage = .submit;
    try std.testing.expectError(error.CublasLtUnsupported, AttentionTest.qk(&blas, &ctx, 512));
    AttentionTest.status = 13;
    try std.testing.expectError(error.CublasLtError, AttentionTest.qk(&blas, &ctx, 512));
    try std.testing.expectEqual(@as(usize, 1), AttentionTest.heuristics);
}

test "global MQA plans retain tile reuse after varied length cache saturation" {
    AttentionTest.reset();
    var ctx = AttentionTest.context();
    var blas = AttentionTest.blas(&ctx);
    defer AttentionTest.deinit(&blas);
    for (0..40) |i| {
        try AttentionTest.qk(&blas, &ctx, 512 + i * 32);
        try AttentionTest.pv(&blas, &ctx, 512 + i * 32);
    }
    try std.testing.expectEqual(@as(usize, maximum_attention_plans), blas.attention_plans.count());
    const before = AttentionTest.heuristics;
    // Model all 64 tiles in each of four 8192-token global-attention layers.
    for (0..4 * 64) |_| {
        try AttentionTest.qk(&blas, &ctx, 8192);
        try AttentionTest.pv(&blas, &ctx, 8192);
    }
    try std.testing.expectEqual(before + 2, AttentionTest.heuristics);
    try std.testing.expectEqual(@as(usize, 18), blas.attention_plan_cache_evictions);
    try std.testing.expectEqual(@as(usize, maximum_attention_plans), blas.attention_plans.count());
    // Hits promote both hot plans ahead of every newly introduced length.
    const hot = AttentionTest.heuristics;
    for (0..40) |i| {
        try AttentionTest.qk(&blas, &ctx, 512 + i * 32);
        try AttentionTest.pv(&blas, &ctx, 512 + i * 32);
        try AttentionTest.qk(&blas, &ctx, 8192);
        try AttentionTest.pv(&blas, &ctx, 8192);
    }
    try std.testing.expectEqual(hot + 80, AttentionTest.heuristics);
    // Capture hits reuse plans; capture misses must not discover or evict.
    ctx.debug_graph_capture_active = true;
    try AttentionTest.qk(&blas, &ctx, 8192);
    const evictions = blas.attention_plan_cache_evictions;
    try std.testing.expectError(error.CublasLtUnsupported, AttentionTest.qk(&blas, &ctx, 8160));
    try std.testing.expectEqual(evictions, blas.attention_plan_cache_evictions);
    try std.testing.expectEqual(hot + 80, AttentionTest.heuristics);
    blas.clearAttentionPlans();
    try std.testing.expectEqual(AttentionTest.descriptors, AttentionTest.destroyed);
}

fn lookup(lib: *std.DynLib, comptime T: type, name: [:0]const u8) Error!T {
    return lib.lookup(T, name) orelse error.CublasLtSymbolMissing;
}

fn checkRawBytes(buffer: buffer_mod.DeviceBuffer, bytes: usize) Error!void {
    if (bytes > buffer.len or (bytes != 0 and buffer.ptr == 0)) return error.CublasLtUnsupported;
}

fn validateWorkspaceAlignment(workspace: buffer_mod.DeviceBuffer) Error!void {
    if (workspace.len == 0) return;
    // cuBLASLt documents workspace as 256-byte aligned. Device allocations
    // satisfy this, but borrowed/subview buffers must be rejected rather than
    // passed to an algorithm selected under a stronger alignment assumption.
    if (workspace.ptr == 0 or (workspace.ptr & 255) != 0) return error.CublasLtUnsupported;
}

fn requireDisjoint(
    a: buffer_mod.DeviceBuffer,
    a_bytes: usize,
    b: buffer_mod.DeviceBuffer,
    b_bytes: usize,
) Error!void {
    if (a_bytes == 0 or b_bytes == 0) return;
    if (a.ptr == 0 or b.ptr == 0) return error.CublasLtUnsupported;
    const a_len: u64 = std.math.cast(u64, a_bytes) orelse return error.CublasLtUnsupported;
    const b_len: u64 = std.math.cast(u64, b_bytes) orelse return error.CublasLtUnsupported;
    const a_end = std.math.add(u64, a.ptr, a_len) catch return error.CublasLtUnsupported;
    const b_end = std.math.add(u64, b.ptr, b_len) catch return error.CublasLtUnsupported;
    if (a.ptr < b_end and b.ptr < a_end) return error.CublasLtUnsupported;
}

// Device addresses stay 64-bit until crossing the native C pointer ABI.
fn devicePointer(address: driver_mod.CUdeviceptr) Error!*anyopaque {
    const native = std.math.cast(usize, address) orelse return error.CublasLtError;
    return @ptrFromInt(native);
}

fn stridedPointerAlignment(ptr: driver_mod.CUdeviceptr, stride: usize, element_bytes: usize, batches: usize) u32 {
    const alignment = cappedPointerAlignment(ptr);
    if (batches <= 1 or stride == 0) return alignment;
    const step = std.math.mul(u64, @intCast(stride), @intCast(element_bytes)) catch return 1;
    return @min(alignment, cappedPointerAlignment(step));
}

fn cappedPointerAlignment(ptr: driver_mod.CUdeviceptr) u32 {
    if (ptr == 0) return 1;
    var alignment: u32 = 1;
    while (alignment < 256 and ptr % (@as(u64, alignment) * 2) == 0) {
        alignment *= 2;
    }
    return alignment;
}

fn checkedMatrixBytes(rows: usize, cols: usize, element_bytes: usize) Error!usize {
    const elements = std.math.mul(usize, rows, cols) catch return error.CublasLtUnsupported;
    return std.math.mul(usize, elements, element_bytes) catch return error.CublasLtUnsupported;
}

fn checkedI64Product(a: u32, b: u32) Error!i64 {
    const product = std.math.mul(u64, a, b) catch return error.CublasLtUnsupported;
    if (product > std.math.maxInt(i64)) return error.CublasLtUnsupported;
    return @intCast(product);
}

fn checkedHeuristicResultCount(returned: c_int, requested: c_int, capacity: usize) Error!usize {
    if (returned <= 0 or requested <= 0 or returned > requested) return error.CublasLtUnsupported;
    const count: usize = @intCast(returned);
    if (count > capacity) return error.CublasLtUnsupported;
    return count;
}

fn firstUsableHeuristicIndex(heuristics: []const MatmulHeuristicResult, workspace_bytes: usize) ?usize {
    for (heuristics, 0..) |heuristic, index| {
        if (heuristic.state == CUBLAS_STATUS_SUCCESS and heuristic.workspace_size <= workspace_bytes) {
            return index;
        }
    }
    return null;
}

fn spinLock(mutex: *std.atomic.Mutex) void {
    while (!mutex.tryLock()) std.atomic.spinLoopHint();
}

fn lockYielding(mutex: *std.atomic.Mutex) void {
    var spins: u8 = 0;
    while (!mutex.tryLock()) {
        if (spins < 64) {
            std.atomic.spinLoopHint();
            spins += 1;
        } else {
            @import("antfly_platform").time.yieldNow();
        }
    }
}

test "tensor core plan keys distinguish incompatible layouts" {
    const common = TensorCorePlanKey{
        .kind = .dense,
        .input_type = CUDA_R_16F,
        .output_type = CUDA_R_32F,
        .batch_count = 1,
        .rows = 256,
        .in_dim = 768,
        .out_dim = 768,
        .workspace_bytes = 4 * 1024 * 1024,
        .alignment_a_bytes = 256,
        .alignment_b_bytes = 256,
        .alignment_c_bytes = 256,
        .alignment_d_bytes = 256,
        .tuning_fingerprint = 0,
    };
    var tf32 = common;
    tf32.allow_tf32 = (MatmulTuning{ .allow_tf32 = true }).normalized().allow_tf32;
    try std.testing.expect(!std.meta.eql(common, tf32));
    var canonical_decode = common;
    canonical_decode.canonical_rows = 32;
    try std.testing.expect(!std.meta.eql(common, canonical_decode));
    var bf16_output = common;
    bf16_output.output_type = CUDA_R_16BF;
    try std.testing.expect(!std.meta.eql(common, bf16_output));
    var bf16_input = bf16_output;
    bf16_input.input_type = CUDA_R_16BF;
    try std.testing.expect(!std.meta.eql(bf16_output, bf16_input));
    var bf16_compute_type = bf16_input;
    bf16_compute_type.bf16_compute_type_reduction = true;
    try std.testing.expect(!std.meta.eql(bf16_input, bf16_compute_type));
    var batched = common;
    batched.kind = .strided_batched;
    try std.testing.expect(!std.meta.eql(common, batched));
    var input_gradient = common;
    input_gradient.kind = .dense_input_gradient;
    try std.testing.expect(!std.meta.eql(common, input_gradient));
    try std.testing.expect(!std.meta.eql(batched, input_gradient));
}

test "matmul tuning fingerprints only normalized tuning behavior" {
    try std.testing.expectEqual(@as(u32, 0), (MatmulTuning{}).fingerprint());
    const compute_type_reduction = (MatmulTuning{ .bf16_compute_type_reduction = true }).normalized();
    try std.testing.expect(!compute_type_reduction.enabled and compute_type_reduction.bf16_compute_type_reduction);
    try std.testing.expectEqual(@as(u32, 0), (MatmulTuning{
        .candidate_count = 16,
        .warmups = 7,
        .iterations = 9,
    }).fingerprint());

    const tuned = MatmulTuning{
        .enabled = true,
        .candidate_count = 8,
        .warmups = 2,
        .iterations = 3,
    };
    try std.testing.expectEqual(@as(u32, 0x0003_0208), tuned.fingerprint());
    try std.testing.expectEqual(
        (MatmulTuning{ .enabled = true, .candidate_count = maximum_matmul_heuristics }).fingerprint(),
        (MatmulTuning{ .enabled = true, .candidate_count = std.math.maxInt(u8) }).fingerprint(),
    );
    try std.testing.expectEqual(
        (MatmulTuning{ .enabled = true, .candidate_count = 1 }).fingerprint(),
        (MatmulTuning{ .enabled = true, .candidate_count = 0 }).fingerprint(),
    );
    try std.testing.expectEqual(
        (MatmulTuning{ .enabled = true, .iterations = 1 }).fingerprint(),
        (MatmulTuning{ .enabled = true, .iterations = 0 }).fingerprint(),
    );
    try std.testing.expectEqual(
        (MatmulTuning{ .enabled = true, .warmups = maximum_matmul_tuning_warmups }).fingerprint(),
        (MatmulTuning{ .enabled = true, .warmups = std.math.maxInt(u8) }).fingerprint(),
    );
    try std.testing.expectEqual(
        (MatmulTuning{ .enabled = true, .iterations = maximum_matmul_tuning_iterations }).fingerprint(),
        (MatmulTuning{ .enabled = true, .iterations = std.math.maxInt(u8) }).fingerprint(),
    );
}

test "heuristic result counts reject invalid library output" {
    try std.testing.expectEqual(@as(usize, 2), try checkedHeuristicResultCount(2, 4, 16));
    try std.testing.expectError(error.CublasLtUnsupported, checkedHeuristicResultCount(0, 4, 16));
    try std.testing.expectError(error.CublasLtUnsupported, checkedHeuristicResultCount(5, 4, 16));
    try std.testing.expectError(error.CublasLtUnsupported, checkedHeuristicResultCount(2, 4, 1));
}

test "heuristic fallback skips failed and oversized algorithms" {
    const heuristics = [_]MatmulHeuristicResult{
        .{
            .algo = .{ .data = @splat(0) },
            .workspace_size = 0,
            .state = 7,
            .waves_count = 0,
            .reserved = @splat(0),
        },
        .{
            .algo = .{ .data = @splat(0) },
            .workspace_size = 4096,
            .state = CUBLAS_STATUS_SUCCESS,
            .waves_count = 0,
            .reserved = @splat(0),
        },
        .{
            .algo = .{ .data = @splat(0) },
            .workspace_size = 1024,
            .state = CUBLAS_STATUS_SUCCESS,
            .waves_count = 0,
            .reserved = @splat(0),
        },
    };
    try std.testing.expectEqual(@as(?usize, 2), firstUsableHeuristicIndex(&heuristics, 2048));
    try std.testing.expectEqual(@as(?usize, null), firstUsableHeuristicIndex(&heuristics, 512));
}

test "pointer alignment is capped at the cuBLASLt preference contract" {
    try std.testing.expectEqual(@as(u32, 1), cappedPointerAlignment(0));
    try std.testing.expectEqual(@as(u32, 1), cappedPointerAlignment(0x1001));
    try std.testing.expectEqual(@as(u32, 16), cappedPointerAlignment(0x1010));
    try std.testing.expectEqual(@as(u32, 256), cappedPointerAlignment(0x2000));
    try std.testing.expectEqual(@as(u32, 256), cappedPointerAlignment(0x1_0000));
}

test "workspace alignment rejects non-device-allocation subviews" {
    try validateWorkspaceAlignment(.{});
    try validateWorkspaceAlignment(.{ .ptr = 0x2000, .len = 4096 });
    try std.testing.expectError(
        error.CublasLtUnsupported,
        validateWorkspaceAlignment(.{ .ptr = 0, .len = 4096 }),
    );
    try std.testing.expectError(
        error.CublasLtUnsupported,
        validateWorkspaceAlignment(.{ .ptr = 0x2080, .len = 4096 }),
    );
}

test "matmul buffers reject overlap and address overflow" {
    try requireDisjoint(
        .{ .ptr = 0x1000, .len = 0x100 },
        0x100,
        .{ .ptr = 0x1100, .len = 0x100 },
        0x100,
    );
    try std.testing.expectError(
        error.CublasLtUnsupported,
        requireDisjoint(
            .{ .ptr = 0x1000, .len = 0x200 },
            0x200,
            .{ .ptr = 0x1100, .len = 0x100 },
            0x100,
        ),
    );
    try std.testing.expectError(
        error.CublasLtUnsupported,
        requireDisjoint(
            .{ .ptr = std.math.maxInt(u64) - 15, .len = 32 },
            32,
            .{ .ptr = 0x2000, .len = 32 },
            32,
        ),
    );
}

test "matrix byte checks reject overflow" {
    try std.testing.expectError(error.CublasLtUnsupported, checkedMatrixBytes(std.math.maxInt(usize), 2, 2));
}

test "LightOnOCR3 CUDA channel GEMM alignment accounts for every strided group" {
    try std.testing.expectEqual(@as(u32, 64), stridedPointerAlignment(4096, 32, 2, 32));
    try std.testing.expectEqual(@as(u32, 128), stridedPointerAlignment(4096, 32, 4, 32));
    try std.testing.expectEqual(@as(u32, 256), stridedPointerAlignment(4096, 32, 2, 1));
    try std.testing.expectEqual(@as(u32, 256), stridedPointerAlignment(4096, 0, 2, 32));
    try std.testing.expectEqual(@as(u32, 32), stridedPointerAlignment(4096 + 32, 64, 2, 32));
}

test "LightOnOCR3 CUDA projection descriptor policy keeps actual rows and conservative dtype scope" {
    var blas: CublasLt = undefined;
    blas.memorilla_f32_prefill = false;
    blas.lighton_projection_profile = .sm121;
    blas.florence_canonical_f16_decode = false;
    const Case = struct { rows: usize, inner: usize, out: usize, query: u32 };
    for ([_]Case{
        .{ .rows = 1, .inner = 2560, .out = 4096, .query = 0 },
        .{ .rows = 1, .inner = 2560, .out = 248320, .query = 16 },
        .{ .rows = 7, .inner = 2560, .out = 248320, .query = 16 },
        .{ .rows = 16, .inner = 2560, .out = 248320, .query = 0 },
        .{ .rows = 85, .inner = 2560, .out = 248320, .query = 16 },
        .{ .rows = 128, .inner = 2560, .out = 248320, .query = 16 },
        .{ .rows = 129, .inner = 2560, .out = 248320, .query = 0 },
        .{ .rows = 16, .inner = 1024, .out = 3072, .query = 0 },
        .{ .rows = 21, .inner = 1024, .out = 6144, .query = 96 },
        .{ .rows = 43, .inner = 1024, .out = 248320, .query = 32 },
        .{ .rows = 43, .inner = 1024, .out = 3072, .query = 0 },
        .{ .rows = 85, .inner = 1024, .out = 6144, .query = 128 },
        .{ .rows = 128, .inner = 1024, .out = 6144, .query = 128 },
        .{ .rows = 85, .inner = 2560, .out = 8192, .query = 0 },
        .{ .rows = 85, .inner = 2560, .out = 4096, .query = 0 },
        .{ .rows = 128, .inner = 2560, .out = 4096, .query = 0 },
        .{ .rows = 129, .inner = 2560, .out = 4096, .query = 0 },
    }) |item| try std.testing.expectEqual(item.query, blas.canonicalDecodeRows(.dense, CUDA_R_16BF, CUDA_R_32F, 1, item.rows, item.inner, item.out, .{}));
    for ([_]TensorCorePlanKind{ .dense_bias, .dense_input_gradient, .strided_batched }) |kind|
        try std.testing.expectEqual(@as(u32, 0), blas.canonicalDecodeRows(kind, CUDA_R_16BF, CUDA_R_32F, 1, 85, 2560, 4096, .{}));
    try std.testing.expectEqual(@as(u32, 0), blas.canonicalDecodeRows(.dense, CUDA_R_16BF, CUDA_R_32F, 2, 85, 2560, 4096, .{}));
    try std.testing.expectEqual(@as(u32, 0), blas.canonicalDecodeRows(.dense, CUDA_R_32F, CUDA_R_32F, 1, 85, 2560, 4096, .{}));
    try std.testing.expectEqual(@as(u32, 0), blas.canonicalDecodeRows(.dense, CUDA_R_16BF, CUDA_R_16BF, 1, 85, 2560, 4096, .{}));
    try std.testing.expectEqual(@as(u32, 0), blas.canonicalDecodeRows(.dense, CUDA_R_16BF, CUDA_R_32F, 1, 85, 2560, 4096, .{ .enabled = true }));
    blas.lighton_projection_profile = .off;
    try std.testing.expectEqual(@as(u32, 0), blas.canonicalDecodeRows(.dense, CUDA_R_16BF, CUDA_R_32F, 1, 85, 2560, 4096, .{}));
}

test "Memorilla CUDA F32 projection policy preserves dtype geometry and decode boundaries" {
    var blas = CublasLt{ .lib = undefined, .handle = undefined, .owner_context = undefined, .owner_device = undefined, .fns = undefined };
    try std.testing.expect(!blas.memorilla_f32_prefill);
    try std.testing.expectEqual(@as(u32, 0), blas.canonicalDecodeRows(.dense, CUDA_R_32F, CUDA_R_32F, 1, 64, 4096, 4096, .{}));
    blas.memorilla_f32_prefill = true;
    for ([_]usize{ 33, 53, 64, 96, 128 }) |rows| {
        try std.testing.expectEqual(@as(u32, 256), blas.canonicalDecodeRows(.dense, CUDA_R_32F, CUDA_R_32F, 1, rows, 4096, 4096, .{}));
        try std.testing.expectEqual(@as(u32, 256), blas.canonicalDecodeRows(.dense, CUDA_R_32F, CUDA_R_32F, 1, rows, 12288, 4096, .{}));
        try std.testing.expectEqual(MemorillaF32Projection.second_heuristic, memorillaF32Projection(true, .dense, CUDA_R_32F, CUDA_R_32F, 1, rows, 4096, 12288, .{}));
    }
    for ([_]usize{ 0, 1, 16, 32, 129, 256, 1024 }) |rows|
        try std.testing.expectEqual(MemorillaF32Projection.ordinary, memorillaF32Projection(true, .dense, CUDA_R_32F, CUDA_R_32F, 1, rows, 4096, 12288, .{}));
    for ([_]TensorCorePlanKind{ .dense_bias, .dense_input_gradient, .strided_batched }) |kind|
        try std.testing.expectEqual(MemorillaF32Projection.ordinary, memorillaF32Projection(true, kind, CUDA_R_32F, CUDA_R_32F, 1, 64, 12288, 4096, .{}));
    try std.testing.expectEqual(MemorillaF32Projection.ordinary, memorillaF32Projection(true, .dense, CUDA_R_32F, CUDA_R_32F, 2, 64, 12288, 4096, .{}));
    try std.testing.expectEqual(MemorillaF32Projection.ordinary, memorillaF32Projection(true, .dense, CUDA_R_16BF, CUDA_R_32F, 1, 64, 12288, 4096, .{}));
    try std.testing.expectEqual(MemorillaF32Projection.ordinary, memorillaF32Projection(true, .dense, CUDA_R_16F, CUDA_R_32F, 1, 64, 12288, 4096, .{}));
    try std.testing.expectEqual(MemorillaF32Projection.ordinary, memorillaF32Projection(true, .dense, CUDA_R_32F, CUDA_R_16BF, 1, 64, 12288, 4096, .{}));
    try std.testing.expectEqual(MemorillaF32Projection.ordinary, memorillaF32Projection(true, .dense, CUDA_R_32F, CUDA_R_32F, 1, 64, 4096, 1024, .{}));
    try std.testing.expectEqual(MemorillaF32Projection.ordinary, memorillaF32Projection(true, .dense, CUDA_R_32F, CUDA_R_32F, 1, 64, 2560, 4096, .{}));
    try std.testing.expectEqual(MemorillaF32Projection.ordinary, memorillaF32Projection(true, .dense, CUDA_R_32F, CUDA_R_32F, 1, 64, 4096, 12288, .{ .enabled = true }));
}

test "GLiNER BF16 projections bounded plan replacement preserves borrowers and captured replay" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    var ctx = context_mod.CudaContext.initDefault() catch |err| {
        if (@import("antfly_platform").env.getenvBool("ANTFLY_REQUIRE_CUDA_TESTS")) return err;
        return error.SkipZigTest;
    };
    defer ctx.deinit();
    var blas = try CublasLt.openWithAllocator(std.testing.allocator, &ctx);
    defer blas.deinit();
    try blas.setPlanCacheCapacity(2);
    const width = 64;
    var input = try buffer_mod.DeviceBuffer.alloc(&ctx, 8 * width * 2);
    defer input.free(&ctx);
    var weight = try buffer_mod.DeviceBuffer.alloc(&ctx, width * width * 2);
    defer weight.free(&ctx);
    var output = try buffer_mod.DeviceBuffer.alloc(&ctx, 8 * width * 4);
    defer output.free(&ctx);
    const values: [8 * width]u16 = @splat(0x3f80);
    var weights: [width * width]u16 = @splat(0);
    for (0..width) |i| weights[i * width + i] = 0x3f80;
    try input.copyFromHost(&ctx, std.mem.sliceAsBytes(&values));
    try weight.copyFromHost(&ctx, std.mem.sliceAsBytes(&weights));
    for (1..3) |rows| try blas.matmulBf16WeightF32Out(&ctx, output, input, weight, .{}, rows, width, width);
    const invocation = TensorCoreInvocation{ .dst = output, .input = input, .weight = weight, .workspace = .{} };
    // Hold one host borrower while a different shape fills/replaces the other
    // slot. An implementation that evicts a borrowed descriptor fails here.
    var held = try blas.tensorCorePlanFor(.dense, CUDA_R_16BF, CUDA_R_32F, 1, 1, width, width, 0, .{}, &ctx, invocation, false);
    var held_active = true;
    defer if (held_active) held.deinit(&blas);
    const held_key = held.cached_key.?;
    try blas.matmulBf16WeightF32Out(&ctx, output, input, weight, .{}, 3, width, width);
    try std.testing.expect(blas.tensor_core_plans.contains(held_key));
    const misses = blas.plan_cache_misses;
    const hits = blas.plan_cache_hits;
    try blas.matmulBf16WeightF32Out(&ctx, output, input, weight, .{}, 3, width, width);
    try std.testing.expectEqual(misses, blas.plan_cache_misses);
    try std.testing.expectEqual(hits + 1, blas.plan_cache_hits);
    try std.testing.expectEqual(@as(usize, 1), blas.plan_cache_evictions);
    var other = try blas.tensorCorePlanFor(.dense, CUDA_R_16BF, CUDA_R_32F, 1, 3, width, width, 0, .{}, &ctx, invocation, false);
    var other_active = true;
    defer if (other_active) other.deinit(&blas);
    // With every slot borrowed, a miss may run uncached but cannot invalidate
    // either outstanding lease. Once released, that shape can be admitted.
    const uncached = blas.uncached_plans;
    try blas.matmulBf16WeightF32Out(&ctx, output, input, weight, .{}, 4, width, width);
    try std.testing.expectEqual(uncached + 1, blas.uncached_plans);
    other.deinit(&blas);
    other_active = false;
    held.deinit(&blas);
    held_active = false;
    try blas.matmulBf16WeightF32Out(&ctx, output, input, weight, .{}, 4, width, width);
    const admitted_misses = blas.plan_cache_misses;
    try blas.matmulBf16WeightF32Out(&ctx, output, input, weight, .{}, 4, width, width);
    try std.testing.expectEqual(admitted_misses, blas.plan_cache_misses);

    // Also exercise capture begun through the driver rather than the local
    // debug flag. A captured hit pins its descriptor through later churn.
    try ctx.makeCurrent();
    try ctx.driver.check(ctx.driver.fns.cuStreamBeginCapture(ctx.stream, driver_mod.CU_STREAM_CAPTURE_MODE_RELAXED));
    var capturing = true;
    errdefer if (capturing) {
        const abandoned = ctx.endStreamCapture() catch null;
        ctx.destroyGraph(abandoned);
    };
    try std.testing.expect(!ctx.debug_graph_capture_active);
    try blas.matmulBf16WeightF32Out(&ctx, output, input, weight, .{}, 4, width, width);
    const graph = try ctx.endStreamCapture();
    capturing = false;
    defer ctx.destroyGraph(graph);
    const exec = try ctx.instantiateGraph(graph);
    defer ctx.destroyGraphExec(exec);
    for (5..9) |rows| try blas.matmulBf16WeightF32Out(&ctx, output, input, weight, .{}, rows, width, width);
    var entries = blas.tensor_core_plans.iterator();
    var pinned = false;
    while (entries.next()) |entry| {
        if (entry.key_ptr.rows == 4) pinned = entry.value_ptr.capture_pinned;
        try std.testing.expectEqual(@as(usize, 0), entry.value_ptr.borrowers);
    }
    try std.testing.expect(pinned);
    try std.testing.expectEqual(@as(usize, 2), blas.tensor_core_plans.count());
    const fresh: [8 * width]u16 = @splat(0x4000);
    try input.copyFromHost(&ctx, std.mem.sliceAsBytes(&fresh));
    try ctx.launchGraph(exec);
    var actual: [4 * width]f32 = undefined;
    try output.copyToHost(&ctx, std.mem.sliceAsBytes(&actual));
    try ctx.synchronize();
    for (actual) |value| try std.testing.expectEqual(@as(f32, 2), value);
    try std.testing.expectEqual(@as(usize, 0), blas.matmul_tuning_searches);
}

test "prepared vendor plans validate exact physical geometry before any CUDA access" {
    for ([_]CublasLt.DensePrecision{ .f32, .f16, .bf16 }) |precision| {
        for ([_]bool{ false, true }) |with_bias| {
            // Deliberately no driver/SDK table: every validation here must be
            // metadata-only. Only immutable policy inputs are initialized.
            var blas: CublasLt = undefined;
            blas.lighton_projection_profile = .off;
            blas.florence_canonical_f16_decode = false;
            const bytes: usize = if (precision == .f32) 4 else 2;
            var invocation = TensorCoreInvocation{
                .input = .{ .ptr = 0x10000, .len = 3 * 32 * bytes },
                .weight = .{ .ptr = 0x20000, .len = 16 * 32 * bytes },
                .dst = .{ .ptr = 0x30000, .len = 3 * 16 * 4 },
                .workspace = .{ .ptr = 0x40000, .len = 4096 },
                .bias = if (with_bias) .{ .ptr = 0x50000, .len = 16 * 4 } else null,
            };
            const key = blas.tensorCoreKey(if (with_bias) .dense_bias else .dense, precision.native(), CUDA_R_32F, 1, 3, 32, 16, invocation.workspace.len, .{}, invocation);
            const prepared = CublasLt.PreparedDense{
                .owner = &blas,
                .plan = undefined,
                .key = key,
                .tuning = .{},
                .precision = precision,
                .with_bias = with_bias,
            };
            try prepared.validate(invocation);
            var changed = invocation;
            changed.workspace.len *= 2;
            try std.testing.expectError(error.CublasLtUnsupported, prepared.validate(changed));
            changed = invocation;
            changed.input.ptr += bytes;
            try std.testing.expectError(error.CublasLtUnsupported, prepared.validate(changed));
            changed = invocation;
            changed.workspace.ptr = invocation.weight.ptr;
            try std.testing.expectError(error.CublasLtUnsupported, prepared.validate(changed));
            changed = invocation;
            changed.input.len -= bytes;
            try std.testing.expectError(error.CublasLtUnsupported, prepared.validate(changed));
            // Address changes with the same proven alignment are legal for a
            // fresh frame binding; captured graph address checks remain owned
            // by the physical frame, independently of vendor legality.
            invocation.input.ptr += 256;
            try prepared.validate(invocation);
            if (precision == .f16) {
                blas.florence_canonical_f16_decode = true;
                try std.testing.expectError(error.CublasLtUnsupported, prepared.validate(invocation));
            }
        }
    }
}

test "prepared vendor descriptor ownership survives source retirement and every SDK failure" {
    const Fake = VendorTestSdk;
    var blas: CublasLt = undefined;
    blas.fns = undefined;
    blas.fns.cublasLtMatmulDescCreate = &Fake.descCreate;
    blas.fns.cublasLtMatrixLayoutCreate = &Fake.layoutCreate;
    blas.fns.cublasLtMatmulDescDestroy = &Fake.destroy;
    blas.fns.cublasLtMatrixLayoutDestroy = &Fake.destroy;
    blas.fns.cublasLtMatmulDescSetAttribute = &Fake.attribute;
    blas.fns.cublasLtMatrixLayoutSetAttribute = &Fake.attribute;
    blas.fns.cublasLtMatmulPreferenceCreate = &Fake.preferenceCreate;
    blas.fns.cublasLtMatmulPreferenceDestroy = &Fake.destroy;
    blas.fns.cublasLtMatmulPreferenceSetAttribute = &Fake.attribute;
    blas.fns.cublasLtMatmulAlgoGetHeuristic = &Fake.heuristic;
    blas.fns.cublasLtMatmulAlgoCheck = &Fake.algoCheck;
    blas.handle = null;
    blas.florence_canonical_f16_decode = false;
    blas.lighton_projection_profile = .off;
    const invocation = TensorCoreInvocation{
        .input = .{ .ptr = 0x10000, .len = 3 * 32 * 2 },
        .weight = .{ .ptr = 0x20000, .len = 16 * 32 * 2 },
        .dst = .{ .ptr = 0x30000, .len = 3 * 16 * 4 },
        .workspace = .{ .ptr = 0x40000, .len = 4096 },
        .bias = .{ .ptr = 0x50000, .len = 16 * 4 },
    };
    for ([_]TensorCorePlanKind{ .dense, .dense_bias, .dense_input_gradient, .strided_batched }) |kind| {
        const key = blas.tensorCoreKey(kind, CUDA_R_16F, CUDA_R_32F, 1, 3, 32, 16, 4096, .{}, invocation);
        // Exercise the actual descriptor builder on each failing SDK call,
        // not a mirror of its cleanup logic or an allocator-only simulation.
        for ([_]Status{ CUBLAS_STATUS_NOT_SUPPORTED, 3 }) |failure_status| {
            var failure: usize = 1;
            while (true) : (failure += 1) {
                Fake.reset(failure);
                Fake.failure_status = failure_status;
                const result = blas.createTensorCoreDescriptors(key, invocation);
                if (result) |plan| {
                    try std.testing.expect(failure > Fake.calls);
                    try std.testing.expectEqual(@as(usize, 5), Fake.count());
                    blas.destroyTensorCorePlan(plan);
                    try std.testing.expectEqual(@as(usize, 0), Fake.count());
                    break;
                } else |err| {
                    try std.testing.expectEqual(if (failure_status == CUBLAS_STATUS_NOT_SUPPORTED) error.CublasLtUnsupported else error.CublasLtError, err);
                    try std.testing.expectEqual(@as(usize, 0), Fake.count());
                }
            }
        }
        Fake.reset(0);
        var cached = try blas.createTensorCoreDescriptors(key, invocation);
        cached.algo = .{ .data = @splat(17) };
        cached.workspace_size = 256;
        cached.selection = .heuristic;
        const owned = try blas.cloneTensorCorePlan(key, invocation, cached);
        try std.testing.expectEqual(@as(usize, 10), Fake.count());
        blas.destroyTensorCorePlan(cached);
        try std.testing.expectEqual(@as(usize, 5), Fake.count());
        try std.testing.expectEqual(cached.algo.data, owned.algo.data);
        try std.testing.expectEqual(cached.workspace_size, owned.workspace_size);
        blas.destroyTensorCorePlan(owned);
        try std.testing.expectEqual(@as(usize, 0), Fake.count());
    }
    // Exercise the SAME cold descriptor/heuristic/AlgoCheck implementation.
    // No driver table, stream, buffers or numerical function is initialized:
    // any accidental probe/submission would access undefined state.
    for ([_]CublasLt.DensePrecision{ .f32, .bf16 }) |output_precision| {
        const layout = CublasLt.DenseLayout{ .request = .{ .precision = .bf16, .output_precision = output_precision, .rows = 3, .in_dim = 32, .out_dim = 16 }, .workspace_bytes = 4096 };
        const cold_key = try layout.key(&blas);
        var no_driver: context_mod.CudaContext = undefined;
        for ([_]Status{ CUBLAS_STATUS_NOT_SUPPORTED, 3 }) |failure_status| {
            var failure: usize = 1;
            while (true) : (failure += 1) {
                Fake.reset(failure);
                Fake.failure_status = failure_status;
                if (blas.createTensorCorePlanFacts(cold_key, .{}, &no_driver, null, true)) |plan| {
                    try std.testing.expect(failure > Fake.calls);
                    try std.testing.expectEqual(@as(usize, 5), Fake.count());
                    const recipe = CublasLt.DenseRecipe{ .owner = &blas, .key = cold_key, .algo = plan.algo, .workspace_size = plan.workspace_size, .selection = plan.selection, .precision = .bf16, .tuning = .{} };
                    blas.destroyTensorCorePlan(plan);
                    try std.testing.expectEqual(@as(usize, 0), Fake.count());
                    var exact = invocation;
                    exact.bias = null;
                    try recipe.validate(exact);
                    try std.testing.expect(recipe.matchesLayout(layout));
                    var changed = layout;
                    changed.workspace_bytes += 256;
                    try std.testing.expect(!recipe.matchesLayout(changed));
                    try std.testing.expectEqual(@as([8]u64, @splat(17)), recipe.algo.data);
                    break;
                } else |err| {
                    try std.testing.expectEqual(if (failure_status == CUBLAS_STATUS_NOT_SUPPORTED) error.CublasLtUnsupported else error.CublasLtError, err);
                    try std.testing.expectEqual(@as(usize, 0), Fake.count());
                }
            }
        }
        Fake.reset(0);
        try std.testing.expectError(error.CublasLtUnsupported, blas.createTensorCorePlanFacts(cold_key, .{ .enabled = true }, &no_driver, null, true));
        try std.testing.expectEqual(@as(usize, 0), Fake.calls);
    }
    // Only SDK NOT_SUPPORTED is a compatibility decline; real SDK allocation
    // and execution failures keep the existing public error classification.
    try std.testing.expectError(error.CublasLtUnsupported, blas.checkDiscovery(CUBLAS_STATUS_NOT_SUPPORTED, true));
    try std.testing.expectError(error.CublasLtError, blas.checkDiscovery(3, true));
}

test "eager dense readiness is exact metadata only and rejects cleanup pending cache entries" {
    var blas: CublasLt = undefined;
    blas.florence_canonical_f16_decode = false;
    blas.lighton_projection_profile = .off;
    blas.tensor_core_plans = .empty;
    blas.tensor_core_plans_mutex = .unlocked;
    blas.plan_cache_cleanup_pending = false;
    defer blas.tensor_core_plans.deinit(std.testing.allocator);
    const layout = CublasLt.DenseLayout{ .request = .{ .precision = .f32, .rows = 128, .in_dim = 384, .out_dim = 384 }, .workspace_bytes = 0 };
    try std.testing.expect(!blas.hasDenseLayout(layout));
    // Value contents and every SDK/driver field deliberately remain undefined:
    // readiness may inspect only the exact cache key under its existing lock.
    try blas.tensor_core_plans.put(std.testing.allocator, try layout.key(&blas), undefined);
    try std.testing.expect(blas.hasDenseLayout(layout));
    var changed = layout;
    changed.request.rows += 1;
    try std.testing.expect(!blas.hasDenseLayout(changed));
    changed = layout;
    changed.alignments[1] = 128;
    try std.testing.expect(!blas.hasDenseLayout(changed));
    changed = layout;
    changed.request.rows = 0;
    try std.testing.expect(!blas.hasDenseLayout(changed));
    blas.plan_cache_cleanup_pending = true;
    try std.testing.expect(!blas.hasDenseLayout(layout));
}

test "cold vendor layout and recipe reject malformed metadata before any CUDA or SDK access" {
    var blas: CublasLt = undefined;
    blas.florence_canonical_f16_decode = false;
    blas.lighton_projection_profile = .off;
    var no_driver: context_mod.CudaContext = undefined;
    const layout = CublasLt.DenseLayout{ .request = .{ .precision = .bf16, .rows = 3, .in_dim = 32, .out_dim = 16 }, .workspace_bytes = 4096 };
    var changed = layout;
    changed.request.rows = 0;
    try std.testing.expectError(error.CublasLtUnsupported, blas.prepareDenseLayout(&no_driver, changed));
    changed = layout;
    changed.request.with_bias = true;
    try std.testing.expectError(error.CublasLtUnsupported, blas.prepareDenseLayout(&no_driver, changed));
    changed = layout;
    changed.alignments[1] = 192;
    try std.testing.expectError(error.CublasLtUnsupported, blas.prepareDenseLayout(&no_driver, changed));
    changed = layout;
    changed.alignments[3] = 512;
    try std.testing.expectError(error.CublasLtUnsupported, blas.prepareDenseLayout(&no_driver, changed));
    const recipe = CublasLt.DenseRecipe{ .owner = &blas, .key = try layout.key(&blas), .algo = undefined, .workspace_size = 256, .selection = .heuristic, .precision = .bf16, .tuning = .{} };
    var invocation = TensorCoreInvocation{ .input = .{ .ptr = 0x10000, .len = 3 * 32 * 2 }, .weight = .{ .ptr = 0x20000, .len = 16 * 32 * 2 }, .dst = .{ .ptr = 0x30000, .len = 3 * 16 * 4 }, .workspace = .{ .ptr = 0x40000, .len = 4096 } };
    try recipe.validate(invocation);
    invocation.weight.ptr += 2;
    try std.testing.expectError(error.CublasLtUnsupported, blas.bindDenseRecipe(&no_driver, &recipe, invocation));
    invocation.weight.ptr -= 2;
    invocation.workspace.len -= 1;
    try std.testing.expectError(error.CublasLtUnsupported, blas.bindDenseRecipe(&no_driver, &recipe, invocation));
    var foreign: CublasLt = undefined;
    try std.testing.expectError(error.CublasLtUnsupported, foreign.bindDenseRecipe(&no_driver, &recipe, invocation));
}

test "untuned vendor preflight rejects malformed real bindings before any context SDK or input access" {
    var blas: CublasLt = undefined;
    blas.florence_canonical_f16_decode = false;
    blas.lighton_projection_profile = .off;
    var no_driver: context_mod.CudaContext = undefined;
    const request = CublasLt.DenseRequest{ .precision = .f16, .rows = 3, .in_dim = 32, .out_dim = 16 };
    const valid = TensorCoreInvocation{ .input = .{ .ptr = 0x10000, .len = 3 * 32 * 2 }, .weight = .{ .ptr = 0x20000, .len = 16 * 32 * 2 }, .dst = .{ .ptr = 0x30000, .len = 3 * 16 * 4 }, .workspace = .{ .ptr = 0x40000, .len = 4096 } };
    var changed = valid;
    changed.input.len -= 1;
    try std.testing.expectError(error.CublasLtUnsupported, blas.preflightUntunedDense(&no_driver, request, changed));
    changed = valid;
    changed.dst.ptr = changed.weight.ptr;
    try std.testing.expectError(error.CublasLtUnsupported, blas.preflightUntunedDense(&no_driver, request, changed));
    changed = valid;
    changed.workspace.ptr = changed.input.ptr;
    try std.testing.expectError(error.CublasLtUnsupported, blas.preflightUntunedDense(&no_driver, request, changed));
    var tuned = request;
    tuned.tuning.enabled = true;
    try std.testing.expectError(error.CublasLtUnsupported, blas.preflightUntunedDense(&no_driver, tuned, valid));
}

const VendorTestSdk = struct {
    var calls: usize = 0;
    var fail_at: usize = 0;
    var failure_status: Status = CUBLAS_STATUS_NOT_SUPPORTED;
    var next_id: usize = 1;
    var candidate_count: usize = 1;
    var live: [4096]bool = @splat(false);
    fn status() Status {
        calls += 1;
        return if (calls == fail_at) failure_status else CUBLAS_STATUS_SUCCESS;
    }
    fn create(target: *?*anyopaque) Status {
        const result = status();
        if (result != CUBLAS_STATUS_SUCCESS) return result;
        std.debug.assert(next_id < live.len);
        target.* = @ptrFromInt(next_id);
        live[next_id] = true;
        next_id += 1;
        return result;
    }
    fn descCreate(target: *MatmulDesc, _: c_int, _: c_int) callconv(.c) Status {
        return create(target);
    }
    fn layoutCreate(target: *MatrixLayout, _: c_int, _: u64, _: u64, _: i64) callconv(.c) Status {
        return create(target);
    }
    fn destroy(target: ?*anyopaque) callconv(.c) Status {
        const index = @intFromPtr(target.?);
        std.debug.assert(live[index]);
        live[index] = false;
        return CUBLAS_STATUS_SUCCESS;
    }
    fn attribute(_: ?*anyopaque, _: c_int, _: ?*const anyopaque, _: usize) callconv(.c) Status {
        return status();
    }
    fn preferenceCreate(target: *MatmulPreference) callconv(.c) Status {
        return create(target);
    }
    fn heuristic(_: Handle, _: MatmulDesc, _: MatrixLayout, _: MatrixLayout, _: MatrixLayout, _: MatrixLayout, _: MatmulPreference, requested: c_int, results: [*]MatmulHeuristicResult, returned: *c_int) callconv(.c) Status {
        const result = status();
        if (result != CUBLAS_STATUS_SUCCESS) return result;
        std.debug.assert(requested > 0);
        const heuristic_count = @min(@as(usize, @intCast(requested)), candidate_count);
        for (0..heuristic_count) |index| results[index] = .{ .algo = .{ .data = @splat(17 + index) }, .workspace_size = 256, .state = CUBLAS_STATUS_SUCCESS, .waves_count = 0, .reserved = @splat(0) };
        returned.* = @intCast(heuristic_count);
        return result;
    }
    fn algoCheck(_: Handle, _: MatmulDesc, _: MatrixLayout, _: MatrixLayout, _: MatrixLayout, _: MatrixLayout, algo: *const MatmulAlgo, checked: *MatmulHeuristicResult) callconv(.c) Status {
        const result = status();
        if (result != CUBLAS_STATUS_SUCCESS) return result;
        checked.* = .{ .algo = algo.*, .workspace_size = 256, .state = CUBLAS_STATUS_SUCCESS, .waves_count = 0, .reserved = @splat(0) };
        return result;
    }
    fn count() usize {
        var result: usize = 0;
        for (live) |value| result += @intFromBool(value);
        return result;
    }
    fn reset(failure: usize) void {
        calls = 0;
        candidate_count = 1;
        fail_at = failure;
        failure_status = CUBLAS_STATUS_NOT_SUPPORTED;
        next_id = 1;
        live = @splat(false);
    }
};

const VendorDispatchTestContext = struct {
    var submissions: usize = 0;
    var submit_failure: usize = 0;
    var events: usize = 0;
    var event_failure: bool = false;
    fn current(_: driver_mod.CUcontext) callconv(.c) driver_mod.CUresult {
        return 0;
    }
    fn capture(_: driver_mod.CUstream, state: *driver_mod.CUstreamCaptureStatus) callconv(.c) driver_mod.CUresult {
        state.* = 0;
        return 0;
    }
    fn stream(_: driver_mod.CUstream) callconv(.c) driver_mod.CUresult {
        return 0;
    }
    fn eventCreate(event: *driver_mod.CUevent, _: c_uint) callconv(.c) driver_mod.CUresult {
        if (event_failure) return 1;
        events += 1;
        event.* = @ptrFromInt(events);
        return 0;
    }
    fn eventDestroy(_: driver_mod.CUevent) callconv(.c) driver_mod.CUresult {
        std.debug.assert(events != 0);
        events -= 1;
        return 0;
    }
    fn eventRecord(_: driver_mod.CUevent, _: driver_mod.CUstream) callconv(.c) driver_mod.CUresult {
        return 0;
    }
    fn eventWait(_: driver_mod.CUevent) callconv(.c) driver_mod.CUresult {
        return 0;
    }
    fn elapsed(value: *f32, _: driver_mod.CUevent, _: driver_mod.CUevent) callconv(.c) driver_mod.CUresult {
        value.* = 1;
        return 0;
    }
    fn errorText(_: driver_mod.CUresult, text: *?[*:0]const u8) callconv(.c) driver_mod.CUresult {
        text.* = "EXPECTED_TEST_EVENT_FAILURE";
        return 0;
    }
    const F = @TypeOf(@as(CublasLt, undefined).fns.cublasLtMatmul);
    const P = @typeInfo(@typeInfo(F).pointer.child).@"fn".param_types;
    fn matmul(_: P[0].?, _: P[1].?, _: P[2].?, _: P[3].?, _: P[4].?, _: P[5].?, _: P[6].?, _: P[7].?, _: P[8].?, _: P[9].?, _: P[10].?, _: P[11].?, _: P[12].?, _: P[13].?, _: P[14].?, _: P[15].?) callconv(.c) Status {
        submissions += 1;
        return if (submissions == submit_failure) 13 else 0;
    }
    fn context() context_mod.CudaContext {
        submissions = 0;
        submit_failure = 0;
        events = 0;
        event_failure = false;
        var driver: driver_mod.CudaDriver = undefined;
        driver.fns.cuCtxSetCurrent = current;
        driver.fns.cuStreamIsCapturing = capture;
        driver.fns.cuStreamSynchronize = stream;
        driver.fns.cuEventCreate = eventCreate;
        driver.fns.cuEventDestroy = eventDestroy;
        driver.fns.cuEventRecord = eventRecord;
        driver.fns.cuEventSynchronize = eventWait;
        driver.fns.cuEventElapsedTime = elapsed;
        driver.fns.cuGetErrorName = errorText;
        driver.fns.cuGetErrorString = errorText;
        return .{ .driver = driver, .ctx = @ptrFromInt(1), .device = 0, .stream = null, .info = .{} };
    }
    fn owner(allocator: std.mem.Allocator) CublasLt {
        var value = CublasLt{ .allocator = allocator, .lib = undefined, .handle = null, .owner_context = @ptrFromInt(1), .owner_device = 0, .fns = undefined };
        value.fns.cublasLtMatmulDescCreate = VendorTestSdk.descCreate;
        value.fns.cublasLtMatrixLayoutCreate = VendorTestSdk.layoutCreate;
        value.fns.cublasLtMatmulDescDestroy = VendorTestSdk.destroy;
        value.fns.cublasLtMatrixLayoutDestroy = VendorTestSdk.destroy;
        value.fns.cublasLtMatmulDescSetAttribute = VendorTestSdk.attribute;
        value.fns.cublasLtMatrixLayoutSetAttribute = VendorTestSdk.attribute;
        value.fns.cublasLtMatmulPreferenceCreate = VendorTestSdk.preferenceCreate;
        value.fns.cublasLtMatmulPreferenceDestroy = VendorTestSdk.destroy;
        value.fns.cublasLtMatmulPreferenceSetAttribute = VendorTestSdk.attribute;
        value.fns.cublasLtMatmulAlgoGetHeuristic = VendorTestSdk.heuristic;
        value.fns.cublasLtMatmulAlgoCheck = VendorTestSdk.algoCheck;
        value.fns.cublasLtMatmul = matmul;
        return value;
    }
    fn close(owner_ptr: *CublasLt, allocator: std.mem.Allocator) void {
        var plans = owner_ptr.tensor_core_plans.valueIterator();
        while (plans.next()) |entry| owner_ptr.destroyTensorCorePlan(entry.plan);
        owner_ptr.tensor_core_plans.deinit(allocator);
        std.debug.assert(VendorTestSdk.count() == 0 and events == 0);
    }
    const invocation = TensorCoreInvocation{ .input = .{ .ptr = 0x10000, .len = 3 * 32 * 2 }, .weight = .{ .ptr = 0x20000, .len = 16 * 32 * 2 }, .dst = .{ .ptr = 0x30000, .len = 3 * 16 * 4 }, .workspace = .{ .ptr = 0x40000, .len = 4096 } };
    const request = CublasLt.DenseRequest{ .precision = .bf16, .rows = 3, .in_dim = 32, .out_dim = 16, .tuning = .{ .enabled = true, .candidate_count = 2, .warmups = 1, .iterations = 1 } };
};

test "BF16 deferred vendor metadata grouped all OOM releases every descriptor before any submission" {
    const Check = struct {
        fn run(a: std.mem.Allocator) !void {
            VendorTestSdk.reset(0);
            VendorTestSdk.candidate_count = 2;
            var ctx = VendorDispatchTestContext.context();
            var blas = VendorDispatchTestContext.owner(a);
            defer VendorDispatchTestContext.close(&blas, a);
            var first = try blas.preflightDense(&ctx, VendorDispatchTestContext.request, VendorDispatchTestContext.invocation);
            defer first.deinit();
            try std.testing.expect(blas.tensor_core_tuning_mutex.tryLock());
            blas.tensor_core_tuning_mutex.unlock();
            var second = try blas.preflightDense(&ctx, VendorDispatchTestContext.request, VendorDispatchTestContext.invocation);
            defer second.deinit();
            try std.testing.expect(blas.tensor_core_tuning_mutex.tryLock());
            blas.tensor_core_tuning_mutex.unlock();
            try std.testing.expect(first.lease.deferred_tuning != null and second.lease.deferred_tuning != null);
            try std.testing.expectEqual(@as(usize, 0), VendorDispatchTestContext.submissions);
            try std.testing.expectEqual(@as(usize, 0), blas.tensor_core_plans.count());
        }
    };
    try platform.allocator.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

test "BF16 deferred grouped vendor timing publishes once then warm dispatch allocates no metadata" {
    const a = std.testing.allocator;
    VendorTestSdk.reset(0);
    VendorTestSdk.candidate_count = 2;
    var ctx = VendorDispatchTestContext.context();
    var blas = VendorDispatchTestContext.owner(a);
    defer VendorDispatchTestContext.close(&blas, a);
    {
        var first = try blas.preflightDense(&ctx, VendorDispatchTestContext.request, VendorDispatchTestContext.invocation);
        defer first.deinit();
        var second = try blas.preflightDense(&ctx, VendorDispatchTestContext.request, VendorDispatchTestContext.invocation);
        defer second.deinit();
        try std.testing.expectEqual(@as(usize, 0), VendorDispatchTestContext.submissions);
        try std.testing.expectEqual(MatmulSelection.tuned, try first.submitSelection(&ctx));
        try std.testing.expect(blas.tensor_core_tuning_mutex.tryLock());
        blas.tensor_core_tuning_mutex.unlock();
        try std.testing.expectEqual(@as(usize, 5), VendorDispatchTestContext.submissions);
        try std.testing.expectEqual(MatmulSelection.tuned, try second.submitSelection(&ctx));
        try std.testing.expectEqual(@as(usize, 6), VendorDispatchTestContext.submissions);
        try std.testing.expectEqual(@as(usize, 1), blas.tensor_core_plans.count());
    }
    var failing = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    blas.allocator = failing.allocator();
    defer blas.allocator = a;
    var warm = try blas.preflightDense(&ctx, VendorDispatchTestContext.request, VendorDispatchTestContext.invocation);
    defer warm.deinit();
    try std.testing.expect(warm.lease.deferred_tuning == null);
    try warm.submit(&ctx);
    try std.testing.expect(!failing.has_induced_failure);
    try std.testing.expectEqual(@as(usize, 7), VendorDispatchTestContext.submissions);
}

test "CUDA gated projection dense series rebinds equally aligned storage under one lease" {
    const a = std.testing.allocator;
    VendorTestSdk.reset(0);
    var ctx = VendorDispatchTestContext.context();
    var blas = VendorDispatchTestContext.owner(a);
    defer VendorDispatchTestContext.close(&blas, a);
    const first = VendorDispatchTestContext.invocation;
    const request = CublasLt.DenseRequest{ .precision = .f16, .rows = 3, .in_dim = 32, .out_dim = 16 };
    try std.testing.expectError(error.CublasLtUnsupported, blas.borrowDenseSeries(&ctx, VendorDispatchTestContext.request, first));
    var series = try blas.borrowDenseSeries(&ctx, request, first);
    defer series.deinit();
    try std.testing.expectEqual(@as(usize, 0), blas.tensor_core_plans.count());
    try series.submit(&ctx, first);
    var next = first;
    next.weight.ptr += first.weight.len;
    next.dst.ptr += 256;
    try series.submit(&ctx, next);
    try std.testing.expectEqual(@as(usize, 1), blas.tensor_core_plans.count());
    try std.testing.expectEqual(@as(usize, 1), blas.tensor_core_plans.get(series.key).?.borrowers);
    next.weight.ptr += 2;
    try std.testing.expectError(error.CublasLtUnsupported, series.submit(&ctx, next));
    next = first;
    next.dst.ptr = next.input.ptr;
    try std.testing.expectError(error.CublasLtUnsupported, series.submit(&ctx, next));
    next = first;
    next.workspace.len = 0;
    try std.testing.expectError(error.CublasLtUnsupported, series.submit(&ctx, next));
    try std.testing.expectEqual(@as(usize, 2), VendorDispatchTestContext.submissions);
    try std.testing.expectEqual(@as(usize, 0), VendorDispatchTestContext.events);
}

test "BF16 deferred tuning SDK failure drains retains unpublished ownership and refuses replay" {
    const a = std.testing.allocator;
    VendorTestSdk.reset(0);
    VendorTestSdk.candidate_count = 2;
    var ctx = VendorDispatchTestContext.context();
    var blas = VendorDispatchTestContext.owner(a);
    defer VendorDispatchTestContext.close(&blas, a);
    var plan = try blas.preflightDense(&ctx, VendorDispatchTestContext.request, VendorDispatchTestContext.invocation);
    defer plan.deinit();
    VendorDispatchTestContext.submit_failure = 2;
    const waits = ctx.stats.stream_syncs;
    try std.testing.expectError(error.CublasLtError, plan.submit(&ctx));
    try std.testing.expectEqual(@as(usize, 2), VendorDispatchTestContext.submissions);
    try std.testing.expect(ctx.stats.stream_syncs > waits);
    try std.testing.expectEqual(@as(usize, 0), blas.tensor_core_plans.count());
    try std.testing.expectError(error.CublasLtUnsupported, plan.submit(&ctx));
    try std.testing.expectEqual(@as(usize, 2), VendorDispatchTestContext.submissions);
    try std.testing.expect(blas.tensor_core_tuning_mutex.tryLock());
    blas.tensor_core_tuning_mutex.unlock();
}

test "BF16 deferred tuning event metadata decline preserves preflighted exact ordinary vendor plan" {
    const a = std.testing.allocator;
    VendorTestSdk.reset(0);
    VendorTestSdk.candidate_count = 2;
    var ctx = VendorDispatchTestContext.context();
    var blas = VendorDispatchTestContext.owner(a);
    defer VendorDispatchTestContext.close(&blas, a);
    var plan = try blas.preflightDense(&ctx, VendorDispatchTestContext.request, VendorDispatchTestContext.invocation);
    defer plan.deinit();
    const discovery_calls = VendorTestSdk.calls;
    VendorDispatchTestContext.event_failure = true;
    @import("../../test_error_logs.zig").expectErrorLogs(1);
    try std.testing.expectEqual(MatmulSelection.heuristic, try plan.submitSelection(&ctx));
    try std.testing.expect(plan.tuning_fallback);
    try std.testing.expectEqual(@as(usize, 2), VendorDispatchTestContext.submissions); // warmup + ordinary final submit
    try std.testing.expectEqual(discovery_calls, VendorTestSdk.calls); // no postcommit heuristic discovery
    try std.testing.expectEqual(@as(usize, 1), blas.tensor_core_plans.count());
}

test "strided vendor preflight rejects every malformed binding before context SDK or producer access" {
    var blas: CublasLt = undefined;
    var no_driver: context_mod.CudaContext = undefined;
    const valid = TensorCoreInvocation{ .input = .{ .ptr = 0x10000, .len = 2 * 3 * 32 * 2 }, .weight = .{ .ptr = 0x20000, .len = 2 * 16 * 32 * 2 }, .dst = .{ .ptr = 0x30000, .len = 2 * 3 * 16 * 4 }, .workspace = .{ .ptr = 0x40000, .len = 4096 } };
    for (0..6) |index| {
        var malformed = valid;
        switch (index) {
            0 => malformed.input.len -= 1,
            1 => malformed.weight.len -= 1,
            2 => malformed.dst.len -= 1,
            3 => malformed.dst.ptr = malformed.input.ptr,
            4 => malformed.workspace.ptr = malformed.weight.ptr,
            else => malformed.bias = malformed.weight,
        }
        try std.testing.expectError(error.CublasLtUnsupported, blas.preflightF16StridedBatched(&no_driver, malformed, 2, 3, 32, 16));
    }
    try std.testing.expectError(error.CublasLtUnsupported, blas.preflightF16StridedBatched(&no_driver, valid, 0, 3, 32, 16));
    try std.testing.expectError(error.CublasLtUnsupported, blas.preflightF16StridedBatched(&no_driver, valid, 2, 3, std.math.maxInt(usize), 16));
}

test "CUDA vendor cache descriptor destruction retains every failed handle for exact retry" {
    const Failure = struct {
        var calls: usize = 0;
        var fail_at: usize = 0;
        fn destroy(handle: ?*anyopaque) callconv(.c) Status {
            calls += 1;
            if (calls == fail_at) return 3;
            return VendorTestSdk.destroy(handle);
        }
    };
    const allocator = std.testing.allocator;
    for (1..6) |ordinal| {
        VendorTestSdk.reset(0);
        var owner = VendorDispatchTestContext.owner(allocator);
        defer VendorDispatchTestContext.close(&owner, allocator);
        var ctx = VendorDispatchTestContext.context();
        const invocation = VendorDispatchTestContext.invocation;
        const key = owner.tensorCoreKey(.dense, CUDA_R_16BF, CUDA_R_32F, 1, 3, 32, 16, 4096, .{}, invocation);
        const plan = try owner.createTensorCoreDescriptors(key, invocation);
        try owner.tensor_core_plans.put(allocator, key, .{ .plan = plan });
        try owner.setPlanCacheCapacity(1);
        owner.fns.cublasLtMatrixLayoutDestroy = Failure.destroy;
        owner.fns.cublasLtMatmulDescDestroy = Failure.destroy;
        Failure.calls = 0;
        Failure.fail_at = ordinal;
        try std.testing.expectError(error.CublasLtError, owner.reserveTensorCorePlanSlots(&ctx, 1));
        try std.testing.expect(owner.plan_cache_cleanup_pending);
        try std.testing.expectEqual(@as(usize, 1), owner.tensor_core_plans.count());
        try std.testing.expectEqual(@as(usize, 0), owner.plan_cache_refreshes);
        try std.testing.expectEqual(6 - ordinal, VendorTestSdk.count());
        const partial = owner.tensor_core_plans.get(key).?.plan;
        inline for (.{ "a_desc", "b_desc", "c_desc", "d_desc", "op_desc" }, 0..) |field, index| {
            if (index < ordinal - 1) try std.testing.expect(@field(partial, field) == null) else try std.testing.expectEqual(@field(plan, field), @field(partial, field));
        }
        // Partial cleanup is an explicit unusable cache state, not a miss
        // that could discover/submit new numerical work over invalid handles.
        try std.testing.expectError(error.CublasLtError, owner.preflightUntunedDense(&ctx, .{ .precision = .bf16, .rows = 3, .in_dim = 32, .out_dim = 16 }, invocation));
        try std.testing.expectEqual(@as(usize, 0), VendorDispatchTestContext.submissions);
        Failure.fail_at = 0;
        try std.testing.expect(try owner.reserveTensorCorePlanSlots(&ctx, 1));
        try std.testing.expect(!owner.plan_cache_cleanup_pending);
        try std.testing.expectEqual(@as(usize, 0), VendorTestSdk.count());
        try std.testing.expectEqual(@as(usize, 0), owner.tensor_core_plans.count());
        try std.testing.expectEqual(@as(usize, 1), owner.plan_cache_refreshes);
        try std.testing.expectEqual(@as(usize, 6), Failure.calls);
    }
}

test "CUDA vendor captured GEMM replays after checked descriptor eviction and peer plan replacement" {
    if (comptime !@import("build_options").enable_cuda) return error.SkipZigTest;
    var ctx = context_mod.CudaContext.initDefault() catch |err| switch (err) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
    defer ctx.deinit();
    var owner = CublasLt.openWithAllocator(std.testing.allocator, &ctx) catch |err| switch (err) {
        error.CublasLtUnavailable => return error.SkipZigTest,
        else => return err,
    };
    defer owner.deinit();
    try owner.setPlanCacheCapacity(1);
    var input = try buffer_mod.DeviceBuffer.alloc(&ctx, 3 * 32 * 4);
    defer input.free(&ctx);
    var weight = try buffer_mod.DeviceBuffer.alloc(&ctx, 16 * 32 * 4);
    defer weight.free(&ctx);
    var output = try buffer_mod.DeviceBuffer.alloc(&ctx, 3 * 16 * 4);
    defer output.free(&ctx);
    var workspace = try buffer_mod.DeviceBuffer.alloc(&ctx, 4096);
    defer workspace.free(&ctx);
    var host_input: [3 * 32]f32 = @splat(1);
    const host_weight: [16 * 32]f32 = @splat(1);
    try input.copyFromHost(&ctx, std.mem.sliceAsBytes(&host_input));
    try weight.copyFromHost(&ctx, std.mem.sliceAsBytes(&host_weight));
    try ctx.synchronize();
    try owner.matmulF32WeightF32OutWithWorkspace(&ctx, output, input, weight, workspace, 3, 32, 16);
    try ctx.synchronize();
    try std.testing.expectEqual(@as(usize, 1), owner.tensor_core_plans.count());
    const graph_mod = @import("graph.zig");
    try graph_mod.beginCapture(&ctx);
    var capturing = true;
    errdefer if (capturing) {
        const abandoned = ctx.endStreamCapture() catch null;
        if (abandoned != null) ctx.destroyGraph(abandoned);
    };
    try owner.matmulF32WeightF32OutWithWorkspace(&ctx, output, input, weight, workspace, 3, 32, 16);
    // The actual refresh path refuses active capture before destroying any
    // descriptors. Host submission remains serialized throughout this test.
    try std.testing.expectError(error.CublasLtUnsupported, owner.reserveTensorCorePlanSlots(&ctx, 1));
    try std.testing.expectEqual(@as(usize, 1), owner.tensor_core_plans.count());
    var graph = try graph_mod.endCapture(&ctx);
    capturing = false;
    defer graph.deinit(&ctx);
    const graph_handle = graph.exec;
    try std.testing.expect(try owner.reserveTensorCorePlanSlots(&ctx, 1));
    try std.testing.expectEqual(@as(usize, 0), owner.tensor_core_plans.count());
    // A different real geometry replaces the entire host-side cache while
    // ALL original device buffers/workspace/library/context stay strongly owned.
    try owner.matmulF32WeightF32OutWithWorkspace(&ctx, output, input, weight, workspace, 2, 32, 16);
    try ctx.synchronize();
    try std.testing.expectEqual(@as(usize, 1), owner.tensor_core_plans.count());
    for ([_]f32{ 2, 3 }) |value| {
        @memset(&host_input, value);
        try input.copyFromHost(&ctx, std.mem.sliceAsBytes(&host_input));
        try graph.launch(&ctx);
        var actual: [3 * 16]f32 = undefined;
        try output.copyToHost(&ctx, std.mem.sliceAsBytes(&actual));
        try ctx.synchronize();
        for (actual) |element| try std.testing.expectEqual(32 * value, element);
        try std.testing.expectEqual(graph_handle, graph.exec);
    }
    try std.testing.expectEqual(@as(usize, 1), owner.plan_cache_refreshes);
}

test "cold vendor BF16 output recipe validates exact reduced bytes and keeps precision in its key" {
    var blas: CublasLt = undefined;
    blas.florence_canonical_f16_decode = false;
    blas.lighton_projection_profile = .off;
    const layout = CublasLt.DenseLayout{ .request = .{ .precision = .bf16, .output_precision = .bf16, .rows = 3, .in_dim = 32, .out_dim = 16 }, .workspace_bytes = 4096 };
    const recipe = CublasLt.DenseRecipe{ .owner = &blas, .key = try layout.key(&blas), .algo = undefined, .workspace_size = 256, .selection = .heuristic, .precision = .bf16, .tuning = .{} };
    var invocation = TensorCoreInvocation{ .input = .{ .ptr = 0x10000, .len = 3 * 32 * 2 }, .weight = .{ .ptr = 0x20000, .len = 16 * 32 * 2 }, .dst = .{ .ptr = 0x30000, .len = 3 * 16 * 2 }, .workspace = .{ .ptr = 0x40000, .len = 4096 } };
    try recipe.validate(invocation);
    var ordinary = layout;
    ordinary.request.output_precision = .f32;
    try std.testing.expect(!recipe.matchesLayout(ordinary));
    invocation.dst.len -= 1;
    try std.testing.expectError(error.CublasLtUnsupported, recipe.validate(invocation));
    var invalid = layout;
    invalid.request.precision = .f16;
    try std.testing.expectError(error.CublasLtUnsupported, invalid.key(&blas));
}

test "borrowed BF16 bias epilogue clears descriptor after success and partial publication failure" {
    const Probe = struct {
        var bound: ?*const anyopaque = null;
        var fail: bool = false;
        var calls: usize = 0;
        fn attribute(_: MatmulDesc, key: c_int, value: ?*const anyopaque, bytes: usize) callconv(.c) Status {
            calls += 1;
            if (key == CUBLASLT_MATMUL_DESC_BIAS_POINTER) {
                if (bytes != @sizeOf(?*const anyopaque) or value == null) return CUBLAS_STATUS_NOT_SUPPORTED;
                const pointer: *const ?*const anyopaque = @ptrCast(@alignCast(value.?));
                bound = pointer.*;
                if (bound != null and fail) return CUBLAS_STATUS_NOT_SUPPORTED;
            }
            return CUBLAS_STATUS_SUCCESS;
        }
    };
    var blas: CublasLt = undefined;
    blas.fns.cublasLtMatmulDescSetAttribute = &Probe.attribute;
    Probe.calls = 0;
    Probe.bound = null;
    Probe.fail = false;
    const descriptor: MatmulDesc = @ptrFromInt(0x1000);
    const bias = buffer_mod.DeviceBuffer{ .ptr = 0x2000, .len = 32 };
    const binding = try CublasLt.BorrowedBiasBinding.bind(&blas, descriptor, bias, CUDA_R_16BF);
    try std.testing.expect(Probe.bound == @as(?*const anyopaque, @ptrFromInt(bias.ptr)));
    binding.deinit();
    try std.testing.expect(Probe.bound == null);
    try std.testing.expectEqual(@as(usize, 4), Probe.calls);
    Probe.fail = true;
    try std.testing.expectError(error.CublasLtUnsupported, CublasLt.BorrowedBiasBinding.bind(&blas, descriptor, bias, CUDA_R_16BF));
    try std.testing.expect(Probe.bound == null);
    try std.testing.expectEqual(@as(usize, 8), Probe.calls);
}

test "attention warm plan key retains physical strides publication and alignment" {
    const a: buffer_mod.DeviceBuffer = .{ .ptr = 0x100000, .len = 10000000 };
    const b: buffer_mod.DeviceBuffer = .{ .ptr = 0x200000, .len = 10000000 };
    const out: buffer_mod.DeviceBuffer = .{ .ptr = 0x300000, .len = 10000000 };
    const workspace: buffer_mod.DeviceBuffer = .{ .ptr = 0x400000, .len = 33554432 };
    const key = attentionPlanKey(out, a, b, workspace, 472, 64, 2520, 2520, 768, 768, 12, 1024 * 2520, 64, 64, false, false, CUDA_R_16BF, false);
    const original = AttentionPlanKey{ .rows = 472, .n = 64, .k = 2520, .lda = 2520, .ldb = 768, .ldd = 768, .batches = 12, .stride_a = 1024 * 2520, .stride_b = 64, .stride_d = 64, .workspace = workspace.len, .transpose_a = false, .transpose_b = false, .input_type = CUDA_R_16BF, .output_f32 = false, .alignments = .{ stridedPointerAlignment(a.ptr, 1024 * 2520, 2, 12), stridedPointerAlignment(b.ptr, 64, 2, 12), stridedPointerAlignment(out.ptr, 64, 2, 12) } };
    try std.testing.expectEqualDeep(original, key);
    const f32_output = attentionPlanKey(out, a, b, workspace, 472, 64, 2520, 2520, 768, 768, 12, 1024 * 2520, 64, 64, false, false, CUDA_R_16BF, true);
    try std.testing.expect(!std.meta.eql(key, f32_output));
    const f32_input = attentionPlanKey(out, a, b, workspace, 472, 64, 2520, 2520, 768, 768, 12, 1024 * 2520, 64, 64, false, false, CUDA_R_32F, true);
    try std.testing.expect(!std.meta.eql(f32_output, f32_input));
    const other_physical = attentionPlanKey(out, a, b, workspace, 472, 64, 2340, 2340, 768, 768, 12, 1024 * 2340, 64, 64, false, false, CUDA_R_16BF, false);
    try std.testing.expect(!std.meta.eql(key, other_physical));
    const shifted: buffer_mod.DeviceBuffer = .{ .ptr = out.ptr + 2, .len = out.len - 2 };
    const other_alignment = attentionPlanKey(shifted, a, b, workspace, 472, 64, 2520, 2520, 768, 768, 12, 1024 * 2520, 64, 64, false, false, CUDA_R_16BF, false);
    try std.testing.expect(!std.meta.eql(key, other_alignment));
}

test "attention capture readiness refuses disabled cache without driver access" {
    var ctx: context_mod.CudaContext = undefined;
    ctx.ctx = @ptrFromInt(0x1000);
    ctx.device = 0;
    var blas: CublasLt = undefined;
    blas.owner_context = ctx.ctx;
    blas.owner_device = ctx.device;
    blas.attention_plan_cache_enabled = false;
    const buffer: buffer_mod.DeviceBuffer = .{ .ptr = 0x10000, .len = 1024 };
    try std.testing.expect(!try blas.hasBf16AttentionPlan(&ctx, buffer, buffer, buffer, .{}, 1, 64, 64, 64, 64, 64, 1, 64, 64, 64, false, false, false));
    ctx.device = 1;
    try std.testing.expectError(error.CublasLtUnsupported, blas.hasBf16AttentionPlan(&ctx, buffer, buffer, buffer, .{}, 1, 64, 64, 64, 64, 64, 1, 64, 64, 64, false, false, false));
}

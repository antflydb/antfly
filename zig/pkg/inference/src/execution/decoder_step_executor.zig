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

//! Physical scheduler forward execution. Work/state/context are borrowed until
//! completion; tokenization, stopping and task publication stay with adapters.
const std = @import("std");
const platform = @import("antfly_platform");

/// A resident page has no host fallback for this operation.
/// ANTFLY_BENCH_LIGHTONOCR3=1 prints which site declined; sites are numbered
/// in source order.
fn residentOperationUnavailable(comptime site: u32) error{ResidentImageOperationUnavailable} {
    if (platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3"))
        std.debug.print("LIGHTONOCR3 resident_operation_unavailable site=decoder_step_executor.{d}\n", .{site});
    return error.ResidentImageOperationUnavailable;
}
const build_options = @import("build_options");
const execution_control = @import("../execution_control.zig");
const runtime = @import("../runtime/root.zig");
const gpt_arch = @import("../architectures/gpt.zig");
const gpt_mod = @import("../models/gpt.zig");
const ops = @import("../ops/ops.zig");
const ComputeBackend = ops.ComputeBackend;
const decoder_gated_runtime = @import("../backends/decoder_gated_runtime.zig");
const execution = @import("../graph/execution.zig");
const work_mod = @import("decoder_work.zig");
const observation = @import("runtime_observation.zig");
const PendingDecodeBatchWork = work_mod.Decode;
const PendingPrefillBatchWork = work_mod.Prefill;
const state_runtime = @import("decode_state_runtime.zig");
const NativeDecodeState = state_runtime.NativeDecodeState;
const metal_runtime_mod = @import("../backends/metal_runtime.zig");

/// `ANTFLY_METAL_TRACE_PLANNED_STEP_GPU_BUSY` only: the previous planned
/// step's end timestamp (wall-clock start + its measured wall_ns), so the
/// next step can report the gap between them — the host time outside
/// `forward()` itself (dispatch/sampling/publish plus whatever scheduler
/// admission elapses before the next step's `forward()` call), and also
/// what the GPU sees as its idle gap between command buffers. Diagnostic
/// only, a single global is adequate (one active planned-batch pipeline at
/// a time in practice), and it is never read or written unless the env var
/// is set.
var last_planned_step_end_ns: u64 = 0;

const BorrowedDecodeStateRuntime = state_runtime.BorrowedDecodeStateRuntime;
const decode_batch = @import("decode_batch.zig");
const MixedBatchDecodeItem = decode_batch.Item;

fn plan_mod_stats() bool {
    return @import("../plan/root.zig").stats_requested();
}
const buildOwnedMixedBatchDecodeContextLayout = decode_batch.buildLayout;
pub const packed_head_rows = @import("../graph/packed_head_rows.zig");
const max_gpu_token_burst_width = 8;
pub const Result = Executor.StepForwardResult;

fn packedQwenPrefillItemLimit(backend: ops.BackendKind, wide: bool) usize {
    return if (backend == .cuda and wide) 16 else 8;
}

fn cudaReplayLastLogitsEnabled() bool {
    return true;
}

fn debugStage(comptime format: []const u8, args: anytype) void {
    if (platform.env.getenvBool("ANTFLY_GEN_STAGE_DEBUG")) std.debug.print("gen_debug: " ++ format ++ "\n", args);
}

pub fn shouldUseSingletonScheduledGemmaPrefillFrame(
    kind: ops.BackendKind,
    config: *const gpt_mod.Config,
    item_count: usize,
    phase: runtime.scheduler.native_generate.Phase,
    query_sequence_len: usize,
    wants_logits: bool,
) bool {
    return kind == .metal and
        config.family == .gemma and
        !config.usesMoe() and
        config.hasPle() and
        item_count == 1 and
        phase == .prefill and
        query_sequence_len > 1 and
        !wants_logits;
}

pub fn runWithDecoderRuntimeResetBoundary(
    cb: *const ComputeBackend,
    context: *anyopaque,
    run: *const fn (context: *anyopaque) anyerror!bool,
) !bool {
    try cb.decoderRuntimeResetState();
    const result = run(context) catch |err| {
        cb.decoderRuntimeResetState() catch {};
        return err;
    };
    try cb.decoderRuntimeResetState();
    return result;
}

/// Common eager/replay/compiled forward for sampled and scheduled decoding.
pub fn forwardAll(
    context: *const execution.Context,
    graph_cache: ?*@import("../graph/cache.zig").GraphCache,
    input_ids: []const i64,
    batch_size: usize,
    seq_len: usize,
    decode_context: *const gpt_arch.DecodeContext,
    replay_fallbacks: *u64,
) ![]f32 {
    return @import("invocation_observation.zig").callContextOperation(context, .forward, forwardAllUnobserved, .{ context, graph_cache, input_ids, batch_size, seq_len, decode_context, replay_fallbacks });
}

fn forwardAllUnobserved(
    context: *const execution.Context,
    graph_cache: ?*@import("../graph/cache.zig").GraphCache,
    input_ids: []const i64,
    batch_size: usize,
    seq_len: usize,
    provided_decode_context: *const gpt_arch.DecodeContext,
    replay_fallbacks: *u64,
) ![]f32 {
    var current_decode_context = provided_decode_context.*;
    try context.bindDecoderCleanup(&current_decode_context);
    const decode_context = &current_decode_context;
    if (NativeDecodeState.requiresDeepSeekV4CompressedCache(context.gpt_config.*) and
        (graph_cache != null or context.compiled_partition_backend != null)) return error.DeepSeekV4CompressedGraphModeNotSupported;
    if (graph_cache) |cache| {
        observeNativeStateOwnership(context, decode_context);
        return execution.graphForwardAll(context, cache, input_ids, batch_size, seq_len, decode_context);
    }
    if (context.compiled_partition_backend != null) return error.MissingGraphCacheForCompiledPartitionBackend;
    observeNativeStateOwnership(context, decode_context);
    if (context.cb.kind() == .cuda and batch_size == 1 and
        decode_context.query_sequence_len == 1 and cudaReplayLastLogitsEnabled())
    {
        if (gpt_arch.forwardLastLogitsFromTokens(context.cb, context.allocator, context.gpt_config.*, input_ids, batch_size, seq_len, decode_context, "gpt.standard_last_logits")) |logits| {
            return logits;
        } else |err| {
            replay_fallbacks.* += 1;
            debugStage("forwardAllLogits replay path failed err={s}; falling back to interpreter", .{@errorName(err)});
        }
    }
    return gpt_arch.forward(context.cb, context.allocator, context.gpt_config.*, input_ids, batch_size, seq_len, decode_context);
}

/// Actual independent Native callers begin their own invocation on the worker.
/// One entry-time registration copies immutable ownership facts. Disabled code
/// never dereferences the provider/cache or allocates observation metadata.
fn observeNativeStateOwnership(context: *const execution.Context, decode: *const gpt_arch.DecodeContext) void {
    if (!@import("allocation_registry.zig").enabled()) return;
    if (context.cb.kind() != .native) return;
    if (decode.recurrent_state_cache) |cache| cache.registerOwnershipObservation();
    if (decode.qwen35_linear_batch) |caches| for (caches) |maybe| if (maybe) |cache| cache.registerOwnershipObservation();
}

const BatchBudget = @import("../ops/execution_batch.zig").Budget;

/// The most rows of one CUDA step that borrow their requests' admissions
/// together. The cooperative decode path is qualified for a pair. A planned
/// step (`planned_batch.zig`) takes as many rows as the scheduler hands it,
/// so its cohort is bounded by the step's own row capacity.
fn sharedCohortRows(planned: bool) usize {
    return if (planned) @min(BatchBudget.max_owners, @import("planned_batch.zig").max_rows) else 2;
}

pub const Executor = struct {
    claimed_execution_scope: ?*@import("../ops/execution_scope.zig").Scope = null,
    claimed_batch_budget: ?*runtime.tier.memory.RunBudget = null,
    claimed_batch_rows: usize = 0,
    /// Borrowed model sink, independent of context so pre-acquisition errors
    /// never dereference the backend, work or borrowed numerical context.
    batch_diagnostics: ?@import("invocation_observation.zig").Binding = null,
    context: execution.Context,
    graph_cache: ?*@import("../graph/cache.zig").GraphCache = null,
    pad_token: i64 = 0,
    continuation: ?execution_control.InferenceExecutionControl = null,
    access: execution_control.ExecutionAccess = .{},
    prepared_lighton_decode: bool = false,
    single_frame_lighton_decode: bool = false,
    gpu_token_burst_lighton_decode: bool = false,
    gpu_token_burst_width: u8 = 2,
    gpu_greedy_stream_lighton_decode: bool = false,
    packed_prefill_items: u8 = 1,
    packed_shared_frame: bool = false,
    /// Decode-only steps of sequences a planned step serves run as one
    /// planned forward (`planned_batch.zig`).
    planned_batch: ?*@import("planned_batch.zig").PlannedBatch = null,
    prepared_qwen_prefill_chunk_rows: u16 = 0,
    replay_last_logits_fallbacks: u64 = 0,
    packed_host_preparations: u64 = 0,
    tail_steps: usize = 0,

    /// Result publication executes under the same lane and autorelease scope
    /// as the completed forward. Publication may requeue borrowed work.
    pub const Publication = struct {
        ptr: *anyopaque,
        publish_fn: *const fn (*anyopaque, []const runtime.scheduler.native_generate.StepItem, anyerror!Result, @import("cleanup_context.zig").Context) void,

        fn publish(self: Publication, claimed: []const runtime.scheduler.native_generate.StepItem, result: anyerror!Result, current: @import("cleanup_context.zig").Context) void {
            self.publish_fn(self.ptr, claimed, result, current);
        }
    };

    pub fn execute(self: *Executor, claimed: []const runtime.scheduler.native_generate.StepItem, step_events: bool, publication: Publication) void {
        _ = step_events; // The scoped adapter retains pause/FIFO/event acquisition.
        // A shared CUDA cohort drains before any row publishes/retires its borrow.
        var cohort_backend = self.access.backend;
        const shared_batch = if (cohort_backend) |backend| backend.kind() == .cuda and backend.execution_owner != 0 and claimed.len > 1 else false;
        var batch_budget: BatchBudget = undefined;
        if (shared_batch) {
            var owners: [BatchBudget.max_owners]*runtime.tier.memory.RunBudget = undefined;
            if (claimed.len > sharedCohortRows(self.planned_batch != null) or self.access.mutex == null) {
                publication.publish(claimed, error.InvalidBatchDecodeState, .{});
                return;
            }
            for (claimed, 0..) |item, row| {
                if (item.phase != .decode or item.query_sequence_len != 1) {
                    publication.publish(claimed, error.InvalidBatchDecodeState, .{});
                    return;
                }
                const work: *PendingDecodeBatchWork = @ptrCast(@alignCast(item.work_ptr));
                const backend = work.decode_state.execution_backend orelse {
                    publication.publish(claimed, error.InvalidBatchDecodeState, .{});
                    return;
                };
                if (backend.ptr != cohort_backend.?.ptr or backend.vtable != cohort_backend.?.vtable or backend.execution_owner == 0 or backend.execution_budget == null) {
                    publication.publish(claimed, error.InvalidBatchDecodeState, .{});
                    return;
                }
                owners[row] = backend.execution_budget.?;
            }
            batch_budget = BatchBudget.init(owners[0..claimed.len]) catch |err| {
                publication.publish(claimed, err, .{});
                return;
            };
        }
        const original_access = self.access;
        if (shared_batch) {
            cohort_backend.?.execution_control = null;
            self.access.backend = cohort_backend;
            self.access.control = null;
        }
        defer self.access = original_access;
        var execution_scope = self.access.acquireScope() catch |err| {
            @import("shared_batch_observation.zig").acquisitionFailure(self.batchBinding(), .scheduled_step, claimed, describeParticipant, err);
            publication.publish(claimed, err, .{});
            return;
        };
        defer if (execution_scope) |*scope| scope.deinit();
        const original_backend = self.context.cb;
        if (shared_batch) self.context.cb = &cohort_backend.?;
        defer self.context.cb = original_backend;
        // Direct Reader adapters supply the same concrete receiving header.
        if (execution_scope) |*scope| if (scope.backend == null) {
            scope.bind(self.context.cb.*) catch |err| {
                publication.publish(claimed, err, .{});
                return;
            };
        };
        if (self.access.mutex != null) self.access.backend = self.context.cb.*;
        if (shared_batch) {
            execution_scope.?.bindDecodeBatch(&batch_budget.run, claimed.len);
            self.claimed_batch_budget = &batch_budget.run;
            self.claimed_batch_rows = claimed.len;
        }
        self.claimed_execution_scope = if (execution_scope) |*scope| scope else null;
        defer {
            self.claimed_execution_scope = null;
            self.claimed_batch_budget = null;
            self.claimed_batch_rows = 0;
        }
        if (comptime build_options.enable_metal) {
            if (self.context.cb.kind() == .metal and self.context.gpt_config.hasQwen35VisionArchitectureContract()) {
                const Scope = struct {
                    executor: *Executor,
                    claimed: []const runtime.scheduler.native_generate.StepItem,
                    publication: Publication,
                    fn run(raw: *anyopaque) callconv(.c) void {
                        const scope: *@This() = @ptrCast(@alignCast(raw));
                        scope.executor.executePooled(scope.claimed, scope.publication);
                    }
                };
                var scope = Scope{ .executor = self, .claimed = claimed, .publication = publication };
                @import("../backends/metal_runtime.zig").antfly_metal_with_autorelease_pool(&scope, Scope.run);
                return;
            }
        }
        self.executePooled(claimed, publication);
    }

    fn executePooled(self: *Executor, claimed: []const runtime.scheduler.native_generate.StepItem, publication: Publication) void {
        var result = @import("shared_batch_observation.zig").call(self.batchBinding(), self.context.cb.*, .scheduled_step, claimed, describeParticipant, @This().forwardOwnedCohort, .{ self, claimed }) catch |err| {
            if (self.claimed_execution_scope) |scope| scope.drainBatch();
            publication.publish(claimed, err, .{});
            return;
        };
        const current = @import("cleanup_context.zig").Context{ .boundary = self.context.cleanupEpoch(), .operation = self.context.cb.operationToken() };
        defer result.deinitWithCleanup(self.context.allocator, current) catch platform.inference_process_supervisor.restartWorker();
        if (self.claimed_execution_scope) |scope| scope.drainBatch();
        // ANTFLY_METAL_TRACE_PLANNED_STEP_GPU_BUSY: everything `forward()`
        // does not cover between one step's Metal work and the next's —
        // per-row sampling/argmax, token publication and waking each
        // request's consumer, inside `publication.publish` below.
        const dispatch_traced = platform.env.getenvBool("ANTFLY_METAL_TRACE_PLANNED_STEP_GPU_BUSY");
        const dispatch_started_ns = if (dispatch_traced) platform.time.monotonicNs() else 0;
        publication.publish(claimed, result, current);
        if (dispatch_traced) std.debug.print(
            "metal_planned_step_dispatch: rows={d} publish_us={d}\n",
            .{ claimed.len, @divTrunc(platform.time.monotonicNs() -| dispatch_started_ns, std.time.ns_per_us) },
        );
    }

    fn batchBinding(self: *const Executor) ?@import("invocation_observation.zig").Binding {
        return self.batch_diagnostics;
    }
    fn describeParticipant(item: runtime.scheduler.native_generate.StepItem) @import("diagnostics.zig").Batch.Participant {
        return .{ .request_id = item.request_id, .phase = switch (item.phase) {
            .prefill => .prefill,
            .decode => .decode,
            .waiting => .unknown,
        }, .query_rows = item.query_sequence_len, .total_rows = item.total_sequence_len };
    }
    fn forwardOwnedCohort(self: *Executor, claimed: []const runtime.scheduler.native_generate.StepItem) !Result {
        self.context.cb.drainPrefetchBudget(4);
        for (claimed) |item| if (item.phase == .decode) {
            const work: *PendingDecodeBatchWork = @ptrCast(@alignCast(item.work_ptr));
            if (work.continuation_context != null) self.tail_steps += 1;
        };
        return self.forward(claimed);
    }

    fn canonicalContext(self: *const Executor) execution.Context {
        var context = self.context;
        // Preserve this executor's canonical traced-weight override without
        // an opaque callback into its transient owner.
        context.weights = null;
        context.weight_semantics = .traced_decoder;
        return context;
    }

    fn graphWeight(self: *const Executor, name: []const u8) !ops.CT {
        const context = self.canonicalContext();
        return context.graphWeight(name);
    }

    fn forwardAllLogits(self: *Executor, input_ids: []const i64, batch_size: usize, seq_len: usize, decode_context: *const gpt_arch.DecodeContext) ![]f32 {
        const context = self.canonicalContext();
        return forwardAll(&context, self.graph_cache, input_ids, batch_size, seq_len, decode_context, &self.replay_last_logits_fallbacks);
    }

    const PrefixLogitsLayout = packed_head_rows.PrefixLogitsLayout;

    pub fn prefillHasHostRow(work: *const PendingPrefillBatchWork, layout: PrefixLogitsLayout) bool {
        return !work.wants_greedy and (layout == .all_host_rows or work.wants_last_logits);
    }

    pub const StepForwardResult = struct {
        greedy_tokens: ?[]u32 = null,
        packed_greedy_tokens: ?[]u32 = null,
        prefix_logits_layout: PrefixLogitsLayout = .all_host_rows,
        verified_greedy: ?[]work_mod.VerifiedGreedy = null,
        // Additional outputs, step-major: (steps - 1) * cohort rows.
        second_greedy_tokens: ?[]u32 = null,
        logits: ?[]f32,
        max_query_seq_len: usize,
        last_rows_only: bool = false,
        host_permit: ?@import("../backends/session.zig").RunPermit = null,
        host_loan: ?@import("packed_host_loan.zig").Loan = null,

        pub fn deinit(self: *StepForwardResult, allocator: std.mem.Allocator) void {
            self.deinitWithCleanup(allocator, .{}) catch platform.inference_process_supervisor.restartWorker();
        }
        pub fn deinitWithCleanup(self: *StepForwardResult, allocator: std.mem.Allocator, current: @import("cleanup_context.zig").Context) !void {
            if (self.host_loan) |*loan| try loan.validateCleanup(current);
            if (self.verified_greedy) |values| allocator.free(values);
            self.verified_greedy = null;
            if (self.second_greedy_tokens) |values| allocator.free(values);
            self.second_greedy_tokens = null;
            if (self.packed_greedy_tokens) |values| allocator.free(values);
            self.packed_greedy_tokens = null;
            if (self.greedy_tokens) |values| allocator.free(values);
            self.greedy_tokens = null;
            if (self.logits) |values| allocator.free(values);
            self.logits = null;
            if (self.host_permit) |*permit| permit.deinit();
            self.host_permit = null;
            // Publication/CPU copies are complete. A host-read pause may have
            // rotated B: only the actual caller's dynamically supplied NOW B
            // can hold this pure charge after its arrays are gone.
            if (self.host_loan) |*loan| try loan.finishWithCleanup(current);
            self.host_loan = null;
            self.* = undefined;
        }
    };

    fn scheduledStepNeedsLogits(claimed: []const runtime.scheduler.native_generate.StepItem) bool {
        for (claimed) |item| {
            switch (item.phase) {
                .decode => return true,
                .prefill => {
                    const work: *PendingPrefillBatchWork = @ptrCast(@alignCast(item.work_ptr));
                    if (work.wants_last_logits) return true;
                },
                .waiting => return true,
            }
        }
        return false;
    }

    fn tryRunSingletonScheduledGemmaPrefillFrame(
        self: *Executor,
        claimed: []const runtime.scheduler.native_generate.StepItem,
        decode_context: *const gpt_arch.DecodeContext,
    ) !bool {
        if (claimed.len != 1 or claimed[0].phase != .prefill) return false;
        const item = claimed[0];
        const work: *PendingPrefillBatchWork = @ptrCast(@alignCast(item.work_ptr));
        if (!shouldUseSingletonScheduledGemmaPrefillFrame(
            self.context.cb.kind(),
            &self.context.gpt_config.*,
            claimed.len,
            item.phase,
            item.query_sequence_len,
            work.wants_last_logits,
        )) return false;

        const Attempt = struct {
            pipeline: *Executor,
            work: *PendingPrefillBatchWork,
            decode_context: *const gpt_arch.DecodeContext,

            fn run(context: *anyopaque) !bool {
                const attempt: *@This() = @ptrCast(@alignCast(context));
                const pipeline = attempt.pipeline;
                const prepared = try pipeline.context.cb.decoderRuntimePrepareOrReuseFamily(
                    pipeline.context.allocator,
                    pipeline.context.gpt_config.*,
                    attempt.decode_context.kv_sequence_len,
                    pipeline.context.gpt_config.num_hidden_layers,
                );
                if (!prepared.prepared) return false;

                const tail = (try decoder_gated_runtime.forwardPrefillLastPreparedTail(
                    pipeline.context.cb,
                    pipeline.context.allocator,
                    pipeline.context.gpt_config.*,
                    pipeline.context.gpt_config.num_hidden_layers,
                    attempt.work.token_ids,
                    attempt.work.seq_len,
                    attempt.decode_context,
                    .{},
                )) orelse return false;
                pipeline.context.cb.free(tail.final_hidden);
                return true;
            }
        };

        var attempt = Attempt{
            .pipeline = self,
            .work = work,
            .decode_context = decode_context,
        };
        return runWithDecoderRuntimeResetBoundary(self.context.cb, @ptrCast(&attempt), Attempt.run);
    }

    /// Run a step's forward pass: allocate scratch, populate per-item context,
    /// reserve prefill state, build the mixed-batch decode context, and invoke
    /// the model. On any error before the forward pass returns successfully,
    /// any prefill reservations made so far are rolled back. Once the forward
    /// completes, the prefill state is committed and rollback is suppressed.
    /// All GPU steps drain before publication. Only one submitted and one
    /// active frame exist at a time. They use the same private logits in queue order;
    /// the cohort's independent page states stay borrowed for the whole burst.
    fn finishLightOnGpuTokenBurst(
        self: *Executor,
        claimed: []const runtime.scheduler.native_generate.StepItem,
        items: []MixedBatchDecodeItem,
        first_frame: *@import("submission.zig").Scope,
        logits: ops.CT,
        head_slot: usize,
        embedding_slot: usize,
        steps: usize,
        before_frames: u64,
        before_argmax: u64,
    ) !StepForwardResult {
        if (comptime !build_options.enable_metal) return error.UnsupportedOperation;
        if (steps < 2 or steps > max_gpu_token_burst_width) return error.InvalidBatchDecodeState;
        const M = @import("../ops/metal_compute.zig").MetalCompute;
        const first = try self.context.allocator.alloc(u32, claimed.len);
        errdefer self.context.allocator.free(first);
        const rest = try self.context.allocator.alloc(u32, (steps - 1) * claimed.len);
        errdefer self.context.allocator.free(rest);
        var previous_hidden: ?ops.CT = null;
        var pending: @import("submission.zig").Pending = .{ .backend = self.context.cb };
        defer {
            // No resource or page borrow can retire before its producer.
            pending.wait() catch {
                if (pending.active) platform.inference_process_supervisor.restartWorker();
            };
            if (previous_hidden) |hidden| self.context.cb.free(hidden);
        }
        try M.encodeLightOnBurstArgmax(self.context.cb, logits, claimed.len, self.context.gpt_config.vocab_size, self.context.gpt_config.suppressTokenIds());
        try first_frame.submitInto(&pending);
        for (1..steps) |step| {
            var frame = try @import("submission.zig").Scope.beginPipelined(self.context.cb);
            defer frame.deinit();
            if (!frame.owns) return error.StreamedForwardFrameUnavailable;
            try self.context.cb.decoderRuntimeSetActiveFrameRegime(.decode);
            if (!try self.context.cb.decoderRuntimeBeginPlannedComputeScope()) return error.StreamedForwardFrameUnavailable;
            M.noteLightOnTokenEncoderScope(self.context.cb);
            for (items) |*item| {
                // Eligibility reserved all outputs in the request's original
                // max_tokens allowance. Only metadata is advanced on the CPU.
                try item.state.appendGeneratedTokenWithCleanup(.{ .boundary = self.context.cleanupEpoch(), .operation = self.context.cb.operationToken() });
                item.total_sequence_len += 1;
                var decode = BorrowedDecodeStateRuntime.init(item.state);
                const next = decode.makeDecodeContext(item.total_sequence_len, 1);
                item.kv_sequence_len = next.kv_sequence_len;
                item.kv_position_offset = next.kv_position_offset;
            }
            const metadata_bytes = 64 * (@sizeOf(gpt_arch.DecodeContext.KvBatchView) + @sizeOf(?*gpt_arch.RecurrentStateCache) + 3 * @sizeOf(u32)) + 128;
            var metadata: [metadata_bytes]u8 align(@alignOf(gpt_arch.DecodeContext.KvBatchView)) = undefined;
            var fba = std.heap.FixedBufferAllocator.init(&metadata);
            var owned = try decode_batch.buildMixed(fba.allocator(), items);
            try self.context.bindDecoderCleanup(&owned.context);
            defer owned.deinit();
            owned.context.prepared_lighton_decode = true;
            try self.context.cb.checkExecutionControl();
            const embedded = try M.lightOnBurstEmbedding(self.context.cb, embedding_slot, claimed.len, self.context.gpt_config.hidden_size);
            const hidden = try gpt_arch.forwardFinalHiddenTensorFromEmbeddingsWithLayer0Overrides(self.context.cb, self.context.allocator, self.context.gpt_config.*, embedded, .{}, claimed.len, 1, &owned.context, null);
            // The current hidden must survive an encoding error too. The C
            // frame retains encoded resources until cancel/drain.
            var hidden_owned = true;
            defer if (hidden_owned) self.context.cb.free(hidden.hidden);
            // Only encode the successor here. Its GPU write cannot start until
            // pending.wait below retires the predecessor's argmax on this bank.
            try M.lightOnBurstHeadInto(self.context.cb, hidden.hidden, head_slot, logits, claimed.len, self.context.gpt_config.hidden_size, self.context.gpt_config.vocab_size);
            try M.encodeLightOnBurstArgmax(self.context.cb, logits, claimed.len, self.context.gpt_config.vocab_size, self.context.gpt_config.suppressTokenIds());
            // Copy the previous token buffer before the next producer may
            // overwrite it. GPU embedding already captured its dependency.
            try pending.wait();
            const output_tokens = if (step == 1) first else rest[(step - 2) * claimed.len ..][0..claimed.len];
            try M.readLightOnBurstTokens(self.context.cb, output_tokens);
            if (previous_hidden) |old| self.context.cb.free(old);
            previous_hidden = hidden.hidden;
            hidden_owned = false;
            try frame.submitInto(&pending);
        }
        try pending.wait();
        try M.readLightOnBurstTokens(self.context.cb, rest[(steps - 2) * claimed.len ..][0..claimed.len]);
        try self.context.cb.checkExecutionControl();
        const after = M.decodeFrameCounts(self.context.cb);
        M.noteLightOnBurst(self.context.cb, after.submits -| before_frames, after.argmaxes -| before_argmax, steps, claimed.len);
        return .{ .logits = null, .greedy_tokens = first, .second_greedy_tokens = rest, .max_query_seq_len = 1 };
    }

    fn greedyDecodeSteps(claimed: []const runtime.scheduler.native_generate.StepItem, width: u8) usize {
        if (claimed.len == 0) return 0;
        var steps = std.math.clamp(@as(usize, width), 2, max_gpu_token_burst_width);
        for (claimed) |item| {
            if (item.phase != .decode or item.query_sequence_len != 1) return 0;
            const work: *const PendingDecodeBatchWork = @ptrCast(@alignCast(item.work_ptr));
            // The first token was already claimed independently of later page
            // capacity. A non-continuing row cannot lend a second reservation.
            if (work.remaining_tokens == 0) return 0;
            steps = if (work.continuation_context == null) 1 else @min(steps, work.remaining_tokens);
        }
        return steps;
    }

    /// Every queued consumer and its claimed pages remain owned while the
    /// lane admits independent vision/prompt work. Cleanup reacquires the lane
    /// even for cancellation or a CUDA error before retiring any resource.
    pub fn waitOutsideLightOnExecution(self: *Executor, pending: anytype) !void {
        if (self.access.mutex == null) return error.InvalidBatchDecodeState;
        const scope = self.claimed_execution_scope orelse return error.InvalidBatchDecodeState;
        scope.deinit();
        const waited = pending.wait();
        self.reacquireClaimedExecution(scope);
        try waited;
    }

    fn reacquireClaimedExecution(self: *Executor, scope: *@import("../ops/execution_scope.zig").Scope) void {
        scope.* = self.access.acquireCleanupScope().?;
        if (self.claimed_batch_budget) |budget| scope.bindDecodeBatch(budget, self.claimed_batch_rows);
    }

    fn preparePackedHostLoan(self: *Executor, bytes: usize) !@import("packed_host_loan.zig").Loan {
        const before = self.context.before_owned_forward orelse return error.MissingPackedHostPreparation;
        const control: execution_control.InferenceExecutionControl = self.context.execution_control orelse .{};
        var wait: ?@import("reader_pool.zig").AdmissionWait = null;
        while (true) {
            try control.check();
            return before.prepare_fn(before.ptr, self.context.cb, bytes, control) catch |err| switch (err) {
                error.ReaderAdmissionWindowBusy => {
                    const now = platform.time.monotonicNs();
                    if (wait == null) wait = .{ .last_progress_ns = now };
                    if (wait.?.expired(now, null)) return error.ResourceTemporarilyUnavailable;
                    const scope = self.claimed_execution_scope orelse return error.ResourceTemporarilyUnavailable;
                    // Another page may already own the outside turn and be
                    // waiting for our step. Keep the packet claimed and give
                    // that page room to finish before retrying preparation.
                    scope.deinit();
                    platform.time.sleepNs(wait.?.nextRetryDelayNs());
                    self.reacquireClaimedExecution(scope);
                    continue;
                },
                else => return err,
            };
        }
    }

    /// Validate every chunk against its original immutable visual prompt before
    /// reserving any peer KV or modifying any recurrent history.
    pub fn preparedQwenPrefillStart(work: *const PendingPrefillBatchWork, item: runtime.scheduler.native_generate.StepItem) !usize {
        return work_mod.preparedPrefixStart(work, item);
    }

    fn copyPreparedQwenChunkPositions(work: *const PendingPrefillBatchWork, start: usize, output: []u32, total: usize, offset: usize) void {
        work_mod.copyPrefixPositions(work, start, output, total, offset);
    }

    fn forwardPackedScheduledQwenStep(self: *Executor, claimed: []const runtime.scheduler.native_generate.StepItem) !StepForwardResult {
        const prefill_limit = packedQwenPrefillItemLimit(self.context.cb.kind(), platform.env.getenvBool("ANTFLY_LIGHTONOCR3_CUDA_WIDE_MICROBATCHES"));
        if (claimed.len == 0 or claimed.len > 64 or self.packed_prefill_items == 0 or self.packed_prefill_items > prefill_limit or !self.context.gpt_config.hasQwen35VisionArchitectureContract()) return error.InvalidPackedQueryShape;
        const a = self.context.allocator;
        const cb = self.context.cb;
        const cfg = self.context.gpt_config.*;
        var lengths: [gpt_arch.max_packed_qwen_items]usize = undefined;
        var offsets: [gpt_arch.max_packed_qwen_items]usize = undefined;
        var prefill_starts: [gpt_arch.max_packed_qwen_items]usize = @splat(0);
        var prefix_starts: usize = 0;
        var prefix_finishes: usize = 0;
        var mixed: [gpt_arch.max_packed_qwen_items]MixedBatchDecodeItem = undefined;
        var reserved: [gpt_arch.max_packed_qwen_items]usize = @splat(0);
        var total: usize = 0;
        var prefill_count: usize = 0;
        const cuda_packed = cb.kind() == .cuda;
        var all_decode_greedy = cb.kind() == .metal or cuda_packed;
        // Validate the entire claim before reserving or updating any page.
        for (claimed, 0..) |item, index| {
            lengths[index] = item.query_sequence_len;
            offsets[index] = total;
            total = try std.math.add(usize, total, item.query_sequence_len);
            switch (item.phase) {
                .prefill => {
                    if (self.prepared_qwen_prefill_chunk_rows != 0 and item.query_sequence_len > self.prepared_qwen_prefill_chunk_rows)
                        return error.InvalidPreparedPrompt;
                    prefill_count += 1;
                    const work: *PendingPrefillBatchWork = @ptrCast(@alignCast(item.work_ptr));
                    const prompt = work.prepared_prefix orelse return error.InvalidPreparedPrompt;
                    prefill_starts[index] = try preparedQwenPrefillStart(work, item);
                    prefix_starts += @intFromBool(prefill_starts[index] == 0);
                    prefix_finishes += @intFromBool(work.seq_len == prompt.token_count);
                    mixed[index] = .{ .state = work.decode_state, .total_sequence_len = item.total_sequence_len, .query_sequence_len = item.query_sequence_len, .kv_sequence_len = item.kv_sequence_len, .kv_position_offset = item.kv_position_offset, .attention_mode = .paged_prefill };
                },
                .decode => {
                    if (item.query_sequence_len != 1) return error.InvalidPackedQueryShape;
                    const work: *PendingDecodeBatchWork = @ptrCast(@alignCast(item.work_ptr));
                    all_decode_greedy = all_decode_greedy and work.wants_greedy;
                    mixed[index] = .{ .state = work.decode_state, .total_sequence_len = item.total_sequence_len, .query_sequence_len = 1, .kv_sequence_len = item.kv_sequence_len, .kv_position_offset = item.kv_position_offset, .attention_mode = .paged_decode };
                },
                .waiting => return error.InvalidPackedQueryShape,
            }
            for (mixed[0..index]) |prior| {
                if (prior.state == mixed[index].state) return error.InvalidPackedQueryShape;
                if (prior.state.kv_manager == mixed[index].state.kv_manager and prior.state.sequence_id != null and
                    prior.state.sequence_id == mixed[index].state.sequence_id) return error.InvalidPackedQueryShape;
            }
        }
        // Admission covers the complete configured prefill group and all
        // remaining physical decode rows, including unequal page lengths.
        if (prefill_count == 0 or prefill_count > self.packed_prefill_items or try gpt_arch.packedQueryRowCount(lengths[0..claimed.len]) != total) return error.InvalidPackedQueryShape;
        // The combined CPU logits and independent result copies coexist during
        // publication. Admit that complete lifetime before allocating metadata.
        var greedy_prefills: usize = 0;
        for (claimed) |item| if (item.phase == .prefill) {
            const work: *PendingPrefillBatchWork = @ptrCast(@alignCast(item.work_ptr));
            if (work.wants_greedy) greedy_prefills += 1;
        };
        const has_device_choices = all_decode_greedy and (prefill_count < claimed.len or greedy_prefills != 0);
        const gpu_choices = has_device_choices and (cuda_packed or (build_options.enable_metal and
            !cb.decoderRuntimeHasActiveFrame() and
            @import("../ops/metal_compute.zig").MetalCompute.reserveLightOnFrameArgmax(cb, claimed.len, cfg.vocab_size)));
        const prefix_logits_layout: PrefixLogitsLayout = if (gpu_choices) .final_host_rows else .all_host_rows;
        var host_prefills: usize = 0;
        var active_heads: [packed_head_rows.capacity]bool = @splat(true);
        for (claimed, 0..) |item, index| if (item.phase == .prefill) {
            const work: *PendingPrefillBatchWork = @ptrCast(@alignCast(item.work_ptr));
            host_prefills += @intFromBool(prefillHasHostRow(work, prefix_logits_layout));
            if (gpu_choices) active_heads[index] = work.wants_last_logits;
        };
        const head_rows = try packed_head_rows.Plan.init(active_heads[0..claimed.len]);
        const needs_logits = scheduledStepNeedsLogits(claimed);
        const shared_frame = !cuda_packed and self.packed_shared_frame and gpu_choices;
        const trace_frame = platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3");
        const before_submits = if (trace_frame) cb.debugTimingSnapshot().provider.decoder_runtime_frame_submits else 0;
        // Device-greedy rows return token IDs. Only host-sampled prefixes
        // retain vocabulary rows and their independent publication copies.
        const host_rows = if (!needs_logits) 0 else if (gpu_choices) host_prefills else claimed.len;
        const host_bytes = try packed_head_rows.hostPacketBytes(claimed.len, total, host_rows, cfg.vocab_size);
        var recurrent_groups: usize = 0;
        var recurrent_rows: usize = 0;
        var attention_groups: usize = 0;
        var attention_rows: usize = 0;
        var forward_completed = false;
        defer if (forward_completed) {
            if (platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3")) std.debug.print("LIGHTONOCR3 packed_step_prefill_items={d} packed_step_decode_items={d} packed_step_query_rows={d}\n", .{ prefill_count, claimed.len - prefill_count, total });
            if (platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3")) std.debug.print("LIGHTONOCR3 packed_step_prefill_starts={d} packed_step_prefill_finishes={d} prepared_prefill_chunk_rows={d}\n", .{ prefix_starts, prefix_finishes, self.prepared_qwen_prefill_chunk_rows });
            if (platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3")) std.debug.print("LIGHTONOCR3 packed_recurrent_groups={d} packed_recurrent_rows={d}\n", .{ recurrent_groups, recurrent_rows });
            if (platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3")) std.debug.print("LIGHTONOCR3 packed_attention_groups={d} packed_attention_rows={d}\n", .{ attention_groups, attention_rows });
            if (platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3")) std.debug.print("LIGHTONOCR3 packed_input_frames={d} packed_cuda_steps={d}\n", .{ @intFromBool(!cuda_packed), @intFromBool(cuda_packed) });
            if (platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3")) std.debug.print("LIGHTONOCR3 packed_gpu_decode_rows={d} packed_cpu_logit_rows={d} packed_standalone_wide_heads={d}\n", .{ if (needs_logits and gpu_choices) claimed.len - prefill_count else 0, host_rows, @intFromBool(needs_logits and !gpu_choices and claimed.len > 16) });
            if (trace_frame) std.debug.print("LIGHTONOCR3 packed_shared_frame={d} packed_forward_submissions={d}\n", .{ @intFromBool(shared_frame), cb.debugTimingSnapshot().provider.decoder_runtime_frame_submits -| before_submits });
            if (platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3")) std.debug.print("LIGHTONOCR3 packed_gpu_prefill_rows={d} packed_skipped_prefix_heads={d}\n", .{ if (needs_logits and gpu_choices) greedy_prefills else 0, if (!needs_logits) prefill_count else claimed.len - head_rows.count });
        };
        const session = self.context.session orelse return error.InvalidBatchDecodeState;
        var host_lease: @import("../backends/session.zig").RunPermit = .{ .session = session, .lease = null };
        var host_loan: ?@import("packed_host_loan.zig").Loan = null;
        errdefer {
            if (host_loan) |*loan| loan.finishWithCleanup(.{ .boundary = self.context.cleanupEpoch(), .operation = cb.operationToken() }) catch platform.inference_process_supervisor.restartWorker();
            host_lease.deinit();
        }
        if (cuda_packed and session.run_admission != null) {
            host_loan = try self.preparePackedHostLoan(host_bytes);
            try host_loan.?.validateBound(session, .{ .context = cb.ptr, .table = cb.vtable }, host_bytes, .{ .boundary = self.context.cleanupEpoch(), .operation = cb.operationToken() });
            self.packed_host_preparations +|= 1;
        } else if (!covered: {
            // Only the synchronized Reader worker can borrow PAGE credit.
            // Its claim pins each distinct state through CPU publication and
            // result teardown before the active execution scope unlocks.
            if (cb.kind() != .metal or self.claimed_execution_scope == null) break :covered false;
            const policy = session.run_admission orelse break :covered false;
            const model = session.model_lifetime orelse break :covered false;
            var funded: usize = 0;
            for (mixed[0..claimed.len], claimed) |row, item| {
                const credit = row.state.packed_host_credit orelse break :covered false;
                if (!credit.covers(policy.controller, model, .{ .context = cb.ptr, .table = cb.vtable }, row.state, item.request_id orelse break :covered false, self.access.mutex, item.query_sequence_len, cfg.vocab_size))
                    break :covered false;
                funded = try std.math.add(usize, funded, credit.plan.bytes);
            }
            if (funded < host_bytes) break :covered false;
            if (trace_frame) std.debug.print("LIGHTONOCR3 packed_host_page_count={d} packed_host_page_bytes={d}\n", .{ claimed.len, host_bytes });
            break :covered true;
        }) {
            host_lease = try session.admitHostPreprocess(host_bytes);
        }
        const positions = try a.alloc(u32, try std.math.mul(usize, total, 3));
        defer a.free(positions);
        var reserved_count: usize = 0;
        errdefer rollbackPrefillReservationsWithCleanup(claimed, &reserved, reserved_count, .{ .boundary = self.context.cleanupEpoch(), .operation = self.context.cb.operationToken() });
        for (claimed, 0..) |item, index| {
            if (item.phase == .prefill) {
                const work: *PendingPrefillBatchWork = @ptrCast(@alignCast(item.work_ptr));
                reserved[index] = try reserveAndRefreshScheduledPrefillWithCleanup(&mixed[index], work.seq_len, .{ .boundary = self.context.cleanupEpoch(), .operation = self.context.cb.operationToken() });
                reserved_count = index + 1;
                copyPreparedQwenChunkPositions(work, prefill_starts[index], positions, total, offsets[index]);
            } else {
                var state = BorrowedDecodeStateRuntime.init(mixed[index].state);
                const context = state.makeDecodeContext(item.total_sequence_len, 1);
                const axes = context.mrope_positions orelse return error.Qwen3VlMropePositionsRequired;
                for (0..3) |axis| positions[axis * total + offsets[index]] = axes[axis];
            }
        }
        var owned = try buildOwnedMixedBatchDecodeContextLayout(a, mixed[0..claimed.len], positions, lengths[0..claimed.len]);
        try self.context.bindDecoderCleanup(&owned.context);
        defer owned.deinit();
        owned.context.packed_recurrent_groups = &recurrent_groups;
        owned.context.packed_recurrent_rows = &recurrent_rows;
        owned.context.packed_attention_groups = &attention_groups;
        owned.context.packed_attention_rows = &attention_rows;
        var last_indices: [gpt_arch.max_packed_qwen_items]i64 = undefined;
        const head_items = head_rows.items[0..(if (needs_logits) head_rows.count else 0)];
        for (head_items, 0..) |item, row| last_indices[row] = @intCast(offsets[item] + lengths[item] - 1);
        var terminal = gpt_arch.PackedTerminalRows{ .indices = last_indices[0..head_items.len], .discard_output = !needs_logits };
        if (prefill_count != 0 and head_items.len < total and
            cfg.num_hidden_layers != 0 and !cfg.layerUsesQwen35LinearAttention(cfg.num_hidden_layers - 1) and
            owned.context.dense_ffn_program == null and owned.context.qwen3vl_deepstack_embeddings == null)
        {
            // With no consumer the complete K/V write is unchanged and no
            // floating-point result is selected. Other query/FFN shapes need
            // release-model output and timing qualification before selection.
            if (cuda_packed) {
                terminal.narrow_attention = (!needs_logits);
                if (terminal.narrow_attention)
                    owned.context.packed_terminal_rows = &terminal;
            } else if (cb.kind() == .metal and !needs_logits) {
                owned.context.packed_terminal_rows = &terminal;
            }
        }
        // Input embeddings and row copies are device operations too. Capture
        // them in one bounded producer frame. The qualified shared-frame path
        // lends that frame to the model and closes it after the F32 head.
        try cb.decoderRuntimeWaitSubmittedFrame();
        const Submission = @import("submission.zig").Scope;
        var input_frame = if (cuda_packed) null else try Submission.begin(cb);
        defer if (input_frame) |*frame| frame.deinit();
        if (input_frame) |frame| if (!frame.owns) {
            if (platform.env.getenvBool("ANTFLY_BENCH_LIGHTONOCR3"))
                std.debug.print("LIGHTONOCR3 input_frame foreign={} active={} submitted={}\n", .{ frame.foreign, cb.decoderRuntimeHasActiveFrame(), cb.decoderRuntimeHasSubmittedFrame() });
            return residentOperationUnavailable(1);
        };
        try cb.decoderRuntimeSetActiveFrameRegime(.prefill);
        const combined = (try cb.allocUninitF32Shape(&.{ @intCast(total), @intCast(cfg.hidden_size) })) orelse return error.UnsupportedTensorType;
        var consumed = false;
        defer if (!consumed) cb.free(combined);
        var embedding_weight: ?ops.CT = null;
        defer if (embedding_weight) |weight| cb.free(weight);
        var input_index: usize = 0;
        while (input_index < claimed.len) {
            const item = claimed[input_index];
            if (item.phase == .prefill) {
                const work: *PendingPrefillBatchWork = @ptrCast(@alignCast(item.work_ptr));
                if (!try cb.copyRows2D(a, combined, offsets[input_index], work.prepared_prefix.?.embeddings.?, prefill_starts[input_index], lengths[input_index], cfg.hidden_size)) return error.UnsupportedTensorType;
                input_index += 1;
            } else {
                var count: usize = 1;
                while (input_index + count < claimed.len and claimed[input_index + count].phase == .decode) : (count += 1) {}
                var ids: [gpt_arch.max_packed_qwen_items]i64 = undefined;
                for (claimed[input_index..][0..count], 0..) |decode, row| {
                    const work: *PendingDecodeBatchWork = @ptrCast(@alignCast(decode.work_ptr));
                    ids[row] = work.token_id;
                }
                if (embedding_weight == null) embedding_weight = try gpt_arch.getEmbeddingWeight(cb, cfg);
                const embedding = try cb.embeddingLookup(embedding_weight.?, ids[0..count], count, cfg.hidden_size);
                defer cb.free(embedding);
                if (!try cb.copyRows2D(a, combined, offsets[input_index], embedding, 0, count, cfg.hidden_size)) return error.UnsupportedTensorType;
                input_index += count;
            }
        }
        if (!shared_frame) {
            if (input_frame) |*frame| try frame.finish();
            input_frame = null;
        }
        consumed = true;
        const hidden = try gpt_arch.forwardFinalHiddenTensorFromEmbeddingsWithLayer0Overrides(cb, a, cfg, combined, .{}, 1, total, &owned.context, null);
        defer cb.free(hidden.hidden);
        if (hidden.total_rows != (if (terminal.applied) terminal.indices.len else total)) return error.InvalidTensorShape;
        if (trace_frame and terminal.applied and terminal.indices.len != 0)
            std.debug.print("LIGHTONOCR3 packed_terminal_ffn_input_rows={d} output_rows={d}\n", .{ total, terminal.indices.len });
        if (trace_frame and terminal.applied and terminal.discard_output)
            std.debug.print("LIGHTONOCR3 packed_terminal_discarded_rows={d}\n", .{total});
        if (trace_frame and terminal.attention_applied)
            std.debug.print("LIGHTONOCR3 packed_terminal_kv_rows={d} evaluated_query_rows={d} output_rows={d}\n", .{ total, terminal.attention_rows, terminal.indices.len });
        forward_completed = true;
        if (!needs_logits) return .{ .logits = null, .max_query_seq_len = total, .last_rows_only = true, .host_permit = host_lease, .host_loan = host_loan };

        // Intermediate prefix rows update KV/state but never produce a
        // choice. Exclude them from the head and restore scheduler order
        // after argmax.
        if (head_rows.count == 0) return error.InvalidBatchDecodeState;
        const Selected = @import("decoder_forward.zig").SelectedHeadInput;
        const last: Selected = if (terminal.applied)
            .{ .tensor = hidden.hidden, .owned = false }
        else
            try Selected.select(cb, a, hidden.hidden, total, cfg.hidden_size, terminal.indices);
        defer if (last.owned) cb.free(last.tensor);
        const head = try gpt_arch.getLmHeadWeight(cb, cfg);
        defer cb.free(head);
        // Decode regime preserves the established F32 head inputs. The shared
        // path transfers ownership instead of opening a separate head frame.
        var head_frame: ?Submission = null;
        defer if (head_frame) |*frame| frame.deinit();
        if (gpu_choices and !cuda_packed) {
            if (shared_frame) {
                // Transfer the producer/model frame's sole cancellation owner.
                // The head still uses F32 inputs under the decode regime.
                head_frame = input_frame;
                input_frame = null;
            } else {
                head_frame = try Submission.begin(cb);
                if (!head_frame.?.owns) return residentOperationUnavailable(2);
            }
            try cb.decoderRuntimeSetActiveFrameRegime(.decode);
        }
        const logits = try cb.linearNoBias(last.tensor, head, head_rows.count, cfg.hidden_size, cfg.vocab_size);
        defer cb.free(logits);
        // Gather prefix logits before argmax closes the borrowed frame. Only
        // host arrays escape this forward; all device views retire below.
        var gathered_prefix_logits: ?ops.CT = null;
        defer if (gathered_prefix_logits) |tensor| cb.free(tensor);
        if (shared_frame and host_rows != 0) {
            var rows: [gpt_arch.max_packed_qwen_items]i64 = undefined;
            var count: usize = 0;
            for (claimed, 0..) |item, index| if (item.phase == .prefill and prefillHasHostRow(@ptrCast(@alignCast(item.work_ptr)), prefix_logits_layout)) {
                rows[count] = @intCast(head_rows.row_by_item[index]);
                count += 1;
            };
            gathered_prefix_logits = try cb.embeddingLookup(logits, rows[0..count], count, cfg.vocab_size);
        }
        var tokens: ?[]u32 = null;
        errdefer if (tokens) |choices| a.free(choices);
        if (comptime build_options.enable_metal) {
            if (gpu_choices and !cuda_packed) {
                try @import("../ops/metal_compute.zig").MetalCompute.ensureFrameArgmaxScope(cb);
                const compact = try cb.decoderRuntimeArgmaxRowsSuppress(logits, 0, head_rows.count, cfg.vocab_size, cfg.suppressTokenIds(), a) orelse return residentOperationUnavailable(3);
                tokens = try head_rows.restoreOwned(a, compact, cfg.vocab_size);
                if (cb.decoderRuntimeHasActiveFrame()) return residentOperationUnavailable(4);
                head_frame = null;
            }
        }
        if (cuda_packed and gpu_choices) {
            // Greedy prefix and decode rows share the existing suppressed
            // device argmax. Sampled prefixes retain admitted F32 logits.
            const compact = try cb.argmaxRowsSuppress(logits, 0, head_rows.count, cfg.vocab_size, cfg.suppressTokenIds(), a) orelse return residentOperationUnavailable(5);
            tokens = try head_rows.restoreOwned(a, compact, cfg.vocab_size);
        }
        // A fully device-greedy packet has no vocabulary rows for the CPU.
        // Keep an owned empty slice for the existing publication contract;
        // do not dispatch an embedding gather with zero rows.
        const host = if (gpu_choices and host_rows == 0) try a.alloc(f32, 0) else if (gathered_prefix_logits) |tensor| try cb.toFloat32(tensor, a) else if (gpu_choices) blk: {
            var rows: [gpt_arch.max_packed_qwen_items]i64 = undefined;
            var count: usize = 0;
            for (claimed, 0..) |item, index| if (item.phase == .prefill and prefillHasHostRow(@ptrCast(@alignCast(item.work_ptr)), prefix_logits_layout)) {
                rows[count] = @intCast(head_rows.row_by_item[index]);
                count += 1;
            };
            const prefix_logits = try cb.embeddingLookup(logits, rows[0..count], count, cfg.vocab_size);
            defer cb.free(prefix_logits);
            break :blk try cb.toFloat32(prefix_logits, a);
        } else try cb.toFloat32(logits, a);
        gpt_arch.applyFinalLogitSoftcapInPlace(cfg, host);
        return .{ .logits = host, .packed_greedy_tokens = tokens, .prefix_logits_layout = prefix_logits_layout, .max_query_seq_len = total, .last_rows_only = true, .host_permit = host_lease, .host_loan = host_loan };
    }

    fn packedQwenStepSelected(self: *const Executor, claimed: []const runtime.scheduler.native_generate.StepItem) bool {
        for (claimed) |item| if (item.phase == .prefill) {
            const work: *PendingPrefillBatchWork = @ptrCast(@alignCast(item.work_ptr));
            if (work.prepared_prefix != null) return true;
        };
        _ = self;
        return false;
    }
    /// A step of prefill rows alone runs as one command frame where the
    /// backend has frames: its per-layer dispatches otherwise commit and
    /// wait one command buffer each (1,156 for a 3,000-token Qwen3 prompt,
    /// with the device idle half the time). Inner frame scopes join an
    /// active frame (`submission.zig`), so model-specific framing nests
    /// under this one. `ANTFLY_METAL_PREFILL_FRAME=0` turns it off. The
    /// packed scheduled step is left out: it must own the frame its input
    /// rows, forward and head share, and declines a frame it did not open.
    pub fn forward(
        self: *Executor,
        claimed: []const runtime.scheduler.native_generate.StepItem,
    ) !StepForwardResult {
        var prefill_only = claimed.len != 0;
        for (claimed) |item| prefill_only = prefill_only and item.phase == .prefill;
        const cb = self.context.cb;
        const framed = prefill_only and !self.packedQwenStepSelected(claimed) and cb.traits().command_frames and
            (cb.decoderRuntimeBeginFrame() catch false);
        if (!framed) return self.forwardStep(claimed);
        cb.decoderRuntimeSetActiveFrameRegime(.prefill) catch {};
        var result = self.forwardStep(claimed) catch |err| {
            cb.decoderRuntimeCancelFrame() catch {};
            return err;
        };
        cb.decoderRuntimeSubmitAndWaitFrame() catch |err| {
            result.deinit(self.context.allocator);
            return err;
        };
        return result;
    }

    fn forwardStep(
        self: *Executor,
        claimed: []const runtime.scheduler.native_generate.StepItem,
    ) !StepForwardResult {
        var has_prefill = false;
        var has_decode = false;
        for (claimed) |item| {
            has_prefill = has_prefill or item.phase == .prefill;
            has_decode = has_decode or item.phase == .decode;
        }
        const phase_timer = @import("antfly_readers").pipeline_metrics.start(if (has_prefill and has_decode) .mixed_step else if (has_prefill) .prefill else .decode);
        defer phase_timer.finish();
        if (self.packedQwenStepSelected(claimed)) {
            if (self.planned_batch != null and plan_mod_stats()) std.log.info("planned batch: step of {d} rows took the packed path", .{claimed.len});
            // A packed step runs its decode rows eagerly.
            if (self.planned_batch) |batch| for (claimed) |item| if (item.phase == .decode) {
                const work: *PendingDecodeBatchWork = @ptrCast(@alignCast(item.work_ptr));
                try batch.yieldState(work.decode_state);
            };
            return self.forwardPackedScheduledQwenStep(claimed);
        }
        const prepared_decode = self.context.gpt_config.hasQwen35VisionArchitectureContract() and claimed.len <= 64 and
            platform.env.getenvBoolDefault("ANTFLY_LIGHTONOCR3_DECODE_WORKSPACE", self.prepared_lighton_decode) and blk: {
            for (claimed) |item| if (item.phase != .decode or item.query_sequence_len != 1) break :blk false;
            break :blk true;
        };
        // Bounded decode geometry never needs heap-backed host metadata. The
        // forward completes before these views retire, exactly like the owned
        // context it replaces. Mixed/prefill and other families keep their path.
        var item_slots: [64]MixedBatchDecodeItem = undefined;
        const items = if (prepared_decode) item_slots[0..claimed.len] else try self.context.allocator.alloc(MixedBatchDecodeItem, claimed.len);
        defer if (!prepared_decode) self.context.allocator.free(items);

        var max_query_seq_len: usize = 0;
        for (claimed) |item| max_query_seq_len = @max(max_query_seq_len, item.query_sequence_len);

        const pad_id: i64 = self.pad_token;
        var input_slots: [64]i64 = undefined;
        const input_ids = if (prepared_decode) input_slots[0..claimed.len] else try self.context.allocator.alloc(i64, claimed.len * max_query_seq_len);
        defer if (!prepared_decode) self.context.allocator.free(input_ids);
        @memset(input_ids, pad_id);

        for (claimed, 0..) |item, idx| {
            switch (item.phase) {
                .decode => {
                    const work: *PendingDecodeBatchWork = @ptrCast(@alignCast(item.work_ptr));
                    items[idx] = .{
                        .state = work.decode_state,
                        .total_sequence_len = item.total_sequence_len,
                        .query_sequence_len = item.query_sequence_len,
                        .kv_sequence_len = item.kv_sequence_len,
                        .kv_position_offset = item.kv_position_offset,
                        .attention_mode = .paged_decode,
                    };
                    input_ids[idx * max_query_seq_len] = work.token_id;
                },
                .prefill => {
                    const work: *PendingPrefillBatchWork = @ptrCast(@alignCast(item.work_ptr));
                    items[idx] = .{
                        .state = work.decode_state,
                        .total_sequence_len = item.total_sequence_len,
                        .query_sequence_len = item.query_sequence_len,
                        .kv_sequence_len = item.kv_sequence_len,
                        .kv_position_offset = item.kv_position_offset,
                        .attention_mode = .paged_prefill,
                    };
                    @memcpy(input_ids[idx * max_query_seq_len ..][0..work.query_seq_len], work.token_ids);
                },
                .waiting => return error.InvalidBatchDecodeState,
            }
        }

        var reservation_slots: [64]usize = undefined;
        const reserved = if (prepared_decode) reservation_slots[0..claimed.len] else try self.context.allocator.alloc(usize, claimed.len);
        defer if (!prepared_decode) self.context.allocator.free(reserved);
        @memset(reserved, 0);

        // Track how many prefill items have been reserved so the errdefer
        // rollback only undoes reserves that were actually performed. The
        // counter is updated immediately after each successful reserve.
        var reserved_count: usize = 0;
        errdefer rollbackPrefillReservationsWithCleanup(claimed, reserved, reserved_count, .{ .boundary = self.context.cleanupEpoch(), .operation = self.context.cb.operationToken() });

        for (claimed, 0..) |item, idx| {
            if (item.phase != .prefill) continue;
            const work: *PendingPrefillBatchWork = @ptrCast(@alignCast(item.work_ptr));
            reserved[idx] = try reserveAndRefreshScheduledPrefillWithCleanup(&items[idx], work.seq_len, .{ .boundary = self.context.cleanupEpoch(), .operation = self.context.cb.operationToken() });
            reserved_count = idx + 1;
        }

        // Preserve the scheduler's turn, execution lock, and reservation
        // rollback. Only the originating request can authorize pruning, and
        // only a singleton prefill may use the direct KV context. Native
        // can also return the requested last vocabulary row.
        // Mixed batches and query/hidden-state consumers retain the full path.
        if (claimed.len == 1 and claimed[0].phase == .prefill) {
            const work: *PendingPrefillBatchWork = @ptrCast(@alignCast(claimed[0].work_ptr));
            if (work.allow_shared_kv_prefill and (!work.wants_last_logits or self.context.cb.kind() == .native)) {
                var decode_runtime = BorrowedDecodeStateRuntime.init(work.decode_state);
                var context = decode_runtime.makeDecodeContext(work.seq_len, work.query_seq_len);
                try self.context.bindDecoderCleanup(&context);
                const intent: @import("../graph/backend_contracts.zig").PrefillOutputIntent = if (work.wants_last_logits) .last_logits else .kv_only;
                if (try gpt_arch.trySharedKvPrefill(self.context.cb, self.context.allocator, self.context.gpt_config.*, work.token_ids, work.seq_len, &context, intent)) |prefill| {
                    return .{ .logits = prefill.last_logits, .max_query_seq_len = max_query_seq_len, .last_rows_only = work.wants_last_logits };
                }
            }
        }

        const metadata_bytes = 64 * (@sizeOf(gpt_arch.DecodeContext.KvBatchView) + @sizeOf(?*gpt_arch.RecurrentStateCache) + 3 * @sizeOf(u32)) + 128;
        var metadata: [metadata_bytes]u8 align(@alignOf(gpt_arch.DecodeContext.KvBatchView)) = undefined;
        var metadata_allocator = std.heap.FixedBufferAllocator.init(&metadata);
        if (self.planned_batch != null) if (!(max_query_seq_len == 1 and !has_prefill and @import("planned_batch.zig").PlannedBatch.serves(self.context.gpt_config, items))) {
            if (max_query_seq_len == 1 and !has_prefill) @import("planned_batch.zig").noteDecline(items, null);
        };
        if (self.planned_batch) |batch| if (max_query_seq_len == 1 and !has_prefill and @import("planned_batch.zig").PlannedBatch.serves(self.context.gpt_config, items)) {
            // ANTFLY_METAL_TRACE_PLANNED_STEP_GPU_BUSY: a planned step's wall
            // time against the GPU-busy time of the Metal work it encoded,
            // so a host-bound step (wall >> gpu_busy) is visible without a
            // profiler. Mirrors ANTFLY_METAL_TRACE_PREFILL_GPU_BUSY's
            // telemetry-snapshot pattern in pipelines/generation.zig.
            // Under host contention, neighbouring steps' command buffers can
            // overlap on the GPU, so a snapshot delta can attribute another
            // step's busy time to this one and gpu_busy can exceed wall for
            // an individual step; read it as a per-window signal over many
            // steps, not a trustworthy per-step one.
            const trace_step_gpu_busy = comptime build_options.enable_metal;
            var step_gpu_busy_before: [if (trace_step_gpu_busy) metal_runtime_mod.metal_telemetry_count else 0]u64 = undefined;
            const step_traced = trace_step_gpu_busy and platform.env.getenvBool("ANTFLY_METAL_TRACE_PLANNED_STEP_GPU_BUSY");
            if (step_traced) metal_runtime_mod.antfly_metal_telemetry_snapshot(&step_gpu_busy_before);
            const step_started_ns = if (step_traced) platform.time.monotonicNs() else 0;
            const gap_since_prev_ns = if (step_traced and last_planned_step_end_ns != 0) step_started_ns -| last_planned_step_end_ns else 0;
            // A recurrent model's state the backend cannot copy into planned
            // slots declines before any step runs; the step runs eagerly.
            const planned_logits: ?[]f32 = batch.forward(self.context.allocator, self.context.gpt_config, items, input_ids) catch |err| switch (err) {
                error.UnsupportedOperation, error.UnsupportedPlainKvAttention => blk: {
                    @import("planned_batch.zig").noteDecline(items, err);
                    break :blk null;
                },
                else => return err,
            };
            if (planned_logits) |logits| {
                if (step_traced) {
                    const wall_ns = platform.time.monotonicNs() -| step_started_ns;
                    last_planned_step_end_ns = step_started_ns +| wall_ns;
                    var after: [metal_runtime_mod.metal_telemetry_count]u64 = undefined;
                    metal_runtime_mod.antfly_metal_telemetry_snapshot(&after);
                    const vocab_bytes = items.len * @as(usize, self.context.gpt_config.vocab_size) * @sizeOf(f32);
                    std.debug.print(
                        "metal_planned_step_gpu_busy: rows={d} wall_us={d} gpu_busy_us={d} command_buffers_completed={d} vocab_bytes={d} gap_since_prev_us={d}\n",
                        .{
                            items.len,
                            @divTrunc(wall_ns, std.time.ns_per_us),
                            @divTrunc(after[metal_runtime_mod.metal_telemetry_gpu_nanos_index] -| step_gpu_busy_before[metal_runtime_mod.metal_telemetry_gpu_nanos_index], std.time.ns_per_us),
                            after[metal_runtime_mod.metal_telemetry_command_completed_index] -| step_gpu_busy_before[metal_runtime_mod.metal_telemetry_command_completed_index],
                            vocab_bytes,
                            @divTrunc(gap_since_prev_ns, std.time.ns_per_us),
                        },
                    );
                }
                return .{ .logits = logits, .max_query_seq_len = 1 };
            }
        };
        // The step runs eagerly: sequences the planned steps served read
        // their recurrent state from its eager cache again.
        if (self.planned_batch) |batch| try batch.yieldRows(items);
        var owned_ctx = try decode_batch.buildMixed(if (prepared_decode) metadata_allocator.allocator() else self.context.allocator, items);
        try self.context.bindDecoderCleanup(&owned_ctx.context);
        defer owned_ctx.deinit();
        if (self.prepared_lighton_decode and max_query_seq_len == 1) {
            var only_decode = true;
            for (claimed) |item| only_decode = only_decode and item.phase == .decode;
            owned_ctx.context.prepared_lighton_decode = only_decode;
        }

        if (!scheduledStepNeedsLogits(claimed)) {
            if (try self.tryRunSingletonScheduledGemmaPrefillFrame(claimed, &owned_ctx.context)) {
                return .{ .logits = null, .max_query_seq_len = max_query_seq_len };
            }
            try gpt_arch.forwardHiddenOnly(self.context.cb, self.context.allocator, self.context.gpt_config.*, input_ids, claimed.len, max_query_seq_len, &owned_ctx.context);
            return .{ .logits = null, .max_query_seq_len = max_query_seq_len };
        }

        var all_greedy = self.context.cb.kind() == .metal and max_query_seq_len == 1;
        for (claimed) |item| {
            if (item.phase != .decode) {
                all_greedy = false;
                break;
            }
            const work: *PendingDecodeBatchWork = @ptrCast(@alignCast(item.work_ptr));
            all_greedy = all_greedy and work.wants_greedy;
        }
        if (all_greedy) {
            if (comptime build_options.enable_metal) {
                const M = @import("../ops/metal_compute.zig").MetalCompute;
                if ((self.single_frame_lighton_decode or self.gpu_greedy_stream_lighton_decode) and self.context.gpt_config.hasQwen35VisionArchitectureContract() and claimed.len <= 64 and
                    !self.context.cb.decoderRuntimeHasActiveFrame() and M.reserveLightOnFrameArgmax(self.context.cb, claimed.len, self.context.gpt_config.vocab_size))
                {
                    const head = try self.graphWeight("lm_head.weight");
                    defer self.context.cb.free(head);
                    var burst_slots: ?struct { embedding: usize, head: usize } = null;
                    const burst_steps = if (self.gpu_token_burst_lighton_decode and self.single_frame_lighton_decode and
                        !self.gpu_greedy_stream_lighton_decode and self.access.mutex != null and
                        M.lightOnTokenBurstReady(self.context.cb, self.context.gpt_config.*, claimed.len))
                        greedyDecodeSteps(claimed, self.gpu_token_burst_width)
                    else
                        0;
                    if (burst_steps >= 2) {
                        const embedding = try self.graphWeight("model.embed_tokens.weight");
                        defer self.context.cb.free(embedding);
                        const dim = self.context.gpt_config.hidden_size;
                        const vocab = self.context.gpt_config.vocab_size;
                        if (try M.lightOnBurstWeightSlot(self.context.cb, embedding, dim, vocab)) |embedding_slot| {
                            if (try M.lightOnBurstWeightSlot(self.context.cb, head, dim, vocab)) |head_slot| {
                                burst_slots = .{ .embedding = embedding_slot, .head = head_slot };
                            }
                        }
                    }
                    var frame = try @import("submission.zig").Scope.begin(self.context.cb);
                    defer frame.deinit();
                    if (frame.owns) {
                        try self.context.cb.decoderRuntimeSetActiveFrameRegime(.decode);
                        M.setLightOnExpectedStreamFrames(self.context.cb, 1);
                        const before = M.decodeFrameCounts(self.context.cb);
                        // Keep the existing serial encoder across prepared blocks.
                        // The backend retains concurrent hazard barriers and resets
                        // scope suppression when this owned frame completes/cancels.
                        if (platform.env.getenvBoolDefault("ANTFLY_LIGHTONOCR3_TOKEN_ENCODER", true) and
                            try self.context.cb.decoderRuntimeBeginPlannedComputeScope())
                            M.noteLightOnTokenEncoderScope(self.context.cb);
                        try self.context.cb.checkExecutionControl();
                        const hidden = try gpt_arch.forwardHiddenTensorWithCudaReplay(self.context.cb, self.context.allocator, self.context.gpt_config.*, input_ids, claimed.len, 1, &owned_ctx.context, "gpt.metal_batch_decode");
                        defer self.context.cb.free(hidden);
                        const logits = try self.context.cb.linearNoBias(hidden, head, claimed.len, self.context.gpt_config.hidden_size, self.context.gpt_config.vocab_size);
                        defer self.context.cb.free(logits);
                        if (burst_slots) |slots| return self.finishLightOnGpuTokenBurst(claimed, items, &frame, logits, slots.head, slots.embedding, burst_steps, before.submits, before.argmaxes);
                        try M.ensureFrameArgmaxScope(self.context.cb);
                        // Never replay a forward after it has updated recurrent/KV
                        // state. A failure must fail this claimed step instead.
                        const tokens = try self.context.cb.decoderRuntimeArgmaxRowsSuppress(logits, 0, claimed.len, self.context.gpt_config.vocab_size, self.context.gpt_config.suppressTokenIds(), self.context.allocator) orelse return residentOperationUnavailable(6);
                        errdefer self.context.allocator.free(tokens);
                        if (self.context.cb.decoderRuntimeHasActiveFrame()) return residentOperationUnavailable(7);
                        frame.owns = false;
                        if (tokens.len != claimed.len) return error.InvalidBatchDecodeState;
                        const after = M.decodeFrameCounts(self.context.cb);
                        const frames = after.submits -| before.submits;
                        const on_frame = after.argmaxes -| before.argmaxes;
                        if (self.gpu_greedy_stream_lighton_decode)
                            M.noteLightOnGpuGreedyStream(self.context.cb, frames, on_frame)
                        else
                            M.noteLightOnSingleFrame(self.context.cb, frames, on_frame);
                        if (platform.env.getenvBool("ANTFLY_METAL_STAGE_TIMING_LOG_FRAMES"))
                            std.debug.print("LIGHTONOCR3 profile_decode_rows={d}\n", .{claimed.len});
                        try self.context.cb.checkExecutionControl();
                        return .{ .logits = null, .greedy_tokens = tokens, .max_query_seq_len = 1 };
                    }
                }
            }

            if (self.context.cb.kind() == .metal and !platform.env.getenvBoolDefault("ANTFLY_GEMMA4_METAL_OCR_EAGER", false) and claimed.len <= 4) {
                var contexts: [4]gpt_arch.DecodeContext = undefined;
                var native_items: [4]decoder_gated_runtime.GreedyBatchItem = undefined;
                for (items, 0..) |item, row| {
                    var decode_runtime = BorrowedDecodeStateRuntime.init(item.state);
                    contexts[row] = decode_runtime.makeDecodeContext(item.total_sequence_len, 1);
                    native_items[row] = .{ .token_id = input_ids[row], .seq_len = item.total_sequence_len, .decode_context = &contexts[row] };
                }
                if (try decoder_gated_runtime.forwardGreedyTokensBatch(self.context.cb, self.context.allocator, self.context.gpt_config.*, self.context.gpt_config.num_hidden_layers, native_items[0..claimed.len])) |choices| {
                    if (platform.env.getenvBoolDefault("ANTFLY_GEMMA4_OCR_PROFILE", false)) std.log.info("metal_ocr_native_decode_rows={d}", .{claimed.len});
                    return .{ .logits = null, .greedy_tokens = choices, .max_query_seq_len = 1 };
                }
            }

            const hidden = try gpt_arch.forwardHiddenTensorWithCudaReplay(self.context.cb, self.context.allocator, self.context.gpt_config.*, input_ids, claimed.len, max_query_seq_len, &owned_ctx.context, "gpt.metal_batch_decode");
            defer self.context.cb.free(hidden);
            const weight = try self.graphWeight("lm_head.weight");
            defer self.context.cb.free(weight);
            const choices = try self.context.cb.linearNoBiasArgmaxRowsSuppress(hidden, weight, claimed.len, self.context.gpt_config.hidden_size, self.context.gpt_config.vocab_size, self.context.gpt_config.suppressTokenIds(), self.context.allocator) orelse return residentOperationUnavailable(9);
            if (choices.len != claimed.len) {
                self.context.allocator.free(choices);
                return error.InvalidBatchDecodeState;
            }
            if (platform.env.getenvBoolDefault("ANTFLY_GEMMA4_OCR_PROFILE", false)) std.log.info("metal_ocr_decode_rows={d}", .{claimed.len});
            return .{ .logits = null, .greedy_tokens = choices, .max_query_seq_len = 1 };
        }

        // Preserve batching and physical KV ownership; prune only vocabulary
        // rows. A compact hidden gather must fit the original logits envelope.
        if (self.context.cb.kind() == .native and self.graph_cache == null and self.context.compiled_partition_backend == null and
            claimed.len <= packed_head_rows.capacity and max_query_seq_len > 1 and
            self.context.gpt_config.hidden_size / self.context.gpt_config.vocab_size < max_query_seq_len - 1)
        {
            var lengths: [packed_head_rows.capacity]usize = undefined;
            for (claimed, 0..) |item, row| lengths[row] = item.query_sequence_len;
            const logits = try gpt_arch.forwardBatchLastLogits(self.context.cb, self.context.allocator, self.context.gpt_config.*, input_ids, lengths[0..claimed.len], max_query_seq_len, &owned_ctx.context);
            return .{ .logits = logits, .max_query_seq_len = max_query_seq_len, .last_rows_only = true };
        }
        // A lone Metal prefill samples only its final row. Projecting every
        // row made a 3,600-token Qwen3 prompt compute and download a 953 MB
        // logit matrix for one row of it (about a quarter of the prefill).
        // `ANTFLY_METAL_PREFILL_LAST_ROW_HEAD=0` restores the full projection.
        if (self.context.cb.kind() == .metal and self.graph_cache == null and self.context.compiled_partition_backend == null and
            claimed.len == 1 and claimed[0].phase == .prefill and max_query_seq_len > 1)
        {
            const logits = try gpt_arch.forwardLastLogitsFromTokens(self.context.cb, self.context.allocator, self.context.gpt_config.*, input_ids, 1, max_query_seq_len, &owned_ctx.context, "gpt.metal_prefill_last_logits");
            return .{ .logits = logits, .max_query_seq_len = max_query_seq_len, .last_rows_only = true };
        }
        const logits = try self.forwardAllLogits(input_ids, claimed.len, max_query_seq_len, &owned_ctx.context);
        // Past this point the forward has committed: the prefill state is
        // valid and rollback would corrupt it. Returning normally cancels the
        // errdefer above.
        return .{ .logits = logits, .max_query_seq_len = max_query_seq_len };
    }

    /// Drive a claimed step end-to-end. Always calls `scheduler.completeStep`
    pub fn reserveScheduledPrefillState(decode_state: *NativeDecodeState, target_total_seq_len: usize) !usize {
        return reserveScheduledPrefillStateWithCleanup(decode_state, target_total_seq_len, .{});
    }
    pub fn reserveScheduledPrefillStateWithCleanup(decode_state: *NativeDecodeState, target_total_seq_len: usize, current: @import("cleanup_context.zig").Context) !usize {
        var decode_runtime = BorrowedDecodeStateRuntime.init(decode_state);
        return decode_runtime.reservePrefillToWithCleanup(target_total_seq_len, current);
    }

    pub fn reserveAndRefreshScheduledPrefill(item: *MixedBatchDecodeItem, target_total_seq_len: usize) !usize {
        return reserveAndRefreshScheduledPrefillWithCleanup(item, target_total_seq_len, .{});
    }
    pub fn reserveAndRefreshScheduledPrefillWithCleanup(item: *MixedBatchDecodeItem, target_total_seq_len: usize, current: @import("cleanup_context.zig").Context) !usize {
        const reserved = try reserveScheduledPrefillStateWithCleanup(item.state, target_total_seq_len, current);
        // The scheduler item captures KV geometry before this chunk is
        // reserved. Refresh it from the now-current state so paged KV writes
        // append the chunk instead of reusing the prior chunk's suffix range.
        refreshReservedPrefillGeometry(item);
        return reserved;
    }

    pub fn refreshReservedPrefillGeometry(item: *MixedBatchDecodeItem) void {
        var decode_runtime = BorrowedDecodeStateRuntime.init(item.state);
        const decode_ctx = decode_runtime.makeDecodeContext(item.total_sequence_len, item.query_sequence_len);
        item.kv_sequence_len = decode_ctx.kv_sequence_len;
        item.kv_position_offset = decode_ctx.kv_position_offset;
    }

    pub fn rollbackScheduledPrefillState(decode_state: *NativeDecodeState, reserved: usize) !void {
        return rollbackScheduledPrefillStateWithCleanup(decode_state, reserved, .{});
    }
    pub fn rollbackScheduledPrefillStateWithCleanup(decode_state: *NativeDecodeState, reserved: usize, current: @import("cleanup_context.zig").Context) !void {
        var decode_runtime = BorrowedDecodeStateRuntime.init(decode_state);
        try decode_runtime.rollbackReservedPrefillWithCleanup(reserved, current);
    }

    /// Roll back any prefill reservations that have been completed so far.
    /// `reserved_count` is the number of items at the front of `claimed` that
    /// were processed by the reservation loop; reservations beyond that index
    /// were never made and must not be undone. Errors during rollback are
    /// swallowed — the goal is to leave decode state in the most consistent
    /// shape we can on partial failure.
    pub fn rollbackPrefillReservations(
        claimed: []const runtime.scheduler.native_generate.StepItem,
        reserved: []const usize,
        reserved_count: usize,
    ) void {
        return rollbackPrefillReservationsWithCleanup(claimed, reserved, reserved_count, .{});
    }
    pub fn rollbackPrefillReservationsWithCleanup(claimed: []const runtime.scheduler.native_generate.StepItem, reserved: []const usize, reserved_count: usize, current: @import("cleanup_context.zig").Context) void {
        if (reserved_count == 0) return;
        const limit = @min(reserved_count, claimed.len);
        var idx: usize = 0;
        while (idx < limit) : (idx += 1) {
            if (claimed[idx].phase != .prefill) continue;
            const work: *PendingPrefillBatchWork = @ptrCast(@alignCast(claimed[idx].work_ptr));
            rollbackScheduledPrefillStateWithCleanup(work.decode_state, reserved[idx], current) catch {};
        }
    }
};

test "packed host preparation retries only reader contention under the claimed step" {
    const Loan = @import("packed_host_loan.zig").Loan;
    const Probe = struct {
        gate: *const execution_control.ExecutionLane,
        calls: usize = 0,
        cancel_after_busy: bool = false,

        fn prepare(raw: *anyopaque, _: *const ComputeBackend, bytes: usize, _: execution_control.InferenceExecutionControl) !Loan {
            const probe: *@This() = @ptrCast(@alignCast(raw));
            try std.testing.expect(probe.gate.owned);
            try std.testing.expectEqual(@as(usize, 35028), bytes);
            probe.calls += 1;
            if (probe.calls == 1) return error.ReaderAdmissionWindowBusy;
            return error.ResourceTemporarilyUnavailable;
        }

        fn check(raw: ?*anyopaque) !void {
            const probe: *@This() = @ptrCast(@alignCast(raw.?));
            if (probe.cancel_after_busy and probe.calls != 0) return error.Cancelled;
        }
    };
    for ([_]bool{ false, true }) |cancel| {
        var mutex: std.atomic.Mutex = .unlocked;
        var gate = execution_control.ExecutionLane{};
        var probe = Probe{ .gate = &gate, .cancel_after_busy = cancel };
        const backend: ComputeBackend = undefined;
        var executor = Executor{
            .context = .{
                .allocator = std.testing.allocator,
                .cb = &backend,
                .gpt_config = undefined,
                .execution_control = .{ .ptr = &probe, .check_fn = Probe.check },
                .before_owned_forward = .{ .ptr = &probe, .prepare_fn = Probe.prepare },
            },
            .access = .{ .mutex = &mutex, .gate = &gate },
        };
        var scope = (try executor.access.acquireScope()).?;
        defer scope.deinit();
        executor.claimed_execution_scope = &scope;
        const expected: anyerror = if (cancel) error.Cancelled else error.ResourceTemporarilyUnavailable;
        try std.testing.expectError(expected, executor.preparePackedHostLoan(35028));
        try std.testing.expectEqual(@as(usize, if (cancel) 1 else 2), probe.calls);
        try std.testing.expect(scope.active and gate.owned);
    }
}

test "physical decoder step cancellation publishes once before borrowing backend or work" {
    const Probe = struct {
        mutex: *std.atomic.Mutex,
        calls: usize = 0,
        failure: ?anyerror = null,
        unlocked: bool = false,

        fn cancel(_: ?*anyopaque) !void {
            return error.Cancelled;
        }

        fn publish(raw: *anyopaque, _: []const runtime.scheduler.native_generate.StepItem, outcome: anyerror!Result, _: @import("cleanup_context.zig").Context) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            _ = outcome catch |err| {
                self.failure = err;
                self.unlocked = self.mutex.tryLock();
                if (self.unlocked) self.mutex.unlock();
                return;
            };
        }
    };
    for ([_]bool{ false, true }) |events| {
        var mutex: std.atomic.Mutex = .unlocked;
        var gate = execution_control.ExecutionLane{};
        var waiters: std.atomic.Value(usize) = .init(0);
        var executor = Executor{
            // Cancellation must precede every backend/context/work borrow.
            .context = undefined,
            .access = .{
                .mutex = &mutex,
                .gate = if (events) &gate else null,
                .control = .{ .check_fn = Probe.cancel },
                .phase_waiters = &waiters,
            },
        };
        var probe = Probe{ .mutex = &mutex };
        executor.execute(&.{}, true, .{ .ptr = &probe, .publish_fn = Probe.publish });
        try std.testing.expectEqual(@as(usize, 1), probe.calls);
        try std.testing.expectEqual(error.Cancelled, probe.failure.?);
        try std.testing.expect(probe.unlocked);
        try std.testing.expectEqual(@as(usize, 0), waiters.load(.acquire));
        try std.testing.expect(!gate.owned and gate.head == null and gate.tail == null);
    }
}

fn checkSharedNativeCohort(actual: ComputeBackend, reference: ComputeBackend) !void {
    const a = std.testing.allocator;
    const fixture = @import("testing/decoder.zig");
    const diagnostics_mod = @import("diagnostics.zig");
    const cfg = fixture.config();
    const ids = [_]i64{ 0, 1 };
    const expected = try fixture.eager(reference, cfg, &ids);
    defer a.free(expected);
    const Publisher = struct {
        owner: *diagnostics_mod.Diagnostics,
        expected: []const f32,
        mutex: *std.atomic.Mutex,
        observed: bool,
        failure: ?anyerror = null,
        calls: usize = 0,
        fn validate(self: *@This(), peers: []const runtime.scheduler.native_generate.StepItem, outcome: anyerror!Result) !void {
            const values = try outcome;
            const unlocked = self.mutex.tryLock();
            if (unlocked) self.mutex.unlock();
            try std.testing.expect(!unlocked);
            if (self.observed) {
                const sampled = self.owner.snapshot() orelse return error.MissingSharedNativeCohort;
                try std.testing.expect(sampled.scope == .shared_batch_numerical_dispatch and sampled.outcome == .success);
                try std.testing.expectEqual(@as(usize, 2), sampled.batch.?.participant_count);
                for (peers, 0..) |peer, index| try std.testing.expectEqual(peer.request_id, sampled.batch.?.participants[index].request_id);
            } else try std.testing.expect(self.owner.snapshot() == null);
            try std.testing.expect(!@import("allocation_registry.zig").enabled());
            const logits = values.logits orelse return error.MissingSharedNativeLogits;
            for (peers, 0..) |_, index| {
                const last = logits[(index * values.max_query_seq_len + values.max_query_seq_len - 1) * self.expected.len ..][0..self.expected.len];
                for (self.expected, last) |want, got| try std.testing.expectApproxEqAbs(want, got, 0.01);
            }
        }
        fn publish(raw: *anyopaque, peers: []const runtime.scheduler.native_generate.StepItem, outcome: anyerror!Result, _: @import("cleanup_context.zig").Context) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            self.validate(peers, outcome) catch |err| {
                self.failure = err;
            };
        }
    };
    for ([_]bool{ false, true }) |enabled| {
        var owner = diagnostics_mod.Diagnostics{};
        if (enabled) owner.configureBackend(true, &actual);
        var manager = runtime.kv.manager.KvManager.init(a);
        defer manager.deinit();
        const pool = try manager.addPool(.{ .backend = .native, .dtype = .f16, .page_size_tokens = 4, .num_kv_heads = 1, .head_dim = 64 });
        var states = [_]NativeDecodeState{ NativeDecodeState.initPaged(a, &manager, pool, null), NativeDecodeState.initPaged(a, &manager, pool, null) };
        defer for (&states) |*state| state.deinit();
        var work = [_]PendingPrefillBatchWork{
            .{ .allocator = a, .decode_state = &states[0], .token_ids = &ids, .seq_len = ids.len, .query_seq_len = ids.len, .wants_last_logits = true },
            .{ .allocator = a, .decode_state = &states[1], .token_ids = &ids, .seq_len = ids.len, .query_seq_len = ids.len, .wants_last_logits = true },
        };
        const claimed = [_]runtime.scheduler.native_generate.StepItem{
            .{ .request_id = 101, .work_ptr = &work[0], .phase = .prefill, .query_sequence_len = ids.len, .total_sequence_len = ids.len, .kv_sequence_len = 0, .kv_position_offset = 0 },
            .{ .request_id = 202, .work_ptr = &work[1], .phase = .prefill, .query_sequence_len = ids.len, .total_sequence_len = ids.len, .kv_sequence_len = 0, .kv_position_offset = 0 },
        };
        var mutex: std.atomic.Mutex = .unlocked;
        var executor = Executor{ .context = .{ .allocator = a, .cb = &actual, .gpt_config = &cfg, .weight_semantics = .traced_decoder }, .batch_diagnostics = .{ .diagnostics = &owner }, .access = .{ .mutex = &mutex } };
        var publication = Publisher{ .owner = &owner, .expected = expected, .mutex = &mutex, .observed = enabled };
        executor.execute(&claimed, true, .{ .ptr = &publication, .publish_fn = Publisher.publish });
        try std.testing.expectEqual(@as(usize, 1), publication.calls);
        if (publication.failure) |err| return err;
        for (&states) |*state| try std.testing.expectEqual(ids.len, state.total_tokens);
        try std.testing.expect(mutex.tryLock());
        mutex.unlock();
    }
}

test "actual Native shared prefill cohort publishes exact model-owned participants before task publication" {
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onNative(@import("testing/decoder.zig").populate, checkSharedNativeCohort);
}

test "mixed length greedy decoder claims share the last device step without reserving another token" {
    var state: NativeDecodeState = undefined;
    var sequence: u8 = 0;
    var work = [_]PendingDecodeBatchWork{
        .{ .allocator = std.testing.allocator, .decode_state = &state, .token_id = 2, .seq_len = 8, .remaining_tokens = 32, .continuation_context = &sequence },
        .{ .allocator = std.testing.allocator, .decode_state = &state, .token_id = 3, .seq_len = 7, .remaining_tokens = 3, .continuation_context = &sequence },
    };
    var claimed = [_]runtime.scheduler.native_generate.StepItem{
        .{ .work_ptr = &work[0], .phase = .decode, .query_sequence_len = 1, .total_sequence_len = 8, .kv_sequence_len = 8, .kv_position_offset = 0 },
        .{ .work_ptr = &work[1], .phase = .decode, .query_sequence_len = 1, .total_sequence_len = 7, .kv_sequence_len = 7, .kv_position_offset = 0 },
    };
    try std.testing.expectEqual(@as(usize, 3), Executor.greedyDecodeSteps(&claimed, 4));
    work[1].remaining_tokens = 1;
    try std.testing.expectEqual(@as(usize, 1), Executor.greedyDecodeSteps(&claimed, 4));
    work[1].remaining_tokens = 8;
    work[1].continuation_context = null;
    try std.testing.expectEqual(@as(usize, 1), Executor.greedyDecodeSteps(&claimed, 4));
    work[0].remaining_tokens = 0;
    try std.testing.expectEqual(@as(usize, 0), Executor.greedyDecodeSteps(&claimed, 4));
    claimed[0].phase = .prefill;
    try std.testing.expectEqual(@as(usize, 0), Executor.greedyDecodeSteps(&claimed, 4));
}

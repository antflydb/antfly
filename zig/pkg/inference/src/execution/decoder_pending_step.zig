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

//! Physical pending decode submission and readback ownership. Task code owns
//! sampling, token publication, EOS, grammar, streaming and scheduler progress.
const std = @import("std");
const ops = @import("../ops/ops.zig");
const state_mod = @import("decode_state_runtime.zig");
const forward = @import("decoder_forward.zig");
const gated = @import("../backends/decoder_gated_runtime.zig");
const model_mod = @import("../models/gpt.zig");
const Cleanup = @import("cleanup_context.zig").Context;
const control_mod = @import("../execution_control.zig");

pub const Context = struct {
    observation: ?@import("pending_observation.zig").Source = null,
    allocator: std.mem.Allocator,
    backend: *const ops.ComputeBackend,
    model: *const model_mod.Config,
    state: *state_mod.NativeDecodeState,
    control: ?control_mod.InferenceExecutionControl = null,
    /// Actual model lane capability; callers must not substitute a raw mutex.
    execution: control_mod.ExecutionAccess = .{},
    prefetch_drain_budget: usize = 4,
    boundary: ?*const @import("retirement_sink.zig").Epoch = null,

    pub fn cleanup(self: Context) Cleanup {
        return .{ .boundary = self.boundary, .operation = self.backend.operationToken() };
    }

    fn runtime(self: Context) state_mod.BorrowedDecodeStateRuntime {
        return state_mod.BorrowedDecodeStateRuntime.init(self.state);
    }
};

/// Bounded device bursts may already have written all but their final KV
/// position. Publication may stop at EOS/cancellation before consuming the
/// burst; only accepted outputs request further state advancement here.
pub const AcceptedTokens = struct {
    pub const max_count: usize = 8;
    state: *state_mod.NativeDecodeState,
    count: usize,
    reserved: usize,
    accepted: usize = 0,
    current: Cleanup = .{},

    pub fn init(state: *state_mod.NativeDecodeState, count: usize, reserved: usize) !AcceptedTokens {
        // A rejected second position leaves one reservation for its verified replacement.
        if (count == 0 or count > max_count) return error.InvalidBatchDecodeState;
        if (reserved != 0 and reserved != count - 1 and !(reserved == 1 and count == 1)) return error.InvalidBatchDecodeState;
        return .{ .state = state, .count = count, .reserved = reserved };
    }

    /// Actual publication calls this AFTER accepting a token. Keep the
    /// original shared-KV lock and single-position append ordering. Caller
    /// still owns the actual executor lane; no lifetime or quota is inferred.
    pub fn commitNext(self: *AcceptedTokens) !void {
        if (self.accepted >= self.count) return error.InvalidBatchDecodeState;
        if (self.accepted >= self.reserved) try self.state.appendGeneratedTokenWithCleanup(self.current);
        self.accepted += 1;
    }

    // A completed burst may have staged KV rows for tokens the task rejected.
    // Release those rows under the original lane before publishing readiness.
    pub fn discardUnpublished(self: *AcceptedTokens) !void {
        const unused = self.reserved -| self.accepted;
        if (unused == 0) return;
        const before = self.state.total_tokens;
        defer self.reserved -= before - self.state.total_tokens;
        try self.state.truncateTokensWithCleanup(unused, self.current);
    }
};

/// Transactional paged append may fail before publication; compatibility
/// owners may advance the cursor before reporting an error. Reserve only the
/// mutation that actually happened, so either failure contract cleans up safely.
fn reserveGeneratedPosition(context: Context, reserved: *bool) !usize {
    const state = context.state;
    if (reserved.*) return error.InvalidPendingDecodeStep;
    const before = state.total_tokens;
    defer reserved.* = state.total_tokens > before;
    var runtime = state_mod.BorrowedDecodeStateRuntime.init(state);
    return runtime.appendGeneratedTokenWithCleanup(context.cleanup());
}

fn rollbackReservedPosition(context: Context, reserved: *bool) !void {
    const state = context.state;
    if (!reserved.*) return;
    const before = state.total_tokens;
    defer if (state.total_tokens < before) {
        reserved.* = false;
    };
    var runtime = state_mod.BorrowedDecodeStateRuntime.init(state);
    try runtime.truncateGeneratedTokensWithCleanup(1, context.cleanup());
}

pub const Readback = struct {
    observation: @import("pending_observation.zig").Span = .{},
    context: Context,
    pending: ?ops.PendingI32ScalarDownload,
    reserved_position: bool = false,
    lookahead: ?ops.CT = null,
    uncertain_lookahead: bool = false,

    pub fn begin(context: Context, candidate: ops.CT) !?Readback {
        var observation = @import("pending_observation.zig").Span.begin(context.observation);
        errdefer observation.deinit();
        const pending = (try observation.call(context.backend, .submit, .unavailable, beginReadback, .{ context.backend, candidate })) orelse {
            observation.deinit();
            return null;
        };
        return .{ .context = context, .pending = pending, .observation = observation };
    }

    fn beginReadback(backend: *const ops.ComputeBackend, candidate: ops.CT) !?ops.PendingI32ScalarDownload {
        return backend.beginI32ScalarDownload(candidate);
    }

    pub fn reservePosition(self: *Readback) !usize {
        return reserveGeneratedPosition(self.context, &self.reserved_position);
    }

    pub fn encodeLookahead(self: *Readback, runtime: *forward.Runtime, request: forward.PendingCandidateRequest, input_owner: *?ops.CT, events: *forward.PendingCandidateEvents) !bool {
        if (runtime.context.cb != self.context.backend or !self.reserved_position or self.lookahead != null or self.uncertain_lookahead) return error.InvalidPendingDecodeStep;
        self.lookahead = self.observation.call(self.context.backend, .encode_next, .unavailable, forward.Runtime.pendingTensorCandidate, .{ runtime, self.context.state, request, input_owner, events }) catch |err| {
            // An eligible forward may have submitted a KV write before failing
            // to publish its result. Its stream still owns the reserved position.
            self.uncertain_lookahead = events.tensor_route == .eligible;
            return err;
        };
        return self.lookahead != null;
    }

    pub fn resolve(self: *Readback) !usize {
        return self.observation.call(self.context.backend, .await_readback, .readback_returned, @This().resolveOwned, .{self});
    }
    fn resolveOwned(self: *Readback) !usize {
        const pending = self.pending orelse return error.InvalidPendingDecodeStep;
        const token = try self.context.backend.finishI32ScalarDownload(pending);
        self.pending = null;
        if (token < 0) return error.InvalidTensorShape;
        return @intCast(token);
    }

    pub fn commit(self: *Readback) !void {
        if (self.pending != null or !self.reserved_position or self.uncertain_lookahead) return error.InvalidPendingDecodeStep;
        self.reserved_position = false;
    }

    pub fn takeLookahead(self: *Readback) ?ops.CT {
        const tensor = self.lookahead;
        self.lookahead = null;
        return tensor;
    }

    pub fn discardLookahead(self: *Readback) !void {
        if (self.lookahead == null and !self.uncertain_lookahead) return;
        const backend = self.context.backend;
        if (backend.vtable.synchronize != null) {
            try self.observation.call(backend, .drain, .driver_await_returned, ops.ComputeBackend.synchronize, .{backend});
        } else if (self.lookahead) |tensor| {
            try self.observation.call(backend, .drain, .unavailable, ops.ComputeBackend.evalTensor, .{ backend, tensor });
        } else return error.PendingDecodeFenceUnavailable;
        self.uncertain_lookahead = false;
        if (self.takeLookahead()) |tensor| backend.freeWithCleanup(tensor, self.context.cleanup());
    }

    pub fn rollback(self: *Readback) !void {
        try self.discardLookahead();
        try rollbackReservedPosition(self.context, &self.reserved_position);
    }

    pub fn deinit(self: *Readback) void {
        defer self.observation.deinit();
        self.rollback() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        if (self.pending) |pending| {
            const backend = self.context.backend;
            // A failed fence leaves the provider's pinned scalar slot
            // in use. Releasing the request cannot make it reusable.
            self.observation.call(backend, .drain, .driver_await_returned, ops.ComputeBackend.drainI32ScalarDownload, .{ backend, pending }) catch
                @import("antfly_platform").inference_process_supervisor.restartWorker();
        }
        self.pending = null;
    }
};

/// Driver-owned pipelined frame. KV advancement is explicit because task
/// acceptance can differ from numerical lookahead; no backend token is replayed.
pub const GreedyFrame = struct {
    observation: @import("pending_observation.zig").Span = .{},
    context: Context,
    in_flight: bool = false,
    encoded: bool = false,
    reserved_position: bool = false,
    execution_owned: bool = false,
    // A failing driver call may already have encoded or submitted work.
    uncertain_submission: bool = false,
    execution_scope: ?@import("../ops/execution_scope.zig").Scope = null,

    pub fn init(context: Context) !GreedyFrame {
        const execution_scope = context.execution.acquireScope() catch |err| {
            @import("pending_observation.zig").acquisitionFailure(context.observation, err);
            return err;
        };
        return .{ .context = context, .execution_owned = true, .execution_scope = execution_scope, .observation = @import("pending_observation.zig").Span.begin(context.observation) };
    }

    pub fn deinit(self: *GreedyFrame) void {
        if (!self.execution_owned) return;
        self.retire() catch @import("antfly_platform").inference_process_supervisor.restartWorker();
        self.execution_owned = false;
        if (self.execution_scope) |*scope| scope.deinit();
        self.execution_scope = null;
        self.observation.deinit();
    }

    pub fn drainPrefetch(self: *GreedyFrame) void {
        self.context.backend.drainPrefetchBudget(self.context.prefetch_drain_budget);
    }

    pub fn arm(self: *GreedyFrame, token: i64, sequence_length: usize) !bool {
        return self.observation.call(self.context.backend, .submit, .unavailable, @This().armOwned, .{ self, token, sequence_length });
    }
    fn armOwned(self: *GreedyFrame, token: i64, sequence_length: usize) !bool {
        if (!self.execution_owned or self.in_flight or self.encoded) return error.InvalidPendingDecodeStep;
        var runtime = self.context.runtime();
        const decode = runtime.makeDecodeContext(sequence_length, 1);
        errdefer self.uncertain_submission = true;
        const armed = try gated.forwardGreedyTokenPipelinedArm(self.context.backend, self.context.allocator, self.context.model.*, self.context.model.num_hidden_layers, token, sequence_length, &decode);
        self.in_flight = armed;
        return armed;
    }

    pub fn reserveLookahead(self: *GreedyFrame) !usize {
        return reserveGeneratedPosition(self.context, &self.reserved_position);
    }

    pub fn commitPosition(self: *GreedyFrame) !void {
        if (!self.reserved_position) return error.InvalidPendingDecodeStep;
        self.reserved_position = false;
    }

    pub fn step(self: *GreedyFrame, sequence_length: usize) !?i64 {
        return self.observation.call(self.context.backend, .encode_next, .unavailable, @This().stepOwned, .{ self, sequence_length });
    }
    fn stepOwned(self: *GreedyFrame, sequence_length: usize) !?i64 {
        if (!self.in_flight or self.encoded) return error.InvalidPendingDecodeStep;
        self.context.backend.drainPrefetchBudget(self.context.prefetch_drain_budget);
        var runtime = self.context.runtime();
        const decode = runtime.makeDecodeContext(sequence_length, 1);
        errdefer self.uncertain_submission = true;
        const token = try gated.forwardGreedyTokenPipelinedStep(self.context.backend, self.context.allocator, self.context.model.*, self.context.model.num_hidden_layers, sequence_length, &decode);
        if (token != null) {
            self.in_flight = false;
            self.encoded = true;
        }
        return token;
    }

    pub fn awaitToken(self: *GreedyFrame) !?i64 {
        return self.observation.call(self.context.backend, .await_readback, .driver_await_returned, @This().awaitTokenOwned, .{self});
    }
    fn awaitTokenOwned(self: *GreedyFrame) !?i64 {
        const token = try gated.decoderRuntimePipelinedControl(self.context.backend, .await_only);
        self.in_flight = false;
        return token;
    }

    pub fn submit(self: *GreedyFrame) !bool {
        return self.observation.call(self.context.backend, .submit, .unavailable, @This().submitOwned, .{self});
    }
    fn submitOwned(self: *GreedyFrame) !bool {
        if (!self.encoded) return error.InvalidPendingDecodeStep;
        errdefer self.uncertain_submission = true;
        const submitted = (try gated.decoderRuntimePipelinedControl(self.context.backend, .submit_pending)) != null;
        if (submitted) {
            self.encoded = false;
            self.in_flight = true;
        }
        return submitted;
    }

    pub fn cancelPending(self: *GreedyFrame) !void {
        if (!self.encoded and !self.uncertain_submission) return;
        try self.observation.call(self.context.backend, .cancel, .unavailable, gated.pipelinedCancelPending, .{self.context.backend});
        self.encoded = false;
    }

    fn pendingControl(backend: *const ops.ComputeBackend, phase: @import("../graph/backend_contracts.zig").DecoderRuntimeDecodePhase) !?i64 {
        return gated.decoderRuntimePipelinedControl(backend, phase);
    }

    /// The caller holds the model lane until both outstanding phases retire.
    /// A successful await consumes its submission and needs no second wait.
    pub fn retire(self: *GreedyFrame) !void {
        try self.cancelPending();
        if (self.in_flight or self.uncertain_submission) {
            const token = try self.observation.call(self.context.backend, .drain, .driver_await_returned, pendingControl, .{ self.context.backend, .await_only });
            if (token == null and self.in_flight and !self.uncertain_submission) return error.PendingDecodeAwaitDeclined;
            self.in_flight = false;
            self.uncertain_submission = false;
        }
        try rollbackReservedPosition(self.context, &self.reserved_position);
    }
};

test "pending readback failed atomic reservation preserves paired KV owners and retained views" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    const runtime = @import("../runtime/root.zig");
    const a = std.testing.allocator;
    const Probe = struct {
        cancelled: usize = 0,
        fn cancel(raw: *anyopaque, _: ops.PendingI32ScalarDownload) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.cancelled += 1;
        }
    };
    for ([_]bool{ false, true }) |paired| {
        for (0..2) |failure_step| {
            var failing = std.testing.FailingAllocator.init(a, .{});
            var manager = runtime.kv.manager.KvManager.init(a);
            defer manager.deinit();
            const cfg = runtime.kv.pool.KvPoolConfig{ .backend = .native, .dtype = .f32, .page_size_tokens = 2, .num_layers_packed = 1, .num_kv_heads = 1, .head_dim = 2 };
            const pool = try manager.addPool(cfg);
            var storage = try runtime.kv.storage_runtime.KvStorageRuntime.init(a, cfg);
            defer storage.deinit();
            var state = state_mod.NativeDecodeState.initPaged(failing.allocator(), &manager, pool, null);
            state.kv_storage = if (paired) &storage else null;
            defer state.deinit();
            try state.notePrefill(2);
            // Fill the published ID bank: one more token must grow its payload
            // and retirement metadata, either of which can fail before commit.
            const before_tokens = state.kv_block_ids.capacity * 2;
            try state.appendGeneratedTokens(before_tokens - state.total_tokens);
            const sequence = state.sequence_id.?;
            const held = state.kvView().?;
            const ids = try a.dupe(runtime.kv.block.KvBlockId, state.kv_block_ids.items);
            defer a.free(ids);
            var probe = Probe{};
            var table = @import("../ops/native_compute.zig").vtable_impl;
            table.drainI32ScalarDownload = Probe.cancel;
            const backend = ops.ComputeBackend{ .ptr = &probe, .vtable = &table };
            const model = model_mod.Config{};
            const context = Context{ .allocator = a, .backend = &backend, .model = &model, .state = &state };
            var step = Readback{ .context = context, .pending = .{ .handle = 11 } };
            defer step.deinit();
            failing.fail_index = failing.alloc_index + failure_step;
            try std.testing.expectError(error.OutOfMemory, step.reservePosition());
            try std.testing.expect(!step.reserved_position);
            // Restore allocation before cleanup: an erroneous truncate must not
            // be hidden by another allocation failure in the cleanup path.
            failing.fail_index = std.math.maxInt(usize);
            step.deinit();
            try std.testing.expectEqual(@as(usize, 1), probe.cancelled);
            try std.testing.expectEqual(before_tokens, state.total_tokens);
            try std.testing.expectEqual(before_tokens, manager.tokenCount(sequence).?);
            if (paired) try std.testing.expectEqual(before_tokens, storage.tokenCount(sequence).?);
            try std.testing.expectEqual(held.logical_blocks.?.ptr, state.kvView().?.logical_blocks.?.ptr);
            try std.testing.expectEqualSlices(runtime.kv.block.KvBlockId, ids, state.kv_block_ids.items);
            try std.testing.expectEqualSlices(runtime.kv.block.KvBlockId, ids, held.logical_blocks.?);
            try std.testing.expectEqual(held.token_count, state.kvView().?.token_count);
            // The same state remains usable after the refused reservation.
            var retry = Readback{ .context = context, .pending = null };
            try std.testing.expectEqual(before_tokens + 1, try retry.reservePosition());
            try retry.rollback();
            retry.deinit();
            try std.testing.expectEqual(before_tokens, state.total_tokens);
        }
    }
}

test "pending readback owns download lookahead and real KV reservation across acceptance rollback and errors" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    const Event = enum { begin, finish, evaluate, free, cancel, fence };
    const Probe = struct {
        state: *state_mod.NativeDecodeState,
        trace: [16]Event = undefined,
        count: usize = 0,
        fail_finish: bool = false,
        resolve_before_reservation: bool = false,
        unsupported: bool = false,
        fail_fence: bool = false,
        fn fence(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.state.total_tokens != 5) return error.InvalidTestReservationOrder;
            self.note(.fence);
            if (self.fail_fence) return error.InjectedFenceFailure;
        }
        fn note(self: *@This(), event: Event) void {
            self.trace[self.count] = event;
            self.count += 1;
        }
        fn begin(raw: *anyopaque, _: ops.CT) !?ops.PendingI32ScalarDownload {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (self.state.total_tokens != 4) return error.InvalidTestReservationOrder;
            self.note(.begin);
            return if (self.unsupported) null else .{ .handle = 11 };
        }
        fn finish(raw: *anyopaque, pending: ops.PendingI32ScalarDownload) !i32 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (pending.handle != 11 or self.state.total_tokens != (if (self.resolve_before_reservation) @as(usize, 4) else 5)) return error.InvalidTestReservationOrder;
            self.note(.finish);
            if (self.fail_finish) return error.InjectedReadbackFailure;
            return 7;
        }
        fn cancel(raw: *anyopaque, pending: ops.PendingI32ScalarDownload) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            std.debug.assert(pending.handle == 11 and self.state.total_tokens == 4);
            self.note(.cancel);
        }
        fn evaluate(raw: *anyopaque, tensor: ops.CT) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (@intFromPtr(tensor) != 16 or self.state.total_tokens != 5) return error.InvalidTestReservationOrder;
            self.note(.evaluate);
        }
        fn free(raw: *anyopaque, tensor: ops.CT) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            std.debug.assert(@intFromPtr(tensor) == 16 and self.state.total_tokens == 5);
            self.note(.free);
        }
    };
    for (0..8) |mode| {
        var state = state_mod.NativeDecodeState.initContiguous(std.testing.allocator);
        defer state.deinit();
        try state.notePrefill(4);
        var probe = Probe{ .state = &state, .fail_finish = mode == 2 or mode == 5, .resolve_before_reservation = mode >= 4 };
        var table = @import("../ops/native_compute.zig").vtable_impl;
        table.beginI32ScalarDownload = Probe.begin;
        table.finishI32ScalarDownload = Probe.finish;
        table.drainI32ScalarDownload = Probe.cancel;
        table.evalTensor = Probe.evaluate;
        if (mode == 7) table.synchronize = Probe.fence;
        table.freeTensor = Probe.free;
        const backend = ops.ComputeBackend{ .ptr = &probe, .vtable = &table };
        const config = model_mod.Config{};
        var step = (try Readback.begin(.{ .allocator = std.testing.allocator, .backend = &backend, .model = &config, .state = &state }, @ptrFromInt(8))).?;
        defer step.deinit();
        if (mode >= 4) {
            // Resolve before reserving/submitting a continuation: an EOS or
            // failed readback leaves the actual cursor and KV owners untouched.
            if (mode == 5) {
                try std.testing.expectError(error.InjectedReadbackFailure, step.resolve());
            } else {
                try std.testing.expectEqual(@as(usize, 7), try step.resolve());
            }
            try std.testing.expectEqual(@as(usize, 4), state.total_tokens);
            if (mode == 7) {
                _ = try step.reservePosition();
                step.uncertain_lookahead = true;
                try std.testing.expectError(error.InvalidPendingDecodeStep, step.commit());
                probe.fail_fence = true;
                try std.testing.expectError(error.InjectedFenceFailure, step.rollback());
                try std.testing.expect(step.reserved_position and step.uncertain_lookahead);
                try std.testing.expectEqual(@as(usize, 5), state.total_tokens);
                probe.fail_fence = false;
                try step.rollback();
            }
            if (mode == 6) {
                _ = try step.reservePosition();
                step.lookahead = @ptrFromInt(16);
                try step.commit();
                backend.free(step.takeLookahead().?);
            }
            step.deinit();
            try std.testing.expectEqual(@as(usize, if (mode == 6) 5 else 4), state.total_tokens);
            const expected: []const Event = if (mode == 4) &.{ .begin, .finish } else if (mode == 5) &.{ .begin, .finish, .cancel } else if (mode == 6) &.{ .begin, .finish, .free } else &.{ .begin, .finish, .fence, .fence };
            try std.testing.expectEqualSlices(Event, expected, probe.trace[0..probe.count]);
            continue;
        }
        try std.testing.expectEqual(@as(usize, 5), try step.reservePosition());
        step.lookahead = @ptrFromInt(16);
        if (mode == 0) {
            try std.testing.expectEqual(@as(usize, 7), try step.resolve());
            try step.commit();
            const lookahead = step.takeLookahead().?;
            backend.free(lookahead);
            step.deinit();
            try std.testing.expectEqual(@as(usize, 5), state.total_tokens);
            try std.testing.expectEqualSlices(Event, &.{ .begin, .finish, .free }, probe.trace[0..probe.count]);
        } else if (mode == 1) {
            _ = try step.resolve();
            try step.rollback();
            step.deinit();
            try std.testing.expectEqual(@as(usize, 4), state.total_tokens);
            try std.testing.expectEqualSlices(Event, &.{ .begin, .finish, .evaluate, .free }, probe.trace[0..probe.count]);
        } else {
            if (mode == 2) try std.testing.expectError(error.InjectedReadbackFailure, step.resolve());
            step.deinit();
            try std.testing.expectEqual(@as(usize, 4), state.total_tokens);
            const expected: []const Event = if (mode == 2) &.{ .begin, .finish, .evaluate, .free, .cancel } else &.{ .begin, .evaluate, .free, .cancel };
            try std.testing.expectEqualSlices(Event, expected, probe.trace[0..probe.count]);
        }
    }
}

test "pending greedy frame retains exact encoded and submitted phases without replay" {
    if (comptime !@import("build_options").enable_native) return error.SkipZigTest;
    const contracts = @import("../graph/backend_contracts.zig");
    const Probe = struct {
        phases: [8]contracts.DecoderRuntimeDecodePhase = undefined,
        count: usize = 0,
        drains: usize = 0,
        fn kind(_: *anyopaque) ops.BackendKind {
            return .metal;
        }
        fn weight(_: *anyopaque, _: []const u8) !ops.CT {
            return @ptrFromInt(8);
        }
        fn free(_: *anyopaque, _: ops.CT) void {}
        fn drain(raw: *anyopaque, count: usize) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            std.debug.assert(count == 4);
            self.drains += 1;
        }
        fn decode(raw: *anyopaque, request: *const ops.DecoderRuntimeDecodeRequest) !bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.phases[self.count] = request.phase;
            self.count += 1;
            request.output_token_ids[0] = 7;
            return true;
        }
    };
    var probe = Probe{};
    var table = @import("../ops/native_compute.zig").vtable_impl;
    table.backendKind = Probe.kind;
    table.getWeight = Probe.weight;
    table.getEmbeddingWeight = Probe.weight;
    table.freeTensor = Probe.free;
    table.drainPrefetchBudget = Probe.drain;
    table.regions.decoder.decode = Probe.decode;
    const backend = ops.ComputeBackend{ .ptr = &probe, .vtable = &table };
    const config = model_mod.Config{ .family = .gemma, .hidden_size = 4, .num_hidden_layers = 0, .num_attention_heads = 1, .intermediate_size = 8, .vocab_size = 16, .ple_hidden_size = 1 };
    var state = state_mod.NativeDecodeState.initContiguous(std.testing.allocator);
    defer state.deinit();
    try state.notePrefill(2);
    state.kv_view = .{ .sequence_id = 0, .pool_id = 0, .logical_block_count = 1, .tail_tokens = 2, .token_count = 2, .position_offset = 0 };
    var frame = try GreedyFrame.init(.{ .allocator = std.testing.allocator, .backend = &backend, .model = &config, .state = &state });
    defer frame.deinit();
    frame.drainPrefetch();
    try std.testing.expect(try frame.arm(2, 2));
    try std.testing.expect(frame.in_flight and !frame.encoded);
    _ = try frame.reserveLookahead();
    try std.testing.expectEqual(@as(?i64, 7), try frame.step(3));
    try std.testing.expect(!frame.in_flight and frame.encoded);
    try std.testing.expect(try frame.submit());
    try frame.commitPosition();
    try std.testing.expect(frame.in_flight and !frame.encoded and !frame.reserved_position);
    try std.testing.expectEqual(@as(?i64, 7), try frame.awaitToken());
    try std.testing.expect(!frame.in_flight);
    try std.testing.expectEqual(@as(usize, 3), state.total_tokens);
    try std.testing.expectEqual(@as(usize, 2), probe.drains);
    try std.testing.expectEqualSlices(contracts.DecoderRuntimeDecodePhase, &.{ .submit_only, .step, .submit_pending, .await_only }, probe.phases[0..probe.count]);

    // EOS after the pipelined step discards the next encoded frame and its
    // unpublished position. A second retirement performs no device work.
    try std.testing.expect(try frame.arm(7, 3));
    _ = try frame.reserveLookahead();
    _ = try frame.step(4);
    try frame.retire();
    try frame.retire();
    try std.testing.expectEqual(@as(usize, 3), state.total_tokens);
    try std.testing.expectEqualSlices(contracts.DecoderRuntimeDecodePhase, &.{ .submit_only, .step, .cancel_pending }, probe.phases[4..probe.count]);
}

/// The existing native decoder is already gated and owns its KV; this owner
/// keeps its submitted and encoded stages bounded to one task invocation.
/// Explicit .encoded is the only successful submission proof.
pub fn PipelinedStage(comptime Decoder: type) type {
    return struct {
        const Self = @This();
        decoder: *Decoder,
        enabled: bool = false,
        slot: usize = 0,

        pub fn begin(decoder: *Decoder, grammar: *const ops.WhisperGrammarState) ?Self {
            if (!decoder.setPipelined(true)) return null;
            if (!decoder.seedGrammar(grammar)) {
                decoder.drain();
                _ = decoder.setPipelined(false);
                return null;
            }
            return .{ .decoder = decoder, .enabled = true };
        }

        pub fn deinit(self: *Self) void {
            if (!self.enabled) return;
            self.decoder.drain();
            _ = self.decoder.setPipelined(false);
            self.enabled = false;
        }

        pub fn encode(self: *Self, tokens: []const i64, base: ops.WhisperLogitsParams, suppress: []const i32, device_slot: ?usize) !bool {
            var params = base;
            const slot = if (device_slot != null) 1 - self.slot else self.slot;
            params.token_slot = @intCast(slot);
            params.stats_slot = @intCast(slot);
            const result = try self.decoder.stepWith(tokens, .{ .pipelined = .{ .params = params, .suppress = suppress, .device_token_slot = device_slot } });
            return result == .encoded;
        }

        pub fn encodePrefix(self: *Self, prefix: []const i64, params: ops.WhisperLogitsParams, suppressed: []const i32) !bool {
            const position = self.decoder.positions();
            if (position > prefix.len) return error.InvalidPendingDecodeStep;
            return self.encode(prefix[position..], params, suppressed, null);
        }

        pub fn encodeLookahead(self: *Self, params: ops.WhisperLogitsParams, suppressed: []const i32) !bool {
            return self.encode(&.{0}, params, suppressed, self.slot);
        }

        pub fn submit(self: *Self) !void {
            if (!self.decoder.encoded_position_pending) return error.InvalidPendingDecodeStep;
            try self.decoder.submit();
        }

        pub fn awaitStats(self: *Self) !ops.WhisperLogitsStatsRaw {
            return (try self.decoder.awaitStats(self.slot)) orelse error.NoDecoderOutput;
        }

        pub fn submitLookahead(self: *Self) !void {
            try self.submit();
            self.slot = 1 - self.slot;
        }
    };
}

const PendingObservationFixture = struct {
    const diagnostics_mod = @import("diagnostics.zig");
    const observation_mod = @import("pending_observation.zig");
    const runtime = @import("runtime_observation.zig");
    const ModelLifetime = @import("../backends/session.zig").Session.ModelLifetime;
    var destroyed: bool = false;
    fn destroy(_: *anyopaque) void {
        destroyed = true;
    }
    const Probe = struct {
        calls: usize = 0,
        cancelled: usize = 0,
        fail: bool = false,
        observed: bool,
        fn begin(raw: *anyopaque, _: ops.CT) !?ops.PendingI32ScalarDownload {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (@import("allocation_registry.zig").enabled() != self.observed) return error.PendingDisabledPathChanged;
            self.calls += 1;
            @import("transfer_audit.zig").upload(8);
            runtime.backendEntry(ops.BackendKind.native, .linear, 1, .selected, null);
            return .{ .handle = 42 };
        }
        fn finish(raw: *anyopaque, handle: ops.PendingI32ScalarDownload) !i32 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (handle.handle != 42 or destroyed) return error.PendingOwnerRetiredBeforeAwait;
            if (@import("allocation_registry.zig").enabled() != self.observed) return error.PendingDisabledPathChanged;
            self.calls += 1;
            if (self.fail) {
                runtime.backendEntry(ops.BackendKind.native, .linear, 1, .failed, "PendingAwaitFailure");
                return error.PendingAwaitFailure;
            }
            runtime.backendEntry(ops.BackendKind.native, .linear, 1, .selected, null);
            @import("transfer_audit.zig").download(4);
            return 7;
        }
        fn cancel(raw: *anyopaque, handle: ops.PendingI32ScalarDownload) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            std.debug.assert(handle.handle == 42 and !destroyed);
            self.cancelled += 1;
            runtime.backendEntry(ops.BackendKind.native, .add, 2, .declined, null);
        }
    };
};

test "pending readback observations retain publication only and separate submission await failure cancellation and disabled phases" {
    const F = PendingObservationFixture;
    for (0..4) |mode| {
        const enabled = mode != 3;
        F.destroyed = false;
        var target: u8 = 0;
        var lifetime = F.ModelLifetime{ .owner = &target, .destroy_fn = F.destroy };
        var owns_model = true;
        defer if (owns_model) lifetime.release();
        var diagnostics = F.diagnostics_mod.Diagnostics{};
        diagnostics.configure(enabled);
        var probe = F.Probe{ .observed = enabled, .fail = mode == 1 };
        var table = @import("../ops/native_compute.zig").vtable_impl;
        table.beginI32ScalarDownload = F.Probe.begin;
        table.finishI32ScalarDownload = F.Probe.finish;
        table.drainI32ScalarDownload = F.Probe.cancel;
        table.registerRuntimeObservation = null;
        table.debugTimingSnapshot = null;
        const backend = ops.ComputeBackend{ .ptr = &probe, .vtable = &table };
        if (mode == 0) {
            var incomplete = table;
            incomplete.drainI32ScalarDownload = null;
            const unsupported = ops.ComputeBackend{ .ptr = &probe, .vtable = &incomplete };
            try std.testing.expect((try unsupported.beginI32ScalarDownload(@ptrFromInt(8))) == null);
            try std.testing.expectEqual(@as(usize, 0), probe.calls);
        }
        const config = model_mod.Config{};
        var state = state_mod.NativeDecodeState.initContiguous(std.testing.allocator);
        defer state.deinit();
        try state.notePrefill(4);
        var pending = (try Readback.begin(.{ .allocator = std.testing.allocator, .backend = &backend, .model = &config, .state = &state, .observation = .{ .publisher = &diagnostics, .model = &lifetime, .request_id = 91 } }, @ptrFromInt(8))).?;
        defer pending.deinit();
        var identity: u64 = 0;
        if (enabled) {
            const submitted = diagnostics.snapshot().?;
            identity = submitted.pending_interval.?.identity;
            try std.testing.expect(submitted.pending_interval.?.phase == .submit);
            try std.testing.expect(submitted.pending_interval.?.completion == .unavailable);
            try std.testing.expectEqual(@as(?u64, 91), submitted.pending_interval.?.request_id);
            try std.testing.expectEqualDeep(submitted.pending_interval.?, submitted.report.?.pending_interval.?);
            try std.testing.expectEqual(.pending_phase_only, submitted.report.?.synchronous_interval);
            try std.testing.expect(submitted.report.?.batch == null);
            lifetime.release(); // simulate the model handle leaving first
            owns_model = false;
            try std.testing.expect(!F.destroyed);
        } else try std.testing.expect(diagnostics.snapshot() == null);
        if (mode == 1) {
            try std.testing.expectError(error.PendingAwaitFailure, pending.resolve());
            const failed = diagnostics.snapshot().?;
            try std.testing.expect(failed.outcome == .failed and failed.pending_interval.?.phase == .await_readback);
            try std.testing.expect(failed.pending_interval.?.completion == .unavailable);
            try std.testing.expectEqualStrings("PendingAwaitFailure", failed.error_name.?.view());
        } else if (mode != 2) {
            try std.testing.expectEqual(@as(usize, 7), try pending.resolve());
            if (enabled) {
                const ready = diagnostics.snapshot().?;
                try std.testing.expect(ready.pending_interval.?.completion == .readback_returned);
                try std.testing.expect(ready.pending_interval.?.counters_scope == .synchronous_phase_only);
                try std.testing.expect(ready.pending_interval.?.whole_interval_counters == .unavailable);
                const joined = ready.pending_interval.?.observed_phases.?;
                try std.testing.expectEqual(@as(u64, 2), joined.count);
                try std.testing.expectEqual(@as(u64, 2), joined.backend_callback_returns.native.successful);
                try std.testing.expect(joined.callback_wall_ns.? >= ready.pending_interval.?.callback_wall_ns.?);
                try std.testing.expect(ready.pending_interval.?.elapsed_host_wall_ns.? >= joined.callback_wall_ns.?);
                try std.testing.expectEqual(@as(u64, 1), joined.uploads);
                try std.testing.expectEqual(@as(u64, 8), joined.upload_bytes);
                try std.testing.expectEqual(@as(u64, 1), joined.downloads);
                try std.testing.expectEqual(@as(u64, 4), joined.download_bytes);
                try std.testing.expectEqual(@as(u64, 0), ready.runtime.transfers.?.upload_bytes);
                try std.testing.expectEqualDeep(ready.pending_interval.?, ready.report.?.pending_interval.?);
            }
        }
        pending.deinit();
        try std.testing.expectEqual(@as(usize, if (mode == 1 or mode == 2) 1 else 0), probe.cancelled);
        try std.testing.expect(!@import("allocation_registry.zig").enabled());
        if (enabled) {
            try std.testing.expect(F.destroyed);
            const latest = diagnostics.snapshot().?;
            try std.testing.expectEqual(identity, latest.pending_interval.?.identity);
            const retained_report = latest.report.?;
            diagnostics.configure(false);
            try std.testing.expect(diagnostics.snapshot() == null);
            try std.testing.expectEqualDeep(latest.pending_interval.?, retained_report.pending_interval.?);
            try std.testing.expectEqual(identity, retained_report.pending_interval.?.identity);
            if (mode == 1) try std.testing.expectEqualStrings("PendingAwaitFailure", retained_report.pending_interval.?.prior_failure.?.view());
            if (mode == 1) try std.testing.expectEqualStrings("PendingAwaitFailure", latest.pending_interval.?.prior_failure.?.view());
            if (mode == 1 or mode == 2) {
                try std.testing.expect(latest.pending_interval.?.phase == .drain);
                try std.testing.expect(latest.pending_interval.?.completion == .driver_await_returned);
                const callbacks = latest.pending_interval.?.observed_phases.?.backend_callback_returns.native;
                try std.testing.expectEqual(@as(u64, 1), callbacks.successful);
                try std.testing.expectEqual(@as(u64, 1), callbacks.declined);
                try std.testing.expectEqual(@as(u64, if (mode == 1) 1 else 0), callbacks.failed);
            }
        } else {
            try std.testing.expect(!F.destroyed);
            try std.testing.expect(diagnostics.snapshot() == null);
            try std.testing.expectEqual(@as(usize, 2), probe.calls);
        }
    }
}

fn checkCudaPendingObservation(actual: ops.ComputeBackend, _: ops.ComputeBackend) !void {
    const F = PendingObservationFixture;
    F.destroyed = false;
    var target: u8 = 0;
    var lifetime = F.ModelLifetime{ .owner = &target, .destroy_fn = F.destroy };
    defer lifetime.release();
    var diagnostics = F.diagnostics_mod.Diagnostics{};
    diagnostics.configureBackend(true, &actual);
    const config = model_mod.Config{};
    var state = state_mod.NativeDecodeState.initContiguous(std.testing.allocator);
    defer state.deinit();
    const tensor = (try actual.fromInt32Shape(&.{7}, &.{1})) orelse return error.MissingCudaScalarImport;
    defer actual.free(tensor);
    const context = Context{ .allocator = std.testing.allocator, .backend = &actual, .model = &config, .state = &state, .observation = .{ .publisher = &diagnostics, .model = &lifetime, .request_id = 73 } };
    var pending = (try Readback.begin(context, tensor)) orelse return error.MissingCudaScalarReadback;
    defer pending.deinit();
    const submitted = diagnostics.snapshot().?;
    try std.testing.expect(submitted.pending_interval.?.completion == .unavailable);
    try std.testing.expectEqual(@as(u64, 0), submitted.runtime.submission.?.cuda_host_waits.?.event);
    try std.testing.expectEqual(@as(usize, 7), try pending.resolve());
    const ready = diagnostics.snapshot().?;
    try std.testing.expect(ready.outcome == .success and ready.pending_interval.?.completion == .readback_returned);
    try std.testing.expectEqual(submitted.pending_interval.?.identity, ready.pending_interval.?.identity);
    try std.testing.expect(ready.pending_interval.?.elapsed_host_wall_ns.? >= submitted.pending_interval.?.elapsed_host_wall_ns.?);
    const waits = ready.pending_interval.?.observed_phases.?.cuda_host_waits.?;
    try std.testing.expectEqual(@as(u64, 1), waits.event);
    try std.testing.expectEqual(@as(u64, 0), waits.failed);
    try std.testing.expectEqual(@as(u64, 1), ready.report.?.cuda_host_waits.?.event);
    pending.deinit();
    var cancelled = (try Readback.begin(context, tensor)) orelse return error.MissingCudaScalarReadback;
    const cancel_submission = diagnostics.snapshot().?.pending_interval.?;

    cancelled.deinit();
    const drained = diagnostics.snapshot().?.pending_interval.?;
    try std.testing.expect(drained.phase == .drain and drained.completion == .driver_await_returned);
    try std.testing.expectEqual(cancel_submission.identity, drained.identity);
    try std.testing.expectEqual(@as(u64, 1), drained.observed_phases.?.cuda_host_waits.?.event);
    try std.testing.expectEqual(@as(u64, 0), drained.observed_phases.?.cuda_host_waits.?.failed);
}

test "actual CUDA pending scalar observation labels submission readback and cancellation without interval kernel totals" {
    const Empty = struct {
        fn populate(_: *@import("../ops/native_compute.zig").WeightStore) !void {}
    };
    @import("../ops/media_residency_test.zig").onCuda(Empty.populate, checkCudaPendingObservation) catch |err| switch (@as(anyerror, err)) {
        error.CudaUnavailable, error.NoCudaDevices => return error.SkipZigTest,
        else => return err,
    };
}

test "accepted burst runtime preserves actual paged reservations and advances only published outputs" {
    const runtime = @import("../runtime/root.zig");
    const a = std.testing.allocator;
    var manager = runtime.kv.manager.KvManager.init(a);
    defer manager.deinit();
    const pool = try manager.addPool(.{ .backend = .native, .dtype = .f16, .page_size_tokens = 4, .num_kv_heads = 1, .head_dim = 8 });
    var state = state_mod.NativeDecodeState.initPaged(a, &manager, pool, null);
    defer state.deinit();
    try state.notePrefill(4);
    const sequence = state.sequence_id.?;
    {
        var scalar = try AcceptedTokens.init(&state, 1, 0);
        try scalar.commitNext();
        try std.testing.expectEqual(@as(usize, 5), state.total_tokens);
        try std.testing.expectEqual(@as(usize, 5), state.kvView().?.token_count);
        try std.testing.expectError(error.InvalidBatchDecodeState, scalar.commitNext());
        try std.testing.expectEqual(@as(usize, 5), state.kvView().?.token_count);
    }
    // Same actual prefix the executor already wrote for a three-token burst.
    try state.appendGeneratedTokens(2);
    var burst = try AcceptedTokens.init(&state, 3, 2);
    try burst.commitNext();
    try burst.commitNext();
    try std.testing.expectEqual(@as(usize, 7), state.total_tokens);
    try std.testing.expectEqual(@as(usize, 7), state.kvView().?.token_count);
    try burst.commitNext();
    try std.testing.expectEqual(@as(usize, 8), state.total_tokens);
    try std.testing.expectEqual(@as(usize, 8), state.kvView().?.token_count);
    try std.testing.expectEqual(sequence, state.sequence_id.?);
    // Publication stops on EOS/cancellation before the next acceptance. The
    // cursor is borrowed, so dropping it never appends or truncates state.
    var stopped = try AcceptedTokens.init(&state, 3, 0);
    try stopped.commitNext();
    try std.testing.expectEqual(@as(usize, 9), state.total_tokens);
    try std.testing.expectEqual(@as(usize, 9), state.kvView().?.token_count);
    for ([_][2]usize{ .{ 0, 0 }, .{ 9, 8 }, .{ 3, 1 } }) |invalid| try std.testing.expectError(error.InvalidBatchDecodeState, AcceptedTokens.init(&state, invalid[0], invalid[1]));
    try std.testing.expectEqual(@as(usize, 9), state.kvView().?.token_count);
}

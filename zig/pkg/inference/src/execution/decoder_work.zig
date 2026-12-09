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

//! Borrowed physical decoder work shared by task adapters and step executors.
//! The coordinator retains each record until publication sets ready. Callers
//! retain its sequence state, prefix tensor and positions for that whole borrow.
const std = @import("std");
const CT = @import("../ops/ops.zig").CT;
const State = @import("decode_state_runtime.zig").NativeDecodeState;
const StepItem = @import("../runtime/scheduler/native_generate.zig").StepItem;

/// Resident projected prefix with axis-major three-axis rotary positions.
pub const Prefix = struct {
    token_count: usize,
    positions: []const u32,
    embeddings: ?CT,
    intermediate_layer_count: usize = 0,
};

pub const Decode = struct {
    allocator: std.mem.Allocator,
    decode_state: *State,
    token_id: i64,
    seq_len: usize,
    logits: ?[]f32 = null,
    wants_greedy: bool = false,
    greedy_token: ?u32 = null,
    /// Immutable while queued/claimed. The task updates this before requeue.
    remaining_tokens: usize = 1,
    /// Borrowed from this request while queued. Contains only generated,
    /// published IDs, starting with the token chosen by prefill.
    published_tail: []const i64 = &.{},
    /// Opaque task publication association; execution never dereferences it.
    continuation_context: ?*anyopaque = null,
    failure: ?anyerror = null,
    ready: std.atomic.Value(bool) = .init(false),

    pub const history_limit = 1024;

    pub fn suffixProposal(self: *const Decode) ?u32 {
        if (!self.wants_greedy or self.remaining_tokens < 2 or self.continuation_context == null) return null;
        if (self.published_tail.len == 0 or self.published_tail[self.published_tail.len - 1] != self.token_id) return null;
        return unanimousSuffixContinuation(self.published_tail);
    }
};

/// Prefer the longest 3..8-token suffix with at least two agreeing historical
/// continuations. A match may overlap the current suffix, but its successor
/// must already have been published. Scan once for the last token and extend
/// backwards, collecting agreement for every suffix length at the same time.
fn unanimousSuffixContinuation(published: []const i64) ?u32 {
    const min_len = 3;
    const max_len = 8;
    const history = published[published.len -| Decode.history_limit..];
    if (history.len < min_len + 2) return null;
    const last = history.len - 1;
    const Matches = enum { unseen, once, agreed, conflicted };
    var matches: [max_len + 1]Matches = @splat(.unseen);
    var choices: [max_len + 1]i64 = undefined;
    var start: usize = min_len - 1;
    while (std.mem.indexOfScalarPos(i64, history[0..last], start, history[last])) |end| {
        start = end + 1;
        var len: usize = 2;
        while (len <= @min(max_len, end + 1) and history[end + 1 - len] == history[last + 1 - len]) : (len += 1) {
            if (len < min_len) continue;
            switch (matches[len]) {
                .unseen => {
                    choices[len] = history[end + 1];
                    matches[len] = .once;
                },
                .once, .agreed => matches[len] = if (choices[len] == history[end + 1]) .agreed else .conflicted,
                .conflicted => {},
            }
        }
    }
    var len: usize = max_len;
    while (len >= min_len) : (len -= 1) {
        if (matches[len] == .agreed) return std.math.cast(u32, choices[len]);
    }
    return null;
}

test "bounded suffix continuation requires unanimous published successors" {
    const guess = unanimousSuffixContinuation;
    try std.testing.expectEqual(null, guess(&.{ 1, 2, 3, 7, 1, 2, 3 }));
    try std.testing.expectEqual(@as(?u32, 7), guess(&.{ 1, 2, 3, 7, 1, 2, 3, 7, 1, 2, 3 }));
    try std.testing.expectEqual(null, guess(&.{ 1, 2, 3, 7, 1, 2, 3, 9, 1, 2, 3 }));
    // The last three tokens conflict, but the last four agree twice.
    try std.testing.expectEqual(@as(?u32, 7), guess(&.{ 4, 1, 2, 3, 7, 5, 1, 2, 3, 9, 4, 1, 2, 3, 7, 4, 1, 2, 3 }));
    try std.testing.expectEqual(@as(?u32, 5), guess(&.{ 5, 5, 5, 5, 5 }));
    var long: [Decode.history_limit + 4]i64 = @splat(99);
    @memcpy(long[0..8], &[_]i64{ 1, 2, 3, 7, 1, 2, 3, 7 });
    @memcpy(long[long.len - 3 ..], &[_]i64{ 1, 2, 3 });
    try std.testing.expectEqual(null, guess(&long));
}

/// Host results after the target evaluates a trusted input and optionally a
/// proposed successor. The second output is public only when the first target
/// choice verified the proposal. A two-position forward also reserved one KV
/// slot even if the proposal was rejected.
pub const VerifiedGreedy = struct {
    first: u32,
    second: ?u32,
    reserved_positions: u1,

    pub fn ordinary(first: u32) VerifiedGreedy {
        return .{ .first = first, .second = null, .reserved_positions = 0 };
    }

    pub fn pair(proposal: ?u32, first: u32, second: u32) VerifiedGreedy {
        return .{ .first = first, .second = if (proposal == first) second else null, .reserved_positions = 1 };
    }
};

pub const Prefill = struct {
    prepared_prefix: ?Prefix = null,
    allocator: std.mem.Allocator,
    decode_state: *State,
    token_ids: []const i64,
    seq_len: usize,
    query_seq_len: usize,
    wants_last_logits: bool,
    wants_greedy: bool = false,
    greedy_token: ?u32 = null,
    allow_shared_kv_prefill: bool = false,
    logits: ?[]f32 = null,
    failure: ?anyerror = null,
    ready: std.atomic.Value(bool) = .init(false),
};

/// Surface a step-level failure as a per-item failure on every claimed
/// work, marking each ready so its caller's wait loop unblocks. Used when
/// the step forward pass cannot run at all (allocation failure, build
/// context failure, forward kernel failure). Pairs with
/// `scheduler.completeStep` to remove the pending entries.
pub fn markStepFailed(
    claimed: []const StepItem,
    err: anyerror,
) void {
    if (@import("antfly_platform").env.getenvBool("ANTFLY_INFERENCE_CUDA_LAZY_PROFILE")) {
        for (claimed) |item| {
            std.log.err(
                "scheduled_step_failed: phase={s} err={s} query_seq_len={d} total_seq_len={d} kv_seq_len={d} kv_pos={d}",
                .{
                    @tagName(item.phase),
                    @errorName(err),
                    item.query_sequence_len,
                    item.total_sequence_len,
                    item.kv_sequence_len,
                    item.kv_position_offset,
                },
            );
        }
    }
    for (claimed) |item| {
        switch (item.phase) {
            .decode => {
                const work: *Decode = @ptrCast(@alignCast(item.work_ptr));
                work.failure = err;
                work.ready.store(true, .release);
            },
            .prefill => {
                const work: *Prefill = @ptrCast(@alignCast(item.work_ptr));
                work.failure = err;
                work.ready.store(true, .release);
            },
            .waiting => {},
        }
    }
}

/// Locate the last vocabulary row without trusting a provider's output length.
pub fn lastLogitRow(logits: []f32, item: StepItem, ordinal: usize, query_window: usize, vocabulary: usize, last_rows_only: bool) ![]f32 {
    if (vocabulary == 0 or item.query_sequence_len == 0) return error.InvalidBatchDecodeState;
    const row = if (last_rows_only) ordinal else full: {
        if (item.query_sequence_len > query_window) return error.InvalidBatchDecodeState;
        const base = std.math.mul(usize, ordinal, query_window) catch return error.InvalidBatchDecodeState;
        break :full std.math.add(usize, base, item.query_sequence_len - 1) catch return error.InvalidBatchDecodeState;
    };
    const start = std.math.mul(usize, row, vocabulary) catch return error.InvalidBatchDecodeState;
    if (start > logits.len or vocabulary > logits.len - start) return error.InvalidBatchDecodeState;
    return logits[start..][0..vocabulary];
}

/// Validate the full request before reserving any peer KV or recurrent state.
pub fn preparedPrefixStart(work: *const Prefill, item: StepItem) !usize {
    const prefix = work.prepared_prefix orelse return error.InvalidPreparedPrompt;
    const full = prefix.token_count;
    const positions = std.math.mul(usize, full, 3) catch return error.InvalidPreparedPrompt;
    if (item.phase != .prefill or work.query_seq_len == 0 or work.query_seq_len > work.seq_len or
        work.seq_len > full or work.seq_len != item.total_sequence_len or
        work.query_seq_len != item.query_sequence_len or prefix.positions.len != positions or
        prefix.intermediate_layer_count != 0 or prefix.embeddings == null or
        work.wants_last_logits != (work.seq_len == full)) return error.InvalidPreparedPrompt;
    const start = work.seq_len - work.query_seq_len;
    if (work.decode_state.total_tokens != start) return error.InvalidPreparedPrompt;
    return start;
}

pub fn copyPrefixPositions(work: *const Prefill, start: usize, output: []u32, total: usize, offset: usize) void {
    const prefix = work.prepared_prefix.?;
    const full = prefix.token_count;
    const query = work.query_seq_len;
    std.debug.assert(output.len == 3 * total and offset <= total and query <= total - offset);
    std.debug.assert(start <= full and query <= full - start);
    for (0..3) |axis| @memcpy(output[axis * total + offset ..][0..query], prefix.positions[axis * full + start ..][0..query]);
}

const runtime = @import("../runtime/root.zig");

pub fn stepBudget(
    scheduler: *runtime.scheduler.native_generate.NativeGenerateCoordinator,
    decode_state: *State,
) runtime.scheduler.native_generate.StepBudget {
    var budget = scheduler.defaultStepBudget();
    const avail = decode_state.availableKvBlocks() orelse return budget;
    const safety: usize = 1;
    budget.max_kv_blocks = if (avail > safety) avail - safety else 0;
    return budget;
}

pub fn pendingOptions(
    decode_state: *State,
    additional_tokens: usize,
) runtime.scheduler.native_generate.PendingWorkOptions {
    return .{
        .exclusive_step = decode_state.requiresExclusiveStep(),
        .kv_blocks_estimate = decode_state.estimateAdditionalKvBlocks(additional_tokens) orelse 0,
    };
}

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
const Cleanup = @import("cleanup_context.zig").Context;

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

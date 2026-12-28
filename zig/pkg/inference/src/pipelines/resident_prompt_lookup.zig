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

//! Prompt lookup for resident decoders. The hardware verifier owns its KV
//! transaction. Only the tokens delivered to the normal decode loop enter
//! the next lookup, including a correction or bonus as the next anchor.
const std = @import("std");
const platform = @import("antfly_platform");
const generation = @import("generation.zig");
const lookup = @import("prompt_lookup.zig");

pub const State = struct {
    const max_rows = 9;
    const Stats = generation.SpeculativeDecodeStats;
    stats: ?Stats = null,
    index: ?*lookup.Index = null,
    history: []i64 = &.{},
    len: usize = 0,
    limit: usize = 0,
    probe: lookup.Probe = .{},
    proposals: [max_rows - 1]u32 = undefined,
    choices: [max_rows]u32 = undefined,
    count: usize = 0,
    published: usize = 0,
    bonus: bool = false,
    started: u64 = 0,

    pub fn init(config: generation.GenerationConfig, backend_limit: usize, unavailable: ?[]const u8) !State {
        if (!config.prompt_lookup) return .{};
        if (config.draft_model != null or config.speculation_requested) return error.ConflictingDraftSources;
        if (config.speculative_k == 0 or config.speculative_k > @import("../runtime/root.zig").tier.memory.generation_max_speculative_k) return error.InvalidSpeculativeK;
        return initVerifier(config, backend_limit, unavailable, false);
    }

    pub fn initMtp(config: generation.GenerationConfig, backend_limit: usize, unavailable: ?[]const u8) !State {
        if (config.prompt_lookup or config.draft_model != null) return error.ConflictingDraftSources;
        if (config.speculative_k == 0 or config.speculative_k > backend_limit or config.speculative_k >= max_rows) return error.InvalidSpeculativeK;
        return initVerifier(config, backend_limit, unavailable, true);
    }

    fn initVerifier(config: generation.GenerationConfig, backend_limit: usize, unavailable: ?[]const u8, mtp: bool) State {
        const policy = config.speculation_policy;
        const reason = if (policy == .off) "speculation_policy_off" else if (config.max_tokens < 3) "output_too_short" else unavailable;
        return .{
            .limit = @min(config.speculative_k, backend_limit, max_rows - 1),
            .stats = .{
                .draft_source = if (mtp) "mtp" else "prompt_lookup",
                .mtp_enabled = mtp and reason == null,
                .speculation_policy = policy,
                .fallback_reason = reason,
                .speculation_policy_decision = if (policy == .off) .disabled_off else if (reason != null) .disabled_unavailable else if (policy == .force) .forced else .active,
            },
        };
    }

    pub fn enabled(self: *const State) bool {
        return self.stats != null and self.stats.?.fallback_reason == null;
    }

    pub fn hostBytes(self: *const State, capacity: usize) usize {
        return if (self.enabled() and !self.stats.?.mtp_enabled) @sizeOf(lookup.Index) + capacity * @sizeOf(i64) else 0;
    }

    pub fn start(self: *State, a: std.mem.Allocator, prompt: []const i32, output_limit: usize) !void {
        if (!self.enabled() or self.stats.?.mtp_enabled) return;
        const index = try a.create(lookup.Index);
        errdefer a.destroy(index);
        self.history = try a.alloc(i64, prompt.len + output_limit);
        index.* = .{};
        self.index = index;
        for (prompt, 0..) |id, i| self.history[i] = id;
        self.len = prompt.len;
    }

    pub fn deinit(self: *State, a: std.mem.Allocator) void {
        if (self.index) |index| a.destroy(index);
        a.free(self.history);
    }

    pub fn pending(self: *const State) ?u32 {
        return if (self.published < self.count) self.choices[self.published] else null;
    }

    pub fn commit(self: *State, token: u32) void {
        if (self.index != null) {
            self.history[self.len] = token;
            self.len += 1;
        }
        if (self.pending()) |expected| {
            std.debug.assert(expected == token);
            self.published += 1;
            const stats = &self.stats.?;
            stats.accepted_tokens += 1;
            if (self.published < self.count) stats.matched_draft_tokens += 1 else if (self.bonus) stats.bonus_tokens += 1 else stats.correction_tokens += 1;
        }
    }

    // The resident layouts have one fewer input row than output positions.
    // Reserve the final prediction for a bonus or a correction.
    pub fn propose(self: *State, remaining: usize) ?[]const u32 {
        if (!self.enabled() or self.index == null or remaining < 2) return null;
        std.debug.assert(self.pending() == null);
        const stats = &self.stats.?;
        const auto = stats.speculation_policy == .auto;
        if (auto and self.probe.ordinary_steps < 2) return null;
        const before = platform.time.monotonicNs();
        const ids = self.index.?.propose(self.history[0..self.len], @min(self.limit, remaining - 1), if (auto) 2 else 1);
        stats.lookup_attempts += 1;
        stats.lookup_ns +|= platform.time.monotonicNs() -| before;
        if (ids.len == 0) {
            self.probe.misses += 1;
            if (auto and self.probe.misses >= 16) {
                stats.fallback_reason = "no_recent_matches";
                stats.speculation_policy_decision = .disabled_zero_match;
                stats.adaptive_fallbacks += 1;
            }
            return null;
        }
        self.probe.misses = 0;
        stats.lookup_hits += 1;
        stats.drafted_tokens += ids.len;
        for (ids, 0..) |id, i| self.proposals[i] = @intCast(id);
        self.started = platform.time.monotonicNs();
        return self.proposals[0..ids.len];
    }

    pub fn verified(self: *State, proposed: []const u32, choices: []const u32) !void {
        if (choices.len == 0 or choices.len > proposed.len + 1 or
            !std.mem.eql(u32, choices[0 .. choices.len - 1], proposed[0 .. choices.len - 1])) return error.InvalidSpeculativeState;
        @memcpy(self.choices[0..choices.len], choices);
        self.published = 0;
        self.count = choices.len;
        self.bonus = choices.len > proposed.len;
        const stats = &self.stats.?;
        stats.rounds += 1;
        stats.device_verification_passes += 1;
        stats.verification_ns +|= platform.time.monotonicNs() -| self.started;
        // An MTP probe cannot interleave ordinary decode without losing
        // the shifted residual history. Stop low-yield windows instead.
        // Allow borderline starts a second eight-round sample. Charge for
        // actual proposals, including shortened windows. At steady state
        // require 1.4, 1.6 or 1.8 commits per round for widths 1, 2 or 3.
        const fixed_cost: usize = if (stats.rounds < 16) 5 else 6;
        if (stats.mtp_enabled and stats.speculation_policy == .auto and stats.rounds >= 8 and
            5 * (stats.accepted_tokens + choices.len) < fixed_cost * stats.rounds + stats.drafted_tokens)
        {
            stats.fallback_reason = "low_acceptance";
            stats.speculation_policy_decision = .disabled_low_acceptance;
            stats.adaptive_fallbacks += 1;
        } else if (stats.speculation_policy == .auto and self.probe.slow(stats.rounds, stats.verification_ns +| stats.lookup_ns, stats.accepted_tokens + choices.len)) {
            stats.fallback_reason = "verification_cost";
            stats.speculation_policy_decision = .disabled_slow;
            stats.adaptive_fallbacks += 1;
        }
    }

    pub fn ordinaryStart(self: *const State, generated: usize) ?u64 {
        if (generated < 2 or !self.enabled() or self.stats.?.speculation_policy != .auto) return null;
        return platform.time.monotonicNs();
    }

    pub fn ordinaryEnd(self: *State, before: ?u64) void {
        if (before) |t| {
            self.probe.ordinary_ns +|= platform.time.monotonicNs() -| t;
            self.probe.ordinary_steps += 1;
        }
    }
};

test "resident prompt lookup publishes only committed choices and caps a bonus" {
    const a = std.testing.allocator;
    var state = try State.init(.{ .prompt_lookup = true, .speculation_policy = .force, .speculative_k = 8 }, 3, null);
    defer state.deinit(a);
    try state.start(a, &.{ 1, 2, 3, 4, 5, 6 }, 9);
    state.commit(1);
    const draft = state.propose(8).?;
    try std.testing.expectEqualSlices(u32, &.{ 2, 3, 4 }, draft);
    try state.verified(draft, &.{ 2, 8 });
    try std.testing.expectEqual(7, state.len);
    state.commit(state.pending().?);
    try std.testing.expectEqual(1, state.stats.?.matched_draft_tokens);
    try std.testing.expectEqual(0, state.stats.?.correction_tokens);
    state.commit(state.pending().?);
    try std.testing.expectEqual(1, state.stats.?.correction_tokens);
    try std.testing.expect(state.pending() == null);
    state.commit(1);
    const short = state.propose(2).?;
    try std.testing.expectEqual(1, short.len);
    try state.verified(short, &.{ 2, 7 });
    state.commit(2);
    state.commit(7);
    try std.testing.expectEqual(1, state.stats.?.bonus_tokens);
    try std.testing.expect(state.propose(1) == null);
}

test "resident prompt lookup declines unavailable routes and conflicting drafts" {
    const off = try State.init(.{ .prompt_lookup = true, .speculation_policy = .off }, 3, null);
    try std.testing.expectEqual(0, off.hostBytes(100));
    const unavailable = try State.init(.{ .prompt_lookup = true }, 7, "non_greedy");
    try std.testing.expectEqualStrings("non_greedy", unavailable.stats.?.fallback_reason.?);
    try std.testing.expectError(error.ConflictingDraftSources, State.init(.{ .prompt_lookup = true, .speculation_requested = true }, 7, null));
}

test "resident prompt lookup auto stops after misses and drains choices after cost cutoff" {
    const a = std.testing.allocator;
    const config: generation.GenerationConfig = .{ .prompt_lookup = true, .speculation_policy = .auto };
    var misses = try State.init(config, 3, null);
    defer misses.deinit(a);
    try misses.start(a, &.{ 1, 2, 3 }, 32);
    try std.testing.expect(misses.propose(32) == null);
    try std.testing.expectEqual(0, misses.stats.?.lookup_attempts);
    misses.probe.ordinary_steps = 2;
    for (0..16) |i| {
        misses.commit(@intCast(i + 4));
        try std.testing.expect(misses.propose(31 - i) == null);
    }
    try std.testing.expectEqualStrings("no_recent_matches", misses.stats.?.fallback_reason.?);

    var slow = try State.init(config, 3, null);
    defer slow.deinit(a);
    try slow.start(a, &.{ 1, 2, 3, 1, 2 }, 12);
    slow.probe.ordinary_steps = 2;
    slow.stats.?.rounds = 3;
    const proposal = slow.propose(12).?;
    try slow.verified(proposal, &.{ 3, 9 });
    try std.testing.expectEqualStrings("verification_cost", slow.stats.?.fallback_reason.?);
    try std.testing.expect(!slow.enabled());
    slow.commit(slow.pending().?);
    slow.commit(slow.pending().?);
    try std.testing.expectEqual(2, slow.stats.?.accepted_tokens);
    try std.testing.expect(slow.pending() == null and slow.propose(10) == null);
}

test "Qwen4 MTP publishes corrections, bonuses and no speculative history" {
    const a = std.testing.allocator;
    const config: generation.GenerationConfig = .{ .speculation_requested = true, .speculation_policy = .force, .speculative_k = 3, .max_tokens = 16 };
    var state = try State.initMtp(config, 3, null);
    defer state.deinit(a);
    try state.start(a, &.{ 1, 2, 3 }, 16);
    try std.testing.expect(state.enabled() and state.stats.?.mtp_enabled);
    try std.testing.expectEqual(0, state.hostBytes(20));
    try std.testing.expect(state.propose(4) == null and state.index == null);
    try std.testing.expectError(error.InvalidSpeculativeState, state.verified(&.{ 1, 2 }, &.{ 2, 3 }));
    try state.verified(&.{ 1, 2, 3 }, &.{ 1, 7 });
    state.commit(1);
    try std.testing.expectEqual(7, state.pending().?);
    state.commit(7);
    try state.verified(&.{8}, &.{ 8, 9 });
    state.commit(8);
    state.commit(9);
    try std.testing.expect(state.pending() == null);
    try std.testing.expectEqual(2, state.stats.?.matched_draft_tokens);
    try std.testing.expectEqual(1, state.stats.?.correction_tokens);
    try std.testing.expectEqual(1, state.stats.?.bonus_tokens);
    try std.testing.expectEqual(0, state.len);
    try std.testing.expectError(error.InvalidSpeculativeK, State.initMtp(config, 2, null));
    var invalid = config;
    invalid.prompt_lookup = true;
    try std.testing.expectError(error.ConflictingDraftSources, State.initMtp(invalid, 3, null));
    const unavailable = try State.initMtp(config, 3, "fp8_cache");
    try std.testing.expect(!unavailable.enabled() and !unavailable.stats.?.mtp_enabled);
}

test "Qwen4 automatic MTP abandons low acceptance after publishing the last correction" {
    var state = try State.initMtp(.{ .speculation_requested = true, .speculative_k = 2, .max_tokens = 32 }, 3, null);
    for (0..8) |_| {
        try std.testing.expect(state.enabled());
        state.stats.?.drafted_tokens += 2;
        try state.verified(&.{ 1, 2 }, &.{3});
        state.commit(state.pending().?);
    }
    try std.testing.expect(!state.enabled() and state.pending() == null);
    try std.testing.expectEqual(8, state.stats.?.correction_tokens);
    try std.testing.expectEqual(1, state.stats.?.adaptive_fallbacks);
}

test "Qwen4 single draft auto probe tolerates corrections" {
    var state = try State.initMtp(.{ .speculation_requested = true, .speculative_k = 1, .max_tokens = 32 }, 3, null);
    for (0..8) |i| {
        state.stats.?.drafted_tokens += 1;
        try state.verified(&.{1}, if (i % 4 == 0) &.{3} else &.{ 1, 2 });
        while (state.pending()) |id| state.commit(id);
    }
    try std.testing.expect(state.enabled());
    try std.testing.expectEqual(6, state.stats.?.bonus_tokens);
    try std.testing.expectEqual(2, state.stats.?.correction_tokens);
}

test "Qwen4 adaptive MTP charges only the proposals issued" {
    var state = try State.initMtp(.{ .speculation_requested = true, .speculative_k = 3, .max_tokens = 32 }, 3, null);
    for (0..8) |i| {
        const n: usize = if (i % 4 == 0) 3 else 1;
        const proposal = [_]u32{ 1, 2, 3 };
        state.stats.?.drafted_tokens += n;
        try state.verified(proposal[0..n], if (i % 4 == 1) &.{5} else &.{ 1, 4 });
        while (state.pending()) |id| state.commit(id);
    }
    try std.testing.expect(state.enabled());
    try std.testing.expectEqual(12, state.stats.?.drafted_tokens);
    try std.testing.expectEqual(14, state.stats.?.accepted_tokens);
}

test "Qwen4 automatic MTP extends a borderline probe then retires it" {
    var state = try State.initMtp(.{ .speculation_requested = true, .speculative_k = 2, .max_tokens = 64 }, 3, null);
    for (0..16) |i| {
        try std.testing.expect(state.enabled());
        state.stats.?.drafted_tokens += 2;
        try state.verified(&.{ 1, 2 }, if (i % 2 == 0) &.{3} else &.{ 1, 3 });
        while (state.pending()) |id| state.commit(id);
    }
    try std.testing.expect(!state.enabled());
    try std.testing.expectEqual(24, state.stats.?.accepted_tokens);
}

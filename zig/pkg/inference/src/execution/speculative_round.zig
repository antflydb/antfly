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

//! The speculative round every model shares on the plan path: a drafter
//! proposes up to `k` tokens, the target verifies the newest token and the
//! drafts as one multi-row planned step whose rows equal its one-row steps,
//! and the kept prefix is committed.
//!
//! This file holds the pieces that do not depend on a model: the adaptive
//! draft length (`Adaptive`) and acceptance (`matchedDrafts`). The Gemma 4
//! round (`planned_speculation.zig`) is the first user; the Inkling 2 DSpark
//! and prompt lookup rounds move here as they adopt it.

const std = @import("std");

/// Most drafts a round can verify (the verify is `k + 1` rows).
pub const max_drafts = 16;

/// Drafts the target's choices accept, before the first that differs.
pub fn matchedDrafts(drafts: []const i64, choices: []const u32) usize {
    for (drafts, 0..) |draft, i| {
        if (draft < 0 or choices[i] != @as(u32, @intCast(draft))) return i;
    }
    return drafts.len;
}

/// The draft length each round takes, from measured acceptance and round
/// time (generalized from the Inkling 2 DSpark policy, adccf41b8a).
///
/// A round of `k` drafts yields `1 + a + a² + … + a^k` tokens on average at
/// per-draft acceptance `a`, and costs its measured time (an EMA per `k`).
/// `choose` takes the `k` that yields the most tokens per second; `k = 0` is
/// a plain greedy step, whose measured time is the bar every round has to
/// beat. After `probe_after` plain steps in a row it drafts once at
/// `probe_k`, so a recovered acceptance can be seen.
pub const Adaptive = struct {
    max_k: usize,
    /// Per-draft acceptance (EMA). Unmeasured, a request steps plainly until
    /// its first probe: a round that drafts costs more than a plain step, so
    /// the default never loses to greedy by more than its probes.
    acceptance: f64 = 0,
    /// Seconds per round of `k` drafts (EMA); 0 until measured.
    round_s: [max_drafts + 1]f64 = @splat(0),
    /// Rounds of `k` drafts seen; the first is not timed (a planned round's
    /// first forward records its plan and runs unguided).
    seen: [max_drafts + 1]usize = @splat(0),
    plain_streak: usize = 0,
    /// Plain steps between probes: doubles (to `max_probe_after`) each time a
    /// probe finds drafting still slower, and returns to `min_probe_after`
    /// when it pays.
    probe_after: usize = 32,
    min_probe_after: usize = 32,
    max_probe_after: usize = 1024,
    /// The last round was a probe.
    probed: bool = false,
    /// Rounds that drafted: the first one's acceptance replaces the
    /// unmeasured starting value instead of averaging with it.
    drafted_rounds: usize = 0,
    probe_k: usize = 2,
    /// EMA weight of a new sample.
    weight: f64 = 0.3,

    pub fn init(max_k: usize) Adaptive {
        return .{ .max_k = @min(max_k, max_drafts) };
    }

    /// Seconds a round of `k` drafts is expected to take: measured, or
    /// extrapolated from the plain step (a verify row costs about half a
    /// step's weight traffic again, a draft a small fraction of a step).
    pub fn cost(self: *const Adaptive, k: usize) f64 {
        if (self.round_s[k] > 0) return self.round_s[k];
        const base = if (self.round_s[0] > 0) self.round_s[0] else 0.01;
        return base * (1 + 0.47 * @as(f64, @floatFromInt(k)));
    }

    /// Tokens a round of `k` drafts yields on average.
    pub fn expectedTokens(self: *const Adaptive, k: usize) f64 {
        var expected: f64 = 1;
        var term: f64 = 1;
        for (0..k) |_| {
            term *= self.acceptance;
            expected += term;
        }
        return expected;
    }

    /// The next round's draft length, at most `remaining - 1`.
    pub fn choose(self: *Adaptive, remaining: usize) usize {
        const limit = @min(self.max_k, remaining -| 1);
        if (limit == 0) return 0;
        var best: usize = 0;
        var best_rate = 1 / self.cost(0);
        for (1..limit + 1) |k| {
            const rate = self.expectedTokens(k) / self.cost(k);
            if (rate > best_rate) {
                best_rate = rate;
                best = k;
            }
        }
        if (self.probed) {
            self.probed = false;
            self.probe_after = if (best == 0) @min(self.probe_after * 2, self.max_probe_after) else self.min_probe_after;
        }
        if (best == 0 and self.plain_streak >= self.probe_after) {
            self.plain_streak = 0;
            self.probed = true;
            return @min(self.probe_k, limit);
        }
        return best;
    }

    /// Record a round of `k` drafts that kept `matched` of them in `seconds`.
    pub fn observe(self: *Adaptive, k: usize, matched: usize, seconds: f64) void {
        if (k > max_drafts) return;
        self.seen[k] += 1;
        if (self.seen[k] > 1)
            self.round_s[k] = if (self.round_s[k] == 0) seconds else (1 - self.weight) * self.round_s[k] + self.weight * seconds;
        if (k == 0) {
            self.plain_streak += 1;
            return;
        }
        self.plain_streak = 0;
        // The kept prefix ends at the first rejection: `matched` acceptances
        // and, unless all were kept, one rejection.
        const trials = @min(k, matched + 1);
        const rate = @as(f64, @floatFromInt(matched)) / @as(f64, @floatFromInt(trials));
        self.acceptance = if (self.drafted_rounds == 0) rate else (1 - self.weight) * self.acceptance + self.weight * rate;
        self.drafted_rounds += 1;
    }

    /// Record `tokens` plain greedy steps that took `seconds` in all.
    pub fn observePlain(self: *Adaptive, tokens: usize, seconds: f64) void {
        if (tokens == 0) return;
        self.observe(0, 0, seconds / @as(f64, @floatFromInt(tokens)));
        self.plain_streak += tokens - 1;
    }

    /// The most likely kept prefix of a round of `k` drafts: the first
    /// rejection is likeliest at the start when acceptance is below one half.
    pub fn likelyMatched(self: *const Adaptive, k: usize) usize {
        if (k == 0) return 0;
        // P(matched = m) = a^m (1 - a) for m < k, a^k for m = k.
        var best: usize = 0;
        var best_p: f64 = 1 - self.acceptance;
        var power: f64 = 1;
        for (1..k + 1) |m| {
            power *= self.acceptance;
            const p = if (m == k) power else power * (1 - self.acceptance);
            if (p > best_p) {
                best_p = p;
                best = m;
            }
        }
        return best;
    }
};

test "matched drafts stop at the first draft the target does not choose" {
    const choices = [_]u32{ 5, 7, 9, 11 };
    try std.testing.expectEqual(@as(usize, 0), matchedDrafts(&.{ 4, 7, 9 }, &choices));
    try std.testing.expectEqual(@as(usize, 2), matchedDrafts(&.{ 5, 7, 1 }, &choices));
    try std.testing.expectEqual(@as(usize, 3), matchedDrafts(&.{ 5, 7, 9 }, &choices));
    try std.testing.expectEqual(@as(usize, 0), matchedDrafts(&.{}, &choices));
}

test "adaptive draft length drafts while it pays and steps plainly when it does not" {
    var policy = Adaptive.init(4);
    // Plain steps of 10 ms; rounds cost 10 ms plus 4 ms a draft. The first
    // round of each length records its plan and is not timed.
    policy.observe(0, 0, 1.0);
    policy.observe(0, 0, 0.010);
    for (1..5) |k| {
        policy.observe(k, 0, 1.0);
        policy.observe(k, 0, 0.010 + 0.004 * @as(f64, @floatFromInt(k)));
    }
    try std.testing.expectApproxEqAbs(@as(f64, 0.010), policy.round_s[0], 1e-12);
    // High acceptance: drafting wins.
    policy.acceptance = 0.8;
    try std.testing.expect(policy.choose(100) > 0);
    // Low acceptance: a plain step wins, until the probe.
    policy.acceptance = 0.1;
    for (0..policy.probe_after) |_| {
        try std.testing.expectEqual(@as(usize, 0), policy.choose(100));
        policy.observe(0, 0, 0.010);
    }
    try std.testing.expectEqual(policy.probe_k, policy.choose(100));
    // A probe that finds drafting still slower doubles the wait for the next.
    policy.observe(policy.probe_k, 0, 0.018);
    try std.testing.expectEqual(@as(usize, 0), policy.choose(100));
    try std.testing.expectEqual(@as(usize, 64), policy.probe_after);
    // Never more drafts than tokens left after the newest.
    policy.acceptance = 0.95;
    try std.testing.expect(policy.choose(2) <= 1);
    try std.testing.expectEqual(@as(usize, 0), policy.choose(1));
}

test "an unmeasured request steps plainly until its first probe, which sets the acceptance" {
    var policy = Adaptive.init(3);
    policy.observePlain(1, 0.010);
    try std.testing.expectEqual(@as(usize, 0), policy.choose(100));
    policy.observePlain(policy.probe_after, 0.010 * @as(f64, @floatFromInt(policy.probe_after)));
    try std.testing.expectEqual(policy.probe_k, policy.choose(100));
    policy.observe(policy.probe_k, policy.probe_k, 0.020);
    try std.testing.expectEqual(@as(f64, 1), policy.acceptance);
}

test "adaptive acceptance follows kept prefixes" {
    var policy = Adaptive.init(4);
    for (0..40) |_| policy.observe(4, 4, 0.02);
    try std.testing.expect(policy.acceptance > 0.95);
    try std.testing.expectEqual(@as(usize, 4), policy.likelyMatched(4));
    for (0..40) |_| policy.observe(4, 0, 0.02);
    try std.testing.expect(policy.acceptance < 0.05);
    try std.testing.expectEqual(@as(usize, 0), policy.likelyMatched(4));
}

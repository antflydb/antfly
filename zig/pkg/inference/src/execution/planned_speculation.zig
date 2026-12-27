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

//! Speculative decoding as planned steps over a sequence's plain KV views.
//!
//! Verify: the sequence's last token and `k` drafted tokens run as one
//! planned forward of `k + 1` rows. Row `i` is a one-row decode step of its
//! own (`plain_kv_batch` over copies of the sequence's views at positions
//! `start + i`): it writes its key and value row and attends through it, so
//! it sees the rows before it, and a backend whose wide rows compute what
//! its single rows do gives each row the token the ordinary planned step
//! would. The rows' final-norm hidden states stay on the device; the row
//! that chose the next token is detached as the drafter's next input.
//!
//! Draft: a Gemma 4 assistant step runs as a planned forward on the
//! assistant's backend over its own views of the target's paged KV, reading
//! the target's donor layers (the assistant has no KV of its own). The query
//! sits at the source token's position and reads the rows before it, the
//! rows the target has written: the source token's own row is not written
//! until the next verify.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const gpt_arch = @import("../architectures/gpt.zig");
const gpt_mod = @import("../models/gpt.zig");
const plan_mod = @import("../plan/root.zig");
const activations = @import("../backends/activations.zig");
const ComputeBackend = ops.ComputeBackend;
const CT = ops.CT;

/// Most rows a verify step takes: the last token and up to 16 drafts.
pub const max_rows = 17;

pub const Verified = struct {
    /// The target's greedy token after each row.
    choices: [max_rows]u32 = undefined,
    rows: usize = 0,
    /// Leading drafts that equal the target's choices.
    matched: usize = 0,
    /// Final-norm hidden state of row `matched` (the row that chose the
    /// token after the accepted drafts), on the target's backend.
    activation: CT,
};

/// Drafts the target's choices accept, before the first that differs.
pub fn matchedDrafts(drafts: []const i64, choices: []const u32) usize {
    for (drafts, 0..) |draft, i| {
        if (draft < 0 or choices[i] != @as(u32, @intCast(draft))) return i;
    }
    return drafts.len;
}

/// One planned forward over `ids` (row 0 at `start`, the sequence's
/// position of its last token) against `cache`, the sequence's views.
/// `drafts` are `ids[1..]`. The views' own position is not changed.
pub fn verify(
    plan: *plan_mod.PlanCompute,
    allocator: std.mem.Allocator,
    config: *const gpt_mod.Config,
    cache: *const gpt_arch.PlainKvCache,
    ids: []const i64,
    start: usize,
    suppress: []const i32,
) !Verified {
    const rows = ids.len;
    if (rows == 0 or rows > max_rows) return error.InvalidSpeculativeK;
    var copies: [max_rows]gpt_arch.PlainKvCache = undefined;
    var views: [max_rows]*const gpt_arch.PlainKvCache = undefined;
    var positions: [max_rows]u64 = undefined;
    for (0..rows) |i| {
        copies[i] = cache.*;
        copies[i].positions = start + i;
        views[i] = &copies[i];
        positions[i] = start + i;
    }
    const ctx = gpt_arch.DecodeContext{ .total_sequence_len = 1, .query_sequence_len = 1, .kv_sequence_len = 1, .plain_kv_batch = views[0..rows] };
    const hidden_size: usize = config.hidden_size;
    const vocab: usize = config.vocab_size;
    var backend = plan.backend();
    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        plan.beginDynamic(plan_mod.key("speculative-verify", &.{rows}), positions[0..rows]);
        const failure: anyerror = blk: {
            const out = verifyForward(&backend, plan, allocator, config.*, ids, rows, hidden_size, vocab, suppress, &ctx) catch |err| break :blk err;
            plan.end() catch |err| {
                backend.free(out.activation);
                break :blk err;
            };
            return out;
        };
        plan.abandon();
        if (plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
        if (failure == error.PlanDiverged and attempt == 0) continue;
        return failure;
    }
}

fn verifyForward(
    backend: *const ComputeBackend,
    plan: *plan_mod.PlanCompute,
    allocator: std.mem.Allocator,
    config: gpt_mod.Config,
    ids: []const i64,
    rows: usize,
    hidden_size: usize,
    vocab: usize,
    suppress: []const i32,
    ctx: *const gpt_arch.DecodeContext,
) !Verified {
    const hidden = try gpt_arch.forwardFinalHiddenRows(backend, allocator, config, ids, rows, 1, ctx);
    defer backend.free(hidden);
    const lm_w = try gpt_arch.getLmHeadWeight(backend, config);
    defer backend.free(lm_w);
    const logits = try backend.linearNoBias(hidden, lm_w, rows, hidden_size, vocab);
    defer backend.free(logits);
    var out = Verified{ .rows = rows, .activation = undefined };
    if (try backend.argmaxRowsSuppress(logits, 0, rows, vocab, suppress, allocator)) |picked| {
        defer allocator.free(picked);
        if (picked.len != rows) return error.UnexpectedOutputShape;
        @memcpy(out.choices[0..rows], picked);
    } else {
        const values = try backend.toFloat32(logits, allocator);
        defer allocator.free(values);
        for (0..rows) |row| {
            const scores = values[row * vocab ..][0..vocab];
            for (suppress) |id| if (id >= 0 and @as(usize, @intCast(id)) < vocab) {
                scores[@intCast(id)] = -std.math.inf(f32);
            };
            out.choices[row] = @intCast(activations.argmax(scores));
        }
    }
    out.matched = matchedDrafts(ids[1..rows], out.choices[0 .. rows - 1]);
    const row = try backend.sliceRows2D(allocator, hidden, out.matched, 1, hidden_size);
    out.activation = try plan.detach(row);
    return out;
}

/// A Gemma 4 assistant's draft steps as planned forwards on its backend.
pub const Draft = struct {
    allocator: std.mem.Allocator,
    cb: ComputeBackend,
    plan: *plan_mod.PlanCompute,
    /// The assistant's views of the target sequence's paged KV.
    cache: gpt_arch.PlainKvCache,
    /// The assistant, its layers mapped to the target's donor layers.
    config: gpt_mod.Config,
    backbone_hidden: usize,
    /// Score the head over the best centroid clusters
    /// (`clusterScreenedArgmaxTensor`) where the assistant has them.
    screened: bool,

    pub fn deinit(self: *Draft) void {
        self.plan.destroy();
        self.cache.deinit(&self.cb);
        self.* = undefined;
    }

    pub const Step = struct {
        token: u32,
        /// The assistant's next input activation (`post_projection`), on
        /// its backend.
        activation: CT,
    };

    /// Draft the token after `source` at position `position`.
    /// `embedding` is the source token's scaled target embedding and
    /// `activation` the backbone hidden state that chose it, both one row
    /// on the assistant's backend; the step reads neither after it returns.
    pub fn step(self: *Draft, embedding: CT, activation: CT, position: usize) !Step {
        if (position == 0) return error.InvalidSpeculativeState;
        var backend = self.plan.backend();
        // The query rotates at `position` and reads rows [0, position).
        self.cache.positions = position - 1;
        const ctx = gpt_arch.DecodeContext{ .total_sequence_len = position + 1, .query_sequence_len = 1, .kv_sequence_len = position + 1, .plain_kv = &self.cache };
        var attempt: usize = 0;
        while (true) : (attempt += 1) {
            self.plan.beginStep(plan_mod.key("speculative-draft", &.{@intFromBool(self.screened)}), position, position);
            const failure: anyerror = blk: {
                const out = self.forward(&backend, embedding, activation, &ctx) catch |err| break :blk err;
                self.plan.end() catch |err| {
                    self.cb.free(out.activation);
                    break :blk err;
                };
                return out;
            };
            self.plan.abandon();
            if (self.plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
            if (failure == error.PlanDiverged and attempt == 0) continue;
            return failure;
        }
    }

    fn forward(self: *Draft, backend: *const ComputeBackend, embedding_in: CT, activation_in: CT, ctx: *const gpt_arch.DecodeContext) !Step {
        const cfg = self.config;
        const draft_hidden: usize = cfg.hidden_size;
        const embedding = try self.plan.adopt(embedding_in);
        const activation = try self.plan.adopt(activation_in);
        const joined = try backend.concat(embedding, activation, 1, self.backbone_hidden, self.backbone_hidden);
        defer backend.free(joined);
        const pre_w = try backend.getWeight("pre_projection.weight");
        defer backend.free(pre_w);
        const input = try backend.linearNoBias(joined, pre_w, 1, self.backbone_hidden * 2, draft_hidden);
        defer backend.free(input);
        const hidden = try gpt_arch.forwardFinalHiddenLastRowFromEmbeddingsWithLayer0Overrides(backend, self.allocator, cfg, input, .{}, 1, ctx.total_sequence_len, ctx, null);
        defer backend.free(hidden);
        const post_w = try backend.getWeight("post_projection.weight");
        defer backend.free(post_w);
        const projected = try backend.linearNoBias(hidden, post_w, 1, draft_hidden, self.backbone_hidden);
        errdefer backend.free(projected);
        const lm_w = try gpt_arch.getEmbeddingWeight(backend, cfg);
        defer backend.free(lm_w);
        const vocab: usize = cfg.vocab_size;
        const token: u32 = token: {
            if (self.screened) screen: {
                const centroids = backend.getWeight("masked_embedding.centroids.weight") catch break :screen;
                defer backend.free(centroids);
                const ordering = backend.getWeight("masked_embedding.token_ordering") catch break :screen;
                defer backend.free(ordering);
                const clusters: usize = cfg.mtp_num_centroids;
                const chosen = (try backend.clusterScreenedArgmaxTensor(&.{
                    .hidden = hidden,
                    .vocab_weight = lm_w,
                    .centroid_weight = centroids,
                    .ordering = ordering,
                    .hidden_size = draft_hidden,
                    .vocab_size = vocab,
                    .clusters = clusters,
                    .top_k = @min(@as(usize, cfg.mtp_centroid_intermediate_top_k), clusters),
                })) orelse break :screen;
                defer backend.free(chosen);
                const value = try backend.toFloat32(chosen, self.allocator);
                defer self.allocator.free(value);
                if (value.len != 1 or !(value[0] >= 0) or value[0] >= @as(f32, @floatFromInt(vocab))) return error.InvalidModelOutput;
                break :token @intFromFloat(value[0]);
            }
            if (try backend.linearNoBiasArgmaxLastRow(hidden, lm_w, 1, draft_hidden, vocab)) |id| break :token id;
            const logits = try backend.linearNoBias(hidden, lm_w, 1, draft_hidden, vocab);
            defer backend.free(logits);
            if (try backend.argmaxRowsSuppress(logits, 0, 1, vocab, &.{}, self.allocator)) |picked| {
                defer self.allocator.free(picked);
                break :token picked[0];
            }
            const values = try backend.toFloat32(logits, self.allocator);
            defer self.allocator.free(values);
            break :token @intCast(activations.argmax(values[0..vocab]));
        };
        return .{ .token = token, .activation = try self.plan.detach(projected) };
    }
};

test "matched drafts stop at the first draft the target does not choose" {
    const choices = [_]u32{ 5, 7, 9, 11 };
    try std.testing.expectEqual(@as(usize, 0), matchedDrafts(&.{ 4, 7, 9 }, &choices));
    try std.testing.expectEqual(@as(usize, 2), matchedDrafts(&.{ 5, 7, 1 }, &choices));
    try std.testing.expectEqual(@as(usize, 3), matchedDrafts(&.{ 5, 7, 9 }, &choices));
    try std.testing.expectEqual(@as(usize, 0), matchedDrafts(&.{}, &choices));
}

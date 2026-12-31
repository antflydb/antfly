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

//! A speculative round as one planned forward on the target's backend.
//!
//! The drafter's weights are served by the target's backend under a name
//! prefix (`ComputeBackend.attachCompanionWeights`), so one plan holds the
//! drafts and the verify, and the draft chain stays on the device: each
//! draft's token is a device tensor (`argmaxTokenTensor`, or the cluster
//! screen's `clusterScreenedArgmaxTensor`) whose embedding feeds the next
//! draft and the verify. The round reads the host once, for the verify's
//! choices and the drafts.
//!
//! Draft: a Gemma 4 assistant step reads the target's donor layers over the
//! views through the rows before the newest token (at `start`, its row not
//! yet written) and queries its position, as llama.cpp's shared-KV Gemma 4
//! drafts do. Every draft queries that same position; the first takes the
//! hidden state that chose the newest token.
//!
//! Verify: the newest token and the `k` drafts run as `k + 1` rows, row `i` a
//! one-row decode step at position `start + i` (`plain_kv_batch` over copies
//! of the views): it writes its key and value row and attends through it.
//! Each row's embedding and per-layer input are computed as the planned
//! greedy step computes them (one token tensor each), and a backend whose
//! wide rows compute what its single rows do then gives each row the token
//! the planned greedy step would. The row that chose the next token is the
//! drafter's next input.
//!
//! `ANTFLY_INFERENCE_SPECULATION_NEWEST_ROW_FIRST=1` runs the newest token as
//! a one-row step of its own first, and the drafts read its row.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const gpt_arch = @import("../architectures/gpt.zig");
const gpt_mod = @import("../models/gpt.zig");
const plan_mod = @import("../plan/root.zig");
const activations = @import("../backends/activations.zig");
const ComputeBackend = ops.ComputeBackend;
const CT = ops.CT;

/// Most rows a verify takes: the newest token and up to 16 drafts.
pub const max_rows = 17;

/// Most drafts a round verifies for `target`. A mixture-of-experts target's
/// verify over five or more rows left greedy's ids on Metal (26B-A4B, k = 4
/// and 5, row-invariant Q4_0 products included) while four rows kept them;
/// its rounds stop at three drafts until the cause is found.
pub fn maxDrafts(target: gpt_mod.Config) usize {
    // The row check (diagnosis) looks for the cause at five rows and more.
    if (@import("antfly_platform").env.getenvBool("ANTFLY_INFERENCE_SPECULATION_CHECK_ROWS")) return max_rows - 1;
    return if (target.usesMoe()) 3 else row_invariant_rows - 1;
}

/// Most rows whose products are row-invariant on every backend a round runs
/// on (each row's sums equal its one-row step's): CUDA's BF16 projections
/// keep their reduction order for one to eight rows (`bf16_rows_projection`,
/// cuBLASLt above it), and Metal's row-invariant Q4_0 and split attention row
/// forms are verified bit for bit for one to eight rows.
pub const row_invariant_rows = 8;

test "a round's verify never takes more rows than its products are row-invariant for" {
    const dense: gpt_mod.Config = .{};
    try std.testing.expect(!dense.usesMoe());
    try std.testing.expect(maxDrafts(dense) + 1 <= row_invariant_rows);
}

/// Roles of a round's inputs, which are new tensors every round.
const newest_role: u64 = 1;
const activation_role: u64 = 2;
const host_drafts_role: u64 = 3;

/// Host drafts (prompt lookup) verified as one planned forward: `ids` are
/// the newest token, at `start` (its row not yet written), and the drafts
/// after it; row `i` is a one-row decode step at `start + i`
/// (`plain_kv_batch` over copies of the views), so on a backend whose wide
/// rows compute what its single rows do, each row's logits are the planned
/// step's. The forward writes every row's keys and values. Returns the
/// rows' logits (`ids.len * vocab_size`, final softcap applied), the
/// caller's to free.
pub fn verifyHostDrafts(plan: *plan_mod.PlanCompute, target: *const ComputeBackend, allocator: std.mem.Allocator, config: *const gpt_mod.Config, cache: *const gpt_arch.PlainKvCache, ids: []const i64, start: usize) ![]f32 {
    const rows = ids.len;
    if (rows == 0 or rows > max_rows) return error.InvalidSpeculativeK;
    var positions: [max_rows]u64 = undefined;
    var values: [max_rows]i32 = undefined;
    for (0..rows) |i| {
        positions[i] = start + i;
        values[i] = std.math.cast(i32, ids[i]) orelse return error.InvalidTokenId;
    }
    const uploaded = (try target.fromConstantBytes(std.mem.sliceAsBytes(values[0..rows]), .i32, &.{@intCast(rows)})) orelse return error.UnsupportedBackend;
    defer target.free(uploaded);
    var backend = plan.backend();
    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        plan.beginDynamic(plan_mod.key("host-drafts-verify", &.{rows}), positions[0..rows]);
        const failure: anyerror = blk: {
            const logits = hostDraftsForward(&backend, plan, allocator, config.*, cache, uploaded, start, rows) catch |err| break :blk err;
            const kept = plan.detach(logits) catch |err| break :blk err;
            plan.end() catch |err| {
                target.free(kept);
                break :blk err;
            };
            defer target.free(kept);
            const host = try target.toFloat32(kept, allocator);
            gpt_arch.applyFinalLogitSoftcapInPlace(config.*, host);
            return host;
        };
        plan.abandon();
        if (plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
        if (failure == error.PlanDiverged and attempt == 0) continue;
        return failure;
    }
}

fn hostDraftsForward(backend: *const ComputeBackend, plan: *plan_mod.PlanCompute, allocator: std.mem.Allocator, config: gpt_mod.Config, cache: *const gpt_arch.PlainKvCache, uploaded: CT, start: usize, rows: usize) !CT {
    const hidden_size: usize = config.hidden_size;
    const embed_w = try gpt_arch.getEmbeddingWeight(backend, config);
    defer backend.free(embed_w);
    const tokens = try plan.adoptAs(uploaded, host_drafts_role);
    defer backend.free(tokens);
    const input = (try gpt_arch.lookupScaledTokenEmbeddingsTensor(backend, allocator, config, embed_w, tokens, rows, hidden_size)) orelse return error.UnsupportedBackend;
    defer backend.free(input);
    const ple = try gpt_arch.computePleVectorsFromTokenTensor(backend, allocator, config, tokens, input, rows);
    defer if (ple) |t| backend.free(t);
    var copies: [max_rows]gpt_arch.PlainKvCache = undefined;
    var views: [max_rows]*const gpt_arch.PlainKvCache = undefined;
    for (0..rows) |i| {
        copies[i] = cache.*;
        copies[i].positions = start + i;
        views[i] = &copies[i];
    }
    const ctx = gpt_arch.DecodeContext{ .total_sequence_len = 1, .query_sequence_len = 1, .kv_sequence_len = 1, .plain_kv_batch = views[0..rows] };
    const hidden = try gpt_arch.forwardFinalHiddenRowsFromEmbeddings(backend, allocator, config, input, rows, 1, &ctx, ple);
    defer backend.free(hidden);
    const lm_w = try gpt_arch.getLmHeadWeight(backend, config);
    defer backend.free(lm_w);
    return backend.linearNoBias(hidden, lm_w, rows, hidden_size, config.vocab_size);
}

/// The name prefix the drafter's weights are served under.
pub const companion_prefix = "mtp.";

/// A Gemma 4 assistant as the target's backend sees it.
pub const Assistant = struct {
    /// Layers mapped to the target's donor layers; model weights under
    /// `companion_prefix` (`weight_prefix`).
    config: gpt_mod.Config,
    /// Score the head over the best centroid clusters.
    screened: bool,
    /// Prefix of the assistant's own (non-model) weight names on the
    /// backend that runs it.
    name_prefix: []const u8 = companion_prefix,

    pub fn init(mapped: gpt_mod.Config, screened: bool) Assistant {
        var config = mapped;
        config.weight_prefix = companion_prefix ++ "model";
        return .{ .config = config, .screened = screened };
    }
};

pub const Round = struct {
    rows: usize = 0,
    /// The target's greedy token after each row.
    choices: [max_rows]u32 = undefined,
    drafts: [max_rows - 1]i64 = undefined,
    /// The drafts' device tokens, detached from the plan; read after it ends.
    draft_tokens: [max_rows - 1]?CT = @splat(null),
    /// The target's choices as device tokens (the planned greedy step's
    /// argmax), detached from the plan; read after it ends. Null where the
    /// backend has no device argmax and `choices` was read in the round.
    choice_tokens: [max_rows]?CT = @splat(null),
    /// Leading drafts that equal the target's choices.
    matched: usize = 0,
    /// Final-norm hidden state of the row that chose the token after the
    /// accepted drafts (the newest token's row, or verify row `matched - 1`);
    /// the next round's activation.
    activation: CT,
    /// The verify rows' hidden states until the drafts are read.
    verify_hidden: ?CT = null,
    /// The newest token ran as verify row 0 (`newestRowFirst` off): then
    /// `activation` holds every verify row until `finish` keeps row `matched`.
    folded: bool = false,
    /// The round's frames copied its choices and drafts into token slots
    /// from `slot_base` (`roundSlot`), read without a device wait.
    staged: bool = false,
    slot_base: ?usize = null,
};

/// Token slots of a round in flight (`PlanCompute.stageToken`): two sets,
/// so a pipelined round's values never land in the slots of the round ahead
/// of it before those are read. Each set holds the choices, then the drafts.
pub fn roundSlotBase(parity: usize) usize {
    return 2 + (parity % 2) * 2 * max_rows;
}

fn choiceSlot(base: usize, row: usize) usize {
    return base + row;
}

fn draftSlot(base: usize, i: usize) usize {
    return base + max_rows + i;
}

/// The newest token of a round: a host id, uploaded, or the device token a
/// round ahead of it chose (a pipelined round).
pub const Newest = union(enum) {
    id: i64,
    device: CT,
};

/// `ANTFLY_INFERENCE_SPECULATION_NEWEST_ROW_FIRST=1` runs the newest token
/// as a one-row step of its own before the drafts, which then read its row.
/// By default the drafts read the rows before it, as llama.cpp's shared-KV
/// Gemma 4 drafts do (the KV through `pos0 - 1`, the query at `pos0`), and
/// the newest token is verify row 0: one target batch a round instead of a
/// step and a batch.
fn newestRowFirst() bool {
    return @import("antfly_platform").env.getenvBool("ANTFLY_INFERENCE_SPECULATION_NEWEST_ROW_FIRST");
}

/// Drafts the target's choices accept, before the first that differs.
pub const matchedDrafts = @import("speculative_round.zig").matchedDrafts;

/// One round: `k` drafts after `newest` (at `start`, whose row is not
/// written yet), from `activation` (the hidden state that chose `newest`,
/// on the target's backend), then the verify of all `k + 1` rows.
pub fn round(
    plan: *plan_mod.PlanCompute,
    target: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: *const gpt_mod.Config,
    assistant: *const Assistant,
    cache: *const gpt_arch.PlainKvCache,
    newest: i64,
    start: usize,
    k: usize,
    /// The hidden row that chose `newest`; null only for a round without
    /// drafts (`k = 0`), whose verify row gives the next round's.
    activation: ?CT,
    suppress: []const i32,
) !Round {
    var out = try launch(plan, target, allocator, config, assistant, cache, .{ .id = newest }, start, k, activation, suppress, null);
    return finish(target, allocator, config.*, &out, k);
}

/// The round's forward, ended: with `plan` pipelined its frame is still in
/// flight. `finish` reads it once the frame has finished. `slot_base` stages
/// its choices and drafts into token slots (`roundSlotBase`).
pub fn launch(
    plan: *plan_mod.PlanCompute,
    target: *const ComputeBackend,
    allocator: std.mem.Allocator,
    config: *const gpt_mod.Config,
    assistant: *const Assistant,
    cache: *const gpt_arch.PlainKvCache,
    newest: Newest,
    start: usize,
    k: usize,
    activation: ?CT,
    suppress: []const i32,
    slot_base: ?usize,
) !Round {
    if (k + 1 > max_rows or start == 0) return error.InvalidSpeculativeK;
    if (activation == null and k != 0) return error.MissingGemma4MtpActivation;
    var positions: [max_rows]u64 = undefined;
    for (0..k + 1) |i| positions[i] = start + i;
    const uploaded: ?CT = switch (newest) {
        .id => |id| upload: {
            const value = std.math.cast(i32, id) orelse return error.InvalidTokenId;
            break :upload (try target.fromConstantBytes(std.mem.asBytes(&value), .i32, &.{1})) orelse return error.UnsupportedBackend;
        },
        .device => null,
    };
    defer if (uploaded) |t| target.free(t);
    const newest_tensor = uploaded orelse newest.device;
    var backend = plan.backend();
    const fold = !newestRowFirst();
    // The verify's few-row products compute each row as the one-row step
    // does (Metal Q4_0 over five or more rows otherwise takes a wider
    // schedule whose sums differ: 26B-A4B, k = 4, left greedy's ids).
    target.decoderRuntimeSetRowInvariantKernels(true);
    defer target.decoderRuntimeSetRowInvariantKernels(false);
    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        plan.beginDynamic(plan_mod.key("speculative-round", &.{ k, @intFromBool(assistant.screened), @intFromBool(fold) }), positions[0 .. k + 1]);
        const failure: anyerror = blk: {
            var out = roundForward(&backend, plan, allocator, config.*, assistant, cache, newest_tensor, start, k, activation, suppress, fold, slot_base) catch |err| break :blk err;
            plan.end() catch |err| {
                _ = plan.takeTokenStaged();
                target.free(out.activation);
                if (out.verify_hidden) |t| target.free(t);
                for (out.draft_tokens) |token| if (token) |t| target.free(t);
                for (out.choice_tokens) |token| if (token) |t| target.free(t);
                break :blk err;
            };
            out.staged = slot_base != null and plan.takeTokenStaged();
            out.slot_base = slot_base;
            return out;
        };
        plan.abandon();
        _ = plan.takeTokenStaged();
        if (plan.takeFrameDeclined() and attempt < plan_mod.max_frame_retries) continue;
        if (failure == error.PlanDiverged and attempt == 0) continue;
        return failure;
    }
}

fn roundForward(
    backend: *const ComputeBackend,
    plan: *plan_mod.PlanCompute,
    allocator: std.mem.Allocator,
    config: gpt_mod.Config,
    assistant: *const Assistant,
    cache: *const gpt_arch.PlainKvCache,
    newest_upload: CT,
    start: usize,
    k: usize,
    activation_in: ?CT,
    suppress: []const i32,
    fold: bool,
    slot_base: ?usize,
) !Round {
    if (fold) return foldedRoundForward(backend, plan, allocator, config, assistant, cache, newest_upload, start, k, activation_in, suppress, slot_base);
    const rows = k + 1;
    const hidden_size: usize = config.hidden_size;
    const vocab: usize = config.vocab_size;
    const embed_w = try gpt_arch.getEmbeddingWeight(backend, config);
    defer backend.free(embed_w);

    // Row tokens and their scaled embeddings: the newest token's, then each
    // draft's as it is chosen.
    var tokens: [max_rows]?CT = @splat(null);
    var embeddings: [max_rows]?CT = @splat(null);
    defer for (tokens, embeddings) |token, embedding| {
        if (token) |t| backend.free(t);
        if (embedding) |e| backend.free(e);
    };
    tokens[0] = try plan.adoptAs(newest_upload, newest_role);
    embeddings[0] = (gpt_arch.lookupScaledTokenEmbeddingsTensor(backend, allocator, config, embed_w, tokens[0].?, 1, hidden_size) catch |err| return stage("newest embedding", err)) orelse return error.UnsupportedBackend;

    const lm_w = try gpt_arch.getLmHeadWeight(backend, config);
    defer backend.free(lm_w);
    var out = Round{ .rows = rows, .activation = undefined };
    errdefer for (out.draft_tokens) |token| if (token) |t| plan.inner.free(t);
    errdefer for (out.choice_tokens) |token| if (token) |t| plan.inner.free(t);

    // The newest token: one row, as the planned greedy step runs it.
    var newest_view = cache.*;
    newest_view.positions = start;
    const newest_ctx = gpt_arch.DecodeContext{ .total_sequence_len = start + 1, .query_sequence_len = 1, .kv_sequence_len = start + 1, .plain_kv = &newest_view };
    const newest_ple = gpt_arch.computePleVectorsFromTokenTensor(backend, allocator, config, tokens[0].?, embeddings[0].?, 1) catch |err| return stage("per-layer inputs", err);
    defer if (newest_ple) |t| backend.free(t);
    const newest_input = try backend.sliceRows2D(allocator, embeddings[0].?, 0, 1, hidden_size);
    const newest_hidden = gpt_arch.forwardFinalHiddenRowsFromEmbeddings(backend, allocator, config, newest_input, 1, 1, &newest_ctx, newest_ple) catch |err| return stage("newest row", err);
    var newest_kept = false;
    defer if (!newest_kept) backend.free(newest_hidden);
    const newest_logits = try backend.linearNoBias(newest_hidden, lm_w, 1, hidden_size, vocab);
    defer backend.free(newest_logits);

    // Drafts: each queries the newest token's position through its row.
    var draft_view = cache.*;
    draft_view.positions = start;
    const draft_ctx = gpt_arch.DecodeContext{ .total_sequence_len = start + 1, .query_sequence_len = 1, .kv_sequence_len = start + 1, .plain_kv = &draft_view };
    // A different tensor every round: named by its role, as the newest
    // token is, so one recorded round guides the next. Named by the tensor
    // (`adopt`), every round diverged from the record at the assistant's
    // input concat and ran unguided, one segment per call.
    var chain: CT = if (activation_in) |seed| try plan.adoptAs(seed, activation_role) else undefined;
    var owns_chain = false;
    defer if (owns_chain) backend.free(chain);
    for (0..k) |i| {
        const next = draftStep(backend, allocator, config, assistant, embeddings[i].?, chain, &draft_ctx) catch |err| return stage("draft", err);
        if (owns_chain) backend.free(chain);
        chain = next.activation;
        owns_chain = true;
        tokens[i + 1] = next.token;
        embeddings[i + 1] = (gpt_arch.lookupScaledTokenEmbeddingsTensor(backend, allocator, config, embed_w, next.token, 1, hidden_size) catch |err| return stage("draft embedding", err)) orelse return error.UnsupportedBackend;
    }

    // Verify: per-row embeddings and per-layer inputs, as the greedy step
    // computes them, joined into one batch of one-row steps.
    var verify_logits: ?CT = null;
    defer if (verify_logits) |t| backend.free(t);
    var verify_hidden: ?CT = null;
    errdefer if (verify_hidden) |t| backend.free(t);
    if (k > 0) {
        var ples: [max_rows]?CT = @splat(null);
        defer for (ples) |ple| if (ple) |t| backend.free(t);
        for (1..rows) |i| ples[i] = gpt_arch.computePleVectorsFromTokenTensor(backend, allocator, config, tokens[i].?, embeddings[i].?, 1) catch |err| return stage("per-layer inputs", err);
        const input = joinRows(backend, allocator, embeddings[1..rows], hidden_size) catch |err| return stage("join rows", err);
        const ple_input: ?CT = if (ples[1] != null) try joinRows(backend, allocator, ples[1..rows], config.ple_hidden_size * config.num_hidden_layers) else null;
        defer if (ple_input) |t| backend.free(t);
        var copies: [max_rows]gpt_arch.PlainKvCache = undefined;
        var views: [max_rows]*const gpt_arch.PlainKvCache = undefined;
        for (0..k) |i| {
            copies[i] = cache.*;
            copies[i].positions = start + 1 + i;
            views[i] = &copies[i];
        }
        const verify_ctx = gpt_arch.DecodeContext{ .total_sequence_len = 1, .query_sequence_len = 1, .kv_sequence_len = 1, .plain_kv_batch = views[0..k] };
        verify_hidden = gpt_arch.forwardFinalHiddenRowsFromEmbeddings(backend, allocator, config, input, k, 1, &verify_ctx, ple_input) catch |err| return stage("verify layers", err);
        verify_logits = try backend.linearNoBias(verify_hidden.?, lm_w, k, hidden_size, vocab);
    }

    // The choices stay on the device, so the round ends no segment before
    // its last call; `finish` reads them with the drafts.
    if (try backend.argmaxTokenTensor(newest_logits, vocab, suppress)) |token| {
        out.choice_tokens[0] = try plan.detach(token);
        for (1..rows) |row| {
            const logits_row = try backend.sliceRows2D(allocator, verify_logits.?, row - 1, 1, vocab);
            defer backend.free(logits_row);
            const chosen = (try backend.argmaxTokenTensor(logits_row, vocab, suppress)) orelse return error.UnsupportedBackend;
            out.choice_tokens[row] = try plan.detach(chosen);
        }
    } else {
        try greedyRows(backend, allocator, newest_logits, 1, vocab, suppress, out.choices[0..1]);
        if (verify_logits) |logits| try greedyRows(backend, allocator, logits, k, vocab, suppress, out.choices[1..rows]);
    }
    for (0..k) |i| {
        out.draft_tokens[i] = try plan.detach(tokens[i + 1].?);
        tokens[i + 1] = null;
    }
    // The activation row is chosen once the drafts are read (`round`):
    // keep every row's hidden state until then.
    out.activation = try plan.detach(newest_hidden);
    newest_kept = true;
    if (verify_hidden) |t| {
        out.verify_hidden = try plan.detach(t);
        verify_hidden = null;
    }
    return out;
}

/// `roundForward` with the newest token as verify row 0: the drafts read
/// the rows before it and query its position, then `k + 1` one-row steps
/// verify the newest token and the drafts.
fn foldedRoundForward(
    backend: *const ComputeBackend,
    plan: *plan_mod.PlanCompute,
    allocator: std.mem.Allocator,
    config: gpt_mod.Config,
    assistant: *const Assistant,
    cache: *const gpt_arch.PlainKvCache,
    newest_upload: CT,
    start: usize,
    k: usize,
    activation_in: ?CT,
    suppress: []const i32,
    slot_base: ?usize,
) !Round {
    const rows = k + 1;
    const hidden_size: usize = config.hidden_size;
    const vocab: usize = config.vocab_size;
    const embed_w = try gpt_arch.getEmbeddingWeight(backend, config);
    defer backend.free(embed_w);
    var tokens: [max_rows]?CT = @splat(null);
    var embeddings: [max_rows]?CT = @splat(null);
    defer for (tokens, embeddings) |token, embedding| {
        if (token) |t| backend.free(t);
        if (embedding) |e| backend.free(e);
    };
    tokens[0] = try plan.adoptAs(newest_upload, newest_role);
    embeddings[0] = (gpt_arch.lookupScaledTokenEmbeddingsTensor(backend, allocator, config, embed_w, tokens[0].?, 1, hidden_size) catch |err| return stage("newest embedding", err)) orelse return error.UnsupportedBackend;
    const lm_w = try gpt_arch.getLmHeadWeight(backend, config);
    defer backend.free(lm_w);
    var out = Round{ .rows = rows, .activation = undefined, .folded = true };
    errdefer for (out.draft_tokens) |token| if (token) |t| plan.inner.free(t);
    errdefer for (out.choice_tokens) |token| if (token) |t| plan.inner.free(t);

    // Drafts: each queries the newest token's position over the rows
    // before it, the rows the target has written (`read_rows`); the newest
    // token's own row is the verify's first write. Reading `start + 1` rows
    // took that unwritten (or rejected) row, which a window ring cannot
    // serve (`RingKvRequiresPagedAttention`) and full history served from a
    // host gather.
    var draft_view = cache.*;
    draft_view.positions = start - 1;
    draft_view.read_rows = start;
    const draft_ctx = gpt_arch.DecodeContext{ .total_sequence_len = start + 1, .query_sequence_len = 1, .kv_sequence_len = start + 1, .plain_kv = &draft_view };
    var chain: CT = if (activation_in) |seed| try plan.adoptAs(seed, activation_role) else undefined;
    var owns_chain = false;
    defer if (owns_chain) backend.free(chain);
    for (0..k) |i| {
        const next = draftStep(backend, allocator, config, assistant, embeddings[i].?, chain, &draft_ctx) catch |err| return stage("draft", err);
        if (owns_chain) backend.free(chain);
        chain = next.activation;
        owns_chain = true;
        tokens[i + 1] = next.token;
        embeddings[i + 1] = (gpt_arch.lookupScaledTokenEmbeddingsTensor(backend, allocator, config, embed_w, next.token, 1, hidden_size) catch |err| return stage("draft embedding", err)) orelse return error.UnsupportedBackend;
    }

    // Verify: the newest token and the drafts, row `i` a one-row step at
    // `start + i`.
    var ples: [max_rows]?CT = @splat(null);
    defer for (ples) |ple| if (ple) |t| backend.free(t);
    for (0..rows) |i| ples[i] = gpt_arch.computePleVectorsFromTokenTensor(backend, allocator, config, tokens[i].?, embeddings[i].?, 1) catch |err| return stage("per-layer inputs", err);
    // The forward takes the joined rows.
    const input = joinRows(backend, allocator, embeddings[0..rows], hidden_size) catch |err| return stage("join rows", err);
    const ple_input: ?CT = if (ples[0] != null) try joinRows(backend, allocator, ples[0..rows], config.ple_hidden_size * config.num_hidden_layers) else null;
    defer if (ple_input) |t| backend.free(t);
    var copies: [max_rows]gpt_arch.PlainKvCache = undefined;
    var views: [max_rows]*const gpt_arch.PlainKvCache = undefined;
    for (0..rows) |i| {
        copies[i] = cache.*;
        copies[i].positions = start + i;
        views[i] = &copies[i];
    }
    const verify_ctx = gpt_arch.DecodeContext{ .total_sequence_len = 1, .query_sequence_len = 1, .kv_sequence_len = 1, .plain_kv_batch = views[0..rows] };
    const verify_hidden = gpt_arch.forwardFinalHiddenRowsFromEmbeddings(backend, allocator, config, input, rows, 1, &verify_ctx, ple_input) catch |err| return stage("verify layers", err);
    var hidden_kept = false;
    defer if (!hidden_kept) backend.free(verify_hidden);
    const verify_logits = try backend.linearNoBias(verify_hidden, lm_w, rows, hidden_size, vocab);
    defer backend.free(verify_logits);

    // Every token first, then every detach: a detach ends the segment it
    // reads, so detaching each choice as it was made split the round's tail
    // into a segment per row.
    var chosen: [max_rows]?CT = @splat(null);
    defer for (chosen) |token| if (token) |t| backend.free(t);
    for (0..rows) |row| {
        const logits_row = try backend.sliceRows2D(allocator, verify_logits, row, 1, vocab);
        defer backend.free(logits_row);
        if (try backend.argmaxTokenTensor(logits_row, vocab, suppress)) |token| {
            chosen[row] = token;
        } else try greedyRows(backend, allocator, logits_row, 1, vocab, suppress, out.choices[row..][0..1]);
    }
    const device_choices = for (chosen[0..rows]) |token| {
        if (token == null) break false;
    } else true;
    if (slot_base) |base| if (device_choices) {
        for (0..rows) |row| try plan.stageToken(chosen[row].?, choiceSlot(base, row));
        for (0..k) |i| try plan.stageToken(tokens[i + 1].?, draftSlot(base, i));
    };
    for (0..rows) |row| if (chosen[row]) |token| {
        out.choice_tokens[row] = try plan.detach(token);
        chosen[row] = null;
    };
    for (0..k) |i| {
        out.draft_tokens[i] = try plan.detach(tokens[i + 1].?);
        tokens[i + 1] = null;
    }
    out.activation = try plan.detach(verify_hidden);
    hidden_kept = true;
    return out;
}

/// Diagnosis (`ANTFLY_INFERENCE_SPECULATION_CHECK_ROWS=1`): run `ids` (the
/// newest token and the drafts, at `start + i`) as one verify batch and as
/// one-row steps, eagerly and traced on `target`, and print the first traced
/// stage whose row differs from its one-row step's. Both runs rewrite the
/// rows' keys and values, so the request's later output is not meaningful.
pub fn checkRows(target: *const ComputeBackend, allocator: std.mem.Allocator, config: gpt_mod.Config, cache: *const gpt_arch.PlainKvCache, ids: []const i64, start: usize) !void {
    const Capture = struct { label: []const u8, layer: ?usize, row_dim: usize, values: []f32 };
    const Sink = struct {
        allocator: std.mem.Allocator,
        items: std.ArrayListUnmanaged(Capture) = .empty,
        fn capture(ptr: *anyopaque, cb: *const ComputeBackend, alloc: std.mem.Allocator, label: []const u8, layer: ?usize, tensor: CT, row_dim: usize) anyerror!void {
            _ = alloc;
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const values = try cb.toFloat32(tensor, self.allocator);
            try self.items.append(self.allocator, .{ .label = label, .layer = layer, .row_dim = row_dim, .values = values });
        }
        fn deinit(self: *@This()) void {
            for (self.items.items) |item| self.allocator.free(item.values);
            self.items.deinit(self.allocator);
        }
    };
    const rows = ids.len;
    if (rows == 0 or rows > max_rows) return error.InvalidSpeculativeK;
    // As the round runs its verify.
    target.decoderRuntimeSetRowInvariantKernels(true);
    defer target.decoderRuntimeSetRowInvariantKernels(false);
    var batched: Sink = .{ .allocator = allocator };
    defer batched.deinit();
    {
        var copies: [max_rows]gpt_arch.PlainKvCache = undefined;
        var views: [max_rows]*const gpt_arch.PlainKvCache = undefined;
        for (0..rows) |i| {
            copies[i] = cache.*;
            copies[i].positions = start + i;
            views[i] = &copies[i];
        }
        const ctx = gpt_arch.DecodeContext{ .total_sequence_len = 1, .query_sequence_len = 1, .kv_sequence_len = 1, .plain_kv_batch = views[0..rows] };
        var sink = gpt_arch.ActivationTraceSink{ .ptr = &batched, .captureFn = Sink.capture };
        target.free(try gpt_arch.forwardFinalHiddenRowsTraced(target, allocator, config, ids, rows, 1, &ctx, &sink));
    }
    for (0..rows) |row| {
        var single: Sink = .{ .allocator = allocator };
        defer single.deinit();
        var view = cache.*;
        view.positions = start + row;
        const ctx = gpt_arch.DecodeContext{ .total_sequence_len = start + row + 1, .query_sequence_len = 1, .kv_sequence_len = start + row + 1, .plain_kv = &view };
        var sink = gpt_arch.ActivationTraceSink{ .ptr = &single, .captureFn = Sink.capture };
        target.free(try gpt_arch.forwardFinalHiddenRowsTraced(target, allocator, config, ids[row..][0..1], 1, 1, &ctx, &sink));
        const n = @min(single.items.items.len, batched.items.items.len);
        var reported = false;
        for (0..n) |i| {
            const one = single.items.items[i];
            const many = batched.items.items[i];
            if (!std.mem.eql(u8, one.label, many.label) or one.layer != many.layer) {
                std.debug.print("speculation check rows: row {d}: stage {d} is {s} alone and {s} batched; stopping\n", .{ row, i, one.label, many.label });
                reported = true;
                break;
            }
            const width = one.row_dim;
            if (one.values.len < width or many.values.len < (row + 1) * width) continue;
            const a = one.values[0..width];
            const b = many.values[row * width ..][0..width];
            var max_diff: f32 = 0;
            var differs: usize = 0;
            for (a, b) |x, y| if (@as(u32, @bitCast(x)) != @as(u32, @bitCast(y))) {
                differs += 1;
                max_diff = @max(max_diff, @abs(x - y));
            };
            if (differs != 0) {
                std.debug.print("speculation check rows: start={d} rows={d} row {d}: first difference at stage {d} {s} layer {?d}: {d} of {d} values, max {e}\n", .{ start, rows, row, i, one.label, one.layer, differs, width, max_diff });
                reported = true;
                break;
            }
        }
        if (!reported) std.debug.print("speculation check rows: start={d} rows={d} row {d}: {d} traced stages equal\n", .{ start, rows, row, n });
    }
}

/// The greedy token of each of `rows` logits rows.
fn greedyRows(backend: *const ComputeBackend, allocator: std.mem.Allocator, logits: CT, rows: usize, vocab: usize, suppress: []const i32, out: []u32) !void {
    if (backend.argmaxRowsSuppress(logits, 0, rows, vocab, suppress, allocator) catch |err| return stage("argmax", err)) |picked| {
        defer allocator.free(picked);
        if (picked.len != rows) return error.UnexpectedOutputShape;
        @memcpy(out[0..rows], picked);
        return;
    }
    const values = try backend.toFloat32(logits, allocator);
    defer allocator.free(values);
    for (0..rows) |row| {
        const scores = values[row * vocab ..][0..vocab];
        for (suppress) |id| if (id >= 0 and @as(usize, @intCast(id)) < vocab) {
            scores[@intCast(id)] = -std.math.inf(f32);
        };
        out[row] = @intCast(activations.argmax(scores));
    }
}

/// Read the drafts on the target's backend, match them, and keep the
/// hidden row that chose the next token.
/// Read a launched round's choices and drafts (its frame has finished) and
/// keep the activation row of the next round.
pub fn finish(target: *const ComputeBackend, allocator: std.mem.Allocator, config: gpt_mod.Config, out: *Round, k: usize) !Round {
    const newest_hidden = out.activation;
    defer target.free(newest_hidden);
    defer if (out.verify_hidden) |t| target.free(t);
    defer for (&out.draft_tokens) |*token| if (token.*) |t| {
        target.free(t);
        token.* = null;
    };
    defer for (&out.choice_tokens) |*token| if (token.*) |t| {
        target.free(t);
        token.* = null;
    };
    // A staged round's last choice can be lent to the round launched
    // behind it (its tensor null here): the slot still holds it.
    for (0..k + 1) |i| {
        const token = if (out.staged)
            try stagedToken(target, config, choiceSlot(out.slot_base.?, i))
        else if (out.choice_tokens[i]) |device|
            gpt_arch.resolveGreedyDeviceTokenTensor(target, allocator, device) catch |err| return stage("choice token read", err)
        else
            continue;
        if (token >= config.vocab_size) return error.InvalidModelOutput;
        out.choices[i] = @intCast(token);
    }
    for (0..k) |i| {
        const token = if (out.staged) try stagedToken(target, config, draftSlot(out.slot_base.?, i)) else gpt_arch.resolveGreedyDeviceTokenTensor(target, allocator, out.draft_tokens[i].?) catch |err| return stage("draft token read", err);
        if (token >= config.vocab_size) return error.InvalidModelOutput;
        out.drafts[i] = @intCast(token);
    }
    out.matched = matchedDrafts(out.drafts[0..k], out.choices[0..k]);
    out.activation = if (out.folded)
        try target.sliceRows2D(allocator, newest_hidden, out.matched, 1, config.hidden_size)
    else if (out.matched == 0)
        try target.sliceRows2D(allocator, newest_hidden, 0, 1, config.hidden_size)
    else
        try target.sliceRows2D(allocator, out.verify_hidden.?, out.matched - 1, 1, config.hidden_size);
    var done = out.*;
    done.verify_hidden = null;
    return done;
}

fn stagedToken(target: *const ComputeBackend, config: gpt_mod.Config, slot: usize) !usize {
    const value = target.decoderRuntimeStagedToken(slot) orelse return error.InvalidModelOutput;
    if (!(value >= 0) or value >= @as(f32, @floatFromInt(config.vocab_size))) return error.InvalidModelOutput;
    return @intFromFloat(value);
}

/// Free a launched round that will not be finished (a pipelined round whose
/// prediction missed), once its frame has finished.
pub fn discard(target: *const ComputeBackend, out: *Round) void {
    target.free(out.activation);
    if (out.verify_hidden) |t| target.free(t);
    for (&out.draft_tokens) |*token| if (token.*) |t| {
        target.free(t);
        token.* = null;
    };
    for (&out.choice_tokens) |*token| if (token.*) |t| {
        target.free(t);
        token.* = null;
    };
}

/// The device inputs of the round after `out` if it keeps every draft:
/// the newest token (its last choice) and the hidden row that chose it, a
/// view of `out`'s rows. Null where `out` has no device choice or is not
/// folded. The view is the caller's to free.
pub fn predictedNext(target: *const ComputeBackend, allocator: std.mem.Allocator, config: gpt_mod.Config, out: *const Round, k: usize) !?struct { newest: CT, activation: CT } {
    if (!out.folded) return null;
    const newest = out.choice_tokens[k] orelse return null;
    const activation = try target.sliceRows2D(allocator, out.activation, k, 1, config.hidden_size);
    return .{ .newest = newest, .activation = activation };
}

/// Name the round's failing stage in the log, then fail with its error.
fn stage(name: []const u8, err: anyerror) anyerror {
    if (err != error.PlanDiverged) std.log.warn("speculative round: {s} failed: {s}", .{ name, @errorName(err) });
    return err;
}

/// Rows joined in order into a new tensor; the parts stay the caller's.
fn joinRows(backend: *const ComputeBackend, allocator: std.mem.Allocator, parts: []const ?CT, width: usize) !CT {
    var joined = try backend.sliceRows2D(allocator, parts[0].?, 0, 1, width);
    errdefer backend.free(joined);
    for (parts[1..], 1..) |part, i| {
        const both = try backend.concatRows2D(allocator, joined, part.?, i, 1, width);
        backend.free(joined);
        joined = both;
    }
    return joined;
}

/// One eager assistant step over `view` (reading rows [0, `length`)) at
/// position `position`, for comparing backends in diagnosis. Returns the
/// draft token and the L2 norm of the projected activation.
pub fn debugDraftToken(
    backend: *const ComputeBackend,
    allocator: std.mem.Allocator,
    target: gpt_mod.Config,
    assistant: *const Assistant,
    view: *const gpt_arch.PlainKvCache,
    position: usize,
    length: usize,
    embedding: CT,
    activation: CT,
) !struct { token: usize, norm: f32 } {
    var copy = view.*;
    copy.positions = length - 1;
    const ctx = gpt_arch.DecodeContext{ .total_sequence_len = position + 1, .query_sequence_len = 1, .kv_sequence_len = position + 1, .plain_kv = &copy };
    const step = try draftStep(backend, allocator, target, assistant, embedding, activation, &ctx);
    defer backend.free(step.activation);
    const token = try gpt_arch.resolveGreedyDeviceTokenTensor(backend, allocator, step.token);
    backend.free(step.token);
    const values = try backend.toFloat32(step.activation, allocator);
    defer allocator.free(values);
    var sum: f64 = 0;
    for (values) |v| sum += @as(f64, v) * v;
    return .{ .token = token, .norm = @floatCast(@sqrt(sum)) };
}

const DraftStep = struct { token: CT, activation: CT };

/// One assistant step: concat(embedding, activation) through
/// `pre_projection`, the assistant's layers over the target's donor KV, the
/// head's greedy token on the device, and `post_projection` for the chain.
fn draftStep(
    backend: *const ComputeBackend,
    allocator: std.mem.Allocator,
    target: gpt_mod.Config,
    assistant: *const Assistant,
    embedding: CT,
    activation: CT,
    ctx: *const gpt_arch.DecodeContext,
) !DraftStep {
    const cfg = assistant.config;
    const backbone: usize = target.hidden_size;
    const draft_hidden: usize = cfg.hidden_size;
    const vocab: usize = cfg.vocab_size;
    const joined = try backend.concat(embedding, activation, 1, backbone, backbone);
    defer backend.free(joined);
    var name_buf: [128]u8 = undefined;
    const pre_w = try backend.getWeight(try std.fmt.bufPrint(&name_buf, "{s}pre_projection.weight", .{assistant.name_prefix}));
    defer backend.free(pre_w);
    const input = try backend.linearNoBias(joined, pre_w, 1, backbone * 2, draft_hidden);
    const hidden = try gpt_arch.forwardFinalHiddenLastRowFromEmbeddingsWithLayer0Overrides(backend, allocator, cfg, input, .{}, 1, ctx.total_sequence_len, ctx, null);
    defer backend.free(hidden);
    const post_w = try backend.getWeight(try std.fmt.bufPrint(&name_buf, "{s}post_projection.weight", .{assistant.name_prefix}));
    defer backend.free(post_w);
    const projected = try backend.linearNoBias(hidden, post_w, 1, draft_hidden, backbone);
    errdefer backend.free(projected);
    const lm_w = try gpt_arch.getEmbeddingWeight(backend, cfg);
    defer backend.free(lm_w);
    const token = token: {
        if (assistant.screened) screen: {
            const centroids = backend.getWeight(std.fmt.bufPrint(&name_buf, "{s}masked_embedding.centroids.weight", .{assistant.name_prefix}) catch break :screen) catch break :screen;
            defer backend.free(centroids);
            const ordering = backend.getWeight(std.fmt.bufPrint(&name_buf, "{s}masked_embedding.token_ordering", .{assistant.name_prefix}) catch break :screen) catch break :screen;
            defer backend.free(ordering);
            const clusters: usize = cfg.mtp_num_centroids;
            if (try backend.clusterScreenedArgmaxTensor(&.{
                .hidden = hidden,
                .vocab_weight = lm_w,
                .centroid_weight = centroids,
                .ordering = ordering,
                .hidden_size = draft_hidden,
                .vocab_size = vocab,
                .clusters = clusters,
                .top_k = @min(@as(usize, cfg.mtp_centroid_intermediate_top_k), clusters),
            })) |chosen| break :token chosen;
        }
        const logits = try backend.linearNoBias(hidden, lm_w, 1, draft_hidden, vocab);
        defer backend.free(logits);
        break :token (try backend.argmaxTokenTensor(logits, vocab, &.{})) orelse return error.UnsupportedBackend;
    };
    return .{ .token = token, .activation = projected };
}

/// A verify's rows (one-row steps over copies of one sequence's views, as
/// `roundForward` runs them) give each row's logits what sequential one-row
/// planned steps give.
fn checkVerifyRowsMatchSteps(cb: ComputeBackend, reference: ComputeBackend) !void {
    _ = reference;
    const a = std.testing.allocator;
    const fixture = @import("testing/decoder.zig");
    const cfg = fixture.config();
    const ids = [_]i64{ 1, 0, 0, 1, 1, 0 };
    const prompt = 2;
    const rows = ids.len - prompt;
    const kv_width = @as(usize, cfg.effectiveKVHeads()) * @as(usize, cfg.headDim());
    const vocab: usize = cfg.vocab_size;
    var options = plan_mod.optionsFor(&cb);
    options.adopt_foreign = true;

    var stepped: [rows * 2]f32 = undefined;
    {
        var cache = try gpt_arch.PlainKvCache.init(&cb, a, @intCast(cfg.num_hidden_layers), 16, kv_width);
        defer cache.deinit(&cb);
        const plan = try plan_mod.PlanCompute.create(a, cb, options);
        defer plan.destroy();
        var backend = plan.backend();
        const prefill_ctx = gpt_arch.DecodeContext{ .total_sequence_len = prompt, .query_sequence_len = prompt, .kv_sequence_len = prompt, .plain_kv = &cache };
        a.free(try gpt_arch.forward(&cb, a, cfg, ids[0..prompt], 1, prompt, &prefill_ctx));
        cache.positions = prompt;
        for (0..rows) |row| {
            const position = prompt + row;
            const ctx = gpt_arch.DecodeContext{ .total_sequence_len = position + 1, .query_sequence_len = 1, .kv_sequence_len = position + 1, .plain_kv = &cache };
            plan.beginStep(plan_mod.key("verify-test-step", &.{}), position, position + 1);
            const logits = try gpt_arch.forward(&backend, a, cfg, ids[position..][0..1], 1, 1, &ctx);
            defer a.free(logits);
            try plan.end();
            @memcpy(stepped[row * vocab ..][0..vocab], logits[0..vocab]);
            cache.positions = position + 1;
        }
    }
    {
        var cache = try gpt_arch.PlainKvCache.init(&cb, a, @intCast(cfg.num_hidden_layers), 16, kv_width);
        defer cache.deinit(&cb);
        const plan = try plan_mod.PlanCompute.create(a, cb, options);
        defer plan.destroy();
        var backend = plan.backend();
        const prefill_ctx = gpt_arch.DecodeContext{ .total_sequence_len = prompt, .query_sequence_len = prompt, .kv_sequence_len = prompt, .plain_kv = &cache };
        a.free(try gpt_arch.forward(&cb, a, cfg, ids[0..prompt], 1, prompt, &prefill_ctx));
        var copies: [rows]gpt_arch.PlainKvCache = undefined;
        var views: [rows]*const gpt_arch.PlainKvCache = undefined;
        var positions: [rows]u64 = undefined;
        for (0..rows) |row| {
            copies[row] = cache;
            copies[row].positions = prompt + row;
            views[row] = &copies[row];
            positions[row] = prompt + row;
        }
        const ctx = gpt_arch.DecodeContext{ .total_sequence_len = 1, .query_sequence_len = 1, .kv_sequence_len = 1, .plain_kv_batch = &views };
        plan.beginDynamic(plan_mod.key("verify-test-rows", &.{rows}), &positions);
        const logits = try gpt_arch.forward(&backend, a, cfg, ids[prompt..], rows, 1, &ctx);
        defer a.free(logits);
        try plan.end();
        // Same positions and causality; dense F32 projections over several
        // rows may associate their sums differently from one row, so the
        // fixture's logits agree to rounding (a quantized row GEMV that takes
        // its rows on the grid agrees bit for bit; checked on the model).
        for (0..rows * vocab) |i| try std.testing.expectApproxEqAbs(stepped[i], logits[i], 1e-4);
    }
}

test "speculative verify rows follow one-row planned steps" {
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onNative(@import("testing/decoder.zig").populate, checkVerifyRowsMatchSteps);
}

test "speculative verify rows follow one-row planned steps on Metal" {
    const helper = @import("../ops/media_residency_test.zig");
    try helper.onMetal(@import("testing/decoder.zig").populate, checkVerifyRowsMatchSteps);
}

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

//! Native pointwise multimodal scoring for Qwen3-VL-Reranker.
//!
//! This is intentionally separate from ColQwen late interaction: Qwen3-VL
//! projects images into one causal prompt and scores the final assistant row
//! with its yes-minus-no classifier head.

const std = @import("std");
const tokenizer_mod = @import("inference_tokenizer");
const ops = @import("../ops/ops.zig");
const gpt_arch = @import("../architectures/gpt.zig");
const gpt_config_mod = @import("../models/gpt.zig");
const qwen3vl_projector = @import("../architectures/qwen3vl_projector.zig");
const qwen3vl_reranker = @import("../architectures/qwen3vl_reranker.zig");
const plan_mod = @import("../plan/root.zig");
const platform = @import("antfly_platform");
const CT = ops.CT;

/// Documents whose prompts are prepared together (`scoreDocuments`): their
/// expanded embeddings and DeepStack features stay alive until the window's
/// batches are scored.
pub const prepare_window: usize = 32;

pub const Config = struct {
    max_length: usize = qwen3vl_reranker.default_max_length,
    max_prompt_bytes: usize = qwen3vl_reranker.default_max_prompt_bytes,
    instruction: []const u8 = qwen3vl_reranker.default_instruction,
    max_images: usize = 8,
    /// The official reranker helper admits four merged tokens, unlike the
    /// generation processor's 64-token training-grid floor.
    min_merged_tokens_per_image: usize = 4,
    max_merged_tokens_per_image: usize = 576,
    /// Documents scored in one forward (`scoreDocuments`), as the text
    /// pipeline batches pairs.
    batch_size: usize = 8,
    /// Score through a plan (true) or on the backend directly (false).
    /// Unset, Metal and CUDA plan: Metal is faster planned (one image 463
    /// against 571 ms on an M4 Max), and on CUDA the planned forward relaunches
    /// its recorded frames and replays them without its calls, level with
    /// the direct forward (GB10: one image 148.1 against 148.1 ms; see
    /// plan-execution.md, "Qwen3 reranker forward replay"). `gpt rerank`
    /// times both arms.
    planned: ?bool = null,
};

pub const Document = struct {
    content: []const u8,
    images: []const []const u8,
};

pub const ScoreResult = struct {
    score: f32,
    raw_logit: f32,
    prompt_tokens: usize,
    visual_tokens: usize,
};

/// Offline-only exact evidence. Production callers leave the pipeline pointer
/// null, so ordinary requests do not copy prompts or backend plans to host.
pub const QualificationTrace = struct {
    allocator: std.mem.Allocator,
    rendered_prompt: []u8 = &.{},
    placeholder_token_ids: []i32 = &.{},
    expanded_token_ids: []i64 = &.{},
    mrope_positions: []u32 = &.{},
    visual_token_mask: []bool = &.{},
    raw_logit: f32 = 0,
    score: f32 = 0,

    pub fn init(allocator: std.mem.Allocator) QualificationTrace {
        return .{ .allocator = allocator };
    }

    pub fn deinit(self: *QualificationTrace) void {
        self.allocator.free(self.rendered_prompt);
        self.allocator.free(self.placeholder_token_ids);
        self.allocator.free(self.expanded_token_ids);
        self.allocator.free(self.mrope_positions);
        self.allocator.free(self.visual_token_mask);
        self.* = undefined;
    }

    fn capture(
        self: *QualificationTrace,
        prompt: []const u8,
        placeholder_ids: []const i32,
        prepared: *const qwen3vl_projector.PreparedPrompt,
        raw_logit: f32,
        score: f32,
    ) !void {
        const rendered_prompt = try self.allocator.dupe(u8, prompt);
        errdefer self.allocator.free(rendered_prompt);
        const placeholder_token_ids = try self.allocator.dupe(i32, placeholder_ids);
        errdefer self.allocator.free(placeholder_token_ids);
        const expanded_token_ids = try self.allocator.dupe(i64, prepared.token_ids);
        errdefer self.allocator.free(expanded_token_ids);
        const mrope_positions = try self.allocator.dupe(u32, prepared.plan.mrope_positions);
        errdefer self.allocator.free(mrope_positions);
        const visual_token_mask = try self.allocator.dupe(bool, prepared.plan.visual_token_mask);
        errdefer self.allocator.free(visual_token_mask);

        self.allocator.free(self.rendered_prompt);
        self.allocator.free(self.placeholder_token_ids);
        self.allocator.free(self.expanded_token_ids);
        self.allocator.free(self.mrope_positions);
        self.allocator.free(self.visual_token_mask);
        self.rendered_prompt = rendered_prompt;
        self.placeholder_token_ids = placeholder_token_ids;
        self.expanded_token_ids = expanded_token_ids;
        self.mrope_positions = mrope_positions;
        self.visual_token_mask = visual_token_mask;
        self.raw_logit = raw_logit;
        self.score = score;
    }
};

pub const Pipeline = struct {
    allocator: std.mem.Allocator,
    cb: *const ops.ComputeBackend,
    tokenizer: tokenizer_mod.Tokenizer,
    gpt_config: gpt_config_mod.Config,
    projector_path: []const u8,
    config: Config,
    qualification_trace: ?*QualificationTrace = null,

    pub fn init(
        allocator: std.mem.Allocator,
        cb: *const ops.ComputeBackend,
        tokenizer: tokenizer_mod.Tokenizer,
        gpt_config: gpt_config_mod.Config,
        projector_path: []const u8,
        config: Config,
    ) !Pipeline {
        try cb.checkExecutionControl();
        if (gpt_config.family != .qwen3_vl or gpt_config.image_token_index < 0 or
            (projector_path.len == 0 and cb.session_projector == null) or config.max_images == 0 or config.max_images > 8 or
            config.max_length < qwen3vl_reranker.protected_assistant_suffix_tokens or
            config.max_prompt_bytes == 0 or config.max_merged_tokens_per_image < 64 or
            config.max_merged_tokens_per_image > 1024 or
            config.min_merged_tokens_per_image < 4 or
            config.min_merged_tokens_per_image > config.max_merged_tokens_per_image)
        {
            return error.InvalidRerankerConfiguration;
        }
        return .{
            .allocator = allocator,
            .cb = cb,
            .tokenizer = tokenizer,
            .gpt_config = gpt_config,
            .projector_path = projector_path,
            .config = config,
        };
    }

    pub fn scoreDocument(
        self: *Pipeline,
        query: []const u8,
        document_content: []const u8,
        images: []const []const u8,
    ) !ScoreResult {
        var result: [1]ScoreResult = undefined;
        try self.scoreDocuments(query, &.{.{ .content = document_content, .images = images }}, &result);
        return result[0];
    }

    /// Score `documents` against `query` into `results` (caller order). The
    /// documents' prompts are prepared (tower, expanded embeddings) a window
    /// at a time, ordered by prompt length, and scored `batch_size` to a
    /// forward, each batch right-padded to its longest prompt.
    pub fn scoreDocuments(
        self: *Pipeline,
        query: []const u8,
        documents: []const Document,
        results: []ScoreResult,
    ) !void {
        // The borrowed backend is the single execution-control source. Its
        // owner must retain the hard-cancellation guard through our cleanup.
        try self.cb.checkExecutionControl();
        if (results.len != documents.len) return error.InvalidRerankerInputShape;
        const window_size = prepare_window;
        var start: usize = 0;
        while (start < documents.len) {
            const end = @min(documents.len, start + window_size);
            try self.scoreWindow(query, documents[start..end], results[start..end]);
            start = end;
        }
    }

    fn scoreWindow(self: *Pipeline, query: []const u8, documents: []const Document, results: []ScoreResult) !void {
        const prepared = try self.allocator.alloc(PreparedDocument, documents.len);
        defer self.allocator.free(prepared);
        var ready: usize = 0;
        defer for (prepared[0..ready]) |*document| document.deinit(self.cb);
        for (documents, prepared) |document, *out| {
            out.* = try self.prepareDocument(query, document.content, document.images);
            ready += 1;
        }
        const order = try self.allocator.alloc(usize, documents.len);
        defer self.allocator.free(order);
        for (order, 0..) |*index, i| index.* = i;
        const ByLength = struct {
            fn less(items: []const PreparedDocument, a: usize, b: usize) bool {
                return items[a].prompt_tokens < items[b].prompt_tokens;
            }
        };
        std.mem.sort(usize, order, @as([]const PreparedDocument, prepared), ByLength.less);
        const batch_size = @max(@as(usize, 1), self.config.batch_size);
        var first: usize = 0;
        while (first < order.len) {
            const last = @min(order.len, first + batch_size);
            const logits = try self.scoreBatch(prepared, order[first..last]);
            defer self.allocator.free(logits);
            for (order[first..last], logits) |index, raw_logit| {
                const score = try qwen3vl_reranker.stableSigmoid(raw_logit);
                results[index] = .{
                    .score = score,
                    .raw_logit = raw_logit,
                    .prompt_tokens = prepared[index].prompt_tokens,
                    .visual_tokens = prepared[index].visual_tokens,
                };
                if (self.qualification_trace) |trace| {
                    try trace.capture(prepared[index].prompt, prepared[index].placeholder_ids, &prepared[index].prepared, raw_logit, score);
                }
            }
            first = last;
        }
        try self.cb.checkExecutionControl();
    }

    /// One right-padded forward over `members` (indices into `prepared`,
    /// shortest first): raw logits in `members` order.
    fn scoreBatch(self: *Pipeline, prepared: []PreparedDocument, members: []const usize) ![]f32 {
        try self.cb.checkExecutionControl();
        const cb = self.cb;
        const hidden: usize = @intCast(self.gpt_config.hidden_size);
        const batch = members.len;
        var seq_len: usize = 0;
        var visual_total: usize = 0;
        for (members) |index| {
            seq_len = @max(seq_len, prepared[index].prompt_tokens);
            visual_total += prepared[index].visual_tokens;
        }
        const layer_count = prepared[members[0]].prepared.deepstack_layer_count;
        // Several prompts pack their rows back to back where the backend's
        // attention sublayer takes packed causal prompts.
        const packing = packedPromptRows(cb, self.gpt_config);
        var packed_total: usize = 0;
        for (members) |index| packed_total += prepared[index].prompt_tokens;
        const total_rows = if (packing) packed_total else try std.math.mul(usize, batch, seq_len);
        const starts = try self.allocator.alloc(i32, batch + 1);
        defer self.allocator.free(starts);
        starts[0] = 0;
        const positions = try self.allocator.alloc(u32, try std.math.mul(usize, total_rows, 3));
        defer self.allocator.free(positions);
        @memset(positions, 0);
        const mask = try self.allocator.alloc(bool, total_rows);
        defer self.allocator.free(mask);
        @memset(mask, false);
        const deepstack = try self.allocator.alloc(f32, try std.math.mul(usize, try std.math.mul(usize, visual_total, hidden), layer_count));
        defer self.allocator.free(deepstack);
        const final_rows = try self.allocator.alloc(i64, batch);
        defer self.allocator.free(final_rows);
        var visual_offset: usize = 0;
        for (members, 0..) |index, slot| {
            const document = &prepared[index];
            const tokens = document.prompt_tokens;
            if (document.prepared.deepstack_layer_count != layer_count) return error.InvalidDeepstackContext;
            const row_base = if (packing) @as(usize, @intCast(starts[slot])) else slot * seq_len;
            starts[slot + 1] = @intCast(row_base + tokens);
            for (0..3) |axis| @memcpy(
                positions[axis * total_rows + row_base ..][0..tokens],
                document.prepared.plan.mrope_positions[axis * tokens ..][0..tokens],
            );
            @memcpy(mask[row_base..][0..tokens], document.prepared.plan.visual_token_mask);
            final_rows[slot] = @intCast(row_base + tokens - 1);
            const stride = document.visual_tokens * hidden;
            for (0..layer_count) |tap| @memcpy(
                deepstack[tap * visual_total * hidden + visual_offset * hidden ..][0..stride],
                document.prepared.deepstack_embeddings[tap * stride ..][0..stride],
            );
            visual_offset += document.visual_tokens;
        }

        // The batch's rows: each prompt's embeddings, then zero rows up to
        // the longest prompt.
        const embeddings = blk: {
            if (batch == 1) break :blk prepared[members[0]].prepared.input_embeddings.?;
            if (cb.supportsCopyRows2D()) copied: {
                const zeros = try self.allocator.alloc(f32, try std.math.mul(usize, total_rows, hidden));
                defer self.allocator.free(zeros);
                @memset(zeros, 0);
                const rows = try cb.fromFloat32Shape(zeros, &.{ @intCast(total_rows), @intCast(hidden) });
                errdefer cb.free(rows);
                for (members, 0..) |index, slot| {
                    const row_base = if (packing) @as(usize, @intCast(starts[slot])) else slot * seq_len;
                    if (!try cb.copyRows2D(self.allocator, rows, row_base, prepared[index].prepared.input_embeddings.?, 0, prepared[index].prompt_tokens, hidden)) {
                        cb.free(rows);
                        break :copied;
                    }
                }
                break :blk rows;
            }
            // Packing needs the row copy.
            if (packing) return error.UnsupportedOperation;
            // A backend without the row copy, or one that declined these
            // tensors (Metal), joins the prompts and their zero padding row
            // blocks in order.
            const zeros = try self.allocator.alloc(f32, try std.math.mul(usize, seq_len, hidden));
            defer self.allocator.free(zeros);
            @memset(zeros, 0);
            var rows: ?CT = null;
            var filled: usize = 0;
            errdefer if (rows) |tensor| cb.free(tensor);
            for (members) |index| {
                const tokens = prepared[index].prompt_tokens;
                const document = prepared[index].prepared.input_embeddings.?;
                const pad = seq_len - tokens;
                const padded = if (pad == 0) document else padded: {
                    const block = try cb.fromFloat32Shape(zeros[0 .. pad * hidden], &.{ @intCast(pad), @intCast(hidden) });
                    defer cb.free(block);
                    break :padded try cb.concatRows2D(self.allocator, document, block, tokens, pad, hidden);
                };
                defer if (pad != 0) cb.free(padded);
                if (rows) |joined| {
                    const next = try cb.concatRows2D(self.allocator, joined, padded, filled, seq_len, hidden);
                    cb.free(joined);
                    rows = next;
                } else {
                    rows = try cb.sliceRows2D(self.allocator, padded, 0, seq_len, hidden);
                }
                filled += seq_len;
            }
            break :blk rows.?;
        };
        defer if (batch != 1) cb.free(embeddings);

        const planned = (self.config.planned orelse true) and plan_mod.requested() and (cb.kind() == .cuda or cb.kind() == .metal);
        return (try self.scoreBatchDevice(embeddings, batch, seq_len, visual_total, layer_count, positions, mask, deepstack, final_rows, planned, if (packing) starts else null)) orelse error.UnsupportedOperation;
    }

    /// `scoreBatch`'s forward over device inputs
    /// (`gpt.qwen3RerankerHeadLogits`), through a plan when `planned`: the
    /// rows, the M-RoPE positions, each DeepStack tap's visual rows with the
    /// gathers that put them in place, and the final and head rows go up
    /// first, so on CUDA the planned forward records its frames once per
    /// shape and later batches of that shape replay them without running its
    /// calls. Null when the backend takes no integer uploads.
    fn scoreBatchDevice(self: *Pipeline, embeddings: CT, batch: usize, seq_len: usize, visual_total: usize, layer_count: usize, positions: []const u32, mask: []const bool, deepstack: []const f32, final_rows: []const i64, planned: bool, packed_starts: ?[]const i32) !?[]f32 {
        const cb = self.cb;
        const allocator = self.allocator;
        const hidden: usize = @intCast(self.gpt_config.hidden_size);
        const total_rows = if (packed_starts) |starts| @as(usize, @intCast(starts[batch])) else batch * seq_len;
        const starts_ct: ?CT = if (packed_starts) |starts| (try cb.fromInt32Shape(starts, &.{@intCast(batch + 1)})) orelse return null else null;
        defer if (starts_ct) |tensor| cb.free(tensor);
        const rows_per_forward = if (packed_starts != null) total_rows else seq_len;
        const positions_ct = (try cb.fromInt32Shape(@as([]const i32, @ptrCast(positions)), &.{@intCast(positions.len)})) orelse return null;
        defer cb.free(positions_ct);
        // Each tap's visual rows, then the tap's zero row.
        const tap_rows = visual_total + 1;
        const table_rows = try std.math.mul(usize, layer_count, tap_rows);
        const table_host = try allocator.alloc(f32, try std.math.mul(usize, table_rows, hidden));
        defer allocator.free(table_host);
        for (0..layer_count) |tap| {
            const block = table_host[tap * tap_rows * hidden ..][0 .. tap_rows * hidden];
            @memcpy(block[0 .. visual_total * hidden], deepstack[tap * visual_total * hidden ..][0 .. visual_total * hidden]);
            @memset(block[visual_total * hidden ..], 0);
        }
        const table = try cb.fromFloat32Shape(table_host, &.{ @intCast(table_rows), @intCast(hidden) });
        defer cb.free(table);
        const indices = try allocator.alloc(CT, layer_count);
        defer allocator.free(indices);
        var made: usize = 0;
        defer for (indices[0..made]) |tensor| cb.free(tensor);
        const index_host = try allocator.alloc(i32, total_rows);
        defer allocator.free(index_host);
        for (0..layer_count) |tap| {
            const base: i32 = @intCast(tap * tap_rows);
            var visual: i32 = 0;
            for (mask, index_host) |is_visual, *out| {
                if (is_visual) {
                    out.* = base + visual;
                    visual += 1;
                } else out.* = base + @as(i32, @intCast(visual_total));
            }
            indices[tap] = (try cb.fromInt32Shape(index_host, &.{@intCast(total_rows)})) orelse return null;
            made += 1;
        }
        const final_narrow = try allocator.alloc(i32, batch);
        defer allocator.free(final_narrow);
        for (final_narrow, final_rows) |*out, row| out.* = @intCast(row);
        const finals = (try cb.fromInt32Shape(final_narrow, &.{@intCast(batch)})) orelse return null;
        defer cb.free(finals);
        const head_ids = try gpt_arch.qwen3RerankerHeadRows(cb);
        const head_rows = (try cb.fromInt32Shape(&head_ids, &.{2})) orelse return null;
        defer cb.free(head_rows);
        const rows: gpt_arch.Qwen3VlDeepstackRows = .{ .table = table, .table_rows = table_rows, .indices = indices };
        const decode_context = gpt_arch.DecodeContext{
            .attention_mode = .full_recompute,
            .total_sequence_len = rows_per_forward,
            .query_sequence_len = rows_per_forward,
            .kv_sequence_len = rows_per_forward,
            .packed_causal = if (starts_ct) |starts| .{ .starts = starts, .prompts = batch, .longest = seq_len } else null,
            .mrope_positions = positions,
            .mrope_positions_device = positions_ct,
            .qwen3vl_visual_mask = mask,
            .qwen3vl_deepstack_embeddings = deepstack,
            .qwen3vl_deepstack_layer_count = layer_count,
            .qwen3vl_deepstack_rows = &rows,
        };
        const Forward = struct {
            allocator: std.mem.Allocator,
            cfg: gpt_arch.Config,
            inputs: gpt_arch.RerankerDeviceInputs,
            batch: usize,
            seq_len: usize,
            decode_context: *const gpt_arch.DecodeContext,

            pub fn run(f: @This(), backend: *ops.ComputeBackend) !CT {
                return gpt_arch.qwen3RerankerHeadLogits(backend, f.allocator, f.cfg, f.inputs, f.batch, f.seq_len, f.decode_context);
            }
        };
        const forward = Forward{
            .allocator = allocator,
            .cfg = self.gpt_config,
            .inputs = .{ .embeddings = embeddings, .final_rows = finals, .head_rows = head_rows, .host_final_rows = final_rows, .host_head_rows = head_ids, .prompts = if (packed_starts != null) batch else 0 },
            .batch = if (packed_starts != null) 1 else batch,
            .seq_len = rows_per_forward,
            .decode_context = &decode_context,
        };
        var replay_inputs: std.ArrayList(CT) = .empty;
        defer replay_inputs.deinit(allocator);
        try replay_inputs.appendSlice(allocator, &.{ embeddings, positions_ct, table });
        try replay_inputs.appendSlice(allocator, indices);
        try replay_inputs.appendSlice(allocator, &.{ finals, head_rows });
        if (starts_ct) |starts| try replay_inputs.append(allocator, starts);
        var hasher = std.hash.Wyhash.init(0x71336d72);
        hasher.update(std.mem.asBytes(&[_]usize{ batch, seq_len, hidden, self.gpt_config.num_hidden_layers, layer_count, visual_total, @backingInt(cb.kind()), total_rows, @intFromBool(packed_starts != null) }));
        var direct = cb.*;
        const logits = if (planned)
            (try plan_mod.runDetachedReplayable(cb.*, multimodalPlans(), hasher.final(), plan_mod.streamedReplayOptions(cb), Forward, forward, .{ .inputs = replay_inputs.items, .host = 0 })) orelse try forward.run(&direct)
        else
            try forward.run(&direct);
        defer cb.free(logits);
        return try gpt_arch.qwen3RerankerScores(cb, allocator, logits, batch);
    }

    /// Whether a batch of prompts on `cb` packs its rows: the CUDA attention
    /// sublayer takes packed causal prompts of this geometry.
    fn packedPromptRows(cb: *const ops.ComputeBackend, cfg: gpt_arch.Config) bool {
        if (comptime !@import("build_options").enable_cuda) return false;
        if (cb.kind() != .cuda) return false;
        return @import("../ops/cuda/cuda_compute.zig").CudaCompute.packedCausalAttentionEnabled(cb, cfg.num_attention_heads, cfg.effectiveKVHeadsForLayer(0), cfg.effectiveHeadDimForLayer(0));
    }

    fn prepareDocument(
        self: *Pipeline,
        query: []const u8,
        document_content: []const u8,
        images: []const []const u8,
    ) !PreparedDocument {
        // The borrowed backend is the single execution-control source. Its
        // owner must retain the hard-cancellation guard through our cleanup.
        try self.cb.checkExecutionControl();
        if (images.len == 0 or images.len > self.config.max_images) {
            return error.ImageLimitExceeded;
        }

        const prompt = try qwen3vl_reranker.renderMultimodalPromptAlloc(
            self.allocator,
            self.config.instruction,
            query,
            document_content,
            images.len,
            self.config.max_prompt_bytes,
        );
        errdefer self.allocator.free(prompt);

        const raw_ids = try self.tokenizer.encode(self.allocator, prompt);
        defer self.allocator.free(raw_ids);
        try self.cb.checkExecutionControl();
        if (raw_ids.len == 0) return error.InvalidRerankerSequence;
        try validateTokenIdsAndPlaceholders(
            raw_ids,
            self.tokenizer.vocabSize(),
            self.gpt_config.image_token_index,
            images.len,
        );

        // Bound smart resize using the final expanded context, then use the
        // actual projected token counts to derive the exact text budget.
        const per_image_context_budget = self.config.max_length / images.len;
        if (per_image_context_budget < self.config.min_merged_tokens_per_image) {
            return error.InputTokenLimitExceeded;
        }
        const per_image_limit = @min(
            self.config.max_merged_tokens_per_image,
            per_image_context_budget,
        );
        var projected = try qwen3vl_projector.encodeProjectedImages(
            self.cb,
            self.allocator,
            self.projector_path,
            images,
            .{
                .max_images = self.config.max_images,
                .min_merged_tokens = self.config.min_merged_tokens_per_image,
                .max_merged_tokens = per_image_limit,
            },
        );
        defer projected.deinit();
        try self.cb.checkExecutionControl();

        const visual_tokens = try sumVisualTokens(projected.tokens_per_image);
        const unexpanded_budget = try placeholderSequenceBudget(
            self.config.max_length,
            visual_tokens,
            images.len,
        );

        const unsigned_ids = try self.allocator.alloc(u32, raw_ids.len);
        defer self.allocator.free(unsigned_ids);
        for (raw_ids, unsigned_ids) |id, *out| out.* = @intCast(id);
        const special_ids = try self.tokenizer.allSpecialTokenIds(self.allocator);
        defer self.allocator.free(special_ids);
        const bounded_ids = try qwen3vl_reranker.truncateForScoring(
            self.allocator,
            unsigned_ids,
            unexpanded_budget,
            special_ids,
            .strict_bounded,
        );
        defer self.allocator.free(bounded_ids);

        const placeholder_ids = try self.allocator.alloc(i32, bounded_ids.len);
        errdefer self.allocator.free(placeholder_ids);
        for (bounded_ids, placeholder_ids) |id, *out| out.* = @intCast(id);
        try validateTokenIdsAndPlaceholders(
            placeholder_ids,
            self.tokenizer.vocabSize(),
            self.gpt_config.image_token_index,
            images.len,
        );

        var prepared = try qwen3vl_projector.prepareExpandedPromptEmbeddings(
            self.cb,
            self.allocator,
            self.gpt_config,
            placeholder_ids,
            projected,
            self.config.max_length,
        );
        errdefer prepared.deinit(self.cb);
        try self.cb.checkExecutionControl();
        const prompt_tokens = prepared.token_ids.len;
        if (prompt_tokens == 0 or prepared.plan.tokenCount() != prompt_tokens or prepared.input_embeddings == null) {
            return error.InvalidPreparedPrompt;
        }
        const hidden: usize = @intCast(self.gpt_config.hidden_size);
        if (prepared.deepstack_layer_count == 0 or
            prepared.deepstack_embeddings.len != visual_tokens * hidden * prepared.deepstack_layer_count)
            return error.InvalidDeepstackContext;
        return .{
            .prompt = prompt,
            .placeholder_ids = placeholder_ids,
            .prepared = prepared,
            .prompt_tokens = prompt_tokens,
            .visual_tokens = visual_tokens,
        };
    }
};

/// One document's prompt, ready for a batched forward.
const PreparedDocument = struct {
    prompt: []u8,
    placeholder_ids: []i32,
    prepared: qwen3vl_projector.PreparedPrompt,
    prompt_tokens: usize,
    visual_tokens: usize,

    fn deinit(self: *PreparedDocument, cb: *const ops.ComputeBackend) void {
        const allocator = self.prepared.allocator;
        allocator.free(self.prompt);
        allocator.free(self.placeholder_ids);
        self.prepared.deinit(cb);
    }
};

/// Plans of the multimodal scoring forward, one per batch shape. A plan
/// keeps only its recorded schedules between forwards, never a request's
/// tensors, so one cache serves every loaded checkpoint.
var multimodal_plans: ?plan_mod.Cache = null;
var multimodal_plans_lock: std.atomic.Mutex = .unlocked;

fn multimodalPlans() *plan_mod.Cache {
    platform.sync.lockYielding(&multimodal_plans_lock);
    defer multimodal_plans_lock.unlock();
    const allocator = if (@import("builtin").single_threaded) std.heap.page_allocator else std.heap.smp_allocator;
    if (multimodal_plans == null) multimodal_plans = .init(allocator, .fromEnv());
    return &multimodal_plans.?;
}

fn validateTokenIdsAndPlaceholders(
    ids: []const i32,
    vocab_size: usize,
    image_token_id: i32,
    expected_images: usize,
) !void {
    if (ids.len == 0 or vocab_size == 0 or image_token_id < 0 or expected_images == 0) {
        return error.InvalidRerankerSequence;
    }
    var placeholders: usize = 0;
    for (ids) |id| {
        if (id < 0 or @as(usize, @intCast(id)) >= vocab_size) {
            return error.InvalidRerankerTokenId;
        }
        if (id == image_token_id) placeholders += 1;
    }
    if (placeholders != expected_images) return error.ImagePlaceholderCountMismatch;
}

fn sumVisualTokens(counts: []const usize) !usize {
    if (counts.len == 0) return error.ImagePlaceholderCountMismatch;
    var total: usize = 0;
    for (counts) |count| {
        if (count == 0) return error.ImageProjectionSizeMismatch;
        total = std.math.add(usize, total, count) catch return error.RequestTooLarge;
    }
    return total;
}

/// Before expansion, one placeholder occupies one token. Reserve the extra
/// `(visual_tokens - placeholders)` rows while retaining the strict assistant
/// suffix and every special marker through the shared truncation policy.
fn placeholderSequenceBudget(
    max_length: usize,
    visual_tokens: usize,
    placeholders: usize,
) !usize {
    if (placeholders == 0 or visual_tokens < placeholders) {
        return error.ImageProjectionSizeMismatch;
    }
    const expansion = visual_tokens - placeholders;
    if (expansion >= max_length) return error.InputTokenLimitExceeded;
    const budget = max_length - expansion;
    const marker_tokens = std.math.mul(usize, placeholders, 3) catch
        return error.InputTokenLimitExceeded;
    const protected_tokens = std.math.add(
        usize,
        qwen3vl_reranker.protected_assistant_suffix_tokens,
        marker_tokens,
    ) catch return error.InputTokenLimitExceeded;
    if (budget < protected_tokens) {
        return error.InputTokenLimitExceeded;
    }
    return budget;
}

test "Qwen3-VL multimodal reranker honors backend cancellation before preparing documents" {
    try built_architectures.skipUnless(.gpt);
    var cb: ops.ComputeBackend = undefined;
    cb.execution_control = .{ .deadline_ns = 0 };
    try std.testing.expectError(error.Timeout, Pipeline.init(std.testing.allocator, &cb, undefined, undefined, "", .{}));
    var pipeline: Pipeline = undefined;
    pipeline.cb = &cb;
    try std.testing.expectError(error.Timeout, pipeline.scoreDocument("query", "document", &.{}));
}

test "Qwen3-VL multimodal reranker reserves exact expanded token budget" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expectEqual(@as(usize, 4), (Config{}).min_merged_tokens_per_image);
    try std.testing.expectEqual(@as(usize, 705), try placeholderSequenceBudget(768, 64, 1));
    try std.testing.expectEqual(@as(usize, 642), try placeholderSequenceBudget(768, 128, 2));
    try std.testing.expectError(error.InputTokenLimitExceeded, placeholderSequenceBudget(64, 64, 1));
    try std.testing.expectError(error.ImageProjectionSizeMismatch, placeholderSequenceBudget(768, 1, 2));
}

test "Qwen3-VL multimodal reranker rejects placeholder drift and invalid ids" {
    try built_architectures.skipUnless(.gpt);
    try validateTokenIdsAndPlaceholders(&.{ 1, 7, 2, 7, 3 }, 10, 7, 2);
    try std.testing.expectError(
        error.ImagePlaceholderCountMismatch,
        validateTokenIdsAndPlaceholders(&.{ 1, 7, 2 }, 10, 7, 2),
    );
    try std.testing.expectError(
        error.InvalidRerankerTokenId,
        validateTokenIdsAndPlaceholders(&.{ 1, 10, 7 }, 10, 7, 1),
    );
}

const built_architectures = @import("../architectures/built.zig");

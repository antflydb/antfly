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

//! Image input for Qwen4 (`qwen4exp`), reusing the Qwen3-VL CLIP-style
//! vision tower and merger in `qwen3vl_projector.zig` (the official external
//! projector GGUF for Qwen4-35B-A3B declares `clip.projector_type =
//! qwen3vl_merger`, the same architecture already qualified there for
//! LightOnOCR3 and plain Qwen3-VL GGUF bundles) and the pure M-RoPE index
//! builder in `qwen3vl_plan.zig`.
//!
//! Only this module's ops-path entry point (`buildPrompt` plus the caller's
//! own use of `encode`, `partialMrope`/`mrope_sections`) is exercised today,
//! through `qwen4 generate --image` and `architectures/qwen4_ops.zig`'s
//! `Sequence.image`. The resident CUDA-graph session
//! (`qwen4_session.zig`/`qwen4_graph.zig`, used by `generate`/chat/server)
//! still rejects image parts; see that file's `prompt()`.

const std = @import("std");
const generation = @import("../pipelines/generation.zig");
const image_mod = @import("../pipelines/image.zig");
const Tokenizer = @import("inference_tokenizer").Tokenizer;
const qwen3vl_projector = @import("qwen3vl_projector.zig");
const qwen3vl_plan = @import("qwen3vl_plan.zig");
const qwen4_session = @import("qwen4_session.zig");
const qwen4_ops = @import("qwen4_ops.zig");
const core = @import("qwen4_graph.zig");
const ops = @import("../ops/ops.zig");
const ComputeBackend = ops.ComputeBackend;
const CT = ops.CT;

/// `qwen4exp.ple.image_token_id` from the Qwen4-35B-A3B GGUF metadata: the
/// placeholder repeated once per merged visual token.
pub const image_token_id: i32 = 248056;
/// `<|vision_start|>` / `<|vision_end|>`, looked up by name in the model's
/// own vocabulary (`tokenizer.ggml.tokens[248053]`/`[248054]`); the GGUF
/// metadata does not carry these as a separate key the way it does for
/// `image_token_id`.
pub const vision_start_id: i32 = 248053;
pub const vision_end_id: i32 = 248054;

/// `clip.vision.patch_size` / `clip.vision.spatial_merge_size` from the
/// official `mmproj-Qwen4-35B-A3B-*.gguf`.
pub const patch_size: usize = 16;
pub const spatial_merge: usize = 2;

/// `qwen4exp.rope.dimension_sections = [11, 11, 10, 0]`: the trailing zero
/// is the official format's unused fourth section (also how Qwen3-VL's own
/// GGUF metadata lists its sections); `ComputeBackend.mrope`/`partialMrope`
/// take exactly three.
pub const mrope_sections: [3]u32 = .{ 11, 11, 10 };
/// `qwen4exp.rope.dimension_count`: only this many of each head's
/// `attention_head_dim` (256, see `qwen4_ops.zig`) dims rotate.
pub const mrope_rotary_dim: usize = 64;
/// `qwen4exp.rope.freq_base`, matching `qwen4_ops.rope_theta`.
pub const rope_theta: f32 = 1.0e7;

/// llama.cpp's default `image_min_pixels`/`image_max_pixels` for this clip
/// arch are effectively unset on the low end (no forced upscale) and capped
/// at 2116 merged tokens by default (4096 is the model's own hard limit);
/// matched here so a resize lands on the same grid as the reference CLI.
pub const limits: qwen3vl_projector.Limits = .{
    .min_merged_tokens = 4,
    .max_merged_tokens = 2116,
    .hard_max_merged_tokens = 4096,
};

/// Geometry of one image under `limits`, computed from its encoded header
/// alone (no backend, no decode): the same smart-resize every caller
/// (prompt construction, encoding, position planning) must agree on.
pub fn imageGeometry(image_bytes: []const u8) !qwen3vl_projector.Geometry {
    const info = try image_mod.inspectEncodedForInference(image_bytes, null);
    return qwen3vl_projector.targetGeometryForLayout(patch_size, spatial_merge, info.width, info.height, limits);
}

pub fn gridFromGeometry(geometry: qwen3vl_projector.Geometry) qwen3vl_plan.VisionGrid {
    return .{ .temporal = 1, .height = @intCast(geometry.grid_y), .width = @intCast(geometry.grid_x) };
}

/// Run the vision tower and merger over one image, on `cb`, loading the
/// projector's own GGUF weights (not the text decoder's). Returns
/// `[tokens, 2048]` host embeddings: `clip.vision.projection_dim` already
/// equals Qwen4's `embedding_length`, so no extra adapter is needed.
pub fn encode(cb: *const ComputeBackend, allocator: std.mem.Allocator, projector_path: []const u8, image_bytes: []const u8) !qwen3vl_projector.ProjectedImages {
    return qwen3vl_projector.encodeProjectedImages(cb, allocator, projector_path, &.{image_bytes}, limits);
}

pub const PromptWithImage = struct {
    /// Token ids, including the expanded `vision_start`/`image_pad`*N/
    /// `vision_end` run, ready for `qwen4_ops.prefill` (as `i64`).
    ids: []i32,
    /// Borrowed from the caller's `generation.Message.image_bytes`.
    image_bytes: []const u8,
    grid: qwen3vl_plan.VisionGrid,
    plan: qwen3vl_plan.RequestPlan,

    pub fn deinit(self: *PromptWithImage, allocator: std.mem.Allocator) void {
        allocator.free(self.ids);
        self.plan.deinit();
    }
};

/// Build a Qwen4 prompt for exactly one image. Mirrors
/// `qwen4_session.prompt()`'s turn structure exactly for pure-text messages
/// (sharing its `appendTextIds` helper and `qwen4_graph` control ids), but
/// splices in the image's expanded placeholder run at its position in
/// `content_parts` instead of folding it into one tokenized string, the same
/// way that function already splices `think_start`/`think_end` around
/// reasoning content. Only a single user-role image is supported; keep this
/// in sync with `qwen4_session.prompt()` if that function's turn structure
/// changes.
pub fn buildPrompt(
    allocator: std.mem.Allocator,
    tokenizer: Tokenizer,
    messages: []const generation.Message,
    effort: qwen4_session.Effort,
    context_limit: usize,
) !PromptWithImage {
    if (messages.len == 0) return error.UnsupportedQwen4Request;
    var ids: std.ArrayList(i32) = .empty;
    errdefer ids.deinit(allocator);
    try ids.append(allocator, core.turn_start);
    const instruction = switch (effort) {
        inline else => |level| "system\nReasoning effort is set to " ++ @tagName(level) ++ ".",
    };
    try qwen4_session.appendTextIds(allocator, tokenizer, &ids, instruction);
    try ids.append(allocator, core.turn_end);

    var found_image_bytes: ?[]const u8 = null;
    var found_grid: qwen3vl_plan.VisionGrid = undefined;

    for (messages) |message| {
        if (message.hasAudio() or message.tool_calls != null or message.tool_call_id != null or message.content_is_null) return error.UnsupportedQwen4Request;
        const role = if (std.mem.eql(u8, message.role, "developer")) "system" else message.role;
        const assistant = std.mem.eql(u8, role, "assistant");
        if (!assistant and !std.mem.eql(u8, role, "user") and !std.mem.eql(u8, role, "system")) return error.UnsupportedQwen4Request;
        try qwen4_session.appendTextIds(allocator, tokenizer, &ids, "\n");
        try ids.append(allocator, core.turn_start);

        if (message.hasImages()) {
            if (assistant) return error.UnsupportedQwen4Request;
            if (found_image_bytes != null) return error.UnsupportedQwen4MultiImageRequest;
            const parts = message.content_parts orelse return error.UnsupportedQwen4Request;
            const image_bytes = message.image_bytes orelse return error.UnsupportedQwen4Request;
            try qwen4_session.appendTextIds(allocator, tokenizer, &ids, role);
            try qwen4_session.appendTextIds(allocator, tokenizer, &ids, "\n");
            for (parts) |part| switch (part) {
                .text => |v| try qwen4_session.appendTextIds(allocator, tokenizer, &ids, v),
                .image => |idx| {
                    if (found_image_bytes != null) return error.UnsupportedQwen4MultiImageRequest;
                    const bytes = image_bytes[idx];
                    const geometry = try imageGeometry(bytes);
                    const grid = gridFromGeometry(geometry);
                    const token_count = geometry.tokenCount();
                    found_image_bytes = bytes;
                    found_grid = grid;
                    try ids.append(allocator, vision_start_id);
                    try ids.appendNTimes(allocator, image_token_id, token_count);
                    try ids.append(allocator, vision_end_id);
                },
                else => return error.UnsupportedQwen4Request,
            };
        } else {
            var content: std.ArrayList(u8) = .empty;
            defer content.deinit(allocator);
            if (message.content_parts) |parts| {
                for (parts) |part| switch (part) {
                    .text => |v| try content.appendSlice(allocator, v),
                    else => return error.UnsupportedQwen4Request,
                };
            } else try content.appendSlice(allocator, message.content);
            if (assistant) {
                try qwen4_session.appendTextIds(allocator, tokenizer, &ids, "assistant\n");
                try ids.append(allocator, core.think_start);
                if (message.reasoning_content) |reasoning| try qwen4_session.appendTextIds(allocator, tokenizer, &ids, try @import("jinja").Eval.trimWhitespace(reasoning));
                try ids.append(allocator, core.think_end);
                try qwen4_session.appendTextIds(allocator, tokenizer, &ids, try @import("jinja").Eval.trimWhitespace(content.items));
            } else {
                const body = try std.mem.concat(allocator, u8, &.{ role, "\n", content.items });
                defer allocator.free(body);
                try qwen4_session.appendTextIds(allocator, tokenizer, &ids, body);
            }
        }
        try ids.append(allocator, core.turn_end);
        if (ids.items.len > context_limit) return error.InferenceInputTokensExceeded;
    }
    try qwen4_session.appendTextIds(allocator, tokenizer, &ids, "\n");
    try ids.append(allocator, core.turn_start);
    try qwen4_session.appendTextIds(allocator, tokenizer, &ids, "assistant\n");
    try ids.append(allocator, core.think_start);
    if (effort == .off) try ids.append(allocator, core.think_end);

    const bytes = found_image_bytes orelse return error.NoImageInRequest;
    const owned_ids = try ids.toOwnedSlice(allocator);
    errdefer allocator.free(owned_ids);

    const modality_ids = try allocator.alloc(u8, owned_ids.len);
    defer allocator.free(modality_ids);
    for (owned_ids, modality_ids) |id, *modality| modality.* = if (id == image_token_id) qwen3vl_plan.image_modality else qwen3vl_plan.text_modality;

    var plan = try qwen3vl_plan.buildRequestPlan(allocator, modality_ids, &.{found_grid}, spatial_merge, .{
        .max_input_tokens = @max(context_limit, owned_ids.len),
        .max_images = 1,
        .max_visual_tokens = limits.hard_max_merged_tokens,
    });
    errdefer plan.deinit();

    return .{ .ids = owned_ids, .image_bytes = bytes, .grid = found_grid, .plan = plan };
}

/// Run the vision tower over `prepared.image_bytes` on `cb` and package the
/// result as a `qwen4_ops.Sequence.ImageOverlay`, ready for
/// `seq.image = try attachImage(...)` before that sequence's one (and only)
/// prefill call. `prepared.plan` must still be the plan `buildPrompt`
/// returned alongside `prepared.ids` (not yet `deinit`ed): this only reads
/// it, so the caller's existing `defer prepared.deinit(allocator)` keeps
/// working unchanged.
pub fn attachImage(
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    projector_path: []const u8,
    prepared: PromptWithImage,
) !qwen4_ops.ImageOverlay {
    if (prepared.plan.visual_spans.len != 1) return error.UnsupportedQwen4MultiImageRequest;
    var projected = try encode(cb, allocator, projector_path, prepared.image_bytes);
    defer projected.deinit();
    const span = prepared.plan.visual_spans[0];
    if (projected.tokens_per_image.len != 1 or projected.tokens_per_image[0] != span.token_count)
        return error.UnsupportedQwen4ImageTokenMismatch;
    const embeddings = try cb.fromFloat32Shape(projected.embeddings, &.{ @intCast(span.token_count), @intCast(projected.hidden_size) });
    errdefer cb.free(embeddings);
    const positions = try allocator.dupe(u32, prepared.plan.mrope_positions);
    errdefer allocator.free(positions);
    return .{
        .grid = .{ prepared.grid.height, prepared.grid.width },
        .span_offset = span.token_offset,
        .span_count = span.token_count,
        .embeddings = embeddings,
        .mrope_positions = positions,
        .prompt_len = prepared.plan.tokenCount(),
        .mrope_position_delta = prepared.plan.mrope_position_delta,
    };
}

/// A tokenizer that encodes one byte per id, so these tests check the
/// placeholder expansion and M-RoPE plan around `appendTextIds`'s calls
/// without a real BPE tokenizer or any checkpoint.
const ByteTokenizer = struct {
    fn tokenizer(self: *ByteTokenizer) Tokenizer {
        return .{ .ptr = self, .vtable = &vtable };
    }
    const vtable = Tokenizer.VTable{
        .encode = encodeBytes,
        .encodeInto = encodeInto,
        .encodeForModel = encodeForModel,
        .encodeGeneration = encodeGeneration,
        .decode = decode,
        .specialTokens = specialTokens,
        .vocabSize = vocabSize,
        .deinit = deinit,
    };
    fn encodeBytes(_: *anyopaque, alloc: std.mem.Allocator, text: []const u8) ![]i32 {
        const ids = try alloc.alloc(i32, text.len);
        for (text, 0..) |ch, i| ids[i] = ch;
        return ids;
    }
    fn encodeInto(ptr: *anyopaque, alloc: std.mem.Allocator, text: []const u8, out: *std.ArrayListUnmanaged(i32)) !void {
        const ids = try encodeBytes(ptr, alloc, text);
        defer alloc.free(ids);
        try out.appendSlice(alloc, ids);
    }
    fn encodeForModel(ptr: *anyopaque, alloc: std.mem.Allocator, text: []const u8, max_length: usize) !@import("inference_tokenizer").EncodeResult {
        return encodeGeneration(ptr, alloc, text, max_length, false);
    }
    fn encodeGeneration(ptr: *anyopaque, alloc: std.mem.Allocator, text: []const u8, _: usize, _: bool) !@import("inference_tokenizer").EncodeResult {
        const raw = try encodeBytes(ptr, alloc, text);
        defer alloc.free(raw);
        const ids = try alloc.dupe(i32, raw);
        const mask = try alloc.alloc(i32, raw.len);
        @memset(mask, 1);
        return .{ .ids = ids, .attention_mask = mask, .allocator = alloc };
    }
    fn decode(_: *anyopaque, alloc: std.mem.Allocator, ids: []const i32) ![]u8 {
        const text = try alloc.alloc(u8, ids.len);
        for (ids, 0..) |id, i| text[i] = @intCast(id);
        return text;
    }
    fn specialTokens(_: *anyopaque) @import("inference_tokenizer").SpecialTokens {
        return .{};
    }
    fn vocabSize(_: *anyopaque) usize {
        return 256;
    }
    fn deinit(_: *anyopaque) void {}
};

test "Qwen4 image geometry matches the default smart-resize bounds" {
    try built_architectures.skipUnless(.qwen4);
    const bytes = @embedFile("../models/testdata/lightonocr3/invoice.png");
    const geometry = try imageGeometry(bytes);
    try std.testing.expect(geometry.grid_x % spatial_merge == 0);
    try std.testing.expect(geometry.grid_y % spatial_merge == 0);
    try std.testing.expectEqual((geometry.grid_x / spatial_merge) * (geometry.grid_y / spatial_merge), geometry.tokenCount());
    // Golden for this exact fixture (1200x360) under this module's default
    // `limits`: no forced upscale (unlike `qwen3vl_projector`'s own LightOnOCR3
    // defaults), capped at 2116 merged tokens. Matches llama.cpp's own
    // `invoice.png` token count within the one-token placement overhead
    // (measured `prompt_n` 449 for a 28-token text-only prompt plus one
    // vision_start/vision_end pair: 449 - 28 - 2 = 419).
    try std.testing.expectEqual(@as(usize, 418), geometry.tokenCount());
}

test "Qwen4 buildPrompt expands one placeholder per merged visual token between vision_start/vision_end" {
    try built_architectures.skipUnless(.qwen4);
    const allocator = std.testing.allocator;
    var byte_tokenizer = ByteTokenizer{};
    const image_bytes = @embedFile("../models/testdata/lightonocr3/invoice.png");
    const parts = [_]generation.Message.ContentPart{ .{ .image = 0 }, .{ .text = "Describe this image." } };
    const messages = [_]generation.Message{.{ .role = "user", .content = "", .image_bytes = &.{image_bytes}, .content_parts = &parts }};
    var prepared = try buildPrompt(allocator, byte_tokenizer.tokenizer(), &messages, .off, 4096);
    defer prepared.deinit(allocator);

    const geometry = try imageGeometry(image_bytes);
    const expected_tokens = geometry.tokenCount();
    try std.testing.expectEqual(@as(usize, 1), prepared.plan.visual_spans.len);
    try std.testing.expectEqual(expected_tokens, prepared.plan.visual_spans[0].token_count);

    // The placeholder run is contiguous and exactly bracketed by vision_start/
    // vision_end, with no other image_token_id ids anywhere in the prompt.
    const span = prepared.plan.visual_spans[0];
    try std.testing.expectEqual(vision_start_id, prepared.ids[span.token_offset - 1]);
    try std.testing.expectEqual(vision_end_id, prepared.ids[span.token_offset + span.token_count]);
    var image_id_count: usize = 0;
    for (prepared.ids) |id| {
        if (id == image_token_id) image_id_count += 1;
    }
    try std.testing.expectEqual(expected_tokens, image_id_count);
    for (prepared.ids[span.token_offset..][0..span.token_count]) |id| try std.testing.expectEqual(image_token_id, id);

    // M-RoPE: the leading text run (preamble/role prefix) shares one position
    // across all three axes, ending at `current_position`. The image's first
    // (0,0) patch carries that same base on all three axes; its next patch
    // along width is one more, on the width axis only.
    try std.testing.expectEqual(@as(u32, 0), prepared.plan.axis(0)[0]);
    try std.testing.expectEqual(@as(u32, 0), prepared.plan.axis(1)[0]);
    try std.testing.expectEqual(@as(u32, 0), prepared.plan.axis(2)[0]);
    const base = prepared.plan.axis(0)[span.token_offset];
    try std.testing.expectEqual(base, prepared.plan.axis(1)[span.token_offset]);
    try std.testing.expectEqual(base, prepared.plan.axis(2)[span.token_offset]);
    const merged_w = geometry.grid_x / spatial_merge;
    if (merged_w > 1) try std.testing.expectEqual(base + 1, prepared.plan.axis(2)[span.token_offset + 1]);
}

const built_architectures = @import("built.zig");

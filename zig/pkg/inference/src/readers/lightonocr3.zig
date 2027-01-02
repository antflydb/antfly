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

//! LightOnOCR-3's trained prompt contract. Do not substitute a generic OCR
//! instruction: transcription is image-only, and grounding is an exact keyword.
const std = @import("std");

/// Per-page OCR completion budget when the caller omits max_tokens.
/// Request and deployment limits remain authoritative.
pub const default_max_tokens: usize = 4096;

pub const repository = "lightonai/LightOnOCR-3-0.8B";
pub const revision = "36d8636925327c671bd8e479c517a004f7566bd9";
pub const pinned_ref = repository ++ ":safetensors@" ++ revision;
pub const repository_4b = "lightonai/LightOnOCR-3-4B";
pub const revision_4b = "b71010f095dc3735de7ee6b9969bff8f8f50b39a";
pub const pinned_ref_4b = repository_4b ++ ":safetensors@" ++ revision_4b;
pub const manifest_json =
    \\{"type":"generator","tasks":["generate","read"],"inputs":["text","image"],"capabilities":["ocr","lightonocr3"]}
;

/// The upstream template includes tool macros unsupported by our Jinja
/// parser. This page-reader subset preserves its image and non-thinking
/// assistant framing exactly, without adding a system instruction.
pub const chat_template =
    "{% for message in messages %}" ++
    "{{ '<|im_start|>' + message['role'] + '\\n' }}" ++
    "{% if message['content'] is string %}{{ message['content'] }}" ++
    "{% else %}{% for item in message['content'] %}" ++
    "{% if item['type'] == 'image' %}{{ '<|vision_start|><|image_pad|><|vision_end|>' }}" ++
    "{% elif item['type'] == 'text' %}{{ item['text'] }}{% endif %}" ++
    "{% endfor %}{% endif %}{{ '<|im_end|>\\n' }}{% endfor %}" ++
    "{{ '<|im_start|>assistant\\n<think>\\n\\n</think>\\n\\n' }}";

pub fn isHubSource(owner: []const u8, name: []const u8, format: []const u8) bool {
    return std.mem.eql(u8, owner, "lightonai") and (std.mem.eql(u8, name, "LightOnOCR-3-0.8B") or std.mem.eql(u8, name, "LightOnOCR-3-4B")) and
        (std.mem.eql(u8, format, "auto") or std.mem.eql(u8, format, "safetensors"));
}

/// Weights used together by one complete dense image-page forward. Other
/// checkpoint entries (e.g. draft heads, unused blocks or alternative
/// attention implementations) do not contribute to the PAGE's minimum.
pub const PageWeight = enum { host, shared_matrix };

fn named(value: []const u8, comptime names: []const []const u8) bool {
    inline for (names) |name| if (std.mem.eql(u8, value, name)) return true;
    return false;
}

const BlockWeight = struct {
    index: usize,
    name: []const u8,

    fn parse(value: []const u8, prefix: []const u8, count: usize) ?BlockWeight {
        if (!std.mem.startsWith(u8, value, prefix)) return null;
        const suffix = value[prefix.len..];
        const dot = std.mem.indexOfScalar(u8, suffix, '.') orelse return null;
        if (dot == 0 or (dot > 1 and suffix[0] == '0')) return null;
        for (suffix[0..dot]) |c| if (!std.ascii.isDigit(c)) return null;
        const index = std.fmt.parseInt(usize, suffix[0..dot], 10) catch return null;
        if (index >= count) return null;
        return .{ .index = index, .name = suffix[dot + 1 ..] };
    }
};

pub fn pageWeight(cfg: @import("../models/gpt.zig").Config, name: []const u8) ?PageWeight {
    // The tied vocabulary projection also supplies CPU and device token gathers.
    if (std.mem.eql(u8, name, "model.language_model.embed_tokens.weight")) return if (cfg.weight_tying) .shared_matrix else .host;
    if (std.mem.eql(u8, name, "model.visual.pos_embed.weight")) return .shared_matrix;
    if (named(name, &.{ "model.language_model.norm.weight", "model.visual.patch_embed.proj.weight", "model.visual.patch_embed.proj.bias" })) return .host;
    if (BlockWeight.parse(name, "model.language_model.layers.", cfg.num_hidden_layers)) |layer| {
        if (named(layer.name, &.{ "input_layernorm.weight", "post_attention_layernorm.weight" })) return .host;
        if (named(layer.name, &.{ "mlp.up_proj.weight", "mlp.gate_proj.weight", "mlp.down_proj.weight" })) return .shared_matrix;
        if (cfg.layerUsesQwen35LinearAttention(layer.index)) {
            if (named(layer.name, &.{ "linear_attn.A_log", "linear_attn.dt_bias", "linear_attn.conv1d.weight", "linear_attn.norm.weight" })) return .host;
            if (named(layer.name, &.{ "linear_attn.in_proj_a.weight", "linear_attn.in_proj_b.weight", "linear_attn.in_proj_qkv.weight", "linear_attn.in_proj_z.weight", "linear_attn.out_proj.weight" })) return .shared_matrix;
        } else {
            if (named(layer.name, &.{ "self_attn.q_norm.weight", "self_attn.k_norm.weight" })) return .host;
            if (named(layer.name, &.{ "self_attn.q_proj.weight", "self_attn.k_proj.weight", "self_attn.v_proj.weight", "self_attn.o_proj.weight" })) return .shared_matrix;
        }
    }
    const dot = std.mem.lastIndexOfScalar(u8, name, '.') orelse return null;
    const is_weight = std.mem.eql(u8, name[dot + 1 ..], "weight");
    if (!is_weight and !std.mem.eql(u8, name[dot + 1 ..], "bias")) return null;
    const module = name[0..dot];
    if (std.mem.eql(u8, module, "model.visual.merger.norm")) return .host;
    if (named(module, &.{ "model.visual.merger.linear_fc1", "model.visual.merger.linear_fc2" })) return if (is_weight) .shared_matrix else .host;
    if (BlockWeight.parse(module, "model.visual.blocks.", cfg.vision_num_hidden_layers)) |layer| {
        if (named(layer.name, &.{ "norm1", "norm2" })) return .host;
        if (named(layer.name, &.{ "attn.qkv", "attn.proj", "mlp.linear_fc1", "mlp.linear_fc2" })) return if (is_weight) .shared_matrix else .host;
    }
    return null;
}

test "image-page working set follows active decoder and projector blocks" {
    try built_architectures.skipUnless(.gpt);
    const cfg = try @import("../models/gpt.zig").parseConfig(std.testing.allocator, @embedFile("../models/testdata/lightonocr3/config-4b.json"));
    try std.testing.expectEqual(PageWeight.shared_matrix, pageWeight(cfg, "model.language_model.embed_tokens.weight").?);
    var untied = cfg;
    untied.weight_tying = false;
    try std.testing.expectEqual(PageWeight.host, pageWeight(untied, "model.language_model.embed_tokens.weight").?);
    try std.testing.expectEqual(PageWeight.shared_matrix, pageWeight(cfg, "model.language_model.layers.0.mlp.gate_proj.weight").?);
    try std.testing.expectEqual(PageWeight.shared_matrix, pageWeight(cfg, "model.language_model.layers.0.linear_attn.in_proj_b.weight").?);
    try std.testing.expectEqual(PageWeight.shared_matrix, pageWeight(cfg, "model.language_model.layers.3.self_attn.q_proj.weight").?);
    try std.testing.expectEqual(PageWeight.host, pageWeight(cfg, "model.visual.blocks.23.attn.proj.bias").?);
    try std.testing.expectEqual(PageWeight.shared_matrix, pageWeight(cfg, "model.visual.blocks.23.attn.proj.weight").?);
    try std.testing.expectEqual(PageWeight.shared_matrix, pageWeight(cfg, "model.visual.merger.linear_fc2.weight").?);
    try std.testing.expectEqual(PageWeight.host, pageWeight(cfg, "model.visual.merger.linear_fc2.bias").?);
    try std.testing.expectEqual(PageWeight.host, pageWeight(cfg, "model.visual.blocks.23.norm2.weight").?);
    try std.testing.expectEqual(PageWeight.shared_matrix, pageWeight(cfg, "model.visual.pos_embed.weight").?);
    for ([_][]const u8{
        "model.language_model.layers.00.linear_attn.in_proj_b.weight",  "model.language_model.layers.0.self_attn.q_proj.weight",
        "model.language_model.layers.3.linear_attn.in_proj_qkv.weight", "model.language_model.layers.32.mlp.gate_proj.weight",
        "model.visual.blocks.24.attn.proj.weight",                      "model.visual.deepstack.0.mlp.linear_fc1.weight",
        "draft.lm_head.weight",
    }) |unused| try std.testing.expect(pageWeight(cfg, unused) == null);
}

pub fn resolvePrompt(prompt: ?[]const u8) ![]const u8 {
    const value = std.mem.trim(u8, prompt orelse "", " \t\r\n");
    if (value.len == 0) return "";
    if (std.mem.eql(u8, value, "grounding")) return "grounding";
    return error.InvalidLightOnOcrPrompt;
}

test "LightOnOCR3 uses image-only transcription and the trained grounding prompt" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expectEqualStrings("", try resolvePrompt(null));
    try std.testing.expectEqualStrings("", try resolvePrompt(" \n\t"));
    try std.testing.expectEqualStrings("grounding", try resolvePrompt("grounding"));
    try std.testing.expectError(error.InvalidLightOnOcrPrompt, resolvePrompt("Transcribe this page."));
}

test "LightOnOCR3 installs its reader profile only for the canonical integrated checkpoint" {
    try built_architectures.skipUnless(.gpt);
    try std.testing.expect(isHubSource("lightonai", "LightOnOCR-3-0.8B", "auto"));
    try std.testing.expect(isHubSource("lightonai", "LightOnOCR-3-0.8B", "safetensors"));
    try std.testing.expect(!isHubSource("other", "LightOnOCR-3-0.8B", "safetensors"));
    try std.testing.expect(isHubSource("lightonai", "LightOnOCR-3-4B", "safetensors"));
    try std.testing.expect(!isHubSource("lightonai", "LightOnOCR-3-0.8B", "gguf"));
}

const built_architectures = @import("../architectures/built.zig");

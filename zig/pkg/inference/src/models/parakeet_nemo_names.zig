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

//! Tensor names of NVIDIA's Parakeet GGUF exports (`parakeet-*.q8_0.gguf`,
//! NeMo module names) mapped to the Hugging Face `transformers` names the
//! Parakeet architecture reads. The tensors themselves agree: the exports
//! keep PyTorch's memory layout, and the converter only renamed modules.

const std = @import("std");

/// `[nemo, transformers]` substrings, applied once each, in order.
const rules = [_][2][]const u8{
    .{ "encoder.pre_encode.conv.", "encoder.subsampling.layers." },
    .{ "encoder.pre_encode.out.", "encoder.subsampling.linear." },
    .{ ".self_attn.linear_q.", ".self_attn.q_proj." },
    .{ ".self_attn.linear_k.", ".self_attn.k_proj." },
    .{ ".self_attn.linear_v.", ".self_attn.v_proj." },
    .{ ".self_attn.linear_out.", ".self_attn.o_proj." },
    .{ ".self_attn.linear_pos.", ".self_attn.relative_k_proj." },
    .{ ".self_attn.pos_bias_u", ".self_attn.bias_u" },
    .{ ".self_attn.pos_bias_v", ".self_attn.bias_v" },
    .{ ".conv.batch_norm.", ".conv.norm." },
    .{ "decoder.prediction.embed.", "decoder.embedding." },
    .{ "joint.pred.", "decoder.decoder_projector." },
    .{ "joint.enc.", "encoder_projector." },
    .{ "joint.joint_net.2.", "joint.head." },
    .{ "decoder.decoder_layers.0.", "ctc_head." },
};

const lstm_nemo = "decoder.prediction.dec_rnn.lstm.";
const lstm_hf = "decoder.lstm.";

/// Whether `contains` sees a NeMo-named export.
pub fn isNemoExport(context: anytype, comptime contains: fn (@TypeOf(context), []const u8) bool) bool {
    return contains(context, "encoder.pre_encode.out.weight");
}

/// Tensors of the export the architecture does not read: the mel
/// filterbank and the sinusoidal position table are recomputed.
pub fn unused(nemo_name: []const u8) bool {
    return std.mem.startsWith(u8, nemo_name, "preprocessor.") or std.mem.startsWith(u8, nemo_name, "encoder.pos_enc.");
}

fn replace(buf: []u8, name: []const u8, from: []const u8, to: []const u8) ?[]const u8 {
    const at = std.mem.indexOf(u8, name, from) orelse return null;
    return std.fmt.bufPrint(buf, "{s}{s}{s}", .{ name[0..at], to, name[at + from.len ..] }) catch null;
}

/// The `transformers` name of an export tensor.
pub fn toModel(buf: []u8, nemo_name: []const u8) ?[]const u8 {
    // decoder.prediction.dec_rnn.lstm.ih_l0.weight -> decoder.lstm.weight_ih_l0
    if (std.mem.startsWith(u8, nemo_name, lstm_nemo)) {
        const rest = nemo_name[lstm_nemo.len..];
        const dot = std.mem.indexOfScalar(u8, rest, '.') orelse return null;
        return std.fmt.bufPrint(buf, "{s}{s}_{s}", .{ lstm_hf, rest[dot + 1 ..], rest[0..dot] }) catch null;
    }
    for (rules) |rule| if (replace(buf, nemo_name, rule[0], rule[1])) |out| return out;
    return null;
}

/// The export name of a `transformers` tensor, or null when it is the same.
pub fn toStore(buf: []u8, model_name: []const u8) ?[]const u8 {
    // decoder.lstm.weight_ih_l0 -> decoder.prediction.dec_rnn.lstm.ih_l0.weight
    if (std.mem.startsWith(u8, model_name, lstm_hf)) {
        const rest = model_name[lstm_hf.len..];
        const underscore = std.mem.indexOfScalar(u8, rest, '_') orelse return null;
        return std.fmt.bufPrint(buf, "{s}{s}.{s}", .{ lstm_nemo, rest[underscore + 1 ..], rest[0..underscore] }) catch null;
    }
    for (rules) |rule| if (replace(buf, model_name, rule[1], rule[0])) |out| return out;
    return null;
}

test "parakeet NeMo export names round-trip to transformers names" {
    try built_architectures.skipUnless(.parakeet);
    const cases = [_][2][]const u8{
        .{ "encoder.pre_encode.conv.0.weight", "encoder.subsampling.layers.0.weight" },
        .{ "encoder.pre_encode.out.bias", "encoder.subsampling.linear.bias" },
        .{ "encoder.layers.7.self_attn.linear_pos.weight", "encoder.layers.7.self_attn.relative_k_proj.weight" },
        .{ "encoder.layers.7.self_attn.pos_bias_u", "encoder.layers.7.self_attn.bias_u" },
        .{ "encoder.layers.7.conv.batch_norm.running_var", "encoder.layers.7.conv.norm.running_var" },
        .{ "decoder.prediction.dec_rnn.lstm.hh_l1.bias", "decoder.lstm.bias_hh_l1" },
        .{ "decoder.prediction.dec_rnn.lstm.ih_l0.weight", "decoder.lstm.weight_ih_l0" },
        .{ "joint.joint_net.2.weight", "joint.head.weight" },
        .{ "joint.enc.bias", "encoder_projector.bias" },
    };
    var a: [256]u8 = undefined;
    var b: [256]u8 = undefined;
    for (cases) |case| {
        try std.testing.expectEqualStrings(case[1], toModel(&a, case[0]).?);
        try std.testing.expectEqualStrings(case[0], toStore(&b, case[1]).?);
    }
    try std.testing.expect(toStore(&b, "encoder.layers.0.norm_out.weight") == null);
    try std.testing.expect(unused("encoder.pos_enc.pe"));
}

const built_architectures = @import("../architectures/built.zig");

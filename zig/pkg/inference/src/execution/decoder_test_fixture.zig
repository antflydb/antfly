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

//! A one-layer Qwen3-shaped F32 decoder in a native weight store, for tests
//! of decoder execution (prompt lookup, KV paging) that need real weights.

const std = @import("std");
const ml = @import("ml");
const gpt = @import("../architectures/gpt.zig");
const Native = @import("../ops/native_compute.zig");
const Tensor = @import("../backends/tensor.zig").Tensor;

pub const Model = struct {
    data: Native.WeightStore,

    pub fn init(allocator: std.mem.Allocator) !Model {
        var result = Model{ .data = .{ .allocator = allocator, .resident_weights = .empty, .lazy_weights = .empty } };
        errdefer result.data.deinitOwned();
        const Spec = struct { name: []const u8, shape: []const i64, norm: bool = false };
        const specs = [_]Spec{
            .{ .name = "model.embed_tokens.weight", .shape = &.{ 16, 8 } },
            .{ .name = "model.norm.weight", .shape = &.{8}, .norm = true },
            .{ .name = "lm_head.weight", .shape = &.{ 16, 8 } },
            .{ .name = "model.layers.0.input_layernorm.weight", .shape = &.{8}, .norm = true },
            .{ .name = "model.layers.0.post_attention_layernorm.weight", .shape = &.{8}, .norm = true },
            .{ .name = "model.layers.0.self_attn.q_norm.weight", .shape = &.{4}, .norm = true },
            .{ .name = "model.layers.0.self_attn.k_norm.weight", .shape = &.{4}, .norm = true },
            .{ .name = "model.layers.0.self_attn.q_proj.weight", .shape = &.{ 8, 8 } },
            .{ .name = "model.layers.0.self_attn.k_proj.weight", .shape = &.{ 4, 8 } },
            .{ .name = "model.layers.0.self_attn.v_proj.weight", .shape = &.{ 4, 8 } },
            .{ .name = "model.layers.0.self_attn.o_proj.weight", .shape = &.{ 8, 8 } },
            .{ .name = "model.layers.0.mlp.gate_proj.weight", .shape = &.{ 16, 8 } },
            .{ .name = "model.layers.0.mlp.up_proj.weight", .shape = &.{ 16, 8 } },
            .{ .name = "model.layers.0.mlp.down_proj.weight", .shape = &.{ 8, 16 } },
        };
        for (specs, 0..) |spec, seed| {
            const shape = ml.graph.Shape.init(.f32, spec.shape);
            const values = try allocator.alloc(f32, @intCast(shape.numElements().?));
            defer allocator.free(values);
            for (values, 0..) |*value, index| value.* = if (spec.norm) 1.0 else @as(f32, @floatFromInt(@as(i32, @intCast((index * 7 + seed * 3) % 29)) - 14)) / 41;
            const name = try allocator.dupe(u8, spec.name);
            errdefer allocator.free(name);
            var tensor = try Tensor.initFloat32(allocator, name, spec.shape, values);
            errdefer tensor.deinit();
            try result.data.resident_weights.put(allocator, name, .{ .tensor = tensor });
        }
        return result;
    }

    pub fn config() gpt.Config {
        return .{ .family = .qwen3, .hidden_size = 8, .vocab_size = 16, .num_hidden_layers = 1, .num_attention_heads = 2, .num_key_value_heads = 1, .intermediate_size = 16, .norm_type = .rms_norm, .norm_eps = 1e-6, .position_encoding = .rope, .activation = .silu, .rope_theta = 10000 };
    }
};

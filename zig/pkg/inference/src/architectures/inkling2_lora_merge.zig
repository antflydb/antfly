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

//! A PEFT LoRA adapter for Inkling 2 (`adapter_config.json` and
//! `adapter_model.safetensors`, F32 factors on the attention projections
//! `q_proj`, `k_proj`, `v_proj`, `o_proj` and on `lm_head`) merged into the
//! BF16 base weights as the ops forward uploads them: each targeted row
//! becomes `bf16(w + scale * B A)`, `scale = lora_alpha / r`, rounded to
//! nearest even. The served forward is then the base forward on merged
//! weights, with no per-step adapter work.

const std = @import("std");
const st = @import("../models/safetensors.zig");
const checkpoint = @import("inkling2_checkpoint.zig");
const layout = @import("inkling2_attention_weights.zig");
const files = @import("../util/c_file.zig");

pub const Config = struct {
    base_model_name_or_path: []const u8 = "",
    peft_type: []const u8,
    task_type: []const u8,
    inference_mode: bool = true,
    r: u32,
    lora_alpha: f32,
    lora_dropout: f32 = 0,
    bias: []const u8,
    target_modules: []const []const u8,

    fn validate(cfg: Config) !void {
        if (!std.mem.eql(u8, cfg.peft_type, "LORA") or !std.mem.eql(u8, cfg.task_type, "CAUSAL_LM") or !std.mem.eql(u8, cfg.bias, "none") or
            cfg.r == 0 or !std.math.isFinite(cfg.lora_alpha) or cfg.lora_alpha <= 0 or cfg.target_modules.len == 0 or
            cfg.target_modules.len > layout.adapter_count) return error.InvalidAdapterConfig;
    }
};

pub const Adapter = struct {
    arena: std.heap.ArenaAllocator,
    config: Config,
    reader: st.MMapReader,
    scale: f32,

    pub fn open(allocator: std.mem.Allocator, config_path: []const u8, weights_path: []const u8) !Adapter {
        var arena = std.heap.ArenaAllocator.init(allocator);
        errdefer arena.deinit();
        const json = try files.readFileMax(arena.allocator(), config_path, 1024 * 1024);
        const config = (try std.json.parseFromSlice(Config, arena.allocator(), json, .{ .ignore_unknown_fields = true })).value;
        try config.validate();
        var reader = try st.MMapReader.openFileAbsolute(allocator, weights_path);
        errdefer reader.deinit();
        try st.validateReader(allocator, &reader);
        if (reader.header.tensors.count() != config.target_modules.len * 2) return error.InvalidAdapterConfig;
        return .{ .arena = arena, .config = config, .reader = reader, .scale = config.lora_alpha / @as(f32, @floatFromInt(config.r)) };
    }

    pub fn deinit(self: *Adapter) void {
        self.reader.deinit();
        self.arena.deinit();
    }

    const Pair = struct { a: []const u8, b: []const u8, input: usize, output: usize };

    fn factor(self: *const Adapter, name: []const u8, shape: [2]usize) ![]const u8 {
        const meta = self.reader.header.tensors.get(name) orelse return error.MissingAdapterFactor;
        if (meta.dtype != .f32 or meta.shape.len != 2 or meta.shape[0] != shape[0] or meta.shape[1] != shape[1]) return error.InvalidAdapterShape;
        const raw = try self.reader.rawTensorBytes(name);
        for (0..raw.len / 4) |i| {
            if (!std.math.isFinite(readF32(raw, i))) return error.NonFiniteTrainingWeights;
        }
        return raw;
    }

    /// The factors of adapter projection `index` (`layout.adapterProjection`),
    /// or null when the adapter does not target it.
    fn pair(self: *Adapter, text: checkpoint.TextConfig, index: usize) !?Pair {
        const spec = try layout.adapterProjection(self.arena.allocator(), text, index);
        for (self.config.target_modules) |module| {
            if (std.mem.eql(u8, spec.module, module)) break;
        } else return null;
        const a_name = try std.fmt.allocPrint(self.arena.allocator(), "base_model.model.{s}.lora_A.weight", .{spec.module});
        const b_name = try std.fmt.allocPrint(self.arena.allocator(), "base_model.model.{s}.lora_B.weight", .{spec.module});
        return .{
            .a = try self.factor(a_name, .{ self.config.r, spec.input }),
            .b = try self.factor(b_name, .{ spec.output, self.config.r }),
            .input = spec.input,
            .output = spec.output,
        };
    }

    /// Projections the adapter targets: every one must be merged once.
    pub fn targetCount(self: *const Adapter) usize {
        return self.config.target_modules.len;
    }

    /// Merge layer `layer`'s factors for `weight` (q, k, v or out) into
    /// `rows`, its BF16 `[output, input]` rows. Returns whether it merged.
    pub fn mergeLayer(self: *Adapter, text: checkpoint.TextConfig, layer: usize, weight: layout.Weight, rows: []u8) !bool {
        const slot = std.mem.indexOfScalar(layout.Weight, &layout.lora_projection_weights, weight) orelse return error.InvalidAdapterShape;
        return self.mergeIndex(text, layer * layout.lora_projection_weights.len + slot, rows);
    }

    /// Merge `lm_head` into the unembedding's first `unpadded_vocab_size`
    /// rows.
    pub fn mergeHead(self: *Adapter, text: checkpoint.TextConfig, rows: []u8) !bool {
        return self.mergeIndex(text, layout.adapter_count - 1, rows);
    }

    fn mergeIndex(self: *Adapter, text: checkpoint.TextConfig, index: usize, rows: []u8) !bool {
        const p = (try self.pair(text, index)) orelse return false;
        if (rows.len < p.output * p.input * 2) return error.InvalidAdapterShape;
        mergeRows(rows, p.a, p.b, self.config.r, p.input, p.output, self.scale);
        return true;
    }
};

fn readF32(bytes: []const u8, i: usize) f32 {
    return @bitCast(std.mem.readInt(u32, bytes[4 * i ..][0..4], .little));
}

fn bf16ToF32(bits: u16) f32 {
    return @bitCast(@as(u32, bits) << 16);
}

/// Round to nearest even; NaN stays NaN.
fn f32ToBf16(value: f32) u16 {
    const bits: u32 = @bitCast(value);
    if (std.math.isNan(value)) return @intCast((bits >> 16) | 0x40);
    const rounding: u32 = 0x7fff + ((bits >> 16) & 1);
    return @intCast((bits +% rounding) >> 16);
}

/// `w[o][i] = bf16(w[o][i] + scale * sum_k b[o][k] a[k][i])`: `w` BF16
/// `[output, input]`, `a` F32 `[rank, input]`, `b` F32 `[output, rank]`.
pub fn mergeRows(w: []u8, a: []const u8, b: []const u8, rank: usize, input: usize, output: usize, scale: f32) void {
    var row: [8192]f32 = undefined;
    std.debug.assert(input <= row.len);
    for (0..output) |o| {
        @memset(row[0..input], 0);
        for (0..rank) |k| {
            const coefficient = readF32(b, o * rank + k);
            if (coefficient == 0) continue;
            for (0..input) |i| row[i] += coefficient * readF32(a, k * input + i);
        }
        for (0..input) |i| {
            const at = (o * input + i) * 2;
            const base = bf16ToF32(std.mem.readInt(u16, w[at..][0..2], .little));
            std.mem.writeInt(u16, w[at..][0..2], f32ToBf16(base + scale * row[i]), .little);
        }
    }
}

test "a merged row is the base plus the scaled low-rank product, rounded to BF16" {
    // rank 2, input 3, output 2.
    var w: [12]u8 = undefined;
    const base = [_]f32{ 1, 2, 3, -1, 0.5, 0 };
    for (base, 0..) |v, i| std.mem.writeInt(u16, w[i * 2 ..][0..2], f32ToBf16(v), .little);
    var a: [24]u8 = undefined;
    for ([_]f32{ 1, 0, 2, 0, 1, 1 }, 0..) |v, i| std.mem.writeInt(u32, a[i * 4 ..][0..4], @bitCast(v), .little);
    var b: [16]u8 = undefined;
    for ([_]f32{ 0.5, 0, 1, -1 }, 0..) |v, i| std.mem.writeInt(u32, b[i * 4 ..][0..4], @bitCast(v), .little);
    mergeRows(&w, &a, &b, 2, 3, 2, 2);
    // delta row 0 = 0.5 * a0 = (0.5, 0, 1); row 1 = a0 - a1 = (1, -1, 1); times 2.
    const expected = [_]f32{ 2, 2, 5, 1, -1.5, 2 };
    for (expected, 0..) |v, i| try std.testing.expectEqual(v, bf16ToF32(std.mem.readInt(u16, w[i * 2 ..][0..2], .little)));
}

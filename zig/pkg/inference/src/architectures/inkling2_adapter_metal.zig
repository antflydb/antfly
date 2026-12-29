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

const std = @import("std");
const st = @import("../models/safetensors.zig");
const tape = @import("../finetune/sequence_metal_tape.zig");
const layout = @import("inkling2_attention_weights.zig");
const files = @import("../util/c_file.zig");

pub const Factors = struct {
    a: tape.Tensor,
    b: tape.Tensor,
    scale: f32,

    pub fn scratchElements(f: *const Factors, input: usize, rows: u32) !usize {
        const rank = f.a.elemCount() / input;
        return std.math.mul(usize, rows, rank + f.b.elemCount() / rank);
    }

    pub fn apply(f: *const Factors, rt: *tape.Runtime, x: *const tape.Tensor, w: *const tape.Tensor, y: *tape.Tensor, rows: u32, logical_rows: u32, cap: f32, scratch: ?*const tape.Tensor) !void {
        var t = tape.Tape.init(rt, false);
        defer t.deinit();
        try t.applyAdapter(x, w, &f.a, &f.b, y, rows, logical_rows, f.scale, cap, y.dtype == .i16, scratch);
    }
    pub fn deinit(f: *Factors) void {
        f.b.deinit();
        f.a.deinit();
    }
    pub fn bytes(f: *const Factors) usize {
        return (f.a.allocatedDeviceBytes() orelse f.a.deviceByteLen()) + (f.b.allocatedDeviceBytes() orelse f.b.deviceByteLen());
    }
};

pub fn factor(reader: *const st.MMapReader, name: []const u8, shape: [2]usize) ![]const u8 {
    const meta = reader.header.tensors.get(name) orelse return error.MissingAdapterFactor;
    if (meta.dtype != .f32 or meta.shape.len != 2 or meta.shape[0] != shape[0] or meta.shape[1] != shape[1]) return error.InvalidAdapterShape;
    const raw = try reader.rawTensorBytes(name);
    for (0..raw.len / 4) |i| {
        const v: f32 = @bitCast(std.mem.readInt(u32, raw[4 * i ..][0..4], .little));
        if (!std.math.isFinite(v)) return error.NonFiniteTrainingWeights;
    }
    return raw;
}

pub const Config = struct {
    base_model_name_or_path: []const u8,
    peft_type: []const u8,
    task_type: []const u8,
    inference_mode: bool,
    r: u32,
    lora_alpha: f32,
    lora_dropout: f32,
    bias: []const u8,
    target_modules: []const []const u8,

    pub fn validate(cfg: Config) !void {
        return cfg.validateWithLimit(layout.adapter_count);
    }

    pub fn validateWithLimit(cfg: Config, limit: usize) !void {
        if (!std.mem.eql(u8, cfg.peft_type, "LORA") or !std.mem.eql(u8, cfg.task_type, "CAUSAL_LM") or !std.mem.eql(u8, cfg.bias, "none") or cfg.r == 0 or !std.math.isFinite(cfg.lora_alpha) or cfg.lora_alpha <= 0 or cfg.target_modules.len == 0 or cfg.target_modules.len > limit) return error.InvalidAdapterConfig;
    }
};

fn upload(a: std.mem.Allocator, rt: *tape.Runtime, raw: []const u8) !tape.Tensor {
    var v = try tape.Tensor.deviceAllocateTyped(a, rt, .f32, .shared, &.{std.math.cast(i32, raw.len / 4) orelse return error.InvalidAdapterShape});
    errdefer v.deinit();
    try v.uploadBytes(raw);
    return v;
}

pub const PairBytes = struct { a: []const u8, b: []const u8 };

pub fn readPair(a: std.mem.Allocator, reader: *const st.MMapReader, cfg: Config, spec: layout.AdapterProjection) !?PairBytes {
    for (cfg.target_modules) |module| {
        if (std.mem.eql(u8, spec.module, module)) break;
    } else return null;
    const prefix = try std.fmt.allocPrint(a, "base_model.model.{s}.lora_", .{spec.module});
    defer a.free(prefix);
    const aname = try std.mem.concat(a, u8, &.{ prefix, "A.weight" });
    defer a.free(aname);
    const bname = try std.mem.concat(a, u8, &.{ prefix, "B.weight" });
    defer a.free(bname);
    return .{ .a = try factor(reader, aname, .{ cfg.r, spec.input }), .b = try factor(reader, bname, .{ spec.output, cfg.r }) };
}

pub fn attach(a: std.mem.Allocator, decoder: anytype, path: []const u8) !void {
    const config = try std.fs.path.join(a, &.{ path, "adapter_config.json" });
    defer a.free(config);
    const weights = try std.fs.path.join(a, &.{ path, "adapter_model.safetensors" });
    defer a.free(weights);
    try attachFiles(a, decoder, config, weights);
}

pub fn attachFiles(a: std.mem.Allocator, decoder: anytype, config: []const u8, weight_path: []const u8) !void {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const json = try files.readFileMax(scratch, config, 1024 * 1024);
    const cfg = (try std.json.parseFromSlice(Config, scratch, json, .{})).value;
    try cfg.validate();
    var reader = try st.MMapReader.openFileAbsolute(a, weight_path);
    defer reader.deinit();
    try st.validateReader(a, &reader);
    if (reader.header.tensors.count() != cfg.target_modules.len * 2) return error.InvalidAdapterConfig;
    var staged: [layout.adapter_count]?Factors = @splat(null);
    defer for (&staged) |*slot| {
        if (slot.*) |*f| f.deinit();
    };
    var loaded: usize = 0;
    for (&staged, 0..) |*slot, index| {
        const spec = try layout.adapterProjection(scratch, decoder.text, index);
        const pair = (try readPair(scratch, &reader, cfg, spec)) orelse continue;
        var fa = try upload(a, decoder.runtime, pair.a);
        errdefer fa.deinit();
        slot.* = .{ .a = fa, .b = try upload(a, decoder.runtime, pair.b), .scale = cfg.lora_alpha / @as(f32, @floatFromInt(cfg.r)) };
        loaded += 1;
    }
    if (loaded != cfg.target_modules.len) return error.InvalidAdapterConfig;
    for (&staged, 0..) |*slot, index| {
        const dest = if (index == layout.adapter_count - 1) &decoder.endpoints.adapter else &decoder.layers[index / 4].attention.adapters[index % 4];
        if (dest.*) |*old| old.deinit();
        dest.* = slot.*;
        slot.* = null;
    }
    decoder.useAdapterNumerics();
}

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

//! Perplexity Decider v1.2 decision checkpoints.
//!
//! A Decider directory is an ordinary Qwen3.5 text checkpoint plus three
//! sidecars: `decision_config.json` (label codes, option token ids,
//! temperature), `joint_config.json` (the inline-marker protocol) and
//! `readout.safetensors` (`weight`: [255, hidden], no bias). One forward pass
//! over a state's joint prompt produces the backbone's final hidden state at
//! each of its Q inline markers; the readout maps every marker row to 255
//! option logits, and a softmax over the first `n` logits (scaled by
//! `temperature`) gives that question's option distribution. Nothing is
//! generated.
//!
//! Session contract (`ArchSession.decider_head != null`): inputs `input_ids`
//! and `attention_mask` ([B, T] i64, RIGHT padded) plus `readout_index`
//! ([B, Q] i64, the row-local marker indices); output `logits` ([B*Q, 255]
//! f32). Right padding with explicit positions 0..len-1 is exactly the
//! reference's left-padded `position_ids = cumsum(mask) - 1` layout.

const std = @import("std");
const safetensors = @import("safetensors.zig");
const tensor_mod = @import("../backends/tensor.zig");
const c_file = @import("../util/c_file.zig");

/// Opt-in host-resident NF4 projections for joint CUDA inference.
pub fn deciderNf4Enabled(decider: bool) bool {
    return decider and @import("antfly_platform").env.getenvBool("ANTFLY_DECIDER_CUDA_NF4");
}

/// CUDA packing and QLoRA export must select the same decoder matrices.
pub fn isProjectionWeight(name: []const u8, rank: usize) bool {
    return rank == 2 and (std.mem.startsWith(u8, name, "model.layers.") or
        std.mem.startsWith(u8, name, "language_model.layers.") or
        std.mem.startsWith(u8, name, "model.language_model.layers.")) and std.mem.endsWith(u8, name, ".weight");
}

/// Opt-in per-phase wall-clock trace on stderr (`ANTFLY_DECIDER_TRACE=1`).
/// Process-global and unsynchronized: a diagnostic for one request at a time.
pub const trace = struct {
    threadlocal var enabled: bool = false;
    threadlocal var start: u64 = 0;
    threadlocal var last: u64 = 0;

    pub fn begin() void {
        enabled = @import("antfly_platform").env.getenvBoolDefault("ANTFLY_DECIDER_TRACE", false);
        if (!enabled) return;
        start = @import("antfly_platform").time.monotonicNs();
        last = start;
    }

    pub fn mark(label: []const u8) void {
        if (!enabled) return;
        const now = @import("antfly_platform").time.monotonicNs();
        std.debug.print("decider-trace {s}: {d:.3} ms (at {d:.3})\n", .{ label, ms(now - last), ms(now - start) });
        last = now;
    }

    fn ms(ns: u64) f64 {
        return @as(f64, @floatFromInt(ns)) / std.time.ns_per_ms;
    }
};

pub const decision_config_file = "decision_config.json";
pub const joint_config_file = "joint_config.json";
pub const marker = "<|fim_suffix|>";
pub const marker_id = 248062;
pub const readout_weight = "decision_readout.weight";
pub const readout_file = "readout.safetensors";
pub const metadata_budget_bytes = 2 * 1024 * 1024;
pub const metadata_budget_tensors = 8192;
pub const max_options: usize = 255;

pub const DecisionConfig = struct {
    /// Each marker selects a separate row of the same head.
    code_ids: [max_options]i32,
    /// Maximum tokens per joint prompt (special tokens included).
    max_len: usize,
    temperature: f64,
    /// Owned option codes ("A".."Z", "AA", ...), exactly `max_options`.
    codes: []const []const u8,

    pub fn deinit(self: *DecisionConfig, allocator: std.mem.Allocator) void {
        for (self.codes) |code| allocator.free(code);
        allocator.free(self.codes);
        self.* = undefined;
    }
};

/// The Qwen3.5 decoder backbone's `max_position_embeddings`; the joint
/// config sets no other (`max_length: null`).
pub const default_max_len: usize = 262144;

fn jsonUsize(value: std.json.Value) ?usize {
    return switch (value) {
        .integer => |v| if (v >= 0) @intCast(v) else null,
        else => null,
    };
}

fn jsonFloat(value: std.json.Value) ?f64 {
    return switch (value) {
        .integer => |v| @floatFromInt(v),
        .float => |v| v,
        else => null,
    };
}

pub fn parseDecisionSidecars(allocator: std.mem.Allocator, json_bytes: []const u8, joint_bytes: []const u8) !DecisionConfig {
    // All fields are mandatory. In particular, zero offset means the marker itself.
    const Protocol = struct {
        version: u32,
        template: []const u8,
        marker: []const u8,
        readout_offset: i32,
        max_questions: ?usize,
        max_length: ?usize,
        usage: []const u8,
    };
    const parsed_joint = std.json.parseFromSlice(Protocol, allocator, joint_bytes, .{}) catch return error.UnsupportedDeciderDecisionConfig;
    defer parsed_joint.deinit();
    const p = parsed_joint.value;
    if (p.version != 3 or p.readout_offset != 0 or p.max_questions != null or p.max_length != null or
        !std.mem.eql(u8, p.template, "joint-question-inline-readout-v1") or !std.mem.eql(u8, p.marker, marker) or
        !std.mem.eql(u8, p.usage, "nonpadding_joint_sequence_including_template_and_image_positions"))
        return error.UnsupportedDeciderDecisionConfig;
    var parsed = std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{}) catch return error.InvalidDeciderDecisionConfig;
    defer parsed.deinit();
    const obj = switch (parsed.value) {
        .object => |o| o,
        else => return error.InvalidDeciderDecisionConfig,
    };
    const version = jsonUsize(obj.get("format_version") orelse return error.InvalidDeciderDecisionConfig) orelse return error.InvalidDeciderDecisionConfig;
    if (version != 2) return error.UnsupportedDeciderDecisionConfig;
    if (!obj.contains("attention_mode") or !obj.contains("temperature") or obj.contains("midloop") or obj.contains("loop") or
        obj.contains("prompt_format") or obj.contains("prompt_layout")) return error.UnsupportedDeciderDecisionConfig;
    const ids = obj.get("token_ids") orelse return error.InvalidDeciderDecisionConfig;
    if (ids != .array or ids.array.items.len != max_options) return error.InvalidDeciderDecisionConfig;
    var code_ids: [max_options]i32 = undefined;
    for (&code_ids, ids.array.items) |*id, value| {
        const n = jsonUsize(value) orelse return error.InvalidDeciderDecisionConfig;
        id.* = std.math.cast(i32, n) orelse return error.InvalidDeciderDecisionConfig;
    }
    if (obj.get("backbone")) |v| switch (v) {
        .string => |s| if (!std.mem.eql(u8, s, "decoder")) return error.UnsupportedDeciderBackbone,
        else => return error.InvalidDeciderDecisionConfig,
    };
    if (obj.get("pooling")) |v| switch (v) {
        .string => |s| if (!std.mem.eql(u8, s, "last")) return error.UnsupportedDeciderPooling,
        else => return error.InvalidDeciderDecisionConfig,
    };
    switch (obj.get("attention_mode").?) {
        .string => |s| if (!std.mem.eql(u8, s, "noncausal_full_attention")) return error.UnsupportedDeciderAttentionMode,
        else => return error.InvalidDeciderDecisionConfig,
    }

    const max_len = if (obj.get("max_len")) |v| jsonUsize(v) orelse return error.InvalidDeciderDecisionConfig else default_max_len;
    if (max_len < 16) return error.InvalidDeciderDecisionConfig;
    const temperature = jsonFloat(obj.get("temperature").?) orelse return error.InvalidDeciderDecisionConfig;
    if (!std.math.isFinite(temperature) or temperature <= 0) return error.InvalidDeciderDecisionConfig;

    const codes_value = switch (obj.get("codes") orelse return error.InvalidDeciderDecisionConfig) {
        .array => |a| a,
        else => return error.InvalidDeciderDecisionConfig,
    };
    if (codes_value.items.len != max_options) return error.InvalidDeciderDecisionConfig;
    const codes = try allocator.alloc([]const u8, max_options);
    var filled: usize = 0;
    errdefer {
        for (codes[0..filled]) |code| allocator.free(code);
        allocator.free(codes);
    }
    for (codes_value.items, 0..) |item, index| {
        const code = switch (item) {
            .string => |s| s,
            else => return error.InvalidDeciderDecisionConfig,
        };
        if (code.len == 0 or code.len > 4) return error.InvalidDeciderDecisionConfig;
        for (code) |c| if (c < 'A' or c > 'Z') return error.InvalidDeciderDecisionConfig;
        for (codes[0..index]) |previous| if (std.mem.eql(u8, previous, code)) return error.InvalidDeciderDecisionConfig;
        codes[index] = try allocator.dupe(u8, code);
        filled += 1;
    }
    return .{
        .code_ids = code_ids,
        .max_len = max_len,
        .temperature = temperature,
        .codes = codes,
    };
}

pub fn loadDecisionConfig(allocator: std.mem.Allocator, model_dir: []const u8) !DecisionConfig {
    const path = try std.fs.path.join(allocator, &.{ model_dir, decision_config_file });
    defer allocator.free(path);
    if (!c_file.fileExists(allocator, path)) return error.DeciderDecisionConfigNotFound;
    const bytes = try c_file.readFileMax(allocator, path, 1 << 20);
    defer allocator.free(bytes);
    const joint_path = try std.fs.path.join(allocator, &.{ model_dir, joint_config_file });
    defer allocator.free(joint_path);
    if (!c_file.fileExists(allocator, joint_path)) return error.UnsupportedDeciderDecisionConfig;
    const joint = try c_file.readFileMax(allocator, joint_path, 1 << 16);
    defer allocator.free(joint);
    return parseDecisionSidecars(allocator, bytes, joint);
}

/// Session-resident decision head: the decision config plus the readout
/// widened to f32 ([max_options, hidden] row-major).
pub const Head = struct {
    allocator: std.mem.Allocator,
    config: DecisionConfig,
    hidden_size: usize,
    readout: []f32,

    pub fn deinit(self: *Head) void {
        self.allocator.free(self.readout);
        self.config.deinit(self.allocator);
    }

    /// logits[b, o] = sum_h hidden[b, h] * readout[o, h], f32 accumulation.
    pub fn apply(self: *const Head, hidden_rows: []const f32, rows: usize, logits: []f32) !void {
        return self.applyOptions(hidden_rows, rows, max_options, logits);
    }

    pub fn applyOptions(self: *const Head, hidden_rows: []const f32, rows: usize, options: usize, logits: []f32) !void {
        return self.project(hidden_rows, rows, options, logits, false);
    }

    /// Match BF16 vision training even when a prior readout merge stored
    /// F32 weights. Keep the original weights available to other requests.
    pub fn applyBf16(self: *const Head, hidden_rows: []const f32, rows: usize, logits: []f32) !void {
        return self.project(hidden_rows, rows, max_options, logits, true);
    }

    fn project(self: *const Head, hidden_rows: []const f32, rows: usize, options: usize, logits: []f32, comptime bf16: bool) !void {
        const round = @import("antfly_tile").fexpr.roundBf16Value;
        const h = self.hidden_size;
        if (options == 0 or options > max_options or hidden_rows.len != rows * h or logits.len != rows * options) return error.InvalidInputShape;
        for (0..rows) |r| {
            const x = hidden_rows[r * h ..][0..h];
            for (0..options) |o| {
                const w = self.readout[o * h ..][0..h];
                var acc: @Vector(16, f32) = @splat(0);
                var i: usize = 0;
                while (i + 16 <= h) : (i += 16) {
                    const xv: @Vector(16, f32) = x[i..][0..16].*;
                    var wv: @Vector(16, f32) = w[i..][0..16].*;
                    if (bf16) {
                        inline for (0..16) |lane| wv[lane] = round(wv[lane]);
                    }
                    acc += xv * wv;
                }
                var sum = @reduce(.Add, acc);
                while (i < h) : (i += 1) sum += x[i] * (if (bf16) round(w[i]) else w[i]);
                logits[r * options + o] = if (bf16) round(sum) else sum;
            }
        }
    }
};

pub fn loadHead(allocator: std.mem.Allocator, model_dir: []const u8, hidden_size: usize) !*Head {
    var config = try loadDecisionConfig(allocator, model_dir);
    errdefer config.deinit(allocator);
    const path = try std.fs.path.join(allocator, &.{ model_dir, readout_file });
    defer allocator.free(path);
    if (!c_file.fileExists(allocator, path)) return error.DeciderReadoutNotFound;
    var reader = try safetensors.MMapReader.openFileAbsolute(allocator, path);
    defer reader.deinit();
    return headFromReader(allocator, config, hidden_size, &reader);
}

/// Load a readout from in-memory sidecars (training round-trip checks).
pub fn loadHeadSidecars(allocator: std.mem.Allocator, config_json: []const u8, joint_json: []const u8, readout_bytes: []const u8, hidden_size: usize) !*Head {
    var config = try parseDecisionSidecars(allocator, config_json, joint_json);
    errdefer config.deinit(allocator);
    var reader = try safetensors.MMapReader.fromBorrowedBytesLimited(allocator, readout_bytes, 64 * 1024);
    defer reader.deinit();
    return headFromReader(allocator, config, hidden_size, &reader);
}

fn headFromReader(allocator: std.mem.Allocator, config: DecisionConfig, hidden_size: usize, reader: *const safetensors.MMapReader) !*Head {
    var weight = reader.readTensor("weight") catch return error.InvalidDeciderReadout;
    defer weight.deinit();
    if (weight.shape.len != 2 or weight.shape[0] != max_options or weight.shape[1] != @as(i64, @intCast(hidden_size)))
        return error.InvalidDeciderReadout;
    const count = max_options * hidden_size;
    const readout = try allocator.alloc(f32, count);
    errdefer allocator.free(readout);
    switch (weight.dtype) {
        .bf16 => tensor_mod.widenBf16LittleEndian(weight.data, readout),
        .f32 => @memcpy(std.mem.sliceAsBytes(readout), weight.data[0 .. count * 4]),
        .f16 => {
            for (readout, 0..) |*out, i| out.* = @floatCast(@as(f16, @bitCast(std.mem.readInt(u16, weight.data[i * 2 ..][0..2], .little))));
        },
        else => return error.InvalidDeciderReadout,
    }
    for (readout) |v| if (!std.math.isFinite(v)) return error.InvalidDeciderReadout;
    const head = try allocator.create(Head);
    head.* = .{ .allocator = allocator, .config = config, .hidden_size = hidden_size, .readout = readout };
    return head;
}

/// Softmax over the first `n` logits divided by `temperature` (f64, matching
/// the Python reference's float math).
pub fn optionProbabilities(logits: []const f32, n: usize, temperature: f64, out: []f64) !void {
    if (n == 0 or n > logits.len or n > max_options or out.len != n) return error.InvalidInputShape;
    var max_value = -std.math.inf(f64);
    for (logits[0..n]) |v| max_value = @max(max_value, @as(f64, v) / temperature);
    var total: f64 = 0;
    for (logits[0..n], out) |v, *p| {
        p.* = @exp(@as(f64, v) / temperature - max_value);
        total += p.*;
    }
    for (out) |*p| p.* /= total;
}

test "Decider decision config parses joint checkpoints" {
    try built_architectures.skipUnless(.gpt);
    const allocator = std.testing.allocator;
    var codes_json: std.ArrayList(u8) = .empty;
    defer codes_json.deinit(allocator);
    try codes_json.appendSlice(allocator, "[");
    for (0..max_options) |i| {
        if (i != 0) try codes_json.appendSlice(allocator, ",");
        var buf: [4]u8 = undefined;
        const code = if (i < 26) try std.fmt.bufPrint(&buf, "{c}", .{@as(u8, @intCast('A' + i))}) else try std.fmt.bufPrint(&buf, "{c}{c}", .{ @as(u8, @intCast('A' + (i - 26) / 26)), @as(u8, @intCast('A' + (i - 26) % 26)) });
        try codes_json.print(allocator, "\"{s}\"", .{code});
    }
    try codes_json.appendSlice(allocator, "]");

    const joint =
        \\{"version":3,"template":"joint-question-inline-readout-v1","marker":"<|fim_suffix|>","readout_offset":0,
        \\"max_questions":null,"max_length":null,"usage":"nonpadding_joint_sequence_including_template_and_image_positions"}
    ;
    var ids: [max_options]i32 = undefined;
    for (&ids, 0..) |*id, i| id.* = @intCast(i + 32);
    const token_ids = try std.json.Stringify.valueAlloc(allocator, ids, .{});
    defer allocator.free(token_ids);
    const joint_decision = try std.fmt.allocPrint(allocator,
        \\{{"format_version":2,"attention_mode":"noncausal_full_attention","pooling":"last","temperature":1.55,"codes":{s},"token_ids":{s}}}
    , .{ codes_json.items, token_ids });
    defer allocator.free(joint_decision);
    var config = try parseDecisionSidecars(allocator, joint_decision, joint);
    defer config.deinit(allocator);
    try std.testing.expectEqualSlices(i32, &ids, &config.code_ids);
    try std.testing.expectEqual(default_max_len, config.max_len);
    try std.testing.expectEqualStrings("AA", config.codes[26]);
    const wrong = try std.mem.replaceOwned(u8, allocator, joint, "offset\":0", "offset\":1");
    defer allocator.free(wrong);
    try std.testing.expectError(error.UnsupportedDeciderDecisionConfig, parseDecisionSidecars(allocator, joint_decision, wrong));
    const v1 = try std.mem.replaceOwned(u8, allocator, joint_decision, "\"format_version\":2", "\"format_version\":1");
    defer allocator.free(v1);
    try std.testing.expectError(error.UnsupportedDeciderDecisionConfig, parseDecisionSidecars(allocator, v1, joint));

    // In-memory sidecars load the same BF16 readout as filesystem loading.
    const header = "{\"weight\":{\"dtype\":\"BF16\",\"shape\":[255,1],\"data_offsets\":[0,510]}}";
    var file: [8 + header.len + max_options * 2]u8 = undefined;
    std.mem.writeInt(u64, file[0..8], header.len, .little);
    @memcpy(file[8..][0..header.len], header);
    for (0..max_options) |index| {
        std.mem.writeInt(u16, file[8 + header.len + index * 2 ..][0..2], 0x3f80, .little);
    }
    const head = try loadHeadSidecars(allocator, joint_decision, joint, &file, 1);
    defer allocator.destroy(head);
    defer head.deinit();
    var logits: [max_options]f32 = undefined;
    try head.apply(&.{2}, 1, &logits);
    for (logits) |logit| try std.testing.expectEqual(@as(f32, 2), logit);
    try std.testing.expectError(error.InvalidDeciderReadout, loadHeadSidecars(allocator, joint_decision, joint, &file, 2));

    try std.testing.expectError(error.UnsupportedDeciderDecisionConfig, parseDecisionSidecars(allocator, "{\"format_version\": 1}", joint));
    try std.testing.expectError(error.InvalidDeciderDecisionConfig, parseDecisionSidecars(allocator, "{\"format_version\": 2, \"attention_mode\": \"noncausal_full_attention\", \"temperature\": 1, \"token_ids\": []}", joint));
}

test "Decider option softmax honours option count and temperature" {
    try built_architectures.skipUnless(.gpt);
    const logits = [_]f32{ 2.0, 1.0, 0.0, 100.0 };
    var probs: [3]f64 = undefined;
    try optionProbabilities(&logits, 3, 1.0, &probs);
    try std.testing.expectApproxEqAbs(@as(f64, 0.6652409557748219), probs[0], 1e-12);
    try std.testing.expectApproxEqAbs(@as(f64, 1.0), probs[0] + probs[1] + probs[2], 1e-12);
    try optionProbabilities(&logits, 3, 2.0, &probs);
    try std.testing.expectApproxEqAbs(@as(f64, 0.506480391055654), probs[0], 1e-12);
}

const built_architectures = @import("../architectures/built.zig");

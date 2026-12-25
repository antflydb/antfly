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

//! Fastino GLiDE and Perplexity Decider v1.2 decision checkpoints.
//!
//! Decider uses the same head at Q inline markers per sequence. Its CUDA
//! session accepts [B,Q] readout_index and returns [B*Q,255] logits.
//!
//! A GLiDE directory is an ordinary backbone checkpoint (ModernBERT encoder for
//! `backbone: "encoder"`, Qwen3.5 text model otherwise) plus two sidecars:
//! `decision_config.json` (label codes, pooling, prompt format) and
//! `readout.safetensors` (`weight`: [255, hidden], no bias). One forward pass
//! per question prompt produces the backbone's final hidden state at a single
//! readout row; the readout maps it to 255 option logits, and a softmax over
//! the first `n` logits (scaled by `temperature`) gives the option
//! distribution. Nothing is generated.
//!
//! Session contract (`ArchSession.glide_head != null`): inputs `input_ids` and
//! `attention_mask` ([B, T] i64, RIGHT padded) plus `readout_index` ([B] i64,
//! the row-local token index to read); output `logits` ([B, 255] f32). Right
//! padding with explicit positions 0..len-1 is exactly the reference's
//! left-padded `position_ids = cumsum(mask) - 1` layout.

const std = @import("std");
const safetensors = @import("safetensors.zig");
const tensor_mod = @import("../backends/tensor.zig");
const c_file = @import("../util/c_file.zig");

/// Opt-in host-resident NF4 projections for joint CUDA inference.
pub fn deciderNf4Enabled(joint: bool) bool {
    return joint and @import("antfly_platform").env.getenvBool("ANTFLY_DECIDER_CUDA_NF4");
}

/// CUDA packing and QLoRA export must select the same decoder matrices.
pub fn isProjectionWeight(name: []const u8, rank: usize) bool {
    return rank == 2 and (std.mem.startsWith(u8, name, "model.layers.") or
        std.mem.startsWith(u8, name, "language_model.layers.") or
        std.mem.startsWith(u8, name, "model.language_model.layers.")) and std.mem.endsWith(u8, name, ".weight");
}

/// Opt-in per-phase wall-clock trace on stderr (`ANTFLY_GLIDE_TRACE=1`).
/// Process-global and unsynchronized: a diagnostic for one request at a time.
pub const trace = struct {
    threadlocal var enabled: bool = false;
    threadlocal var start: u64 = 0;
    threadlocal var last: u64 = 0;

    pub fn begin() void {
        enabled = @import("antfly_platform").env.getenvBoolDefault("ANTFLY_GLIDE_TRACE", false);
        if (!enabled) return;
        start = @import("antfly_platform").time.monotonicNs();
        last = start;
    }

    pub fn mark(label: []const u8) void {
        if (!enabled) return;
        const now = @import("antfly_platform").time.monotonicNs();
        std.debug.print("glide-trace {s}: {d:.3} ms (at {d:.3})\n", .{ label, ms(now - last), ms(now - start) });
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
pub const supported_prompt_format = "quick-empty-think-medium-v1";

pub const Backbone = enum { encoder, decoder };
pub const Pooling = enum { last, cls };

pub const DecisionConfig = struct {
    backbone: Backbone,
    pooling: Pooling,
    midloop: bool = false,
    /// Perplexity v1.2. Each marker selects a separate row of the same head.
    joint: bool = false,
    code_ids: ?[max_options]i32 = null,
    /// Maximum tokens per question prompt (special tokens included).
    max_len: usize,
    /// Whether the decision config named `max_len`. A joint checkpoint
    /// without one takes its backbone's position limit at load.
    max_len_explicit: bool = false,
    /// Encoder truncation keeps this many head tokens plus the tail.
    trunc_head: usize,
    temperature: f64,
    /// Owned option codes ("A".."Z", "AA", ...), exactly `max_options`.
    /// (`model_name` and the encoder's `render_tokenizer` are not used: the
    /// prompt renderer produces the reference text directly.)
    codes: []const []const u8,

    pub fn deinit(self: *DecisionConfig, allocator: std.mem.Allocator) void {
        for (self.codes) |code| allocator.free(code);
        allocator.free(self.codes);
        self.* = undefined;
    }

    /// Row-local readout index for a prompt of `len` tokens (special tokens
    /// included). Encoder prompts end in [SEP]; the readout reads the final
    /// "(" before it. Decoder prompts end in the "(" itself.
    pub fn readoutIndex(self: DecisionConfig, len: usize) !usize {
        if (self.joint) return error.InvalidGlideReadoutIndex;
        return switch (self.pooling) {
            .cls => 0,
            .last => switch (self.backbone) {
                .encoder => if (len >= 2) len - 2 else error.InvalidGlidePromptLength,
                .decoder => if (len >= 1) len - 1 else error.InvalidGlidePromptLength,
            },
        };
    }
};

pub const default_encoder_max_len: usize = 7999;
pub const default_decoder_max_len: usize = 40000;
pub const default_trunc_head: usize = 1024;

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

// The 27B checkpoint repeats two consecutive parameter-free Euler blocks.
// Validate the full schedule before selecting its fixed native implementation.
pub const midloop_blocks = [2][2]usize{ .{ 24, 35 }, .{ 36, 47 } };

fn supportedMidloop(value: std.json.Value) bool {
    if (value != .object) return false;
    const obj = value.object;
    for (obj.keys()) |key| {
        const fields = [_][]const u8{ "strategy", "conv", "n_gate", "n_lora", "passes", "gamma", "a", "b", "blocks" };
        for (fields) |known| {
            if (std.mem.eql(u8, key, known)) break;
        } else return false;
    }
    inline for (.{ "strategy", "conv" }, .{ "euler", "A" }) |key, expected| {
        const field = obj.get(key) orelse return false;
        if (field != .string or !std.mem.eql(u8, field.string, expected)) return false;
    }
    inline for (.{ "n_gate", "n_lora", "passes" }, .{ 0, 0, 2 }) |key, expected|
        if (jsonUsize(obj.get(key) orelse return false) != expected) return false;
    if (obj.get("gamma")) |field| if (jsonFloat(field) != 1.0) return false;
    if (obj.get("a")) |field| if (jsonUsize(field) != midloop_blocks[0][0]) return false;
    if (obj.get("b")) |field| if (jsonUsize(field) != midloop_blocks[1][1]) return false;
    const blocks = obj.get("blocks") orelse return false;
    if (blocks != .array or blocks.array.items.len != midloop_blocks.len) return false;
    for (blocks.array.items, midloop_blocks) |block, bounds| {
        if (block != .array or block.array.items.len != 2) return false;
        for (block.array.items, bounds) |field, expected| if (jsonUsize(field) != expected) return false;
    }
    return true;
}

pub fn parseDecisionConfig(allocator: std.mem.Allocator, json_bytes: []const u8) !DecisionConfig {
    return parseDecisionSidecars(allocator, json_bytes, null);
}

pub fn parseDecisionSidecars(allocator: std.mem.Allocator, json_bytes: []const u8, joint_bytes: ?[]const u8) !DecisionConfig {
    if (joint_bytes) |bytes| {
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
        const parsed_joint = std.json.parseFromSlice(Protocol, allocator, bytes, .{}) catch return error.UnsupportedGlideDecisionConfig;
        defer parsed_joint.deinit();
        const p = parsed_joint.value;
        if (p.version != 3 or p.readout_offset != 0 or p.max_questions != null or p.max_length != null or
            !std.mem.eql(u8, p.template, "joint-question-inline-readout-v1") or !std.mem.eql(u8, p.marker, marker) or
            !std.mem.eql(u8, p.usage, "nonpadding_joint_sequence_including_template_and_image_positions"))
            return error.UnsupportedGlideDecisionConfig;
    }
    var parsed = std.json.parseFromSlice(std.json.Value, allocator, json_bytes, .{}) catch return error.InvalidGlideDecisionConfig;
    defer parsed.deinit();
    const obj = switch (parsed.value) {
        .object => |o| o,
        else => return error.InvalidGlideDecisionConfig,
    };
    const version = jsonUsize(obj.get("format_version") orelse return error.InvalidGlideDecisionConfig) orelse return error.InvalidGlideDecisionConfig;
    const joint = joint_bytes != null;
    if (version != @as(usize, if (joint) 2 else 1)) return error.UnsupportedGlideDecisionConfig;
    var code_ids: ?[max_options]i32 = null;
    if (joint) {
        if (!obj.contains("attention_mode") or !obj.contains("temperature") or obj.contains("midloop") or
            obj.contains("prompt_format") or obj.contains("prompt_layout")) return error.UnsupportedGlideDecisionConfig;
        const ids = obj.get("token_ids") orelse return error.InvalidGlideDecisionConfig;
        if (ids != .array or ids.array.items.len != max_options) return error.InvalidGlideDecisionConfig;
        var expected: [max_options]i32 = undefined;
        for (&expected, ids.array.items) |*id, value| {
            const n = jsonUsize(value) orelse return error.InvalidGlideDecisionConfig;
            id.* = std.math.cast(i32, n) orelse return error.InvalidGlideDecisionConfig;
        }
        code_ids = expected;
    }

    const backbone: Backbone = if (obj.get("backbone")) |v| switch (v) {
        .string => |s| if (std.mem.eql(u8, s, "encoder")) .encoder else if (std.mem.eql(u8, s, "decoder")) .decoder else return error.UnsupportedGlideBackbone,
        else => return error.InvalidGlideDecisionConfig,
    } else .decoder;
    const pooling: Pooling = if (obj.get("pooling")) |v| switch (v) {
        .string => |s| if (std.mem.eql(u8, s, "last")) .last else if (std.mem.eql(u8, s, "cls")) .cls else return error.UnsupportedGlidePooling,
        else => return error.InvalidGlideDecisionConfig,
    } else .last;
    if (joint and backbone != .decoder) return error.UnsupportedGlideBackbone;
    if (pooling == .cls and backbone != .encoder) return error.UnsupportedGlidePooling;
    if (obj.get("prompt_format")) |v| switch (v) {
        .string => |s| {
            // The 27B publisher renamed the format while retaining the decoder chat template.
            if (!std.mem.eql(u8, s, supported_prompt_format) and
                !(backbone == .decoder and std.mem.eql(u8, s, "glide-v1"))) return error.UnsupportedGlidePromptFormat;
        },
        else => return error.InvalidGlideDecisionConfig,
    };
    if (obj.get("prompt_layout")) |v| switch (v) {
        .string => |s| if (!std.mem.eql(u8, s, "std")) return error.UnsupportedGlidePromptFormat,
        else => return error.InvalidGlideDecisionConfig,
    };
    if (obj.get("loop") != null) return error.UnsupportedGlideLoopedCheckpoint;
    const midloop = obj.get("midloop") != null;
    if (obj.get("midloop")) |value|
        if (backbone != .decoder or !supportedMidloop(value)) return error.UnsupportedGlideLoopedCheckpoint;
    if (obj.get("attention_mode")) |v| switch (v) {
        .string => |s| {
            const ok = switch (backbone) {
                .encoder => std.mem.eql(u8, s, "noncausal_bidirectional_encoder"),
                .decoder => std.mem.eql(u8, s, "noncausal_full_attention"),
            };
            if (!ok) return error.UnsupportedGlideAttentionMode;
        },
        else => return error.InvalidGlideDecisionConfig,
    };

    const max_len = if (obj.get("max_len")) |v| jsonUsize(v) orelse return error.InvalidGlideDecisionConfig else switch (backbone) {
        .encoder => default_encoder_max_len,
        .decoder => default_decoder_max_len,
    };
    const trunc_head = if (obj.get("trunc_head")) |v| jsonUsize(v) orelse return error.InvalidGlideDecisionConfig else default_trunc_head;
    if (max_len < 16 or (backbone == .encoder and trunc_head + 2 >= max_len)) return error.InvalidGlideDecisionConfig;
    const temperature = if (obj.get("temperature")) |v| jsonFloat(v) orelse return error.InvalidGlideDecisionConfig else 1.0;
    if (!std.math.isFinite(temperature) or temperature <= 0) return error.InvalidGlideDecisionConfig;

    const codes_value = switch (obj.get("codes") orelse return error.InvalidGlideDecisionConfig) {
        .array => |a| a,
        else => return error.InvalidGlideDecisionConfig,
    };
    if (codes_value.items.len != max_options) return error.InvalidGlideDecisionConfig;
    const codes = try allocator.alloc([]const u8, max_options);
    var filled: usize = 0;
    errdefer {
        for (codes[0..filled]) |code| allocator.free(code);
        allocator.free(codes);
    }
    for (codes_value.items, 0..) |item, index| {
        const code = switch (item) {
            .string => |s| s,
            else => return error.InvalidGlideDecisionConfig,
        };
        if (code.len == 0 or code.len > 4) return error.InvalidGlideDecisionConfig;
        for (code) |c| if (c < 'A' or c > 'Z') return error.InvalidGlideDecisionConfig;
        for (codes[0..index]) |previous| if (std.mem.eql(u8, previous, code)) return error.InvalidGlideDecisionConfig;
        codes[index] = try allocator.dupe(u8, code);
        filled += 1;
    }
    return .{
        .backbone = backbone,
        .pooling = pooling,
        .midloop = midloop,
        .joint = joint,
        .code_ids = code_ids,
        .max_len = max_len,
        .max_len_explicit = obj.get("max_len") != null,
        .trunc_head = trunc_head,
        .temperature = temperature,
        .codes = codes,
    };
}

/// The backbone's position limit from a checkpoint's `config.json`
/// (`text_config.max_position_embeddings` for a multimodal wrapper).
pub fn backbonePositionLimit(allocator: std.mem.Allocator, config_json: []const u8) ?usize {
    const parsed = std.json.parseFromSlice(std.json.Value, allocator, config_json, .{}) catch return null;
    defer parsed.deinit();
    if (parsed.value != .object) return null;
    if (parsed.value.object.get("text_config")) |text| if (text == .object) if (text.object.get("max_position_embeddings")) |v| return jsonUsize(v);
    if (parsed.value.object.get("max_position_embeddings")) |v| return jsonUsize(v);
    return null;
}

/// Perplexity's joint protocol leaves the length to the backbone
/// (`max_length: null`); the publisher's package defaults to the backbone's
/// 262,144 positions. GLiDE's 40,000-token decoder default is kept for
/// checkpoints without a joint protocol or a readable backbone limit.
pub fn applyJointLengthLimit(config: *DecisionConfig, backbone_positions: ?usize) void {
    if (!config.joint or config.max_len_explicit) return;
    if (backbone_positions) |limit| {
        if (limit >= 16) config.max_len = limit;
    }
}

pub fn loadDecisionConfig(allocator: std.mem.Allocator, model_dir: []const u8) !DecisionConfig {
    const path = try std.fs.path.join(allocator, &.{ model_dir, decision_config_file });
    defer allocator.free(path);
    if (!c_file.fileExists(allocator, path)) return error.GlideDecisionConfigNotFound;
    const bytes = try c_file.readFileMax(allocator, path, 1 << 20);
    defer allocator.free(bytes);
    const joint_path = try std.fs.path.join(allocator, &.{ model_dir, joint_config_file });
    defer allocator.free(joint_path);
    const joint = if (c_file.fileExists(allocator, joint_path)) try c_file.readFileMax(allocator, joint_path, 1 << 16) else null;
    defer if (joint) |data| allocator.free(data);
    var config = try parseDecisionSidecars(allocator, bytes, joint);
    errdefer config.deinit(allocator);
    if (config.joint and !config.max_len_explicit) {
        const backbone_path = try std.fs.path.join(allocator, &.{ model_dir, "config.json" });
        defer allocator.free(backbone_path);
        if (c_file.fileExists(allocator, backbone_path)) {
            const backbone = try c_file.readFileMax(allocator, backbone_path, 1 << 20);
            defer allocator.free(backbone);
            applyJointLengthLimit(&config, backbonePositionLimit(allocator, backbone));
        }
    }
    return config;
}

test "a joint decision checkpoint takes its backbone's position limit" {
    const a = std.testing.allocator;
    // Perplexity Decider v1.2: a Qwen3.5 wrapper with the limit in text_config.
    const backbone =
        \\{"architectures": ["Qwen3_5ForConditionalGeneration"], "text_config": {"max_position_embeddings": 262144}}
    ;
    try std.testing.expectEqual(@as(?usize, 262144), backbonePositionLimit(a, backbone));
    try std.testing.expectEqual(@as(?usize, 4096), backbonePositionLimit(a, "{\"max_position_embeddings\": 4096}"));
    try std.testing.expectEqual(@as(?usize, null), backbonePositionLimit(a, "{}"));
    var config = DecisionConfig{ .backbone = .decoder, .pooling = .last, .joint = true, .max_len = default_decoder_max_len, .trunc_head = default_trunc_head, .temperature = 1, .codes = &.{} };
    // Inputs past 40,000 tokens were refused though the publisher serves them.
    applyJointLengthLimit(&config, backbonePositionLimit(a, backbone));
    try std.testing.expectEqual(@as(usize, 262144), config.max_len);
    config.max_len = 50_000;
    config.max_len_explicit = true;
    applyJointLengthLimit(&config, 262144);
    try std.testing.expectEqual(@as(usize, 50_000), config.max_len);
    config = .{ .backbone = .decoder, .pooling = .last, .max_len = default_decoder_max_len, .trunc_head = default_trunc_head, .temperature = 1, .codes = &.{} };
    applyJointLengthLimit(&config, 262144);
    try std.testing.expectEqual(default_decoder_max_len, config.max_len);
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
                    const wv: @Vector(16, f32) = w[i..][0..16].*;
                    acc += xv * wv;
                }
                var sum = @reduce(.Add, acc);
                while (i < h) : (i += 1) sum += x[i] * w[i];
                logits[r * options + o] = sum;
            }
        }
    }
};

pub fn loadHead(allocator: std.mem.Allocator, model_dir: []const u8, hidden_size: usize) !*Head {
    var config = try loadDecisionConfig(allocator, model_dir);
    errdefer config.deinit(allocator);
    const path = try std.fs.path.join(allocator, &.{ model_dir, readout_file });
    defer allocator.free(path);
    if (!c_file.fileExists(allocator, path)) return error.GlideReadoutNotFound;
    var reader = try safetensors.MMapReader.openFileAbsolute(allocator, path);
    defer reader.deinit();
    return headFromReader(allocator, config, hidden_size, &reader);
}

/// Load the same readout used by native sessions from browser-provided bytes.
pub fn loadHeadBytes(allocator: std.mem.Allocator, config_json: []const u8, readout_bytes: []const u8, hidden_size: usize) !*Head {
    return loadHeadSidecars(allocator, config_json, null, readout_bytes, hidden_size);
}

pub fn loadHeadSidecars(allocator: std.mem.Allocator, config_json: []const u8, joint_json: ?[]const u8, readout_bytes: []const u8, hidden_size: usize) !*Head {
    var config = try parseDecisionSidecars(allocator, config_json, joint_json);
    errdefer config.deinit(allocator);
    var reader = try safetensors.MMapReader.fromBorrowedBytesLimited(allocator, readout_bytes, 64 * 1024);
    defer reader.deinit();
    return headFromReader(allocator, config, hidden_size, &reader);
}

fn headFromReader(allocator: std.mem.Allocator, config: DecisionConfig, hidden_size: usize, reader: *const safetensors.MMapReader) !*Head {
    var weight = reader.readTensor("weight") catch return error.InvalidGlideReadout;
    defer weight.deinit();
    if (weight.shape.len != 2 or weight.shape[0] != max_options or weight.shape[1] != @as(i64, @intCast(hidden_size)))
        return error.InvalidGlideReadout;
    const count = max_options * hidden_size;
    const readout = try allocator.alloc(f32, count);
    errdefer allocator.free(readout);
    switch (weight.dtype) {
        .bf16 => tensor_mod.widenBf16LittleEndian(weight.data, readout),
        .f32 => @memcpy(std.mem.sliceAsBytes(readout), weight.data[0 .. count * 4]),
        .f16 => {
            for (readout, 0..) |*out, i| out.* = @floatCast(@as(f16, @bitCast(std.mem.readInt(u16, weight.data[i * 2 ..][0..2], .little))));
        },
        else => return error.InvalidGlideReadout,
    }
    for (readout) |v| if (!std.math.isFinite(v)) return error.InvalidGlideReadout;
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

test "GLiDE decision config parses encoder and decoder checkpoints" {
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
    try std.testing.expect(config.joint and !config.midloop);
    try std.testing.expectEqualSlices(i32, &ids, &config.code_ids.?);
    try std.testing.expectError(error.InvalidGlideReadoutIndex, config.readoutIndex(100));
    try std.testing.expectError(error.UnsupportedGlideDecisionConfig, parseDecisionConfig(allocator, joint_decision));
    const wrong = try std.mem.replaceOwned(u8, allocator, joint, "offset\":0", "offset\":1");
    defer allocator.free(wrong);
    try std.testing.expectError(error.UnsupportedGlideDecisionConfig, parseDecisionSidecars(allocator, joint_decision, wrong));
    const encoder_json = try std.fmt.allocPrint(allocator,
        \\{{"format_version": 1, "backbone": "encoder", "attention_mode": "noncausal_bidirectional_encoder", "pooling": "last",
        \\ "max_len": 7999, "trunc_head": 1024, "render_tokenizer": "render_tokenizer", "prompt_format": "quick-empty-think-medium-v1",
        \\ "prompt_layout": "std", "temperature": 1.0, "codes": {s}, "model_name": "glide-0.4b"}}
    , .{codes_json.items});
    defer allocator.free(encoder_json);
    var encoder = try parseDecisionConfig(allocator, encoder_json);
    defer encoder.deinit(allocator);
    try std.testing.expectEqual(Backbone.encoder, encoder.backbone);
    try std.testing.expectEqual(@as(usize, 7999), encoder.max_len);
    try std.testing.expectEqual(@as(usize, 98), try encoder.readoutIndex(100));
    try std.testing.expectEqualStrings("AA", encoder.codes[26]);

    // Browser loading exercises the same BF16 readout as filesystem loading.
    const header = "{\"weight\":{\"dtype\":\"BF16\",\"shape\":[255,1],\"data_offsets\":[0,510]}}";
    var file: [8 + header.len + max_options * 2]u8 = undefined;
    std.mem.writeInt(u64, file[0..8], header.len, .little);
    @memcpy(file[8..][0..header.len], header);
    for (0..max_options) |index| {
        std.mem.writeInt(u16, file[8 + header.len + index * 2 ..][0..2], 0x3f80, .little);
    }
    const head = try loadHeadBytes(allocator, encoder_json, &file, 1);
    defer allocator.destroy(head);
    defer head.deinit();
    var logits: [max_options]f32 = undefined;
    try head.apply(&.{2}, 1, &logits);
    for (logits) |logit| try std.testing.expectEqual(@as(f32, 2), logit);
    try std.testing.expectError(error.InvalidGlideReadout, loadHeadBytes(allocator, encoder_json, &file, 2));

    // Descriptive fields the runtime does not use never reject a checkpoint.
    const decoder_json = try std.fmt.allocPrint(allocator,
        \\{{"format_version": 1, "attention_mode": "noncausal_full_attention", "pooling": "last",
        \\ "prompt_format": "quick-empty-think-medium-v1", "codes": {s}, "temperature": 1.0, "model_name": 8}}
    , .{codes_json.items});
    defer allocator.free(decoder_json);
    var decoder = try parseDecisionConfig(allocator, decoder_json);
    defer decoder.deinit(allocator);
    try std.testing.expectEqual(Backbone.decoder, decoder.backbone);
    try std.testing.expectEqual(default_decoder_max_len, decoder.max_len);
    try std.testing.expectEqual(@as(usize, 99), try decoder.readoutIndex(100));

    try std.testing.expectError(error.UnsupportedGlideDecisionConfig, parseDecisionConfig(allocator, "{\"format_version\": 2}"));
    try std.testing.expectError(error.InvalidGlideDecisionConfig, parseDecisionConfig(allocator, "{\"format_version\": 1, \"codes\": [\"A\"]}"));
}

test "GLiDE 27B validates parameter-free Euler sidecar before scheduling extra passes" {
    const Spec = struct {
        strategy: []const u8 = "euler",
        conv: []const u8 = "A",
        n_gate: usize = 0,
        n_lora: usize = 0,
        passes: usize = 2,
        gamma: f64 = 1.0,
        blocks: [2][2]usize = midloop_blocks,
    };
    const specs = [_]Spec{ .{}, .{ .strategy = "other" }, .{ .n_gate = 1 }, .{ .n_lora = 1 }, .{ .passes = 3 }, .{ .gamma = 0.7 }, .{ .blocks = .{ .{ 24, 34 }, .{ 35, 47 } } } };
    for (specs, 0..) |spec, i| {
        const json = try std.json.Stringify.valueAlloc(std.testing.allocator, spec, .{});
        defer std.testing.allocator.free(json);
        var parsed = try std.json.parseFromSlice(std.json.Value, std.testing.allocator, json, .{});
        defer parsed.deinit();
        try std.testing.expectEqual(i == 0, supportedMidloop(parsed.value));
        if (i == 0) {
            try parsed.value.object.put(parsed.arena.allocator(), "learned_gate", .{ .bool = true });
            try std.testing.expect(!supportedMidloop(parsed.value));
        }
    }
}

test "GLiDE option softmax honours option count and temperature" {
    const logits = [_]f32{ 2.0, 1.0, 0.0, 100.0 };
    var probs: [3]f64 = undefined;
    try optionProbabilities(&logits, 3, 1.0, &probs);
    try std.testing.expectApproxEqAbs(@as(f64, 0.6652409557748219), probs[0], 1e-12);
    try std.testing.expectApproxEqAbs(@as(f64, 1.0), probs[0] + probs[1] + probs[2], 1e-12);
    try optionProbabilities(&logits, 3, 2.0, &probs);
    try std.testing.expectApproxEqAbs(@as(f64, 0.506480391055654), probs[0], 1e-12);
}

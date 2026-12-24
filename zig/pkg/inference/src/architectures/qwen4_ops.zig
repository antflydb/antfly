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

//! Qwen4 (`qwen4exp`) single-token decode on `ComputeBackend` ops, so the
//! native and Metal backends run the model the CUDA graph in
//! `qwen4_graph.zig` runs. Each step follows that graph's stages:
//!
//! - The residual is four 2048-wide streams. A hyper-connection `mix`
//!   normalizes each stream, projects all four down to 260 values (256
//!   SiLU-activated, 4 stream inject gates), back up to a per-stream gate,
//!   and averages the gated streams into one 2048-wide input. `add` puts a
//!   layer's output back into every stream, scaled by `2 * sigmoid(inject)`.
//! - Layer 1 adds the n-gram per-layer embedding (PLE): a hashed table row
//!   per head, a key/query gate per stream and a dilated depthwise conv over
//!   the last ten positions.
//! - Every fourth layer is gated full attention (16 query heads, 2 KV heads,
//!   width 256, partial NeoX RoPE on 64 dims); the rest are Gated DeltaNet
//!   layers through `gatedDeltaStep` (value head `h` reads key head
//!   `h % 16`, sigmoid output gate).
//! - Each layer's FFN routes to the top 8 of 256 SwiGLU experts plus a
//!   sigmoid-gated shared expert.
//!
//! Routing reads the 256 router logits back to the host, and the PLE gate
//! reads its four stream scores; the planned step replaces both.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const tensor_types = @import("../gguf/tensor_types.zig");
const ComputeBackend = ops.ComputeBackend;
const CT = ops.CT;

pub const layers = 40;
pub const hidden = 2048;
pub const streams = 4;
pub const residual_width = streams * hidden;
pub const vocab = 248320;
pub const experts = 256;
pub const top_k = 8;
pub const expert_width = 512;
const attention_heads = 16;
const kv_heads = 2;
/// The attention layers carry an indexer that keeps the 2048 highest-scoring
/// keys (`qwen4exp.attention.indexer.top_k`, in pools of four). Up to that
/// many keys it keeps all of them, so dense attention is the same function.
/// This forward has no indexer and refuses a longer sequence.
pub const dense_attention_limit = 2048;
const attention_head_dim = 256;
const rope_dim = 64;
const rope_theta: f32 = 1.0e7;
const key_heads = 16;
const value_heads = 32;
const head_dim = 128;
const conv_channels = (2 * key_heads + value_heads) * head_dim;
const ple_window = 10;
const eps: f32 = 1e-6;
const end_of_text: i64 = 248044;
/// `qwen4exp.rope.dimension_sections = [11, 11, 10, 0]` (the trailing zero
/// is the format's unused fourth section); see `qwen4_vision.zig`, which
/// derives the M-RoPE position arrays an `ImageOverlay` carries.
const mrope_sections: [3]u32 = .{ 11, 11, 10 };

pub fn isAttentionLayer(layer: usize) bool {
    return layer % 4 == 3;
}

fn attentionIndex(layer: usize) usize {
    return layer / 4;
}

fn recurrentIndex(layer: usize) usize {
    return layer - layer / 4;
}

/// The on-disk quantization of `per_layer_token_embd.weight` (the PLE
/// table). The qualified release this once pinned stored it as Q5_0;
/// later releases of the same architecture have stored it as IQ4_NL
/// instead (same 128-wide rows, a different block format), so the loader
/// detects which one is present from the GGUF tensor type rather than
/// assuming Q5_0. The RadixArk ModelOpt NVFP4 checkpoint stores the same
/// table as one E4M3 byte per value plus a single checkpoint-wide F32
/// scale (`ple.ple_embedding.ngram_embedding.weight_scale`); that scale is
/// not a GGUF tensor type, so it is threaded through separately (see
/// `Constants.ple_scale`) instead of being folded into this enum.
pub const PleTableFormat = enum { q5_0, iq4_nl, e4m3 };

pub fn pleTableFormatFromTensorType(tensor_type: tensor_types.TensorType) !PleTableFormat {
    if (tensor_type != .known) return error.UnsupportedTensorType;
    return switch (tensor_type.known) {
        .Q5_0 => .q5_0,
        .IQ4_NL => .iq4_nl,
        else => error.UnsupportedTensorType,
    };
}

/// One 128-wide Q5_0 row: four 22-byte blocks of an F16 scale, 32 high
/// bits and 16 bytes of low nibbles; `q = (nibble | high << 4) - 16`.
fn dequantizeQ5_0Row(table: []const u8, row: usize, out: *[128]f32) !void {
    const row_bytes = 4 * 22;
    const start = std.math.mul(usize, row, row_bytes) catch return error.InvalidTensorShape;
    if (start + row_bytes > table.len) return error.InvalidTensorShape;
    for (0..4) |b| {
        const block = table[start + b * 22 ..][0..22];
        const d: f32 = @floatCast(@as(f16, @bitCast(std.mem.readInt(u16, block[0..2], .little))));
        const high = std.mem.readInt(u32, block[2..6], .little);
        for (0..32) |z| {
            const nibble = (block[6 + z % 16] >> @intCast(4 * (z / 16))) & 15;
            const q: i32 = @as(i32, nibble) | (@as(i32, @intCast((high >> @intCast(z)) & 1)) << 4);
            out[b * 32 + z] = d * @as(f32, @floatFromInt(q - 16));
        }
    }
}

/// ggml's fixed IQ4_NL code-to-value lookup table (`kvalues_iq4nl`).
const iq4_nl_values = [16]i8{ -127, -104, -83, -65, -49, -35, -22, -10, 1, 13, 25, 38, 53, 69, 89, 113 };

/// One 128-wide IQ4_NL row: four 18-byte blocks of an F16 scale and 16
/// bytes of nibble codes; low nibble `j` decodes position `j`, high
/// nibble `j` decodes position `j + 16`, both through `iq4_nl_values`.
fn dequantizeIq4NlRow(table: []const u8, row: usize, out: *[128]f32) !void {
    const row_bytes = 4 * 18;
    const start = std.math.mul(usize, row, row_bytes) catch return error.InvalidTensorShape;
    if (start + row_bytes > table.len) return error.InvalidTensorShape;
    for (0..4) |b| {
        const block = table[start + b * 18 ..][0..18];
        const d: f32 = @floatCast(@as(f16, @bitCast(std.mem.readInt(u16, block[0..2], .little))));
        const qs = block[2..18];
        for (0..16) |j| {
            out[b * 32 + j] = d * @as(f32, @floatFromInt(iq4_nl_values[qs[j] & 0xf]));
            out[b * 32 + j + 16] = d * @as(f32, @floatFromInt(iq4_nl_values[qs[j] >> 4]));
        }
    }
}

/// One 128-wide E4M3 row: 128 bytes, each `antfly_decode_e4m3`'s signed
/// OCP E4M3 code (sign, 4-bit exponent, 3-bit mantissa; see
/// `ops/cuda/kernels/block_scaled_formats.cuh`) times the checkpoint-wide
/// scale the n-gram table ships alongside it (`ple.ple_embedding
/// .ngram_embedding.weight_scale`, read once into `Constants.ple_scale`).
/// `runtime/kv/pool.zig`'s `fp8E4M3ToF32` already decodes that exact bit
/// layout for the retain-all KV cache, so this reuses it rather than a
/// second copy.
fn dequantizeE4M3Row(table: []const u8, row: usize, scale: f32, out: *[128]f32) !void {
    const row_bytes = 128;
    const start = std.math.mul(usize, row, row_bytes) catch return error.InvalidTensorShape;
    if (start + row_bytes > table.len) return error.InvalidTensorShape;
    const kv_pool = @import("../runtime/kv/pool.zig");
    for (out, table[start..][0..row_bytes]) |*v, code| v.* = kv_pool.fp8E4M3ToF32(code) * scale;
}

fn dequantizePleRow(format: PleTableFormat, table: []const u8, row: usize, scale: f32, out: *[128]f32) !void {
    return switch (format) {
        .q5_0 => dequantizeQ5_0Row(table, row, out),
        .iq4_nl => dequantizeIq4NlRow(table, row, out),
        .e4m3 => dequantizeE4M3Row(table, row, scale, out),
    };
}

/// Small per-layer vectors the step reads every token, held as F32 device
/// tensors: GGUF stores several as BF16 or in forms the step rewrites
/// (`ssm_a` is `-exp(A_log)`; the PLE conv is `[channel][tap]`).
pub const Constants = struct {
    /// `[1, 8192]` stream-norm weights for `hc_attn`, `hc_ffn` (per layer)
    /// and `output_hc`.
    hc_attn_norm: [layers]CT,
    hc_ffn_norm: [layers]CT,
    output_norm: CT,
    /// The shared expert's gate vector `[1, 2048]` (GGUF stores it rank 1).
    shared_gate: [layers]CT,
    /// Gated DeltaNet `log(-ssm_a)`, per recurrent layer.
    a_log: [layers]?CT,
    /// PLE conv taps `[t-9, t-6, t-3, t]` as four `[1, 8192]` columns.
    ple_conv: [4]CT,
    ple_norm_key: CT,
    ple_norm_query: CT,
    ple_norm_conv: CT,
    /// `[8192, 4]` one-hot: a `[1, 4]` stream scale times it gives each
    /// stream's 2048 columns that stream's scale.
    stream_expand: CT,
    /// `[1, 2048]` ones, the bare RMS norm's weight, and the same as a
    /// `[2048, 1]` weight that broadcasts a scalar across a row.
    ones: CT,
    ones_column: CT,
    ple_cfg: [35]u64,
    /// `per_layer_token_embd` as mapped quantized bytes (see
    /// `PleTableFormat`; about 14 GB either way): the step reads its 16
    /// rows on the host, since a device gather over a table this size
    /// overflows 32-bit offsets.
    ple_table: []const u8,
    ple_table_format: PleTableFormat,
    /// The external scale `dequantizePleRow` multiplies by for `.e4m3`
    /// rows (unused, and left at its default, for `.q5_0`/`.iq4_nl`, whose
    /// blocks already carry their own scale).
    ple_scale: f32 = 1.0,

    pub fn deinit(self: *Constants, cb: *const ComputeBackend) void {
        for (self.hc_attn_norm ++ self.hc_ffn_norm ++ self.shared_gate) |tensor| cb.free(tensor);
        for (self.a_log) |tensor| if (tensor) |value| cb.free(value);
        for (self.ple_conv) |tensor| cb.free(tensor);
        for ([_]CT{ self.output_norm, self.ple_norm_key, self.ple_norm_query, self.ple_norm_conv, self.stream_expand, self.ones, self.ones_column }) |tensor| cb.free(tensor);
    }
};

fn hostF32(cb: *const ComputeBackend, allocator: std.mem.Allocator, name: []const u8) ![]f32 {
    const weight = try cb.getWeight(name);
    defer cb.free(weight);
    return cb.toFloat32(weight, allocator);
}

/// Device resident from the start: state and cache writes are device row
/// copies, which a backend declines for a host destination.
fn deviceF32(cb: *const ComputeBackend, values: []const f32, rows: usize, cols: usize) !CT {
    return cb.ensureDeviceResidentOwned(try cb.fromFloat32Shape(values, &.{ @intCast(rows), @intCast(cols) }));
}

fn rowVector(cb: *const ComputeBackend, allocator: std.mem.Allocator, name: []const u8, width: usize) !CT {
    const values = try hostF32(cb, allocator, name);
    defer allocator.free(values);
    if (values.len != width) return error.InvalidTensorShape;
    return deviceF32(cb, values, 1, width);
}

/// `ple_cfg` is the 35 `qwen4exp.ple.*` integers the n-gram hash reads:
/// 3 layer multipliers, then 16 head offsets and 16 head vocabulary sizes.
pub fn loadConstants(cb: *const ComputeBackend, allocator: std.mem.Allocator, ple_cfg: [35]u64, ple_table: []const u8, ple_table_format: PleTableFormat, ple_scale: f32) !Constants {
    var self: Constants = undefined;
    self.ple_cfg = ple_cfg;
    self.ple_table = ple_table;
    self.ple_table_format = ple_table_format;
    self.ple_scale = ple_scale;
    var name_buf: [128]u8 = undefined;
    for (0..layers) |layer| {
        self.hc_attn_norm[layer] = try rowVector(cb, allocator, try std.fmt.bufPrint(&name_buf, "blk.{d}.hc_attn_norm.weight", .{layer}), residual_width);
        self.hc_ffn_norm[layer] = try rowVector(cb, allocator, try std.fmt.bufPrint(&name_buf, "blk.{d}.hc_ffn_norm.weight", .{layer}), residual_width);
        self.shared_gate[layer] = try rowVector(cb, allocator, try std.fmt.bufPrint(&name_buf, "blk.{d}.ffn_gate_inp_shexp.weight", .{layer}), hidden);
        self.a_log[layer] = null;
        if (isAttentionLayer(layer)) continue;
        const ssm_a = try hostF32(cb, allocator, try std.fmt.bufPrint(&name_buf, "blk.{d}.ssm_a", .{layer}));
        defer allocator.free(ssm_a);
        if (ssm_a.len != value_heads) return error.InvalidTensorShape;
        for (ssm_a) |*value| value.* = @log(-value.*);
        self.a_log[layer] = try deviceF32(cb, ssm_a, 1, value_heads);
    }
    self.output_norm = try rowVector(cb, allocator, "output_hc_norm.weight", residual_width);
    self.ple_norm_key = try rowVector(cb, allocator, "blk.1.ple_norm_key.weight", residual_width);
    self.ple_norm_query = try rowVector(cb, allocator, "blk.1.ple_norm_query.weight", residual_width);
    self.ple_norm_conv = try rowVector(cb, allocator, "blk.1.ple_norm_conv.weight", residual_width);
    const conv = try hostF32(cb, allocator, "blk.1.ple_conv1d.weight");
    defer allocator.free(conv);
    if (conv.len != residual_width * 4) return error.InvalidTensorShape;
    const column = try allocator.alloc(f32, residual_width);
    defer allocator.free(column);
    for (&self.ple_conv, 0..) |*tap, j| {
        for (column, 0..) |*value, i| value.* = conv[i * 4 + j];
        tap.* = try deviceF32(cb, column, 1, residual_width);
    }
    const expand = try allocator.alloc(f32, residual_width * streams);
    defer allocator.free(expand);
    @memset(expand, 0);
    for (0..residual_width) |i| expand[i * streams + i / hidden] = 1;
    self.stream_expand = try deviceF32(cb, expand, residual_width, streams);
    const ones = try allocator.alloc(f32, hidden);
    defer allocator.free(ones);
    @memset(ones, 1);
    self.ones = try deviceF32(cb, ones, 1, hidden);
    self.ones_column = try deviceF32(cb, ones, hidden, 1);
    return self;
}

/// One sequence's state. Recurrent layers keep two slots, read and written
/// by position parity, so a step run again reads the same input.
const ScaleRow = struct { value: f32, width: usize, tensor: CT };

/// One image's projected embeddings and M-RoPE position plan, attached to a
/// `Sequence` before its first (and only) prefill call. The row span
/// `[span_offset, span_offset + span_count)` must fall entirely inside that
/// single prefill chunk: this does not support splitting an image-bearing
/// prompt across multiple `prefill` chunks. `mrope_positions` is axis-major
/// (`[temporal][height][width]`, each `prompt_len` long, see
/// `qwen3vl_plan.RequestPlan`) and only valid for that one call; every later
/// step (pure decode, one row at a time) continues with the ordinary scalar
/// `cb.rope` at `pos + mrope_position_delta`, which is exactly equivalent to
/// the multi-axis form once t == h == w.
pub const ImageOverlay = struct {
    span_offset: usize,
    span_count: usize,
    /// `[span_count, hidden]`, owned by the `Sequence` once attached.
    embeddings: CT,
    /// Axis-major, `prompt_len * 3` long, owned by the `Sequence`.
    mrope_positions: []const u32,
    prompt_len: usize,
    mrope_position_delta: i64,
};

pub const Sequence = struct {
    allocator: std.mem.Allocator,
    capacity: usize,
    image: ?ImageOverlay = null,
    k_cache: [layers / 4]CT,
    v_cache: [layers / 4]CT,
    conv: [layers - layers / 4][2]CT,
    recurrent: [layers - layers / 4][2]CT,
    /// The PLE conv input of the last ten positions, row `p % 10`.
    ple_ring: CT,
    tokens: std.ArrayList(i64) = .empty,
    /// Constant rows `scale` multiplies by when the backend has no scalar
    /// multiply, uploaded once.
    scale_rows: std.ArrayList(ScaleRow) = .empty,
    /// Whether routed experts go through `mulMatId` on the packed tensors
    /// (the backend's weights carry packed-expert views over the mapped
    /// checkpoint); cleared when the backend declines one.
    packed_experts: bool = false,
    /// Whether routes are chosen and consumed on the device
    /// (`moeDeviceRouted`); cleared when the backend declines.
    device_routes: bool = false,
    /// Whether routed experts are three independent NVFP4 matrices
    /// (`blk.L.ffn_{gate,up,down}_exps.{weight,scales,weight_scale_2,
    /// input_scale}`, the ModelOpt checkpoint's own layout) read through
    /// `ComputeBackend.moeRoutedExperts` with `separate_gate_up = true`,
    /// instead of the packed GGUF quantized tensors `moePerExpert`/
    /// `mulMatId` read. Set once by the caller from which checkpoint
    /// format opened the session; never toggled at runtime.
    nvfp4_experts: bool = false,
    /// Whether each step encodes into backend frames, submitted only at the
    /// step's host readbacks (router logits, the PLE gate) and its end.
    frames: bool = false,
    /// Which slot of each recurrent layer's two-slot `conv`/`recurrent` ring
    /// holds the *input* state for the next call, flipped once per call
    /// (not derived from position, so a call can advance `pos` by more than
    /// one row without reading and writing the same slot).
    parity: usize = 0,

    pub fn init(cb: *const ComputeBackend, allocator: std.mem.Allocator, capacity: usize) !Sequence {
        if (capacity > dense_attention_limit) return error.SequenceTooLong;
        var self: Sequence = .{ .allocator = allocator, .capacity = capacity, .k_cache = undefined, .v_cache = undefined, .conv = undefined, .recurrent = undefined, .ple_ring = undefined };
        const kv = try allocator.alloc(f32, capacity * kv_heads * attention_head_dim);
        defer allocator.free(kv);
        @memset(kv, 0);
        for (&self.k_cache, &self.v_cache) |*k, *v| {
            k.* = try deviceF32(cb, kv, capacity, kv_heads * attention_head_dim);
            v.* = try deviceF32(cb, kv, capacity, kv_heads * attention_head_dim);
        }
        const recurrent = try allocator.alloc(f32, value_heads * head_dim * head_dim);
        defer allocator.free(recurrent);
        @memset(recurrent, 0);
        const conv = try allocator.alloc(f32, conv_channels * 4);
        defer allocator.free(conv);
        @memset(conv, 0);
        for (&self.conv, &self.recurrent) |*conv_slots, *recurrent_slots| {
            for (conv_slots) |*slot| slot.* = try deviceF32(cb, conv, conv_channels, 4);
            for (recurrent_slots) |*slot| slot.* = try deviceF32(cb, recurrent, value_heads, head_dim * head_dim);
        }
        const ring = try allocator.alloc(f32, ple_window * residual_width);
        defer allocator.free(ring);
        @memset(ring, 0);
        self.ple_ring = try deviceF32(cb, ring, ple_window, residual_width);
        return self;
    }

    pub fn position(self: *const Sequence) usize {
        return self.tokens.items.len;
    }

    pub fn deinit(self: *Sequence, cb: *const ComputeBackend) void {
        for (self.scale_rows.items) |row| cb.free(row.tensor);
        self.scale_rows.deinit(self.allocator);
        for (self.k_cache ++ self.v_cache) |tensor| cb.free(tensor);
        for (self.conv ++ self.recurrent) |slots| for (slots) |tensor| cb.free(tensor);
        cb.free(self.ple_ring);
        self.tokens.deinit(self.allocator);
        if (self.image) |img| {
            cb.free(img.embeddings);
            self.allocator.free(img.mrope_positions);
        }
    }
};

/// `ANTFLY_QWEN4_OPS_TRACE=1`: print the host top-8 route selection (the
/// same ids/weights `moeSeparateGateUp`/`moePerExpert`/the packed path all
/// receive) beside the tensor stage stats, to tell "wrong experts chosen"
/// from "right experts, wrong math" when `moe_out` diverges.
fn traceRoutes(pos: usize, layer: usize, ids: *const [top_k]u32, weights: *const [top_k]f32) void {
    const env = @import("antfly_platform").env;
    if (!env.getenvBool("ANTFLY_QWEN4_OPS_TRACE") or pos != (env.getenvUsize("ANTFLY_QWEN4_OPS_TRACE_POS") orelse 0)) return;
    std.debug.print("qwen4 trace: layer={d} route_ids={any} route_weights={any}\n", .{ layer, ids.*, weights.* });
}

/// `ANTFLY_QWEN4_OPS_TRACE=1`: print each stage's tensor statistics at
/// position 0, to find where two backends part.
fn trace(cb: *const ComputeBackend, allocator: std.mem.Allocator, pos: usize, label: []const u8, layer: ?usize, tensor: CT) void {
    const env = @import("antfly_platform").env;
    if (!env.getenvBool("ANTFLY_QWEN4_OPS_TRACE") or pos != (env.getenvUsize("ANTFLY_QWEN4_OPS_TRACE_POS") orelse 0)) return;
    const values = cb.toFloat32(tensor, allocator) catch return;
    defer allocator.free(values);
    var sum: f64 = 0;
    var squares: f64 = 0;
    var nan: usize = 0;
    for (values) |v| {
        if (std.math.isNan(v) or std.math.isInf(v)) {
            nan += 1;
            continue;
        }
        sum += v;
        squares += @as(f64, v) * v;
    }
    std.debug.print("qwen4 trace: layer={d} {s} n={d} sum={e:.6} l2={e:.6} nonfinite={d} first={any}\n", .{ layer orelse 99, label, values.len, sum, @sqrt(squares), nan, values[0..@min(4, values.len)] });
}

const Step = struct {
    cb: *const ComputeBackend,
    allocator: std.mem.Allocator,
    constants: *const Constants,
    seq: *Sequence,
    /// The base position of this call: the position of row 0.
    pos: usize,
    /// The number of rows this call processes, starting at `pos`. Decode
    /// (`step`) always uses 1; a prefill chunk uses up to its chunk size.
    rows: usize = 1,
    name_buf: [128]u8 = undefined,
    framed: bool = false,

    /// `tensor` on the host; a framed step submits and waits for its frame
    /// first and opens the next one after.
    fn readback(self: *Step, tensor: CT) ![]f32 {
        if (!self.framed) return self.cb.toFloat32(tensor, self.allocator);
        try self.cb.decoderRuntimeSubmitAndWaitFrame();
        const values = try self.cb.toFloat32(tensor, self.allocator);
        errdefer self.allocator.free(values);
        self.framed = try self.beginFrame();
        return values;
    }

    /// A frame whose projections and norms may take the parallel row
    /// kernels (several outputs per SIMD group), as plan frames do.
    fn beginFrame(self: *Step) !bool {
        if (!try self.cb.decoderRuntimeBeginFrame()) return false;
        // ANTFLY_QWEN4_OPS_ORDERED_ROWS=1 keeps the one-output kernels.
        if (!@import("antfly_platform").env.getenvBool("ANTFLY_QWEN4_OPS_ORDERED_ROWS"))
            self.cb.decoderRuntimeSetParallelRowKernels(true);
        return true;
    }

    fn weight(self: *Step, layer: ?usize, name: []const u8) !CT {
        const key = if (layer) |l| try std.fmt.bufPrint(&self.name_buf, "blk.{d}.{s}", .{ l, name }) else name;
        return self.cb.getWeight(key);
    }

    fn project(self: *Step, input: CT, layer: ?usize, name: []const u8, in_dim: usize, out_dim: usize) !CT {
        const w = try self.weight(layer, name);
        defer self.cb.free(w);
        return self.cb.linearNoBias(input, w, self.rows, in_dim, out_dim);
    }

    /// `input * value` for a `[1, width]` row; a backend without a scalar
    /// multiply for it multiplies by a row of `value`.
    fn scale(self: *Step, input: CT, value: f32, width: usize) !CT {
        if (try self.cb.multiplyScalar(input, value)) |scaled| return scaled;
        for (self.seq.scale_rows.items) |row| if (row.value == value and row.width == width) return self.cb.multiply(input, row.tensor);
        var values: [residual_width]f32 = undefined;
        if (width > values.len) return error.InvalidTensorShape;
        @memset(values[0..width], value);
        const row = try deviceF32(self.cb, values[0..width], 1, width);
        errdefer self.cb.free(row);
        try self.seq.scale_rows.append(self.seq.allocator, .{ .value = value, .width = width, .tensor = row });
        return self.cb.multiply(input, row);
    }

    /// Normalize each stream of each of `self.rows` `[1, 8192]` rows by
    /// itself, times the per-stream weight `[1, 8192]` (broadcast over
    /// rows). Splitting each row's 8192 contiguous values into 4 separate
    /// 2048-wide sub-rows is a pure reshape, so this generalizes to any row
    /// count with no data movement beyond the existing single-row path.
    fn streamNorm(self: *Step, input: CT, stream_weight: CT) !CT {
        const split = (try self.cb.reshape2d(input, self.rows * streams, hidden)) orelse return error.UnsupportedOperation;
        defer self.cb.free(split);
        const normed = try self.cb.rmsNorm(split, self.constants.ones, hidden, eps);
        defer self.cb.free(normed);
        const flat = (try self.cb.reshape2d(normed, self.rows, residual_width)) orelse return error.UnsupportedOperation;
        defer self.cb.free(flat);
        return self.cb.multiply(flat, stream_weight);
    }

    /// A 2048-wide row per `self.rows` repeated into every stream.
    fn broadcastStreams(self: *Step, row: CT) !CT {
        const pair = try self.cb.concat(row, row, self.rows, hidden, hidden);
        defer self.cb.free(pair);
        return self.cb.concat(pair, pair, self.rows, 2 * hidden, 2 * hidden);
    }

    const Mix = struct { mixed: CT, inject: ?CT };

    /// The hyper-connection read: one 2048-wide input from the four streams.
    /// Tries the fused `multiStreamGatedRead` op first; a backend without it
    /// falls back to the same primitive composition this always used.
    fn mix(self: *Step, layer: ?usize, comptime which: []const u8, res: CT, stream_weight: CT) !Mix {
        errdefer std.log.err("qwen4 ops: {s} mix failed", .{which});
        const head = comptime std.mem.eql(u8, which, "output_hc");
        const low_width: usize = if (head) 256 else 260;
        const inject_width: usize = if (head) 0 else streams;
        const down_weight = try self.weight(layer, which ++ (if (head) "_down.weight" else "_down_inject.weight"));
        defer self.cb.free(down_weight);
        const up_weight = try self.weight(layer, which ++ "_up.weight");
        defer self.cb.free(up_weight);

        if (try self.cb.multiStreamGatedRead(&.{
            .res = res,
            .stream_weight = stream_weight,
            .down_weight = down_weight,
            .up_weight = up_weight,
            .rows = self.rows,
            .streams = streams,
            .hidden = hidden,
            .low_width = low_width,
            .gate_width = 256,
            .inject_width = inject_width,
            .scale = 0.25,
            .eps = eps,
        })) |fast| return .{ .mixed = fast.mixed, .inject = fast.inject };

        const normed = try self.streamNorm(res, stream_weight);
        defer self.cb.free(normed);
        const raw_low = try self.cb.linearNoBias(normed, down_weight, self.rows, residual_width, low_width);
        defer self.cb.free(raw_low);
        const low = try self.scale(raw_low, 0.25, low_width);
        defer self.cb.free(low);
        const gate_input = if (head) try self.cb.silu(low) else blk: {
            const front = try self.cb.sliceLastDim(low, 0, 256);
            defer self.cb.free(front);
            break :blk try self.cb.silu(front);
        };
        defer self.cb.free(gate_input);
        const gate = try self.cb.linearNoBias(gate_input, up_weight, self.rows, 256, residual_width);
        defer self.cb.free(gate);
        const gate_sigmoid = try self.cb.sigmoid(gate);
        defer self.cb.free(gate_sigmoid);
        const gated = try self.cb.multiply(normed, gate_sigmoid);
        defer self.cb.free(gated);
        var sum = try self.cb.sliceLastDim(gated, 0, hidden);
        errdefer self.cb.free(sum);
        for (1..streams) |s| {
            const part = try self.cb.sliceLastDim(gated, s * hidden, (s + 1) * hidden);
            defer self.cb.free(part);
            const next = try self.cb.add(sum, part);
            self.cb.free(sum);
            sum = next;
        }
        const mixed = try self.scale(sum, 1.0 / @as(f32, streams), hidden);
        self.cb.free(sum);
        return .{ .mixed = mixed, .inject = if (head) null else try self.cb.sliceLastDim(low, 256, 260) };
    }

    /// `res[s] += update * 2 * sigmoid(inject[s])`. Tries the fused
    /// `multiStreamGatedWrite` op first; a backend without it falls back to
    /// the same primitive composition this always used.
    fn addStreams(self: *Step, res: CT, update: CT, inject: CT) !CT {
        if (try self.cb.multiStreamGatedWrite(&.{
            .res = res,
            .update = update,
            .inject = inject,
            .rows = self.rows,
            .streams = streams,
            .hidden = hidden,
        })) |fast| return fast;

        const gate = try self.cb.sigmoid(inject);
        defer self.cb.free(gate);
        const doubled = try self.scale(gate, 2.0, streams);
        defer self.cb.free(doubled);
        const expanded = try self.cb.linearNoBias(doubled, self.constants.stream_expand, self.rows, streams, residual_width);
        defer self.cb.free(expanded);
        const repeated = try self.broadcastStreams(update);
        defer self.cb.free(repeated);
        const scaled = try self.cb.multiply(repeated, expanded);
        defer self.cb.free(scaled);
        return self.cb.add(res, scaled);
    }

    /// The hashed table row each of the 16 PLE heads reads at this position.
    /// `self.pos` is this call's single row (the caller always runs `ple`
    /// one row at a time, forcing `rows = 1` and `pos` to that row's
    /// absolute position, even inside a multi-row prefill chunk).
    fn pleRows(self: *Step) [16]i64 {
        const ids = self.seq.tokens.items;
        const cfg = &self.constants.ple_cfg;
        const at = self.pos;
        const p: i64 = if (at > 0) ids[at - 1] else end_of_text;
        const pp: i64 = if (at > 1 and p != end_of_text) ids[at - 2] else end_of_text;
        var rows: [16]i64 = undefined;
        for (&rows, 0..) |*row, h| {
            var mixed = @as(u64, @bitCast(ids[at])) *% cfg[0] ^ (@as(u64, @bitCast(p)) *% cfg[1]);
            if (h >= 8) mixed ^= @as(u64, @bitCast(pp)) *% cfg[2];
            row.* = @intCast(mixed % cfg[19 + h] + cfg[3 + h]);
        }
        return rows;
    }

    fn ple(self: *Step, res: CT) !CT {
        errdefer std.log.err("qwen4 ops: PLE failed", .{});
        const rows = self.pleRows();
        var values: [hidden]f32 = undefined;
        for (rows, 0..) |row, h| try dequantizePleRow(self.constants.ple_table_format, self.constants.ple_table, @intCast(row), self.constants.ple_scale, values[h * 128 ..][0..128]);
        const embedded = try deviceF32(self.cb, &values, 1, hidden);
        defer self.cb.free(embedded);
        trace(self.cb, self.allocator, self.pos, "ple_rows", 1, embedded);
        const raw_key = try self.project(embedded, 1, "ple_key.weight", hidden, residual_width);
        defer self.cb.free(raw_key);
        const value = try self.project(embedded, 1, "ple_value.weight", hidden, hidden);
        defer self.cb.free(value);
        trace(self.cb, self.allocator, self.pos, "ple_key_raw", 1, raw_key);
        trace(self.cb, self.allocator, self.pos, "ple_value", 1, value);
        const key = try self.streamNorm(raw_key, self.constants.ple_norm_key);
        defer self.cb.free(key);
        const query = try self.streamNorm(res, self.constants.ple_norm_query);
        defer self.cb.free(query);
        const product = try self.cb.multiply(key, query);
        defer self.cb.free(product);
        const host = try self.readback(product);
        defer self.allocator.free(host);
        var gates: [streams]f32 = undefined;
        for (&gates, 0..) |*gate, s| {
            var dot: f32 = 0;
            for (host[s * hidden ..][0..hidden]) |v| dot += v;
            const score = dot / @sqrt(@as(f32, hidden));
            const root = std.math.copysign(@sqrt(@max(@abs(score), 1e-6)), score);
            gate.* = 1.0 / (1.0 + @exp(-root));
        }
        const gate_row = try deviceF32(self.cb, &gates, 1, streams);
        defer self.cb.free(gate_row);
        const expanded = try self.cb.linearNoBias(gate_row, self.constants.stream_expand, 1, streams, residual_width);
        defer self.cb.free(expanded);
        const repeated = try self.broadcastStreams(value);
        defer self.cb.free(repeated);
        const gated = try self.cb.multiply(repeated, expanded);
        defer self.cb.free(gated);
        trace(self.cb, self.allocator, self.pos, "ple_gated", 1, gated);
        const conv_input = try self.streamNorm(gated, self.constants.ple_norm_conv);
        defer self.cb.free(conv_input);
        trace(self.cb, self.allocator, self.pos, "ple_conv_input", 1, conv_input);
        if (!try self.cb.copyRows2D(self.allocator, self.seq.ple_ring, self.pos % ple_window, conv_input, 0, 1, residual_width)) return error.UnsupportedOperation;
        // Taps t-9, t-6, t-3 and t over the ring of the last ten inputs.
        var conv: ?CT = null;
        defer if (conv) |tensor| self.cb.free(tensor);
        for (self.constants.ple_conv, 0..) |tap, j| {
            const back = 3 * (3 - j);
            if (self.pos < back) continue;
            const past = try self.cb.sliceRows2D(self.allocator, self.seq.ple_ring, (self.pos - back) % ple_window, 1, residual_width);
            defer self.cb.free(past);
            const term = try self.cb.multiply(past, tap);
            if (conv) |prior| {
                defer self.cb.free(term);
                conv = try self.cb.add(prior, term);
                self.cb.free(prior);
            } else conv = term;
        }
        trace(self.cb, self.allocator, self.pos, "ple_conv", 1, conv.?);
        const activated = try self.cb.silu(conv.?);
        defer self.cb.free(activated);
        const update = try self.cb.add(gated, activated);
        defer self.cb.free(update);
        return self.cb.add(res, update);
    }

    /// PLE only ever processes one row at a time: its ring buffer read and
    /// write is strictly position-ordered (a tap at `pos - 3` may land in
    /// the same chunk) and its gate needs a host readback. A multi-row
    /// chunk runs the single-row `ple` above once per row, in position
    /// order, temporarily forcing `rows = 1` and `pos` to that row's
    /// absolute position; this is a no-op for the existing single-row path.
    fn pleChunk(self: *Step, res: CT) !CT {
        if (self.rows == 1) return self.ple(res);
        const saved_rows = self.rows;
        const saved_pos = self.pos;
        defer {
            self.rows = saved_rows;
            self.pos = saved_pos;
        }
        const zeros = try self.allocator.alloc(f32, saved_rows * residual_width);
        defer self.allocator.free(zeros);
        @memset(zeros, 0);
        const output = try deviceF32(self.cb, zeros, saved_rows, residual_width);
        errdefer self.cb.free(output);
        for (0..saved_rows) |r| {
            self.rows = 1;
            self.pos = saved_pos + r;
            const row_res = try self.cb.sliceRows2D(self.allocator, res, r, 1, residual_width);
            defer self.cb.free(row_res);
            const row_updated = try self.ple(row_res);
            defer self.cb.free(row_updated);
            if (!try self.cb.copyRows2D(self.allocator, output, r, row_updated, 0, 1, residual_width)) return error.UnsupportedOperation;
        }
        return output;
    }

    /// Partial NeoX RoPE on the first `rope_dim` of each `attention_head_dim`
    /// (64 of 256), scalar position `self.pos` for an ordinary request. With
    /// an attached image, the one prefill call spanning the whole prompt
    /// (`self.pos == 0`, `self.rows == img.prompt_len`) instead rotates with
    /// the M-RoPE plan's three axis-major position arrays; every later call
    /// (pure decode) is scalar again, offset by `mrope_position_delta` --
    /// equivalent to the multi-axis form once t == h == w, which holds for
    /// every row once the prompt's one image has been consumed.
    fn ropeOrMrope(self: *Step, flat: CT, heads: usize) !CT {
        const img = self.seq.image orelse
            return self.cb.rope(flat, self.rows, attention_head_dim, rope_dim, rope_theta, 1.0, self.pos, false);
        if (self.pos == 0 and self.rows == img.prompt_len) {
            return (try self.cb.partialMrope(flat, self.rows, heads, attention_head_dim, rope_theta, 1.0, img.mrope_positions, mrope_sections)) orelse
                error.UnsupportedQwen4MropeBackend;
        }
        if (self.rows != 1) return error.UnsupportedQwen4ImageChunking;
        const offset = @as(i64, @intCast(self.pos)) + img.mrope_position_delta;
        if (offset < 0) return error.UnsupportedQwen4ImageChunking;
        return self.cb.rope(flat, self.rows, attention_head_dim, rope_dim, rope_theta, 1.0, @intCast(offset), false);
    }

    fn attention(self: *Step, layer: usize, mixed: CT) !CT {
        errdefer std.log.err("qwen4 ops: attention failed", .{});
        const q_full = try self.project(mixed, layer, "attn_q.weight", hidden, attention_heads * attention_head_dim * 2);
        defer self.cb.free(q_full);
        const split = try self.cb.splitPerHeadGate(q_full, self.rows, attention_heads, attention_head_dim);
        defer self.cb.free(split.query);
        defer self.cb.free(split.gate);
        const raw_k = try self.project(mixed, layer, "attn_k.weight", hidden, kv_heads * attention_head_dim);
        defer self.cb.free(raw_k);
        const v = try self.project(mixed, layer, "attn_v.weight", hidden, kv_heads * attention_head_dim);
        defer self.cb.free(v);
        const q_rows = (try self.cb.reshape2d(split.query, self.rows * attention_heads, attention_head_dim)) orelse return error.UnsupportedOperation;
        defer self.cb.free(q_rows);
        const k_rows = (try self.cb.reshape2d(raw_k, self.rows * kv_heads, attention_head_dim)) orelse return error.UnsupportedOperation;
        defer self.cb.free(k_rows);
        const q_norm_w = try self.weight(layer, "attn_q_norm.weight");
        defer self.cb.free(q_norm_w);
        const k_norm_w = try self.weight(layer, "attn_k_norm.weight");
        defer self.cb.free(k_norm_w);
        const q_normed = try self.cb.rmsNorm(q_rows, q_norm_w, attention_head_dim, eps);
        defer self.cb.free(q_normed);
        const k_normed = try self.cb.rmsNorm(k_rows, k_norm_w, attention_head_dim, eps);
        defer self.cb.free(k_normed);
        const q_flat = (try self.cb.reshape2d(q_normed, self.rows, attention_heads * attention_head_dim)) orelse return error.UnsupportedOperation;
        defer self.cb.free(q_flat);
        const k_flat = (try self.cb.reshape2d(k_normed, self.rows, kv_heads * attention_head_dim)) orelse return error.UnsupportedOperation;
        defer self.cb.free(k_flat);
        const q = try self.ropeOrMrope(q_flat, attention_heads);
        defer self.cb.free(q);
        const k = try self.ropeOrMrope(k_flat, kv_heads);
        defer self.cb.free(k);
        const index = attentionIndex(layer);
        const attended = try self.cb.cacheAppendAttention(self.allocator, q, k, v, self.seq.k_cache[index], self.seq.v_cache[index], self.pos, self.rows, attention_heads, kv_heads, attention_head_dim, 0);
        defer self.cb.free(attended);
        const gate = try self.cb.sigmoid(split.gate);
        defer self.cb.free(gate);
        const gated = try self.cb.multiply(attended, gate);
        defer self.cb.free(gated);
        return self.project(gated, layer, "attn_output.weight", attention_heads * attention_head_dim, hidden);
    }

    fn recurrent(self: *Step, layer: usize, mixed: CT) !CT {
        errdefer std.log.err("qwen4 ops: gated delta failed", .{});
        const qkvz = try self.project(mixed, layer, "attn_qkv_gate.weight", hidden, conv_channels + value_heads * head_dim);
        defer self.cb.free(qkvz);
        const ba = try self.project(mixed, layer, "ssm_beta_alpha.weight", hidden, 2 * value_heads);
        defer self.cb.free(ba);
        const qkv = try self.cb.sliceLastDim(qkvz, 0, conv_channels);
        defer self.cb.free(qkv);
        const z = try self.cb.sliceLastDim(qkvz, conv_channels, conv_channels + value_heads * head_dim);
        defer self.cb.free(z);
        const beta = try self.cb.sliceLastDim(ba, 0, value_heads);
        defer self.cb.free(beta);
        const alpha = try self.cb.sliceLastDim(ba, value_heads, 2 * value_heads);
        defer self.cb.free(alpha);
        const conv_w = try self.weight(layer, "ssm_conv1d.weight");
        defer self.cb.free(conv_w);
        const dt_bias = try self.weight(layer, "ssm_dt.bias");
        defer self.cb.free(dt_bias);
        const norm_w = try self.weight(layer, "ssm_norm.weight");
        defer self.cb.free(norm_w);
        const index = recurrentIndex(layer);
        // `seq.parity` names which slot holds the state to read, flipped
        // once per `Step.run()` call regardless of how many rows that call
        // processes; `self.pos % 2` would read and write the same slot for
        // an even-sized multi-row chunk.
        const parity = self.seq.parity;
        const request: ops.GatedDeltaStepRequest = .{
            .mixed = qkv,
            .z = z,
            .beta = beta,
            .a = alpha,
            .conv_weight = conv_w,
            .a_log = self.constants.a_log[layer].?,
            .dt_bias = dt_bias,
            .norm_weight = norm_w,
            .conv_in = self.seq.conv[index][parity],
            .conv_out = self.seq.conv[index][1 - parity],
            .recurrent_in = self.seq.recurrent[index][parity],
            .recurrent_out = self.seq.recurrent[index][1 - parity],
            .rows = self.rows,
            .key_heads = key_heads,
            .value_heads = value_heads,
            .key_head_dim = head_dim,
            .value_head_dim = head_dim,
            .kernel = 4,
            .eps = eps,
            .head_map = .tiled,
            .gate = .sigmoid,
        };
        // ANTFLY_QWEN4_OPS_HOST_GATED_DELTA=1 forces the host fallback even
        // when the backend's own kernel would otherwise take the request,
        // to exercise it against a real model (it has no shape it declines
        // for Qwen4's config, so it never runs on its own).
        const core = if (@import("antfly_platform").env.getenvBool("ANTFLY_QWEN4_OPS_HOST_GATED_DELTA"))
            try self.hostGatedDelta(&request)
        else
            (try self.cb.gatedDeltaStep(&request)) orelse try self.hostGatedDelta(&request);
        defer self.cb.free(core);
        return self.project(core, layer, "ssm_out.weight", value_heads * head_dim, hidden);
    }

    /// `gatedDeltaStep` on the host, for a backend whose kernels lack the
    /// tiled head map or sigmoid gate: read the inputs and the state slot,
    /// step, and write the next slot.
    fn hostGatedDelta(self: *Step, request: *const ops.GatedDeltaStepRequest) !CT {
        const a = self.allocator;
        const read = struct {
            fn f(cb: *const ComputeBackend, allocator: std.mem.Allocator, tensor: CT) ![]f32 {
                return cb.toFloat32(tensor, allocator);
            }
        }.f;
        const mixed = try read(self.cb, a, request.mixed);
        defer a.free(mixed);
        const z = try read(self.cb, a, request.z);
        defer a.free(z);
        const beta = try read(self.cb, a, request.beta);
        defer a.free(beta);
        const alpha = try read(self.cb, a, request.a);
        defer a.free(alpha);
        const conv_weight = try read(self.cb, a, request.conv_weight);
        defer a.free(conv_weight);
        const a_log = try read(self.cb, a, request.a_log);
        defer a.free(a_log);
        const dt_bias = try read(self.cb, a, request.dt_bias);
        defer a.free(dt_bias);
        const norm_weight = try read(self.cb, a, request.norm_weight);
        defer a.free(norm_weight);
        const conv = try read(self.cb, a, request.conv_in);
        defer a.free(conv);
        const matrix = try read(self.cb, a, request.recurrent_in);
        defer a.free(matrix);
        const output = try a.alloc(f32, request.rows * request.value_heads * request.value_head_dim);
        defer a.free(output);
        try @import("gpt.zig").gatedDeltaStepHost(mixed, z, beta, alpha, conv_weight, a_log, dt_bias, norm_weight, conv, matrix, output, request.rows, request.key_heads, request.value_heads, request.key_head_dim, request.value_head_dim, request.kernel, request.eps, request.head_map, request.gate);
        for ([_]struct { CT, []const f32, usize }{ .{ request.conv_out, conv, request.kernel }, .{ request.recurrent_out, matrix, request.key_head_dim * request.value_head_dim } }) |entry| {
            const rows = entry[1].len / entry[2];
            const fresh = try deviceF32(self.cb, entry[1], rows, entry[2]);
            defer self.cb.free(fresh);
            if (!try self.cb.copyRows2D(a, entry[0], 0, fresh, 0, rows, entry[2])) return error.UnsupportedOperation;
        }
        return deviceF32(self.cb, output, request.rows, request.value_heads * request.value_head_dim);
    }

    /// Top 8 of 256 experts by router logit, weighted by a softmax over
    /// the eight, plus the shared expert scaled by `sigmoid(shared_gate)`.
    fn moe(self: *Step, layer: usize, mixed: CT) !CT {
        errdefer std.log.err("qwen4 ops: MoE failed", .{});
        const router = try self.project(mixed, layer, "ffn_gate_inp.weight", hidden, experts);
        defer self.cb.free(router);
        trace(self.cb, self.allocator, self.pos, "router_logits", layer, router);
        if (self.seq.device_routes) {
            if (try self.moeDeviceRouted(layer, mixed, router)) |routed| {
                defer self.cb.free(routed);
                const shared = try self.sharedExpert(layer, mixed);
                defer self.cb.free(shared);
                return self.cb.add(shared, routed);
            }
            std.log.warn("qwen4 ops: device-routed experts declined; routing on the host", .{});
            self.seq.device_routes = false;
        }
        if (self.rows > 1) return self.moeHostRoutedChunk(layer, mixed, router);
        return self.moeHostRouted(layer, mixed, router);
    }

    /// `mixed`/`router` cover more than one row and device routing is off
    /// (or was just declined): host routing picks each row's experts by
    /// reading its router logits back one row at a time, so route each row
    /// of the chunk through the single-row host path below rather than
    /// batching the rare, degraded fallback too.
    fn moeHostRoutedChunk(self: *Step, layer: usize, mixed: CT, router: CT) !CT {
        const saved_rows = self.rows;
        defer self.rows = saved_rows;
        var output: ?CT = null;
        errdefer if (output) |tensor| self.cb.free(tensor);
        for (0..saved_rows) |r| {
            const mixed_row = try self.cb.sliceRows2D(self.allocator, mixed, r, 1, hidden);
            defer self.cb.free(mixed_row);
            const router_row = try self.cb.sliceRows2D(self.allocator, router, r, 1, experts);
            defer self.cb.free(router_row);
            self.rows = 1;
            const row_result = try self.moeHostRouted(layer, mixed_row, router_row);
            self.rows = saved_rows;
            defer self.cb.free(row_result);
            if (output == null) {
                const zeros = try self.allocator.alloc(f32, saved_rows * hidden);
                defer self.allocator.free(zeros);
                @memset(zeros, 0);
                output = try deviceF32(self.cb, zeros, saved_rows, hidden);
            }
            if (!try self.cb.copyRows2D(self.allocator, output.?, r, row_result, 0, 1, hidden)) return error.UnsupportedOperation;
        }
        return output.?;
    }

    /// Single-row host routing: read `router`'s 256 logits back, pick the
    /// top 8, and combine them (packed `mulMatId` when available, else one
    /// linear per expert).
    fn moeHostRouted(self: *Step, layer: usize, mixed: CT, router: CT) !CT {
        const logits = try self.readback(router);
        defer self.allocator.free(logits);
        var ids: [top_k]u32 = undefined;
        var chosen: [top_k]f32 = undefined;
        var taken: [experts]bool = @splat(false);
        for (&ids, &chosen) |*id, *value| {
            var best: usize = 0;
            var best_value = -std.math.inf(f32);
            for (logits, 0..) |logit, e| if (!taken[e] and logit > best_value) {
                best = e;
                best_value = logit;
            };
            taken[best] = true;
            id.* = @intCast(best);
            value.* = best_value;
        }
        var weights: [top_k]f32 = undefined;
        var total: f32 = 0;
        for (&weights, chosen) |*w, value| {
            w.* = @exp(value - chosen[0]);
            total += w.*;
        }
        for (&weights) |*w| w.* /= total;
        traceRoutes(self.pos, layer, &ids, &weights);

        if (self.seq.nvfp4_experts) return self.moeSeparateGateUp(layer, mixed, &ids, &weights);
        if (!self.seq.packed_experts) return self.moePerExpert(layer, mixed, &ids, &weights);
        const repeated = blk: {
            var rows = try self.cb.concat(mixed, mixed, 1, hidden, hidden);
            errdefer self.cb.free(rows);
            var width: usize = 2;
            while (width < top_k) : (width *= 2) {
                const next = try self.cb.concat(rows, rows, 1, width * hidden, width * hidden);
                self.cb.free(rows);
                rows = next;
            }
            const shaped = (try self.cb.reshape2d(rows, top_k, hidden)) orelse return error.UnsupportedOperation;
            self.cb.free(rows);
            break :blk shaped;
        };
        defer self.cb.free(repeated);
        const gate_w = try self.weight(layer, "ffn_gate_exps.weight");
        defer self.cb.free(gate_w);
        const up_w = try self.weight(layer, "ffn_up_exps.weight");
        defer self.cb.free(up_w);
        const down_w = try self.weight(layer, "ffn_down_exps.weight");
        defer self.cb.free(down_w);
        const gate = (try self.cb.mulMatId(&.{ .input = repeated, .expert_ids = &ids, .weight = gate_w, .rows = top_k, .in_dim = hidden, .out_dim = expert_width })) orelse {
            std.log.warn("qwen4 ops: mulMatId over packed experts declined; one linear per expert", .{});
            self.seq.packed_experts = false;
            return self.moePerExpert(layer, mixed, &ids, &weights);
        };
        defer self.cb.free(gate);
        const up = (try self.cb.mulMatId(&.{ .input = repeated, .expert_ids = &ids, .weight = up_w, .rows = top_k, .in_dim = hidden, .out_dim = expert_width })) orelse return error.UnsupportedOperation;
        defer self.cb.free(up);
        const activated = try self.swiglu(gate, up);
        defer self.cb.free(activated);
        const down = (try self.cb.mulMatId(&.{ .input = activated, .expert_ids = &ids, .weight = down_w, .rows = top_k, .in_dim = expert_width, .out_dim = hidden })) orelse return error.UnsupportedOperation;
        defer self.cb.free(down);
        // The shared expert plus the route-weighted rows in one scatter-add
        // where the backend has it.
        {
            const shared = try self.sharedExpert(layer, mixed);
            defer self.cb.free(shared);
            const zero_rows: [top_k]u32 = @splat(0);
            if (try self.cb.moeScatterAdd(shared, &zero_rows, &weights, down, top_k, hidden)) |combined| return combined;
        }
        // The route-weighted sum of the eight expert rows.
        var routed: ?CT = null;
        errdefer if (routed) |tensor| self.cb.free(tensor);
        for (weights, 0..) |route_weight, j| {
            const row = try self.cb.sliceRows2D(self.allocator, down, j, 1, hidden);
            defer self.cb.free(row);
            const term = try self.scale(row, route_weight, hidden);
            if (routed) |prior| {
                defer self.cb.free(term);
                routed = try self.cb.add(prior, term);
                self.cb.free(prior);
            } else routed = term;
        }

        defer self.cb.free(routed.?);
        return self.addShared(layer, mixed, routed.?);
    }

    /// Routes chosen and consumed on the device (no readback): the
    /// backend's `moeDeviceRouted` over the packed expert tensors.
    fn moeDeviceRouted(self: *Step, layer: usize, mixed: CT, router: CT) !?CT {
        const gate_w = try self.weight(layer, "ffn_gate_exps.weight");
        defer self.cb.free(gate_w);
        const up_w = try self.weight(layer, "ffn_up_exps.weight");
        defer self.cb.free(up_w);
        const down_w = try self.weight(layer, "ffn_down_exps.weight");
        defer self.cb.free(down_w);
        return self.cb.moeDeviceRouted(&.{
            .layer_index = layer,
            .input = mixed,
            .router_logits = router,
            .w1 = gate_w,
            .w3 = up_w,
            .w2 = down_w,
            .expert_scale = null,
            .total = self.rows,
            .hidden_size = hidden,
            .inter_size = expert_width,
            .num_experts = experts,
            .top_k = top_k,
            .activation = .silu,
        });
    }

    /// Each selected expert as its own linear over a per-expert view of the
    /// packed tensor (`blk.L.ffn_*_exps.weight#e`), for a backend whose
    /// `mulMatId` does not take the packed quantization.
    fn moePerExpert(self: *Step, layer: usize, mixed: CT, ids: *const [top_k]u32, weights: *const [top_k]f32) !CT {
        var routed: ?CT = null;
        defer if (routed) |tensor| self.cb.free(tensor);
        var key_buf: [128]u8 = undefined;
        for (ids, weights) |id, route_weight| {
            const gate = try self.project(mixed, layer, try std.fmt.bufPrint(&key_buf, "ffn_gate_exps.weight#{d}", .{id}), hidden, expert_width);
            defer self.cb.free(gate);
            const up = try self.project(mixed, layer, try std.fmt.bufPrint(&key_buf, "ffn_up_exps.weight#{d}", .{id}), hidden, expert_width);
            defer self.cb.free(up);
            const activated = try self.swiglu(gate, up);
            defer self.cb.free(activated);
            const down = try self.project(activated, layer, try std.fmt.bufPrint(&key_buf, "ffn_down_exps.weight#{d}", .{id}), expert_width, hidden);
            defer self.cb.free(down);
            const term = try self.scale(down, route_weight, hidden);
            if (routed) |prior| {
                defer self.cb.free(term);
                routed = try self.cb.add(prior, term);
                self.cb.free(prior);
            } else routed = term;
        }
        return self.addShared(layer, mixed, routed.?);
    }

    /// The routed (top-8 of 256) experts as three independent NVFP4
    /// matrices (the ModelOpt checkpoint's own layout; see
    /// `architectures/qwen4_nvfp4_weights.zig`'s `experts`), through the
    /// generic block-scaled routed-experts op with
    /// `separate_gate_up = true`. `ids`/`weights` are the same host top-8
    /// softmax selection `moeHostRouted` already computed; this just
    /// uploads them so `ComputeBackend.moeRoutedExperts`'s `selected`
    /// bypass skips its own (sigmoid-biased, device-side) route selection,
    /// which does not match Qwen4's plain softmax over raw router logits.
    fn moeSeparateGateUp(self: *Step, layer: usize, mixed: CT, ids: *const [top_k]u32, weights: *const [top_k]f32) !CT {
        var ids_i32: [top_k]i32 = undefined;
        for (&ids_i32, ids) |*dst, id| dst.* = @intCast(id);
        const route_ids = (try self.cb.fromInt32Shape(&ids_i32, &.{top_k})) orelse return error.UnsupportedOperation;
        defer self.cb.free(route_ids);
        const route_weights = try deviceF32(self.cb, weights, 1, top_k);
        defer self.cb.free(route_weights);
        const gate_w = try self.weight(layer, "ffn_gate_exps.weight");
        defer self.cb.free(gate_w);
        const gate_s = try self.weight(layer, "ffn_gate_exps.scales");
        defer self.cb.free(gate_s);
        const gate_a = try self.weight(layer, "ffn_gate_exps.weight_scale_2");
        defer self.cb.free(gate_a);
        const gate_in = try self.weight(layer, "ffn_gate_exps.input_scale");
        defer self.cb.free(gate_in);
        const up_w = try self.weight(layer, "ffn_up_exps.weight");
        defer self.cb.free(up_w);
        const up_s = try self.weight(layer, "ffn_up_exps.scales");
        defer self.cb.free(up_s);
        const up_a = try self.weight(layer, "ffn_up_exps.weight_scale_2");
        defer self.cb.free(up_a);
        const up_in = try self.weight(layer, "ffn_up_exps.input_scale");
        defer self.cb.free(up_in);
        const down_w = try self.weight(layer, "ffn_down_exps.weight");
        defer self.cb.free(down_w);
        const down_s = try self.weight(layer, "ffn_down_exps.scales");
        defer self.cb.free(down_s);
        const down_a = try self.weight(layer, "ffn_down_exps.weight_scale_2");
        defer self.cb.free(down_a);
        const down_in = try self.weight(layer, "ffn_down_exps.input_scale");
        defer self.cb.free(down_in);
        const denominator = try self.weight(null, "ffn_exps.denominator");
        defer self.cb.free(denominator);
        const routed = (try self.cb.moeRoutedExperts(&.{
            .layer_index = layer,
            .input = mixed,
            .route_ids = route_ids,
            .route_weights = route_weights,
            .w1 = gate_w,
            .w3 = up_w,
            .w2 = down_w,
            .expert_scale = null,
            .total = 1,
            .hidden_size = hidden,
            .inter_size = expert_width,
            .num_experts = experts,
            .top_k = top_k,
            .activation = .silu,
            .block_scaled_format = .nvfp4,
            .separate_gate_up = true,
            .gate_up_scales = gate_s,
            .gate_up_amax = gate_a,
            .gate_up_denominator = denominator,
            .up_scales = up_s,
            .up_amax = up_a,
            .up_denominator = denominator,
            .down_scales = down_s,
            .down_amax = down_a,
            .down_denominator = denominator,
            .calibrated_gate_scale = gate_in,
            .calibrated_up_scale = up_in,
            .calibrated_down_scale = down_in,
            .no_cap = true,
            // The checkpoint's calibrated `input_scale` for the down
            // projection assumes the unweighted SwiGLU magnitude (so does
            // the hand-built ModelOpt NVFP4 graph's `combine_routed_bf16`);
            // apply the route weight after the down projection instead of
            // to the activation, or the down quantizer sees a shrunk
            // activation against a calibration scale sized for the
            // unweighted one and most of the signal underflows to zero.
            .weight_after_projection = true,
        })) orelse return error.UnsupportedOperation;
        defer self.cb.free(routed);
        return self.addShared(layer, mixed, routed);
    }

    /// `routed + shared_expert(mixed) * sigmoid(shared_gate(mixed))`.
    fn addShared(self: *Step, layer: usize, mixed: CT, routed: CT) !CT {
        trace(self.cb, self.allocator, self.pos, "moe_routed_sum", layer, routed);
        const shared_scaled = try self.sharedExpert(layer, mixed);
        defer self.cb.free(shared_scaled);
        trace(self.cb, self.allocator, self.pos, "shared_out", layer, shared_scaled);
        return self.cb.add(shared_scaled, routed);
    }

    /// `shared_expert(mixed) * sigmoid(shared_gate(mixed))`.
    fn sharedExpert(self: *Step, layer: usize, mixed: CT) !CT {
        const shared_gate_proj = try self.project(mixed, layer, "ffn_gate_shexp.weight", hidden, expert_width);
        defer self.cb.free(shared_gate_proj);
        const shared_up = try self.project(mixed, layer, "ffn_up_shexp.weight", hidden, expert_width);
        defer self.cb.free(shared_up);
        const shared_activated = try self.swiglu(shared_gate_proj, shared_up);
        defer self.cb.free(shared_activated);
        const shared = try self.project(shared_activated, layer, "ffn_down_shexp.weight", expert_width, hidden);
        defer self.cb.free(shared);
        trace(self.cb, self.allocator, self.pos, "shared_down", layer, shared);
        const shared_logit = try self.cb.linearNoBias(mixed, self.constants.shared_gate[layer], self.rows, hidden, 1);
        defer self.cb.free(shared_logit);
        trace(self.cb, self.allocator, self.pos, "shared_gate", layer, shared_logit);
        const shared_scale = try self.cb.sigmoid(shared_logit);
        defer self.cb.free(shared_scale);
        const scale_row = try self.cb.linearNoBias(shared_scale, self.constants.ones_column, self.rows, 1, hidden);
        defer self.cb.free(scale_row);
        return self.cb.multiply(shared, scale_row);
    }

    /// `g * sigmoid(g) * u`.
    fn swiglu(self: *Step, gate: CT, up: CT) !CT {
        const activated = try self.cb.silu(gate);
        defer self.cb.free(activated);
        return self.cb.multiply(activated, up);
    }

    fn run(self: *Step) !CT {
        self.framed = self.seq.frames and try self.beginFrame();
        defer self.cb.decoderRuntimeSetParallelRowKernels(false);
        errdefer if (self.framed) self.cb.decoderRuntimeCancelFrame() catch {};
        const logits = try self.forward();
        if (self.framed) try self.cb.decoderRuntimeSubmitAndWaitFrame();
        return logits;
    }

    fn forward(self: *Step) !CT {
        errdefer std.log.err("qwen4 ops: step at {d} failed", .{self.pos});
        const ids = self.seq.tokens.items[self.pos..][0..self.rows];
        const table = try self.weight(null, "token_embd.weight");
        defer self.cb.free(table);
        const embedded = self.cb.embeddingLookup(table, ids, self.rows, hidden) catch |err| {
            std.log.err("qwen4 ops: token embedding failed: {s}", .{@errorName(err)});
            return err;
        };
        defer self.cb.free(embedded);
        if (self.seq.image) |img| {
            if (self.pos == 0 and self.rows == img.prompt_len) {
                if (!try self.cb.copyRows2D(self.allocator, embedded, img.span_offset, img.embeddings, 0, img.span_count, hidden))
                    return error.UnsupportedQwen4ImageOverlay;
            }
        }
        var res = try self.broadcastStreams(embedded);
        defer self.cb.free(res);
        trace(self.cb, self.allocator, self.pos, "embed", null, embedded);
        for (0..layers) |layer| {
            errdefer std.log.err("qwen4 ops: in layer {d}", .{layer});
            if (layer == 1) {
                const next = try self.pleChunk(res);
                self.cb.free(res);
                res = next;
            }
            trace(self.cb, self.allocator, self.pos, "res", layer, res);
            const attn = try self.mix(layer, "hc_attn", res, self.constants.hc_attn_norm[layer]);
            trace(self.cb, self.allocator, self.pos, "attn_mixed", layer, attn.mixed);
            defer self.cb.free(attn.mixed);
            defer self.cb.free(attn.inject.?);
            const update = if (isAttentionLayer(layer)) try self.attention(layer, attn.mixed) else try self.recurrent(layer, attn.mixed);
            defer self.cb.free(update);
            trace(self.cb, self.allocator, self.pos, "mixer_out", layer, update);
            const after_attn = try self.addStreams(res, update, attn.inject.?);
            self.cb.free(res);
            res = after_attn;
            const ffn = try self.mix(layer, "hc_ffn", res, self.constants.hc_ffn_norm[layer]);
            defer self.cb.free(ffn.mixed);
            defer self.cb.free(ffn.inject.?);
            trace(self.cb, self.allocator, self.pos, "ffn_mixed", layer, ffn.mixed);
            const moe_out = try self.moe(layer, ffn.mixed);
            defer self.cb.free(moe_out);
            trace(self.cb, self.allocator, self.pos, "moe_out", layer, moe_out);
            const after_ffn = try self.addStreams(res, moe_out, ffn.inject.?);
            self.cb.free(res);
            res = after_ffn;
            // The device starts on each layer while the host encodes the
            // next, instead of idling until the frame submits.
            if (self.framed) self.cb.decoderRuntimeStreamFrame();
        }
        // Flip the recurrent layers' ping-pong parity exactly once for this
        // call, however many rows it advanced `pos` by.
        self.seq.parity = 1 - self.seq.parity;
        const head = try self.mix(null, "output_hc", res, self.constants.output_norm);
        defer self.cb.free(head.mixed);
        if (self.rows == 1) return self.project(head.mixed, null, "output.weight", hidden, vocab);
        // Only the last row's logits pick the next generated token: skip
        // the 248320-wide vocab projection for the discarded earlier rows.
        const last = try self.cb.sliceRows2D(self.allocator, head.mixed, self.rows - 1, 1, hidden);
        defer self.cb.free(last);
        const saved_rows = self.rows;
        self.rows = 1;
        defer self.rows = saved_rows;
        return self.project(last, null, "output.weight", hidden, vocab);
    }
};

/// Append `token` and run its step: the logits for the next token, `[1, vocab]`.
pub fn step(cb: *const ComputeBackend, allocator: std.mem.Allocator, constants: *const Constants, seq: *Sequence, token: i64) !CT {
    if (seq.position() >= seq.capacity) return error.SequenceTooLong;
    try seq.tokens.append(seq.allocator, token);
    errdefer _ = seq.tokens.pop();
    var state: Step = .{ .cb = cb, .allocator = allocator, .constants = constants, .seq = seq, .pos = seq.position() - 1 };
    return state.run();
}

/// Append `tokens` and run the prompt through in row-batched chunks of up
/// to `chunk_size` rows each (the last chunk may be smaller) instead of one
/// single-row `step` per token. Decode still goes through `step`, one row
/// at a time; this is for prefill only. Returns the logits for the last
/// token, `[1, vocab]` — the same tensor `step`-per-token would have left
/// after the last token, since only the final row's logits are used to
/// pick the next generated token.
pub fn prefill(cb: *const ComputeBackend, allocator: std.mem.Allocator, constants: *const Constants, seq: *Sequence, tokens: []const i64, chunk_size: usize) !CT {
    if (tokens.len == 0 or chunk_size == 0) return error.InvalidArguments;
    if (seq.position() + tokens.len > seq.capacity) return error.SequenceTooLong;
    var logits: ?CT = null;
    errdefer if (logits) |tensor| cb.free(tensor);
    var at: usize = 0;
    while (at < tokens.len) {
        const n = @min(chunk_size, tokens.len - at);
        const base = seq.position();
        try seq.tokens.appendSlice(seq.allocator, tokens[at..][0..n]);
        errdefer seq.tokens.shrinkRetainingCapacity(seq.tokens.items.len - n);
        var state: Step = .{ .cb = cb, .allocator = allocator, .constants = constants, .seq = seq, .pos = base, .rows = n };
        const next = try state.run();
        if (logits) |prior| cb.free(prior);
        logits = next;
        at += n;
    }
    return logits.?;
}

/// The greedy next token after `logits`.
pub fn greedy(cb: *const ComputeBackend, allocator: std.mem.Allocator, logits: CT) !u32 {
    if (@import("antfly_platform").env.getenvBool("ANTFLY_QWEN4_OPS_TRACE")) {
        // The device argmax path below never brings logits to the host, so
        // route through the CPU fallback instead when tracing is on and
        // print the top-5 margin, in the same format the hand-built graph's
        // own top-5 print uses, so the two backends compare directly at the
        // position where they part.
        const values = try cb.toFloat32(logits, allocator);
        defer allocator.free(values);
        printTop5(values);
        return @intCast(std.mem.indexOfMax(f32, values));
    }
    if (try cb.argmaxRowsSuppress(logits, 0, 1, vocab, &.{}, allocator)) |picked| {
        defer allocator.free(picked);
        return picked[0];
    }
    const values = try cb.toFloat32(logits, allocator);
    defer allocator.free(values);
    return @intCast(std.mem.indexOfMax(f32, values));
}

/// `ANTFLY_QWEN4_OPS_TRACE=1` bisect helper: print the 5 highest logits
/// (id, value) in the same "qwen4 trace: top5 ..." line format the
/// hand-built graph's own print uses (`qwen4_graph.zig`'s `printTop5`), so a
/// position's margin between two candidate next-token ids compares directly
/// across backends.
fn printTop5(values: []const f32) void {
    var top_idx: [5]usize = @splat(0);
    var top_val: [5]f32 = @splat(-std.math.inf(f32));
    for (values, 0..) |v, i| {
        if (v <= top_val[4]) continue;
        var pos: usize = 4;
        while (pos > 0 and v > top_val[pos - 1]) : (pos -= 1) {
            top_val[pos] = top_val[pos - 1];
            top_idx[pos] = top_idx[pos - 1];
        }
        top_val[pos] = v;
        top_idx[pos] = i;
    }
    std.debug.print("qwen4 trace: top5 idx={any} val={any}\n", .{ top_idx, top_val });
}

test "dequantizePleRow decodes Q5_0 and IQ4_NL rows per ggml's block formulas" {
    // One Q5_0 block: scale 2.0, no high bits set, every nibble 5 (so the
    // decoded value q = 5, matching ggml's `(q - 16) * d`).
    var q5_block: [22]u8 = undefined;
    std.mem.writeInt(u16, q5_block[0..2], @as(u16, @bitCast(@as(f16, 2.0))), .little);
    std.mem.writeInt(u32, q5_block[2..6], 0, .little);
    @memset(q5_block[6..22], 0x55);
    var q5_table: [4 * 22]u8 = undefined;
    for (0..4) |b| @memcpy(q5_table[b * 22 ..][0..22], &q5_block);

    var q5_out: [128]f32 = undefined;
    try dequantizePleRow(.q5_0, &q5_table, 0, 1.0, &q5_out);
    for (q5_out) |v| try std.testing.expectApproxEqAbs(@as(f32, 2.0 * (5 - 16)), v, 1e-6);

    // One IQ4_NL block: scale 1.0, every nibble 0 (both low and high decode
    // through `kvalues_iq4nl[0] == -127`).
    var iq_block: [18]u8 = undefined;
    std.mem.writeInt(u16, iq_block[0..2], @as(u16, @bitCast(@as(f16, 1.0))), .little);
    @memset(iq_block[2..18], 0x00);
    var iq_table: [4 * 18]u8 = undefined;
    for (0..4) |b| @memcpy(iq_table[b * 18 ..][0..18], &iq_block);

    var iq_out: [128]f32 = undefined;
    try dequantizePleRow(.iq4_nl, &iq_table, 0, 1.0, &iq_out);
    for (iq_out) |v| try std.testing.expectApproxEqAbs(@as(f32, -127.0), v, 1e-6);

    // A second row at a non-zero stride must not alias the first.
    var iq_table2: [8 * 18]u8 = undefined;
    @memset(&iq_table2, 0);
    for (0..4) |b| @memcpy(iq_table2[(4 + b) * 18 ..][0..18], &iq_block);
    var iq_out2: [128]f32 = undefined;
    try dequantizePleRow(.iq4_nl, &iq_table2, 1, 1.0, &iq_out2);
    for (iq_out2) |v| try std.testing.expectApproxEqAbs(@as(f32, -127.0), v, 1e-6);
}

test "dequantizePleRow decodes E4M3 rows with the checkpoint scale, matching the CUDA ple_lookup_e4m3 kernel" {
    // Row 0: byte 0x00 (+0.0), 0x38 (code 0x38: sign=0,exp=0b0111=7,mant=0,
    // normal value (1+0/8)*2^(7-7)=1.0), 0xB8 (same magnitude, sign bit set,
    // so -1.0), 0x01 (subnormal: fraction=1, value=1/512).
    var table: [2 * 128]u8 = undefined;
    @memset(&table, 0);
    table[0] = 0x00;
    table[1] = 0x38;
    table[2] = 0xB8;
    table[3] = 0x01;
    // Row 1 starts at byte 128; put a distinct value there to catch stride bugs.
    table[128] = 0x40; // exp=0b1000=8, mant=0: (1+0)*2^(8-7) = 2.0

    var out0: [128]f32 = undefined;
    try dequantizePleRow(.e4m3, &table, 0, 2.0, &out0);
    try std.testing.expectApproxEqAbs(@as(f32, 0.0), out0[0], 1e-9);
    try std.testing.expectApproxEqAbs(@as(f32, 2.0), out0[1], 1e-6); // 1.0 * scale 2.0
    try std.testing.expectApproxEqAbs(@as(f32, -2.0), out0[2], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 2.0 / 512.0), out0[3], 1e-6);
    for (out0[4..]) |v| try std.testing.expectApproxEqAbs(@as(f32, 0.0), v, 1e-9);

    var out1: [128]f32 = undefined;
    try dequantizePleRow(.e4m3, &table, 1, 1.0, &out1);
    try std.testing.expectApproxEqAbs(@as(f32, 2.0), out1[0], 1e-6);
    for (out1[1..]) |v| try std.testing.expectApproxEqAbs(@as(f32, 0.0), v, 1e-9);

    try std.testing.expectError(error.InvalidTensorShape, dequantizePleRow(.e4m3, &table, 2, 1.0, &out1));
}

test "pleTableFormatFromTensorType accepts exactly the two known PLE encodings" {
    try std.testing.expectEqual(PleTableFormat.q5_0, try pleTableFormatFromTensorType(.{ .known = .Q5_0 }));
    try std.testing.expectEqual(PleTableFormat.iq4_nl, try pleTableFormatFromTensorType(.{ .known = .IQ4_NL }));
    try std.testing.expectError(error.UnsupportedTensorType, pleTableFormatFromTensorType(.{ .known = .Q4_K }));
}

test "Qwen4 layer kinds and state indices" {
    var attention: usize = 0;
    for (0..layers) |layer| {
        if (isAttentionLayer(layer)) {
            try std.testing.expectEqual(attention, attentionIndex(layer));
            attention += 1;
        } else try std.testing.expect(recurrentIndex(layer) < layers - layers / 4);
    }
    try std.testing.expectEqual(@as(usize, 10), attention);
    try std.testing.expectEqual(@as(usize, 8192), conv_channels);
}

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

//! Greedy token-and-duration transducer decoding on the device: the
//! programs of one decode loop iteration besides the joint head product, so
//! a loop of any length runs without a host decision per token
//! (`ComputeBackend.lstmStepMasked`, `transducerJointInput`,
//! `transducerGreedyAdvance`). One schedule for the CPU, Metal and CUDA.
//!
//! The decode state is a small F32 vector (`State`): every field is an
//! integer below 2^24, so F32 holds it exactly and a host reads it with an
//! ordinary readback. A loop iteration is
//!
//! 1. the prediction network's LSTM layers, each one `lstmStepMasked`: the
//!    four gate products of the layer input and the previous hidden state,
//!    the bias and the cell update in one program, which advances the
//!    layer only when the previous iteration emitted a label
//!    (`State.emitted`). The hidden state is read from one buffer and
//!    written to another (a layer's units read all of it), copied through
//!    unchanged when nothing was emitted;
//! 2. `transducerJointInput`: the prediction network's output projection
//!    of the last hidden state, then `relu(e + p)` for `window` encoder rows
//!    from the current frame;
//! 3. the joint head product, then `transducerGreedyAdvance`: the greedy
//!    walk over those rows until a label is emitted, which appends it to the
//!    label log and gathers its row of `table` as the next LSTM input.
//!
//! A blank leaves the prediction network unchanged, so every row of a
//! window shares one prediction output; the walk follows the step loop's
//! rules exactly (a blank with duration 0 advances one frame, the symbols
//! per frame cap forces a frame advance, a positive duration resets the
//! count). Once the frame reaches the end, an iteration changes nothing, so
//! a host may run more iterations than it needs and read the state once.
//!
//! Launch contract:
//!
//! | kernel | buffers | grid | threads |
//! |--------|---------|------|---------|
//! | lstm step | input, input weight, state weight, bias, cell, hidden in, hidden out, state, params | `width * batch` workgroups | 32 |
//! | joint input | projected, hidden, projector weight, projector bias, state, output, params | `width * batch` workgroups | 32 |
//! | greedy advance | logits, table, state, log, input, params | `batch` workgroups | `advance_threads` |
//! | joint head (F16) | joint, weight, bias, logits, params | `outputs / head_outputs_per_group` workgroups | `head_threads` |
//!
//! Each of the first three has an F16 variant (`*_f16w`, `*_f16t`) that
//! reads F16 weights (and an F16 label table) with F32 activations and sums;
//! its rows are groups of four weights (`halfShapes`). The joint head is
//! F16 only (F32 heads run the backend's linear).
//!
//! `StepParams` is `{ width, input_width, projected_input, batch }`;
//! `JointParams` is `{ window, width, batch, frame_stride }`;
//! `AdvanceParams` is `{ window, vocab, outputs, blank, max_symbols,
//! duration_count, width, log_capacity, batch, durations[8] }` (all `uint`).
//! With `projected_input` the input already holds the four gates' input
//! products (`[4 * width]`) and the input weight is not read.
//!
//! Every program decodes `batch` independent sequences (up to `max_batch`)
//! at once, sequence `b` at row `b` of each state and activation; the LSTM
//! and projection weights are read once for all of them. Sequence `b`'s
//! encoder rows start at row `b * frame_stride` of `projected`, its joint
//! rows at row `b * window` of the joint input and logits, its log at entry
//! `b * log_capacity`.

const std = @import("std");

const fmt = std.fmt.comptimePrint;

pub const Lang = enum { metal, cuda };

/// Threads of the advance workgroup.
pub const advance_threads = 256;

/// Durations a joint head may predict at most.
pub const max_durations = 8;

/// Fields of the F32 decode state.
pub const State = struct {
    pub const frame = 0;
    pub const symbols = 1;
    /// Encoder frames of the window (`t`).
    pub const frames = 2;
    /// Labels emitted, also past `log_capacity`.
    pub const count = 3;
    /// 1 when the last iteration emitted a label.
    pub const emitted = 4;
    /// Joint rows decided, the step loop's step count.
    pub const steps = 5;
    pub const len = 8;
};

/// Each logged label: id, frame, duration, unused.
pub const log_stride = 4;

pub const JointParams = extern struct { window: u32, width: u32, batch: u32, frame_stride: u32 };

pub const AdvanceParams = extern struct {
    window: u32,
    vocab: u32,
    outputs: u32,
    blank: u32,
    max_symbols: u32,
    duration_count: u32,
    width: u32,
    log_capacity: u32,
    batch: u32,
    durations: [max_durations]u32,
};

pub const StepParams = extern struct { width: u32, input_width: u32, projected_input: u32, batch: u32 };

/// Sequences one program decodes at most.
pub const max_batch = 8;

pub const joint_kernel = "antfly_transducer_joint_input_f32";
pub const advance_kernel = "antfly_transducer_greedy_advance_f32";
pub const step_kernel = "antfly_lstm_step_masked_f32";

/// The same programs over F16 weights (and an F16 label table), F32
/// activations and sums, and the joint head over F16 weights.
pub const joint_kernel_f16 = "antfly_transducer_joint_input_f16w";
pub const advance_kernel_f16 = "antfly_transducer_greedy_advance_f16t";
pub const step_kernel_f16 = "antfly_lstm_step_masked_f16w";
pub const head_kernel_f16 = "antfly_transducer_joint_head_f16w";

/// `HeadParams` is `{ rows, width, outputs }`: `logits[r, o] = bias[o] +
/// weight[o] . joint[r]` for `rows` joint rows.
pub const HeadParams = extern struct { rows: u32, width: u32, outputs: u32 };

/// Joint head workgroup: `head_threads` threads, each SIMD group of 32
/// computing `head_outputs_per_group` outputs for every row, the rows
/// staged in `head_shared_floats` floats of workgroup memory.
pub const head_threads = 128;
pub const head_outputs_per_simd = 2;
pub const head_outputs_per_group = head_outputs_per_simd * head_threads / 32;
pub const head_shared_floats = 5120;
/// Joint rows the head takes at once.
pub const max_head_rows = 8;

/// Whether the F16 programs take these widths: rows of four weights, and
/// the head's rows within its workgroup memory.
pub fn halfShapes(width: usize, input_width: usize, head_rows: usize) bool {
    return width % 4 == 0 and input_width % 4 == 0 and head_rows != 0 and head_rows <= max_head_rows and head_rows * width <= head_shared_floats;
}

// ---------------------------------------------------------------------------
// CPU lowering: the reference the device programs follow.

/// First index of the largest value, scanning in order with `>`: the
/// paired maximum's rule (larger value, else the lower index) with NaN never
/// larger, and index 0 kept when it is NaN.
pub fn firstMaximum(values: []const f32) u32 {
    var best: usize = 0;
    for (values, 0..) |value, i| {
        if (value > values[best]) best = i;
    }
    return @intCast(best);
}

/// `a . b` in eight lanes, then the lanes and the tail in order; `a` is F32
/// or F16 (widened to F32 before the product).
fn dot(comptime W: type, a: []const W, b: []const f32) f32 {
    const V = @Vector(8, f32);
    var acc: V = @splat(0);
    var i: usize = 0;
    while (i + 8 <= a.len) : (i += 8) {
        const x: V = if (W == f32) a[i..][0..8].* else @floatCast(@as(@Vector(8, W), a[i..][0..8].*));
        acc += x * @as(V, b[i..][0..8].*);
    }
    var sum = @reduce(.Add, acc);
    while (i < a.len) : (i += 1) sum += @as(f32, @floatCast(a[i])) * b[i];
    return sum;
}

pub fn jointInput(comptime W: type, projected: []const f32, hidden: []const f32, projector_weight: []const W, projector_bias: []const f32, state: []const f32, output: []f32, window: usize, width: usize) void {
    const frame: usize = @intFromFloat(state[State.frame]);
    const frames: usize = @intFromFloat(state[State.frames]);
    for (0..width) |j| {
        const prediction = dot(W, projector_weight[j * width ..][0..width], hidden[0..width]) + projector_bias[j];
        for (0..window) |r| {
            if (frames == 0) {
                output[r * width + j] = 0;
                continue;
            }
            const row = @min(frame + r, frames - 1);
            output[r * width + j] = @max(projected[row * width + j] + prediction, 0);
        }
    }
}

pub fn greedyAdvance(comptime T: type, logits: []const f32, table: []const T, state: []f32, log: []f32, input: []f32, p: AdvanceParams) void {
    var frame: u32 = @intFromFloat(state[State.frame]);
    var symbols: u32 = @intFromFloat(state[State.symbols]);
    const frames: u32 = @intFromFloat(state[State.frames]);
    var count: u32 = @intFromFloat(state[State.count]);
    var steps: u32 = @intFromFloat(state[State.steps]);
    var emitted: ?u32 = null;
    if (frame < frames) {
        const start = frame;
        const end = @min(start + p.window, frames);
        while (frame < end) {
            steps += 1;
            const row = logits[(frame - start) * p.outputs ..][0..p.outputs];
            const id = firstMaximum(row[0..p.vocab]);
            var duration = p.durations[firstMaximum(row[p.vocab..][0..p.duration_count])];
            if (id != p.blank) {
                if (count < p.log_capacity) {
                    const entry = log[count * log_stride ..][0..log_stride];
                    entry[0] = @floatFromInt(id);
                    entry[1] = @floatFromInt(frame);
                    entry[2] = @floatFromInt(duration);
                    entry[3] = 0;
                }
                count += 1;
                symbols += 1;
                emitted = id;
            } else if (duration == 0) duration = 1;
            if (duration == 0 and symbols >= p.max_symbols) duration = 1;
            if (duration > 0) symbols = 0;
            frame += duration;
            if (emitted != null) break;
        }
    }
    state[State.frame] = @floatFromInt(frame);
    state[State.symbols] = @floatFromInt(symbols);
    state[State.count] = @floatFromInt(count);
    state[State.emitted] = if (emitted != null) 1 else 0;
    state[State.steps] = @floatFromInt(steps);
    if (emitted) |id| for (input[0..p.width], table[id * p.width ..][0..p.width]) |*x, y| {
        x.* = @floatCast(y);
    };
}

pub fn jointInputBatch(comptime W: type, projected: []const f32, hidden: []const f32, projector_weight: []const W, projector_bias: []const f32, state: []const f32, output: []f32, p: JointParams) void {
    const w: usize = p.width;
    for (0..p.batch) |b| jointInput(W, projected[b * p.frame_stride * w ..], hidden[b * w ..], projector_weight, projector_bias, state[b * State.len ..], output[b * p.window * w ..], p.window, w);
}

pub fn greedyAdvanceBatch(comptime T: type, logits: []const f32, table: []const T, state: []f32, log: []f32, input: []f32, p: AdvanceParams) void {
    for (0..p.batch) |b| greedyAdvance(T, logits[b * p.window * p.outputs ..], table, state[b * State.len ..], log[b * p.log_capacity * log_stride ..], input[b * p.width ..], p);
}

pub fn lstmStepBatch(comptime W: type, input: []const f32, input_weight: []const W, state_weight: []const W, bias: []const f32, cell: []f32, hidden_in: []const f32, hidden_out: []f32, state: []const f32, p: StepParams) void {
    const h: usize = p.width;
    const n: usize = if (p.projected_input != 0) 4 * h else p.input_width;
    for (0..p.batch) |b| lstmStep(W, input[b * n ..], input_weight, state_weight, bias, cell[b * h ..], hidden_in[b * h ..], hidden_out[b * h ..], state[b * State.len ..], p);
}

/// The joint head: `logits[r, o] = bias[o] + weight[o] . joint[r]`.
pub fn jointHead(comptime W: type, joint: []const f32, weight: []const W, bias: []const f32, logits: []f32, p: HeadParams) void {
    const w: usize = p.width;
    for (0..p.rows) |r| for (0..p.outputs) |o| {
        logits[r * p.outputs + o] = dot(W, weight[o * w ..][0..w], joint[r * w ..][0..w]) + bias[o];
    };
}

fn sigmoid(x: f32) f32 {
    return 1.0 / (1.0 + @exp(-x));
}

/// One LSTM layer step, PyTorch gate order (input, forget, cell, output):
/// `hidden_out` and `cell` advance from `hidden_in` when the last iteration
/// emitted a label, else `hidden_out` is `hidden_in`.
pub fn lstmStep(comptime W: type, input: []const f32, input_weight: []const W, state_weight: []const W, bias: []const f32, cell: []f32, hidden_in: []const f32, hidden_out: []f32, state: []const f32, p: StepParams) void {
    const h: usize = p.width;
    const n: usize = p.input_width;
    if (state[State.emitted] == 0) {
        @memcpy(hidden_out[0..h], hidden_in[0..h]);
        return;
    }
    for (0..h) |j| {
        var pre: [4]f32 = undefined;
        for (&pre, 0..) |*gate, g| {
            const row = g * h + j;
            var sum: f32 = 0;
            if (p.projected_input == 0) sum += dot(W, input_weight[row * n ..][0..n], input[0..n]);
            sum += dot(W, state_weight[row * h ..][0..h], hidden_in[0..h]);
            if (p.projected_input != 0) sum += input[row];
            gate.* = sum + bias[row];
        }
        const i_gate = sigmoid(pre[0]);
        const f_gate = sigmoid(pre[1]);
        const g_gate = std.math.tanh(pre[2]);
        const o_gate = sigmoid(pre[3]);
        const c = f_gate * cell[j] + i_gate * g_gate;
        cell[j] = c;
        hidden_out[j] = o_gate * std.math.tanh(c);
    }
}

// ---------------------------------------------------------------------------
// Metal and CUDA lowering.

fn Dialect(comptime lang: Lang) type {
    return struct {
        const metal = lang == .metal;
        const in = if (metal) "device const float *" else "const float *__restrict__ ";
        const out = if (metal) "device float *" else "float *__restrict__ ";
        const shared_float = if (metal) "threadgroup float" else "__shared__ float";
        const shared_uint = if (metal) "threadgroup uint" else "__shared__ unsigned int";
        const barrier = if (metal) "threadgroup_barrier(mem_flags::mem_threadgroup);" else "__syncthreads();";
        const exp = if (metal) "precise::exp" else "expf";
        const tanh = if (metal) "precise::tanh" else "tanhf";
        const fmax = if (metal) "fmax" else "fmaxf";
        const uint_t = if (metal) "uint" else "unsigned int";
        const inline_fn = if (metal) "static inline" else "static __device__ __forceinline__";
        const shared_float_ptr = if (metal) "threadgroup float" else "float";
        const shared_uint_ptr = if (metal) "threadgroup uint" else "unsigned int";
        const lane_sum = if (metal) "simd_sum" else "antfly_transducer_warp_sum";
        const in_half = if (metal) "device const half *" else "const __half *__restrict__ ";
        /// Four F16 weights from `p` at group `k` as a float4.
        const load_h4 = if (metal) "antfly_transducer_h4" else "antfly_transducer_h4";
        const load_f4 = if (metal) "antfly_transducer_f4" else "antfly_transducer_f4";
        const half_to_float = if (metal) "(float)" else "__half2float";
        const dot4 = if (metal) "dot" else "antfly_transducer_dot4";
    };
}

/// Helpers of the F16 programs: four F16 or F32 values as a float4, and a
/// float4 dot product in lane order.
fn halfHelpers(comptime lang: Lang) []const u8 {
    return if (lang == .metal)
        \\static inline float4 antfly_transducer_h4(device const half *p, uint k) { return float4(((device const half4 *)p)[k]); }
        \\static inline float4 antfly_transducer_f4(device const float *p, uint k) { return ((device const float4 *)p)[k]; }
        \\static inline float4 antfly_transducer_f4(threadgroup const float *p, uint k) { return ((threadgroup const float4 *)p)[k]; }
        \\
    else
        \\static __device__ __forceinline__ float4 antfly_transducer_h4(const __half *__restrict__ p, unsigned int k) {
        \\    const uint2 raw = reinterpret_cast<const uint2 *>(p)[k];
        \\    const float2 lo = __half22float2(*reinterpret_cast<const __half2 *>(&raw.x));
        \\    const float2 hi = __half22float2(*reinterpret_cast<const __half2 *>(&raw.y));
        \\    return make_float4(lo.x, lo.y, hi.x, hi.y);
        \\}
        \\static __device__ __forceinline__ float4 antfly_transducer_f4(const float *p, unsigned int k) { return reinterpret_cast<const float4 *>(p)[k]; }
        \\static __device__ __forceinline__ float antfly_transducer_dot4(float4 a, float4 b) { return a.x * b.x + a.y * b.y + a.z * b.z + a.w * b.w; }
        \\
    ;
}

fn bind(comptime lang: Lang, comptime i: u32) []const u8 {
    return if (lang == .metal) fmt(" [[buffer({d})]]", .{i}) else "";
}

fn structs() []const u8 {
    return fmt(
        \\struct AntflyTransducerJointParams {{ unsigned int window; unsigned int width; unsigned int batch; unsigned int frame_stride; }};
        \\struct AntflyTransducerAdvanceParams {{ unsigned int window; unsigned int vocab; unsigned int outputs; unsigned int blank; unsigned int max_symbols; unsigned int duration_count; unsigned int width; unsigned int log_capacity; unsigned int batch; unsigned int durations[{d}]; }};
        \\struct AntflyLstmStepParams {{ unsigned int width; unsigned int input_width; unsigned int projected_input; unsigned int batch; }};
        \\struct AntflyTransducerHeadParams {{ unsigned int rows; unsigned int width; unsigned int outputs; }};
        \\
    , .{max_durations});
}

fn jointSource(comptime lang: Lang) []const u8 {
    const D = Dialect(lang);
    const signature = if (lang == .metal) fmt(
        \\kernel void {s}({s}projected{s}, {s}hidden{s}, {s}projector_weight{s}, {s}projector_bias{s}, {s}state{s}, {s}output{s}, constant AntflyTransducerJointParams &p{s}, uint group [[threadgroup_position_in_grid]], uint lane [[thread_index_in_simdgroup]])
    , .{ joint_kernel, D.in, bind(lang, 0), D.in, bind(lang, 1), D.in, bind(lang, 2), D.in, bind(lang, 3), D.in, bind(lang, 4), D.out, bind(lang, 5), bind(lang, 6) }) else fmt(
        \\extern "C" __global__ void __launch_bounds__(32) {s}({s}projected, {s}hidden, {s}projector_weight, {s}projector_bias, {s}state, {s}output, const AntflyTransducerJointParams p)
    , .{ joint_kernel, D.in, D.in, D.in, D.in, D.in, D.out });
    const prologue = if (lang == .metal) "" else "    const unsigned int group = blockIdx.x, lane = threadIdx.x;\n";
    return signature ++ " {\n" ++ prologue ++ fmt(
        \\    // One SIMD group per output column and sequence, the sequences of a
        \\    // column adjacent so they share its weight row in cache.
        \\    const {0s} w = p.width, j = group / p.batch, b = group - j * p.batch;
        \\    if (j >= w) return;
        \\    float sum = 0.0f;
        \\    for ({0s} k = lane; k < w; k += 32u) sum += projector_weight[j * w + k] * hidden[b * w + k];
        \\    const float prediction = {4s}(sum) + projector_bias[j];
        \\    const {0s} frame = ({0s})state[b * {5d}u + {1d}u], frames = ({0s})state[b * {5d}u + {2d}u];
        \\    for ({0s} r = lane; r < p.window; r += 32u) {{
        \\        const {0s} out = (b * p.window + r) * w + j;
        \\        if (frames == 0u) {{ output[out] = 0.0f; continue; }}
        \\        const {0s} row = b * p.frame_stride + min(frame + r, frames - 1u);
        \\        output[out] = {3s}(projected[row * w + j] + prediction, 0.0f);
        \\    }}
        \\}}
        \\
    , .{ D.uint_t, State.frame, State.frames, D.fmax, D.lane_sum, State.len });
}

fn stepSource(comptime lang: Lang) []const u8 {
    const D = Dialect(lang);
    const signature = if (lang == .metal) fmt(
        \\kernel void {s}({s}input{s}, {s}input_weight{s}, {s}state_weight{s}, {s}bias{s}, {s}cell{s}, {s}hidden_in{s}, {s}hidden_out{s}, {s}state{s}, constant AntflyLstmStepParams &p{s}, uint group [[threadgroup_position_in_grid]], uint lane [[thread_index_in_simdgroup]])
    , .{ step_kernel, D.in, bind(lang, 0), D.in, bind(lang, 1), D.in, bind(lang, 2), D.in, bind(lang, 3), D.out, bind(lang, 4), D.in, bind(lang, 5), D.out, bind(lang, 6), D.in, bind(lang, 7), bind(lang, 8) }) else fmt(
        \\extern "C" __global__ void __launch_bounds__(32) {s}({s}input, {s}input_weight, {s}state_weight, {s}bias, {s}cell, {s}hidden_in, {s}hidden_out, {s}state, const AntflyLstmStepParams p)
    , .{ step_kernel, D.in, D.in, D.in, D.in, D.out, D.in, D.out, D.in });
    const prologue = if (lang == .metal) "" else "    const unsigned int group = blockIdx.x, lane = threadIdx.x;\n";
    return signature ++ " {\n" ++ prologue ++ fmt(
        \\    // One SIMD group per hidden unit and sequence, the sequences of a
        \\    // unit adjacent so they share its four weight rows in cache.
        \\    const {0s} h = p.width, n = p.input_width, j = group / p.batch, b = group - j * p.batch;
        \\    if (j >= h) return;
        \\    if (state[b * {5d}u + {1d}u] == 0.0f) {{
        \\        if (lane == 0u) hidden_out[b * h + j] = hidden_in[b * h + j];
        \\        return;
        \\    }}
        \\    const {0s} input_stride = p.projected_input != 0u ? 4u * h : n;
        \\    float acc[4] = {{ 0.0f, 0.0f, 0.0f, 0.0f }};
        \\    if (p.projected_input == 0u) {{
        \\        for ({0s} k = lane; k < n; k += 32u) {{
        \\            const float x = input[b * input_stride + k];
        \\            for ({0s} g = 0u; g < 4u; ++g) acc[g] += input_weight[(g * h + j) * n + k] * x;
        \\        }}
        \\    }}
        \\    for ({0s} k = lane; k < h; k += 32u) {{
        \\        const float x = hidden_in[b * h + k];
        \\        for ({0s} g = 0u; g < 4u; ++g) acc[g] += state_weight[(g * h + j) * h + k] * x;
        \\    }}
        \\    float pre[4];
        \\    for ({0s} g = 0u; g < 4u; ++g) {{
        \\        float sum = {4s}(acc[g]);
        \\        if (p.projected_input != 0u) sum += input[b * input_stride + g * h + j];
        \\        pre[g] = sum + bias[g * h + j];
        \\    }}
        \\    if (lane != 0u) return;
        \\    const float i_gate = 1.0f / (1.0f + {2s}(-pre[0]));
        \\    const float f_gate = 1.0f / (1.0f + {2s}(-pre[1]));
        \\    const float g_gate = {3s}(pre[2]);
        \\    const float o_gate = 1.0f / (1.0f + {2s}(-pre[3]));
        \\    const float kept = f_gate * cell[b * h + j];
        \\    const float added = i_gate * g_gate;
        \\    const float c = kept + added;
        \\    cell[b * h + j] = c;
        \\    hidden_out[b * h + j] = o_gate * {3s}(c);
        \\}}
        \\
    , .{ D.uint_t, State.emitted, D.exp, D.tanh, D.lane_sum, State.len });
}

/// The joint input over an F16 projector: rows of four weights.
fn jointSourceHalf(comptime lang: Lang) []const u8 {
    const D = Dialect(lang);
    const signature = if (lang == .metal) fmt(
        \\kernel void {s}({s}projected{s}, {s}hidden{s}, {s}projector_weight{s}, {s}projector_bias{s}, {s}state{s}, {s}output{s}, constant AntflyTransducerJointParams &p{s}, uint group [[threadgroup_position_in_grid]], uint lane [[thread_index_in_simdgroup]])
    , .{ joint_kernel_f16, D.in, bind(lang, 0), D.in, bind(lang, 1), D.in_half, bind(lang, 2), D.in, bind(lang, 3), D.in, bind(lang, 4), D.out, bind(lang, 5), bind(lang, 6) }) else fmt(
        \\extern "C" __global__ void __launch_bounds__(32) {s}({s}projected, {s}hidden, {s}projector_weight, {s}projector_bias, {s}state, {s}output, const AntflyTransducerJointParams p)
    , .{ joint_kernel_f16, D.in, D.in, D.in_half, D.in, D.in, D.out });
    const prologue = if (lang == .metal) "" else "    const unsigned int group = blockIdx.x, lane = threadIdx.x;\n";
    return signature ++ " {\n" ++ prologue ++ fmt(
        \\    const {0s} w = p.width, j = group / p.batch, b = group - j * p.batch;
        \\    if (j >= w) return;
        \\    float sum = 0.0f;
        \\    for ({0s} k = lane; k < w / 4u; k += 32u) sum += {6s}({7s}(projector_weight + j * w, k), {8s}(hidden + b * w, k));
        \\    const float prediction = {4s}(sum) + projector_bias[j];
        \\    const {0s} frame = ({0s})state[b * {5d}u + {1d}u], frames = ({0s})state[b * {5d}u + {2d}u];
        \\    for ({0s} r = lane; r < p.window; r += 32u) {{
        \\        const {0s} out = (b * p.window + r) * w + j;
        \\        if (frames == 0u) {{ output[out] = 0.0f; continue; }}
        \\        const {0s} row = b * p.frame_stride + min(frame + r, frames - 1u);
        \\        output[out] = {3s}(projected[row * w + j] + prediction, 0.0f);
        \\    }}
        \\}}
        \\
    , .{ D.uint_t, State.frame, State.frames, D.fmax, D.lane_sum, State.len, D.dot4, D.load_h4, D.load_f4 });
}

/// The LSTM layer step over F16 input and state weights: rows of four.
fn stepSourceHalf(comptime lang: Lang) []const u8 {
    const D = Dialect(lang);
    const signature = if (lang == .metal) fmt(
        \\kernel void {s}({s}input{s}, {s}input_weight{s}, {s}state_weight{s}, {s}bias{s}, {s}cell{s}, {s}hidden_in{s}, {s}hidden_out{s}, {s}state{s}, constant AntflyLstmStepParams &p{s}, uint group [[threadgroup_position_in_grid]], uint lane [[thread_index_in_simdgroup]])
    , .{ step_kernel_f16, D.in, bind(lang, 0), D.in_half, bind(lang, 1), D.in_half, bind(lang, 2), D.in, bind(lang, 3), D.out, bind(lang, 4), D.in, bind(lang, 5), D.out, bind(lang, 6), D.in, bind(lang, 7), bind(lang, 8) }) else fmt(
        \\extern "C" __global__ void __launch_bounds__(32) {s}({s}input, {s}input_weight, {s}state_weight, {s}bias, {s}cell, {s}hidden_in, {s}hidden_out, {s}state, const AntflyLstmStepParams p)
    , .{ step_kernel_f16, D.in, D.in_half, D.in_half, D.in, D.out, D.in, D.out, D.in });
    const prologue = if (lang == .metal) "" else "    const unsigned int group = blockIdx.x, lane = threadIdx.x;\n";
    return signature ++ " {\n" ++ prologue ++ fmt(
        \\    const {0s} h = p.width, n = p.input_width, j = group / p.batch, b = group - j * p.batch;
        \\    if (j >= h) return;
        \\    if (state[b * {5d}u + {1d}u] == 0.0f) {{
        \\        if (lane == 0u) hidden_out[b * h + j] = hidden_in[b * h + j];
        \\        return;
        \\    }}
        \\    const {0s} input_stride = p.projected_input != 0u ? 4u * h : n;
        \\    float acc[4] = {{ 0.0f, 0.0f, 0.0f, 0.0f }};
        \\    if (p.projected_input == 0u) {{
        \\        for ({0s} k = lane; k < n / 4u; k += 32u) {{
        \\            const float4 x = {7s}(input + b * input_stride, k);
        \\            for ({0s} g = 0u; g < 4u; ++g) acc[g] += {8s}({6s}(input_weight + (g * h + j) * n, k), x);
        \\        }}
        \\    }}
        \\    for ({0s} k = lane; k < h / 4u; k += 32u) {{
        \\        const float4 x = {7s}(hidden_in + b * h, k);
        \\        for ({0s} g = 0u; g < 4u; ++g) acc[g] += {8s}({6s}(state_weight + (g * h + j) * h, k), x);
        \\    }}
        \\    float pre[4];
        \\    for ({0s} g = 0u; g < 4u; ++g) {{
        \\        float sum = {4s}(acc[g]);
        \\        if (p.projected_input != 0u) sum += input[b * input_stride + g * h + j];
        \\        pre[g] = sum + bias[g * h + j];
        \\    }}
        \\    if (lane != 0u) return;
        \\    const float i_gate = 1.0f / (1.0f + {2s}(-pre[0]));
        \\    const float f_gate = 1.0f / (1.0f + {2s}(-pre[1]));
        \\    const float g_gate = {3s}(pre[2]);
        \\    const float o_gate = 1.0f / (1.0f + {2s}(-pre[3]));
        \\    const float kept = f_gate * cell[b * h + j];
        \\    const float added = i_gate * g_gate;
        \\    const float c = kept + added;
        \\    cell[b * h + j] = c;
        \\    hidden_out[b * h + j] = o_gate * {3s}(c);
        \\}}
        \\
    , .{ D.uint_t, State.emitted, D.exp, D.tanh, D.lane_sum, State.len, D.load_h4, D.load_f4, D.dot4 });
}

/// The joint head over F16 weights: each workgroup stages the joint rows,
/// each SIMD group computes `head_outputs_per_simd` outputs for every row.
fn headSource(comptime lang: Lang) []const u8 {
    const D = Dialect(lang);
    const signature = if (lang == .metal) fmt(
        \\kernel void {s}({s}joint{s}, {s}weight{s}, {s}bias{s}, {s}logits{s}, constant AntflyTransducerHeadParams &p{s}, uint tid [[thread_position_in_threadgroup]], uint group [[threadgroup_position_in_grid]], uint lane [[thread_index_in_simdgroup]], uint simd [[simdgroup_index_in_threadgroup]])
    , .{ head_kernel_f16, D.in, bind(lang, 0), D.in_half, bind(lang, 1), D.in, bind(lang, 2), D.out, bind(lang, 3), bind(lang, 4) }) else fmt(
        \\extern "C" __global__ void __launch_bounds__({d}) {s}({s}joint, {s}weight, {s}bias, {s}logits, const AntflyTransducerHeadParams p)
    , .{ head_threads, head_kernel_f16, D.in, D.in_half, D.in, D.out });
    const prologue = if (lang == .metal) "" else "    const unsigned int tid = threadIdx.x, group = blockIdx.x, lane = tid & 31u, simd = tid >> 5u;\n";
    const shared_decl = if (lang == .metal) fmt("    threadgroup float x[{d}];\n", .{head_shared_floats}) else fmt("    __shared__ __align__(16) float x[{d}];\n", .{head_shared_floats});
    return signature ++ " {\n" ++ prologue ++ shared_decl ++ fmt(
        \\    const {0s} w = p.width, rows = p.rows;
        \\    for ({0s} i = tid; i < rows * w; i += {1d}u) x[i] = joint[i];
        \\    {2s}
        \\    for ({0s} q = 0u; q < {3d}u; ++q) {{
        \\        const {0s} o = (group * {4d}u + simd) * {3d}u + q;
        \\        if (o >= p.outputs) return;
        \\        float acc[{5d}];
        \\        for ({0s} r = 0u; r < {5d}u; ++r) acc[r] = 0.0f;
        \\        for ({0s} k = lane; k < w / 4u; k += 32u) {{
        \\            const float4 wv = {6s}(weight + o * w, k);
        \\            for ({0s} r = 0u; r < rows; ++r) acc[r] += {7s}(wv, {8s}(x + r * w, k));
        \\        }}
        \\        for ({0s} r = 0u; r < rows; ++r) {{
        \\            const float sum = {9s}(acc[r]);
        \\            if (lane == 0u) logits[r * p.outputs + o] = sum + bias[o];
        \\        }}
        \\    }}
        \\}}
        \\
    , .{ D.uint_t, head_threads, D.barrier, head_outputs_per_simd, head_threads / 32, max_head_rows, D.load_h4, D.dot4, D.load_f4, D.lane_sum });
}

fn advanceSource(comptime lang: Lang, comptime half_table: bool) []const u8 {
    const D = Dialect(lang);
    const n = advance_threads;
    const name = if (half_table) advance_kernel_f16 else advance_kernel;
    const table_t = if (half_table) D.in_half else D.in;
    const signature = if (lang == .metal) fmt(
        \\kernel void {s}({s}logits{s}, {s}table{s}, {s}state{s}, {s}log{s}, {s}input{s}, constant AntflyTransducerAdvanceParams &p{s}, uint tid [[thread_position_in_threadgroup]], uint sequence [[threadgroup_position_in_grid]])
    , .{ name, D.in, bind(lang, 0), table_t, bind(lang, 1), D.out, bind(lang, 2), D.out, bind(lang, 3), D.out, bind(lang, 4), bind(lang, 5) }) else fmt(
        \\extern "C" __global__ void __launch_bounds__({d}) {s}({s}logits, {s}table, {s}state, {s}log, {s}input, const AntflyTransducerAdvanceParams p)
    , .{ n, name, D.in, table_t, D.out, D.out, D.out });
    const prologue = (if (lang == .metal) "" else "    const unsigned int tid = threadIdx.x, sequence = blockIdx.x;\n") ++
        \\    if (sequence >= p.batch) return;
        \\    logits += sequence * p.window * p.outputs;
        \\    state += sequence * 
    ++ fmt("{d}u;\n", .{State.len}) ++
        \\    log += sequence * p.log_capacity * 
    ++ fmt("{d}u;\n", .{log_stride}) ++
        \\    input += sequence * p.width;
        \\
    ;
    // The first maximum of `values[0, count)`: each thread scans its strided
    // share with `>` (so the lowest index of its share wins), then the paired
    // tree keeps the larger value, else the lower index. NaN is never larger;
    // index 0 wins when it is NaN, as in the in-order scan.
    // The helper is emitted once, with the F32 program.
    const argmax = if (half_table) "" else fmt(
        \\{0s} {1s} antfly_transducer_first_max({2s}values, {1s} count, {3s} *vals, {4s} *ids, {1s} tid) {{
        \\    float best = -INFINITY;
        \\    {1s} best_idx = 0xffffffffu;
        \\    for ({1s} i = tid; i < count; i += {5d}u) {{
        \\        const float v = values[i];
        \\        if (v > best) {{ best = v; best_idx = i; }}
        \\    }}
        \\    vals[tid] = best;
        \\    ids[tid] = best_idx;
        \\    {6s}
        \\    for ({1s} stride = {7d}u; stride != 0u; stride >>= 1u) {{
        \\        if (tid < stride) {{
        \\            const float other = vals[tid + stride];
        \\            const {1s} other_idx = ids[tid + stride];
        \\            if (other > vals[tid] || (other == vals[tid] && other_idx < ids[tid])) {{ vals[tid] = other; ids[tid] = other_idx; }}
        \\        }}
        \\        {6s}
        \\    }}
        \\    const {1s} found = ids[0];
        \\    {6s}
        \\    return (count == 0u || isnan(values[0]) || found == 0xffffffffu) ? 0u : found;
        \\}}
        \\
    , .{
        D.inline_fn,
        D.uint_t,
        D.in,
        D.shared_float_ptr,
        D.shared_uint_ptr,
        n,
        D.barrier,
        n / 2,
    });
    return argmax ++ signature ++ " {\n" ++ prologue ++ fmt(
        \\    {0s} vals[{1d}];
        \\    {2s} ids[{1d}];
        \\    {3s} frame = ({3s})state[{4d}];
        \\    {3s} symbols = ({3s})state[{5d}];
        \\    const {3s} frames = ({3s})state[{6d}];
        \\    {3s} count = ({3s})state[{7d}];
        \\    {3s} steps = ({3s})state[{8d}];
        \\    {3s} emitted = 0u, token = 0u;
        \\    if (frame < frames) {{
        \\        const {3s} start = frame;
        \\        const {3s} end = min(start + p.window, frames);
        \\        while (frame < end) {{
        \\            steps += 1u;
        \\            {9s}row = logits + (frame - start) * p.outputs;
        \\            const {3s} id = antfly_transducer_first_max(row, p.vocab, vals, ids, tid);
        \\            {3s} duration = p.durations[antfly_transducer_first_max(row + p.vocab, p.duration_count, vals, ids, tid)];
        \\            if (id != p.blank) {{
        \\                if (tid == 0u && count < p.log_capacity) {{
        \\                    log[count * {10d}u + 0u] = (float)id;
        \\                    log[count * {10d}u + 1u] = (float)frame;
        \\                    log[count * {10d}u + 2u] = (float)duration;
        \\                    log[count * {10d}u + 3u] = 0.0f;
        \\                }}
        \\                count += 1u;
        \\                symbols += 1u;
        \\                emitted = 1u;
        \\                token = id;
        \\            }} else if (duration == 0u) duration = 1u;
        \\            if (duration == 0u && symbols >= p.max_symbols) duration = 1u;
        \\            if (duration > 0u) symbols = 0u;
        \\            frame += duration;
        \\            if (emitted != 0u) break;
        \\        }}
        \\    }}
        \\    if (tid == 0u) {{
        \\        state[{4d}] = (float)frame;
        \\        state[{5d}] = (float)symbols;
        \\        state[{7d}] = (float)count;
        \\        state[{11d}] = (float)emitted;
        \\        state[{8d}] = (float)steps;
        \\    }}
        \\    if (emitted != 0u) for ({3s} j = tid; j < p.width; j += {1d}u) input[j] = {12s}(table[token * p.width + j]);
        \\}}
        \\
    , .{ D.shared_float, n, D.shared_uint, D.uint_t, State.frame, State.symbols, State.frames, State.count, State.steps, D.in, log_stride, State.emitted, if (half_table) D.half_to_float else "" });
}

pub fn render(comptime lang: Lang) []const u8 {
    comptime {
        @setEvalBranchQuota(400_000);
        const prelude = if (lang == .cuda)
            \\#include <cuda_fp16.h>
            \\#ifndef INFINITY
            \\#define INFINITY __int_as_float(0x7f800000)
            \\#endif
            \\static __device__ __forceinline__ float antfly_transducer_warp_sum(float v) {
            \\    for (int offset = 16; offset; offset >>= 1) v += __shfl_xor_sync(0xffffffffu, v, offset);
            \\    return v;
            \\}
            \\
        else
            "";
        return prelude ++ structs() ++ stepSource(lang) ++ jointSource(lang) ++ advanceSource(lang, false) ++
            halfHelpers(lang) ++ stepSourceHalf(lang) ++ jointSourceHalf(lang) ++ advanceSource(lang, true) ++ headSource(lang);
    }
}

/// The Metal text as Objective-C string literal lines (the shader source
/// is one concatenated literal in `metal_kernels.m`).
pub fn renderMetalEncoded() []const u8 {
    comptime {
        @setEvalBranchQuota(800_000);
        const text = render(.metal);
        var out: []const u8 = "";
        var it = std.mem.splitScalar(u8, text, '\n');
        while (it.next()) |line| {
            if (line.len == 0 and it.peek() == null) break;
            var escaped: []const u8 = "";
            for (line) |c| escaped = escaped ++ switch (c) {
                '"' => "\\\"",
                '\\' => "\\\\",
                else => &[_]u8{c},
            };
            out = out ++ "           \"" ++ escaped ++ "\\n\"\n";
        }
        return out;
    }
}

test "transducer step renders both dialects" {
    const metal = comptime render(.metal);
    const cuda = comptime render(.cuda);
    inline for (.{ joint_kernel, advance_kernel, step_kernel, joint_kernel_f16, advance_kernel_f16, step_kernel_f16, head_kernel_f16 }) |name| {
        try std.testing.expect(std.mem.indexOf(u8, metal, "kernel void " ++ name ++ "(") != null);
        try std.testing.expect(std.mem.indexOf(u8, cuda, name ++ "(") != null);
    }
    try std.testing.expect(std.mem.indexOf(u8, cuda, "__shared__ float vals[256]") != null);
    try std.testing.expect(std.mem.indexOf(u8, metal, "threadgroup float vals[256]") != null);
    try std.testing.expect(std.mem.indexOf(u8, cuda, "threadgroup") == null);
    try std.testing.expect(std.mem.indexOf(u8, metal, "__shared__") == null);
    try std.testing.expectEqual(@as(usize, 68), @sizeOf(AdvanceParams));
}

test "first maximum is the in-order scan with ties and NaN" {
    try std.testing.expectEqual(@as(u32, 1), firstMaximum(&.{ 0, 3, 1, 3 }));
    try std.testing.expectEqual(@as(u32, 0), firstMaximum(&.{ std.math.nan(f32), 3, 1 }));
    try std.testing.expectEqual(@as(u32, 2), firstMaximum(&.{ 1, std.math.nan(f32), 4, 2 }));
    try std.testing.expectEqual(@as(u32, 0), firstMaximum(&.{ -std.math.inf(f32), -std.math.inf(f32) }));
}

test "greedy advance walks a window as the step loop does" {
    // Vocabulary of 3 with blank 2, durations {0, 1, 2}.
    const v = 3;
    const outputs = v + 3;
    var p = AdvanceParams{ .window = 4, .vocab = v, .outputs = outputs, .blank = 2, .max_symbols = 2, .duration_count = 3, .width = 2, .log_capacity = 8, .batch = 1, .durations = @splat(0) };
    p.durations[0] = 0;
    p.durations[1] = 1;
    p.durations[2] = 2;
    // Row 0: blank, duration 2. Row 2: label 1, duration 0.
    var logits = @as([4 * outputs]f32, @splat(0));
    logits[0 * outputs + 2] = 5;
    logits[0 * outputs + v + 2] = 5;
    logits[2 * outputs + 1] = 5;
    logits[2 * outputs + v + 0] = 5;
    const table = [_]f32{ 10, 11, 20, 21, 30, 31 };
    var state = @as([State.len]f32, @splat(0));
    state[State.frames] = 10;
    var log = @as([8 * log_stride]f32, @splat(0));
    var input = [_]f32{ 0, 0 };
    greedyAdvance(f32, &logits, &table, &state, &log, &input, p);
    try std.testing.expectEqual(@as(f32, 2), state[State.frame]);
    try std.testing.expectEqual(@as(f32, 1), state[State.count]);
    try std.testing.expectEqual(@as(f32, 1), state[State.emitted]);
    try std.testing.expectEqual(@as(f32, 1), state[State.symbols]);
    try std.testing.expectEqual(@as(f32, 2), state[State.steps]);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 0, 0 }, log[0..4]);
    try std.testing.expectEqualSlices(f32, &.{ 20, 21 }, &input);
    // Past the end nothing changes but the emitted flag.
    state[State.frame] = 10;
    greedyAdvance(f32, &logits, &table, &state, &log, &input, p);
    try std.testing.expectEqual(@as(f32, 10), state[State.frame]);
    try std.testing.expectEqual(@as(f32, 0), state[State.emitted]);
    try std.testing.expectEqual(@as(f32, 1), state[State.count]);
}

test "lstm step advances only after an emitted label" {
    const p = StepParams{ .width = 1, .input_width = 2, .projected_input = 0, .batch = 1 };
    const input = [_]f32{ 1, 2 };
    // Rows: input, forget, cell, output gates of the one unit.
    const input_weight = [_]f32{ 1, 0, 0, 1, 1, 1, 0, 0 };
    const state_weight = [_]f32{ 0.5, 0, 0, 0 };
    const bias = [_]f32{ 0, 0, 0, 0 };
    var cell = [_]f32{0.25};
    const hidden_in = [_]f32{2};
    var hidden_out = [_]f32{0};
    var state: [State.len]f32 = @splat(0);
    lstmStep(f32, &input, &input_weight, &state_weight, &bias, &cell, &hidden_in, &hidden_out, &state, p);
    try std.testing.expectEqual(@as(f32, 2), hidden_out[0]);
    try std.testing.expectEqual(@as(f32, 0.25), cell[0]);
    state[State.emitted] = 1;
    lstmStep(f32, &input, &input_weight, &state_weight, &bias, &cell, &hidden_in, &hidden_out, &state, p);
    const i_gate = sigmoid(1 + 1);
    const f_gate = sigmoid(2);
    const g_gate = std.math.tanh(@as(f32, 3));
    const c = f_gate * 0.25 + i_gate * g_gate;
    try std.testing.expectApproxEqAbs(c, cell[0], 1e-6);
    try std.testing.expectApproxEqAbs(sigmoid(0) * std.math.tanh(c), hidden_out[0], 1e-6);
}

test "f16 weights give the f32 lowering's results for values f16 holds exactly" {
    // Weights f16 represents exactly, so the widened products are the F32 ones.
    const h = 8;
    var weight16: [4 * h * h]f16 = undefined;
    var weight32: [4 * h * h]f32 = undefined;
    for (&weight16, &weight32, 0..) |*a, *b, i| {
        const value: f32 = @as(f32, @floatFromInt(@as(i32, @intCast(i % 7)) - 3)) / 8.0;
        a.* = @floatCast(value);
        b.* = value;
    }
    var bias: [4 * h]f32 = undefined;
    for (&bias, 0..) |*x, i| x.* = @as(f32, @floatFromInt(i)) / 64.0;
    var hidden: [h]f32 = undefined;
    for (&hidden, 0..) |*x, i| x.* = @as(f32, @floatFromInt(i)) / 16.0 - 0.25;
    var input: [4 * h]f32 = undefined;
    for (&input, 0..) |*x, i| x.* = @as(f32, @floatFromInt(i % 5)) / 10.0;
    var state: [State.len]f32 = @splat(0);
    state[State.emitted] = 1;
    const p = StepParams{ .width = h, .input_width = h, .projected_input = 1, .batch = 1 };
    var cell_a: [h]f32 = @splat(0.5);
    var cell_b: [h]f32 = @splat(0.5);
    var out_a: [h]f32 = undefined;
    var out_b: [h]f32 = undefined;
    lstmStep(f16, &input, weight16[0..0], &weight16, &bias, &cell_a, &hidden, &out_a, &state, p);
    lstmStep(f32, &input, weight32[0..0], &weight32, &bias, &cell_b, &hidden, &out_b, &state, p);
    try std.testing.expectEqualSlices(f32, &out_b, &out_a);
    try std.testing.expectEqualSlices(f32, &cell_b, &cell_a);

    // The head over two rows against the per-row dot products.
    const outputs = 5;
    const joint = hidden ++ out_b;
    var logits16: [2 * outputs]f32 = undefined;
    var logits32: [2 * outputs]f32 = undefined;
    const hp = HeadParams{ .rows = 2, .width = h, .outputs = outputs };
    jointHead(f16, &joint, weight16[0 .. outputs * h], bias[0..outputs], &logits16, hp);
    jointHead(f32, &joint, weight32[0 .. outputs * h], bias[0..outputs], &logits32, hp);
    try std.testing.expectEqualSlices(f32, &logits32, &logits16);
    for (0..2) |r| for (0..outputs) |o| {
        var sum: f32 = 0;
        for (0..h) |k| sum += weight32[o * h + k] * joint[r * h + k];
        try std.testing.expectApproxEqAbs(sum + bias[o], logits32[r * outputs + o], 1e-5);
    };
    try std.testing.expect(halfShapes(640, 640, 8));
    try std.testing.expect(!halfShapes(640, 640, 9));
    try std.testing.expect(!halfShapes(642, 640, 1));
}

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
//! | lstm step | input, input weight, state weight, bias, cell, hidden in, hidden out, state, params | `width` workgroups | 32 |
//! | joint input | projected, hidden, projector weight, projector bias, state, output, params | `width` workgroups | 32 |
//! | greedy advance | logits, table, state, log, input, params | `batch` workgroups | `advance_threads` |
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

/// `a . b` in eight lanes, then the lanes and the tail in order.
fn dot(a: []const f32, b: []const f32) f32 {
    const V = @Vector(8, f32);
    var acc: V = @splat(0);
    var i: usize = 0;
    while (i + 8 <= a.len) : (i += 8) acc += @as(V, a[i..][0..8].*) * @as(V, b[i..][0..8].*);
    var sum = @reduce(.Add, acc);
    while (i < a.len) : (i += 1) sum += a[i] * b[i];
    return sum;
}

pub fn jointInput(projected: []const f32, hidden: []const f32, projector_weight: []const f32, projector_bias: []const f32, state: []const f32, output: []f32, window: usize, width: usize) void {
    const frame: usize = @intFromFloat(state[State.frame]);
    const frames: usize = @intFromFloat(state[State.frames]);
    for (0..width) |j| {
        const prediction = dot(projector_weight[j * width ..][0..width], hidden[0..width]) + projector_bias[j];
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

pub fn greedyAdvance(logits: []const f32, table: []const f32, state: []f32, log: []f32, input: []f32, p: AdvanceParams) void {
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
    if (emitted) |id| @memcpy(input[0..p.width], table[id * p.width ..][0..p.width]);
}

pub fn jointInputBatch(projected: []const f32, hidden: []const f32, projector_weight: []const f32, projector_bias: []const f32, state: []const f32, output: []f32, p: JointParams) void {
    const w: usize = p.width;
    for (0..p.batch) |b| jointInput(projected[b * p.frame_stride * w ..], hidden[b * w ..], projector_weight, projector_bias, state[b * State.len ..], output[b * p.window * w ..], p.window, w);
}

pub fn greedyAdvanceBatch(logits: []const f32, table: []const f32, state: []f32, log: []f32, input: []f32, p: AdvanceParams) void {
    for (0..p.batch) |b| greedyAdvance(logits[b * p.window * p.outputs ..], table, state[b * State.len ..], log[b * p.log_capacity * log_stride ..], input[b * p.width ..], p);
}

pub fn lstmStepBatch(input: []const f32, input_weight: []const f32, state_weight: []const f32, bias: []const f32, cell: []f32, hidden_in: []const f32, hidden_out: []f32, state: []const f32, p: StepParams) void {
    const h: usize = p.width;
    const n: usize = if (p.projected_input != 0) 4 * h else p.input_width;
    for (0..p.batch) |b| lstmStep(input[b * n ..], input_weight, state_weight, bias, cell[b * h ..], hidden_in[b * h ..], hidden_out[b * h ..], state[b * State.len ..], p);
}

fn sigmoid(x: f32) f32 {
    return 1.0 / (1.0 + @exp(-x));
}

/// One LSTM layer step, PyTorch gate order (input, forget, cell, output):
/// `hidden_out` and `cell` advance from `hidden_in` when the last iteration
/// emitted a label, else `hidden_out` is `hidden_in`.
pub fn lstmStep(input: []const f32, input_weight: []const f32, state_weight: []const f32, bias: []const f32, cell: []f32, hidden_in: []const f32, hidden_out: []f32, state: []const f32, p: StepParams) void {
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
            if (p.projected_input == 0) sum += dot(input_weight[row * n ..][0..n], input[0..n]);
            sum += dot(state_weight[row * h ..][0..h], hidden_in[0..h]);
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
    };
}

fn bind(comptime lang: Lang, comptime i: u32) []const u8 {
    return if (lang == .metal) fmt(" [[buffer({d})]]", .{i}) else "";
}

fn structs() []const u8 {
    return fmt(
        \\struct AntflyTransducerJointParams {{ unsigned int window; unsigned int width; unsigned int batch; unsigned int frame_stride; }};
        \\struct AntflyTransducerAdvanceParams {{ unsigned int window; unsigned int vocab; unsigned int outputs; unsigned int blank; unsigned int max_symbols; unsigned int duration_count; unsigned int width; unsigned int log_capacity; unsigned int batch; unsigned int durations[{d}]; }};
        \\struct AntflyLstmStepParams {{ unsigned int width; unsigned int input_width; unsigned int projected_input; unsigned int batch; }};
        \\
    , .{max_durations});
}

fn jointSource(comptime lang: Lang) []const u8 {
    const D = Dialect(lang);
    const signature = if (lang == .metal) fmt(
        \\kernel void {s}({s}projected{s}, {s}hidden{s}, {s}projector_weight{s}, {s}projector_bias{s}, {s}state{s}, {s}output{s}, constant AntflyTransducerJointParams &p{s}, uint j [[threadgroup_position_in_grid]], uint lane [[thread_index_in_simdgroup]])
    , .{ joint_kernel, D.in, bind(lang, 0), D.in, bind(lang, 1), D.in, bind(lang, 2), D.in, bind(lang, 3), D.in, bind(lang, 4), D.out, bind(lang, 5), bind(lang, 6) }) else fmt(
        \\extern "C" __global__ void __launch_bounds__(32) {s}({s}projected, {s}hidden, {s}projector_weight, {s}projector_bias, {s}state, {s}output, const AntflyTransducerJointParams p)
    , .{ joint_kernel, D.in, D.in, D.in, D.in, D.in, D.out });
    const prologue = if (lang == .metal) "" else "    const unsigned int j = blockIdx.x, lane = threadIdx.x;\n";
    return signature ++ " {\n" ++ prologue ++ fmt(
        \\    const {0s} w = p.width;
        \\    if (j >= w) return;
        \\    for ({0s} b = 0u; b < p.batch; ++b) {{
        \\        float sum = 0.0f;
        \\        for ({0s} k = lane; k < w; k += 32u) sum += projector_weight[j * w + k] * hidden[b * w + k];
        \\        const float prediction = {4s}(sum) + projector_bias[j];
        \\        const {0s} frame = ({0s})state[b * {5d}u + {1d}u], frames = ({0s})state[b * {5d}u + {2d}u];
        \\        for ({0s} r = lane; r < p.window; r += 32u) {{
        \\            const {0s} out = (b * p.window + r) * w + j;
        \\            if (frames == 0u) {{ output[out] = 0.0f; continue; }}
        \\            const {0s} row = b * p.frame_stride + min(frame + r, frames - 1u);
        \\            output[out] = {3s}(projected[row * w + j] + prediction, 0.0f);
        \\        }}
        \\    }}
        \\}}
        \\
    , .{ D.uint_t, State.frame, State.frames, D.fmax, D.lane_sum, State.len });
}

fn stepSource(comptime lang: Lang) []const u8 {
    const D = Dialect(lang);
    const signature = if (lang == .metal) fmt(
        \\kernel void {s}({s}input{s}, {s}input_weight{s}, {s}state_weight{s}, {s}bias{s}, {s}cell{s}, {s}hidden_in{s}, {s}hidden_out{s}, {s}state{s}, constant AntflyLstmStepParams &p{s}, uint j [[threadgroup_position_in_grid]], uint lane [[thread_index_in_simdgroup]])
    , .{ step_kernel, D.in, bind(lang, 0), D.in, bind(lang, 1), D.in, bind(lang, 2), D.in, bind(lang, 3), D.out, bind(lang, 4), D.in, bind(lang, 5), D.out, bind(lang, 6), D.in, bind(lang, 7), bind(lang, 8) }) else fmt(
        \\extern "C" __global__ void __launch_bounds__(32) {s}({s}input, {s}input_weight, {s}state_weight, {s}bias, {s}cell, {s}hidden_in, {s}hidden_out, {s}state, const AntflyLstmStepParams p)
    , .{ step_kernel, D.in, D.in, D.in, D.in, D.out, D.in, D.out, D.in });
    const prologue = if (lang == .metal) "" else "    const unsigned int j = blockIdx.x, lane = threadIdx.x;\n";
    const unroll = if (lang == .metal) "" else "#pragma unroll\n";
    return signature ++ " {\n" ++ prologue ++ fmt(
        \\    const {0s} h = p.width, n = p.input_width, batch = p.batch;
        \\    if (j >= h) return;
        \\    const {0s} input_stride = p.projected_input != 0u ? 4u * h : n;
        \\    float acc[{6d}][4];
        \\{5s}    for ({0s} b = 0u; b < {6d}u; ++b) for ({0s} g = 0u; g < 4u; ++g) acc[b][g] = 0.0f;
        \\    if (p.projected_input == 0u) {{
        \\        for ({0s} k = lane; k < n; k += 32u) {{
        \\            float wv[4];
        \\            for ({0s} g = 0u; g < 4u; ++g) wv[g] = input_weight[(g * h + j) * n + k];
        \\{5s}            for ({0s} b = 0u; b < {6d}u; ++b) {{
        \\                if (b >= batch) break;
        \\                const float x = input[b * input_stride + k];
        \\                for ({0s} g = 0u; g < 4u; ++g) acc[b][g] += wv[g] * x;
        \\            }}
        \\        }}
        \\    }}
        \\    for ({0s} k = lane; k < h; k += 32u) {{
        \\        float wv[4];
        \\        for ({0s} g = 0u; g < 4u; ++g) wv[g] = state_weight[(g * h + j) * h + k];
        \\{5s}        for ({0s} b = 0u; b < {6d}u; ++b) {{
        \\            if (b >= batch) break;
        \\            const float x = hidden_in[b * h + k];
        \\            for ({0s} g = 0u; g < 4u; ++g) acc[b][g] += wv[g] * x;
        \\        }}
        \\    }}
        \\    // Every lane holds every sum; lane b finishes sequence b.
        \\    float pre[4] = {{ 0.0f, 0.0f, 0.0f, 0.0f }};
        \\{5s}    for ({0s} b = 0u; b < {6d}u; ++b) {{
        \\        if (b >= batch) break;
        \\        for ({0s} g = 0u; g < 4u; ++g) {{
        \\            float sum = {4s}(acc[b][g]);
        \\            if (p.projected_input != 0u) sum += input[b * input_stride + g * h + j];
        \\            if (lane == b) pre[g] = sum + bias[g * h + j];
        \\        }}
        \\    }}
        \\    if (lane >= batch) return;
        \\    const {0s} b = lane;
        \\    if (state[b * {7d}u + {1d}u] == 0.0f) {{
        \\        hidden_out[b * h + j] = hidden_in[b * h + j];
        \\        return;
        \\    }}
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
    , .{ D.uint_t, State.emitted, D.exp, D.tanh, D.lane_sum, unroll, max_batch, State.len });
}

fn advanceSource(comptime lang: Lang) []const u8 {
    const D = Dialect(lang);
    const n = advance_threads;
    const signature = if (lang == .metal) fmt(
        \\kernel void {s}({s}logits{s}, {s}table{s}, {s}state{s}, {s}log{s}, {s}input{s}, constant AntflyTransducerAdvanceParams &p{s}, uint tid [[thread_position_in_threadgroup]], uint sequence [[threadgroup_position_in_grid]])
    , .{ advance_kernel, D.in, bind(lang, 0), D.in, bind(lang, 1), D.out, bind(lang, 2), D.out, bind(lang, 3), D.out, bind(lang, 4), bind(lang, 5) }) else fmt(
        \\extern "C" __global__ void __launch_bounds__({d}) {s}({s}logits, {s}table, {s}state, {s}log, {s}input, const AntflyTransducerAdvanceParams p)
    , .{ n, advance_kernel, D.in, D.in, D.out, D.out, D.out });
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
    const argmax = fmt(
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
        \\    if (emitted != 0u) for ({3s} j = tid; j < p.width; j += {1d}u) input[j] = table[token * p.width + j];
        \\}}
        \\
    , .{ D.shared_float, n, D.shared_uint, D.uint_t, State.frame, State.symbols, State.frames, State.count, State.steps, D.in, log_stride, State.emitted });
}

pub fn render(comptime lang: Lang) []const u8 {
    comptime {
        @setEvalBranchQuota(400_000);
        const prelude = if (lang == .cuda)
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
        return prelude ++ structs() ++ stepSource(lang) ++ jointSource(lang) ++ advanceSource(lang);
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
    inline for (.{ joint_kernel, advance_kernel, step_kernel }) |name| {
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
    greedyAdvance(&logits, &table, &state, &log, &input, p);
    try std.testing.expectEqual(@as(f32, 2), state[State.frame]);
    try std.testing.expectEqual(@as(f32, 1), state[State.count]);
    try std.testing.expectEqual(@as(f32, 1), state[State.emitted]);
    try std.testing.expectEqual(@as(f32, 1), state[State.symbols]);
    try std.testing.expectEqual(@as(f32, 2), state[State.steps]);
    try std.testing.expectEqualSlices(f32, &.{ 1, 2, 0, 0 }, log[0..4]);
    try std.testing.expectEqualSlices(f32, &.{ 20, 21 }, &input);
    // Past the end nothing changes but the emitted flag.
    state[State.frame] = 10;
    greedyAdvance(&logits, &table, &state, &log, &input, p);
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
    lstmStep(&input, &input_weight, &state_weight, &bias, &cell, &hidden_in, &hidden_out, &state, p);
    try std.testing.expectEqual(@as(f32, 2), hidden_out[0]);
    try std.testing.expectEqual(@as(f32, 0.25), cell[0]);
    state[State.emitted] = 1;
    lstmStep(&input, &input_weight, &state_weight, &bias, &cell, &hidden_in, &hidden_out, &state, p);
    const i_gate = sigmoid(1 + 1);
    const f_gate = sigmoid(2);
    const g_gate = std.math.tanh(@as(f32, 3));
    const c = f_gate * 0.25 + i_gate * g_gate;
    try std.testing.expectApproxEqAbs(c, cell[0], 1e-6);
    try std.testing.expectApproxEqAbs(sigmoid(0) * std.math.tanh(c), hidden_out[0], 1e-6);
}

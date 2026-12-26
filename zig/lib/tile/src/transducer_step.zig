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

//! Greedy token-and-duration transducer decoding on the device: the three
//! small programs between a transducer's matrix products, so a decode loop
//! of any length runs without a host decision per token
//! (`ComputeBackend.transducerJointInput`, `transducerGreedyAdvance`,
//! `lstmCellMasked`). One schedule for the CPU, Metal and CUDA.
//!
//! The decode state is a small F32 vector (`State`): every field is an
//! integer below 2^24, so F32 holds it exactly and a host reads it with an
//! ordinary readback. A loop iteration is
//!
//! 1. the prediction network's LSTM layers, each a gate product followed
//!    by `lstmCellMasked`, which advances that layer's state only when the
//!    previous iteration emitted a label (`State.emitted`);
//! 2. its output projection, then `transducerJointInput`: `relu(e + p)` for
//!    `window` encoder rows from the current frame;
//! 3. the joint head product, then `transducerGreedyAdvance`: the greedy
//!    walk over those rows until a label is emitted, which appends it to the
//!    label log and gathers its embedding row as the next LSTM input.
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
//! | joint input | projected, prediction, state, output, params | `window * width` threads | any |
//! | greedy advance | logits, table, state, log, input, params | one workgroup | `advance_threads` |
//! | lstm cell | gates, bias, cell, hidden, state, params | `width` threads | any |
//!
//! `JointParams` is `{ window, width }`; `AdvanceParams` is
//! `{ window, vocab, outputs, blank, max_symbols, duration_count, width,
//! log_capacity, durations[8] }`; `CellParams` is `{ width }` (all `uint`).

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

pub const JointParams = extern struct { window: u32, width: u32 };

pub const AdvanceParams = extern struct {
    window: u32,
    vocab: u32,
    outputs: u32,
    blank: u32,
    max_symbols: u32,
    duration_count: u32,
    width: u32,
    log_capacity: u32,
    durations: [max_durations]u32,
};

pub const CellParams = extern struct { width: u32 };

pub const joint_kernel = "antfly_transducer_joint_input_f32";
pub const advance_kernel = "antfly_transducer_greedy_advance_f32";
pub const cell_kernel = "antfly_lstm_cell_masked_f32";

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

pub fn jointInput(projected: []const f32, prediction: []const f32, state: []const f32, output: []f32, window: usize, width: usize) void {
    const frame: usize = @intFromFloat(state[State.frame]);
    const frames: usize = @intFromFloat(state[State.frames]);
    for (0..window) |r| {
        const out = output[r * width ..][0..width];
        if (frames == 0) {
            @memset(out, 0);
            continue;
        }
        const row = @min(frame + r, frames - 1);
        for (out, projected[row * width ..][0..width], prediction[0..width]) |*o, e, p| o.* = @max(e + p, 0);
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

fn sigmoid(x: f32) f32 {
    return 1.0 / (1.0 + @exp(-x));
}

/// PyTorch gate order: input, forget, cell, output.
pub fn lstmCell(gates: []const f32, bias: []const f32, cell: []f32, hidden: []f32, state: []const f32, width: usize) void {
    if (state[State.emitted] == 0) return;
    const h = width;
    for (0..h) |j| {
        const i_gate = sigmoid(gates[j] + bias[j]);
        const f_gate = sigmoid(gates[h + j] + bias[h + j]);
        const g_gate = std.math.tanh(gates[2 * h + j] + bias[2 * h + j]);
        const o_gate = sigmoid(gates[3 * h + j] + bias[3 * h + j]);
        cell[j] = f_gate * cell[j] + i_gate * g_gate;
        hidden[j] = o_gate * std.math.tanh(cell[j]);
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
    };
}

fn bind(comptime lang: Lang, comptime i: u32) []const u8 {
    return if (lang == .metal) fmt(" [[buffer({d})]]", .{i}) else "";
}

fn structs() []const u8 {
    return fmt(
        \\struct AntflyTransducerJointParams {{ unsigned int window; unsigned int width; }};
        \\struct AntflyTransducerAdvanceParams {{ unsigned int window; unsigned int vocab; unsigned int outputs; unsigned int blank; unsigned int max_symbols; unsigned int duration_count; unsigned int width; unsigned int log_capacity; unsigned int durations[{d}]; }};
        \\struct AntflyLstmCellParams {{ unsigned int width; }};
        \\
    , .{max_durations});
}

fn jointSource(comptime lang: Lang) []const u8 {
    const D = Dialect(lang);
    const signature = if (lang == .metal) fmt(
        \\kernel void {s}({s}projected{s}, {s}prediction{s}, {s}state{s}, {s}output{s}, constant AntflyTransducerJointParams &p{s}, uint gid [[thread_position_in_grid]])
    , .{ joint_kernel, D.in, bind(lang, 0), D.in, bind(lang, 1), D.in, bind(lang, 2), D.out, bind(lang, 3), bind(lang, 4) }) else fmt(
        \\extern "C" __global__ void {s}({s}projected, {s}prediction, {s}state, {s}output, const AntflyTransducerJointParams p)
    , .{ joint_kernel, D.in, D.in, D.in, D.out });
    const prologue = if (lang == .metal) "" else "    const unsigned int gid = blockIdx.x * blockDim.x + threadIdx.x;\n";
    return signature ++ " {\n" ++ prologue ++ fmt(
        \\    if (gid >= p.window * p.width) return;
        \\    const {0s} r = gid / p.width, j = gid - r * p.width;
        \\    const {0s} frame = ({0s})state[{1d}], frames = ({0s})state[{2d}];
        \\    if (frames == 0u) {{ output[gid] = 0.0f; return; }}
        \\    const {0s} row = min(frame + r, frames - 1u);
        \\    const float sum = projected[row * p.width + j] + prediction[j];
        \\    output[gid] = {3s}(sum, 0.0f);
        \\}}
        \\
    , .{ D.uint_t, State.frame, State.frames, D.fmax });
}

fn cellSource(comptime lang: Lang) []const u8 {
    const D = Dialect(lang);
    const signature = if (lang == .metal) fmt(
        \\kernel void {s}({s}gates{s}, {s}bias{s}, {s}cell{s}, {s}hidden{s}, {s}state{s}, constant AntflyLstmCellParams &p{s}, uint j [[thread_position_in_grid]])
    , .{ cell_kernel, D.in, bind(lang, 0), D.in, bind(lang, 1), D.out, bind(lang, 2), D.out, bind(lang, 3), D.in, bind(lang, 4), bind(lang, 5) }) else fmt(
        \\extern "C" __global__ void {s}({s}gates, {s}bias, {s}cell, {s}hidden, {s}state, const AntflyLstmCellParams p)
    , .{ cell_kernel, D.in, D.in, D.out, D.out, D.in });
    const prologue = if (lang == .metal) "" else "    const unsigned int j = blockIdx.x * blockDim.x + threadIdx.x;\n";
    return signature ++ " {\n" ++ prologue ++ fmt(
        \\    if (j >= p.width || state[{0d}] == 0.0f) return;
        \\    const {1s} h = p.width;
        \\    const float i_gate = 1.0f / (1.0f + {2s}(-(gates[j] + bias[j])));
        \\    const float f_gate = 1.0f / (1.0f + {2s}(-(gates[h + j] + bias[h + j])));
        \\    const float g_gate = {3s}(gates[2u * h + j] + bias[2u * h + j]);
        \\    const float o_gate = 1.0f / (1.0f + {2s}(-(gates[3u * h + j] + bias[3u * h + j])));
        \\    const float kept = f_gate * cell[j];
        \\    const float added = i_gate * g_gate;
        \\    const float c = kept + added;
        \\    cell[j] = c;
        \\    hidden[j] = o_gate * {3s}(c);
        \\}}
        \\
    , .{ State.emitted, D.uint_t, D.exp, D.tanh });
}

fn advanceSource(comptime lang: Lang) []const u8 {
    const D = Dialect(lang);
    const n = advance_threads;
    const signature = if (lang == .metal) fmt(
        \\kernel void {s}({s}logits{s}, {s}table{s}, {s}state{s}, {s}log{s}, {s}input{s}, constant AntflyTransducerAdvanceParams &p{s}, uint tid [[thread_position_in_threadgroup]])
    , .{ advance_kernel, D.in, bind(lang, 0), D.in, bind(lang, 1), D.out, bind(lang, 2), D.out, bind(lang, 3), D.out, bind(lang, 4), bind(lang, 5) }) else fmt(
        \\extern "C" __global__ void __launch_bounds__({d}) {s}({s}logits, {s}table, {s}state, {s}log, {s}input, const AntflyTransducerAdvanceParams p)
    , .{ n, advance_kernel, D.in, D.in, D.out, D.out, D.out });
    const prologue = if (lang == .metal) "" else "    const unsigned int tid = threadIdx.x;\n";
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
        const prelude = if (lang == .cuda) "#ifndef INFINITY\n#define INFINITY __int_as_float(0x7f800000)\n#endif\n" else "";
        return prelude ++ structs() ++ jointSource(lang) ++ cellSource(lang) ++ advanceSource(lang);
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
    inline for (.{ joint_kernel, advance_kernel, cell_kernel }) |name| {
        try std.testing.expect(std.mem.indexOf(u8, metal, "kernel void " ++ name ++ "(") != null);
        try std.testing.expect(std.mem.indexOf(u8, cuda, name ++ "(") != null);
    }
    try std.testing.expect(std.mem.indexOf(u8, cuda, "__shared__ float vals[256]") != null);
    try std.testing.expect(std.mem.indexOf(u8, metal, "threadgroup float vals[256]") != null);
    try std.testing.expect(std.mem.indexOf(u8, cuda, "threadgroup") == null);
    try std.testing.expect(std.mem.indexOf(u8, metal, "__shared__") == null);
    try std.testing.expectEqual(@as(usize, 64), @sizeOf(AdvanceParams));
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
    var p = AdvanceParams{ .window = 4, .vocab = v, .outputs = outputs, .blank = 2, .max_symbols = 2, .duration_count = 3, .width = 2, .log_capacity = 8, .durations = @splat(0) };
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

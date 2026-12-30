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
    /// What `checkpointRows` does after a biased advance: `Checkpoint.save`,
    /// `Checkpoint.restore` or 0.
    pub const checkpoint = 6;
    /// 1 while a dictionary edit waits for its phrase to complete.
    pub const pending = 7;
    pub const len = 8;
};

/// `State.checkpoint` values.
pub const Checkpoint = struct {
    pub const save = 1;
    pub const restore = 2;
};

/// Dictionary biasing (`biasedAdvance`): a phrase table of token sequences
/// the walk may prefer over the plain argmax. A changed token is tentative:
/// the walk saves its decode state and match set (and `checkpointRows` the
/// prediction network's rows), and the phrase must complete within
/// `max_span_frames` frames and `max_speculative_tokens` tokens. If it does
/// not, the walk restores the saved state and takes the plain token.
/// Rejected steps past `max_rejected_steps` stop the biasing for the window.
///
/// The phrase table holds `stride` floats per phrase: its length (2 to
/// `max_tokens`), then its tokens. A window's block holds the `Dictionary`
/// header, then the live match set and the saved one, each two floats per
/// table slot (active flag, debt): a match waiting for token `t` of phrase
/// `q` is slot `q * stride + 1 + t`. Matches run in order of tokens matched
/// (most first), then phrase.
pub const Dictionary = struct {
    pub const max_phrases = 1024;
    pub const max_tokens = 32;
    pub const stride = 1 + max_tokens;
    pub const continuation_allowance: f32 = 8;
    pub const blank_allowance: f32 = 2;
    pub const phrase_allowance: f32 = 14;
    pub const max_span_frames = 18;
    pub const max_speculative_tokens = 32;
    pub const max_rejected_steps = 12;

    /// Header fields of a window's block.
    pub const phrases = 0;
    pub const rejected = 1;
    pub const saved_frame = 2;
    pub const saved_symbols = 3;
    pub const saved_count = 4;
    pub const saved_plain = 5;
    pub const saved_duration = 6;
    pub const saved_step = 7;
    pub const header = 8;

    /// Floats of a window's block for `phrase_capacity` phrases.
    pub fn blockLen(phrase_capacity: usize) usize {
        return header + 4 * phrase_capacity * stride;
    }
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

/// The greedy walk's parameters and the phrase capacity of each window's
/// table and block.
pub const BiasedAdvanceParams = extern struct { advance: AdvanceParams, phrase_capacity: u32 };

/// `checkpointRows`: `rows` hidden then cell floats per sequence.
pub const CheckpointParams = extern struct { width: u32, batch: u32 };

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

/// The greedy walk with dictionary biasing, over an F32 or F16 label
/// table, and the prediction network's checkpoint copy.
pub const biased_kernel = "antfly_transducer_biased_advance_f32";
pub const biased_kernel_f16 = "antfly_transducer_biased_advance_f16t";
pub const checkpoint_kernel = "antfly_transducer_checkpoint_rows_f32";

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

/// Whether the match at slot `a` with candidate `ca` goes before the one at
/// `b` with `cb`: the larger candidate, then a match of the plain token,
/// then the earlier match (more tokens matched, then the lower phrase). A
/// step loop scanning the matches in order and keeping a candidate over the
/// best so far (or equal to it for the plain token) picks the same token.
pub fn dictionaryBefore(phrases: []const f32, plain: u32, ca: f32, a: u32, cb: f32, b: u32) bool {
    if (ca != cb) return ca > cb;
    const plain_a = @as(u32, @intFromFloat(phrases[a])) == plain;
    const plain_b = @as(u32, @intFromFloat(phrases[b])) == plain;
    if (plain_a != plain_b) return plain_a;
    const ta = a % Dictionary.stride;
    const tb = b % Dictionary.stride;
    if (ta != tb) return ta > tb;
    return a < b;
}

/// The token the dictionary picks for one joint row whose argmax is
/// `plain`: an active match's next token when the phrase's remaining budget
/// covers its logit shortfall, else `plain`. Only an active prefix may
/// challenge blank, with a stricter margin than another winner.
pub fn dictionaryChoose(phrases: []const f32, live: []const f32, count: u32, row: []const f32, plain: u32, blank: u32) u32 {
    const D = Dictionary;
    const limit = if (plain == blank) D.blank_allowance else D.continuation_allowance;
    const best = row[plain];
    var pick: ?u32 = null;
    var score: f32 = 0;
    for (0..count) |q| {
        const base = q * D.stride;
        const len: usize = @intFromFloat(phrases[base]);
        for (1..len) |t| {
            const s: u32 = @intCast(base + 1 + t);
            if (live[2 * s] == 0) continue;
            const id: u32 = @intFromFloat(phrases[s]);
            const budget = @min(D.phrase_allowance - live[2 * s + 1], limit);
            const candidate = budget - (best - row[id]);
            if (!(candidate > 0)) continue;
            if (pick == null or dictionaryBefore(phrases, plain, candidate, s, score, pick.?)) {
                pick = s;
                score = candidate;
            }
        }
    }
    return if (pick) |s| @intFromFloat(phrases[s]) else plain;
}

/// Advance every match by `id` with `debt` (its logit shortfall): a match
/// whose next token is `id` and whose debt stays within the phrase
/// allowance moves on, or completes its phrase; the rest drop. With
/// `allow_start`, phrases starting with `id` begin. Whether one completed.
pub fn dictionaryAdvance(phrases: []const f32, live: []f32, count: u32, id: u32, debt: f32, allow_start: bool) bool {
    const D = Dictionary;
    var complete = false;
    for (0..count) |q| {
        const base = q * D.stride;
        const len: usize = @intFromFloat(phrases[base]);
        // From the last token down, so each match moves into a slot already
        // read.
        var t = len;
        while (t > 1) {
            t -= 1;
            const s = base + 1 + t;
            if (live[2 * s] == 0) continue;
            live[2 * s] = 0;
            const sum = live[2 * s + 1] + debt;
            if (@as(u32, @intFromFloat(phrases[s])) != id or sum > D.phrase_allowance) continue;
            if (t + 1 == len) {
                complete = true;
            } else {
                live[2 * s + 2] = 1;
                live[2 * s + 3] = sum;
            }
        }
        if (allow_start and len > 1 and @as(u32, @intFromFloat(phrases[base + 1])) == id) {
            live[2 * (base + 2)] = 1;
            live[2 * (base + 2) + 1] = debt;
        }
    }
    return complete;
}

fn dictionaryAny(live: []const f32, count: u32) bool {
    for (0..count * Dictionary.stride) |s| if (live[2 * s] != 0) return true;
    return false;
}

fn dictionaryCopy(to: []f32, from: []const f32, count: u32) void {
    @memcpy(to[0 .. 2 * count * Dictionary.stride], from[0 .. 2 * count * Dictionary.stride]);
}

fn dictionaryClear(live: []f32, count: u32) void {
    for (0..count * Dictionary.stride) |s| live[2 * s] = 0;
}

/// The greedy walk with dictionary biasing (`Dictionary`) for one sequence:
/// `greedyAdvance` where the window's table is empty, else the step loop's
/// dictionary rules, rule for rule. A changed token saves the decode state
/// and the match set and asks `checkpointRows` to save the prediction
/// network's rows (`State.checkpoint`); a phrase that cannot complete in
/// time rewinds in the same iteration: the saved state comes back,
/// `checkpointRows` restores the rows, and the plain token is taken. Either
/// ends the walk for the iteration, as an emitted label does.
pub fn biasedAdvance(comptime T: type, logits: []const f32, table: []const T, state: []f32, log: []f32, input: []f32, phrases: []const f32, block: []f32, bp: BiasedAdvanceParams) void {
    const D = Dictionary;
    const p = bp.advance;
    const live = block[D.header..];
    const saved = block[D.header + 2 * bp.phrase_capacity * D.stride ..];
    var frame: u32 = @intFromFloat(state[State.frame]);
    var symbols: u32 = @intFromFloat(state[State.symbols]);
    const frames: u32 = @intFromFloat(state[State.frames]);
    var count: u32 = @intFromFloat(state[State.count]);
    var steps: u32 = @intFromFloat(state[State.steps]);
    var pending = state[State.pending] != 0;
    const phrase_count: u32 = @intFromFloat(block[D.phrases]);
    var rejected: u32 = @intFromFloat(block[D.rejected]);
    var action: u32 = 0;
    var emitted: ?u32 = null;
    if (frame < frames or pending) {
        const start = frame;
        const end = @min(start + p.window, frames);
        while (true) {
            var rewind = false;
            var id: u32 = undefined;
            var duration: u32 = undefined;
            if (pending and frame >= frames) {
                rewind = true;
            } else {
                if (frame >= end) break;
                steps += 1;
                const row = logits[(frame - start) * p.outputs ..][0..p.outputs];
                const plain = firstMaximum(row[0..p.vocab]);
                id = plain;
                duration = p.durations[firstMaximum(row[p.vocab..][0..p.duration_count])];
                if (phrase_count != 0 and rejected < D.max_rejected_steps) {
                    var complete = false;
                    id = dictionaryChoose(phrases, live, phrase_count, row, plain, p.blank);
                    if (id != p.blank) {
                        if (plain != id and !pending) {
                            pending = true;
                            block[D.saved_frame] = @floatFromInt(frame);
                            block[D.saved_symbols] = @floatFromInt(symbols);
                            block[D.saved_count] = @floatFromInt(count);
                            block[D.saved_plain] = @floatFromInt(plain);
                            block[D.saved_duration] = @floatFromInt(duration);
                            block[D.saved_step] = @floatFromInt(steps);
                            dictionaryCopy(saved, live, phrase_count);
                            action = Checkpoint.save;
                        }
                        complete = dictionaryAdvance(phrases, live, phrase_count, id, row[plain] - row[id], !pending);
                    }
                    if (pending) {
                        if (complete) {
                            pending = false;
                            dictionaryClear(live, phrase_count);
                        } else if (!dictionaryAny(live, phrase_count) or
                            frame - @as(u32, @intFromFloat(block[D.saved_frame])) >= D.max_span_frames or
                            count - @as(u32, @intFromFloat(block[D.saved_count])) >= D.max_speculative_tokens)
                        {
                            rewind = true;
                        }
                    }
                }
            }
            if (rewind) {
                dictionaryCopy(live, saved, phrase_count);
                rejected += steps - @as(u32, @intFromFloat(block[D.saved_step]));
                pending = false;
                count = @intFromFloat(block[D.saved_count]);
                frame = @intFromFloat(block[D.saved_frame]);
                symbols = @intFromFloat(block[D.saved_symbols]);
                id = @intFromFloat(block[D.saved_plain]);
                duration = @intFromFloat(block[D.saved_duration]);
                if (id != p.blank and rejected < D.max_rejected_steps) _ = dictionaryAdvance(phrases, live, phrase_count, id, 0, true);
                // Saved and rewound in one step: the rows are the saved ones.
                action = if (action == Checkpoint.save) 0 else Checkpoint.restore;
            }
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
            if (emitted != null or rewind) break;
        }
    }
    state[State.frame] = @floatFromInt(frame);
    state[State.symbols] = @floatFromInt(symbols);
    state[State.count] = @floatFromInt(count);
    state[State.emitted] = if (emitted != null) 1 else 0;
    state[State.steps] = @floatFromInt(steps);
    state[State.checkpoint] = @floatFromInt(action);
    state[State.pending] = if (pending) 1 else 0;
    block[D.rejected] = @floatFromInt(rejected);
    if (emitted) |id| for (input[0..p.width], table[id * p.width ..][0..p.width]) |*x, y| {
        x.* = @floatCast(y);
    };
}

pub fn biasedAdvanceBatch(comptime T: type, logits: []const f32, table: []const T, state: []f32, log: []f32, input: []f32, phrases: []const f32, blocks: []f32, bp: BiasedAdvanceParams) void {
    const p = bp.advance;
    const capacity: usize = bp.phrase_capacity;
    for (0..p.batch) |b| biasedAdvance(T, logits[b * p.window * p.outputs ..], table, state[b * State.len ..], log[b * p.log_capacity * log_stride ..], input[b * p.width ..], phrases[b * capacity * Dictionary.stride ..], blocks[b * Dictionary.blockLen(capacity) ..], bp);
}

/// The prediction network's rows of one layer around a dictionary edit: with
/// `State.checkpoint` at `Checkpoint.save`, `hidden` and `cell` go to
/// `saved` (`[2 * width]` per sequence); at `Checkpoint.restore` they come
/// back; else nothing changes.
pub fn checkpointRows(hidden: []f32, cell: []f32, saved: []f32, state: []const f32, p: CheckpointParams) void {
    const w: usize = p.width;
    for (0..p.batch) |b| {
        const rows = saved[b * 2 * w ..][0 .. 2 * w];
        const h = hidden[b * w ..][0..w];
        const c = cell[b * w ..][0..w];
        const action = state[b * State.len + State.checkpoint];
        if (action == Checkpoint.save) {
            @memcpy(rows[0..w], h);
            @memcpy(rows[w..], c);
        } else if (action == Checkpoint.restore) {
            @memcpy(h, rows[0..w]);
            @memcpy(c, rows[w..]);
        }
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

/// Whether the CUDA image carries the biased walk yet.
const cuda_biased = false;

fn structs(comptime lang: Lang) []const u8 {
    return fmt(
        \\struct AntflyTransducerJointParams {{ unsigned int window; unsigned int width; unsigned int batch; unsigned int frame_stride; }};
        \\struct AntflyTransducerAdvanceParams {{ unsigned int window; unsigned int vocab; unsigned int outputs; unsigned int blank; unsigned int max_symbols; unsigned int duration_count; unsigned int width; unsigned int log_capacity; unsigned int batch; unsigned int durations[{d}]; }};
        \\struct AntflyLstmStepParams {{ unsigned int width; unsigned int input_width; unsigned int projected_input; unsigned int batch; }};
        \\struct AntflyTransducerHeadParams {{ unsigned int rows; unsigned int width; unsigned int outputs; }};
        \\
    , .{max_durations}) ++ if (lang == .metal or cuda_biased)
        \\struct AntflyTransducerBiasedAdvanceParams { AntflyTransducerAdvanceParams advance; unsigned int phrase_capacity; };
        \\struct AntflyTransducerCheckpointParams { unsigned int width; unsigned int batch; };
        \\
    else
        "";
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

/// `text` with each `pairs[i][0]` replaced by `pairs[i][1]`.
fn substitute(comptime text: []const u8, comptime pairs: anytype) []const u8 {
    comptime {
        var out: []const u8 = text;
        for (pairs) |pair| {
            var next: []const u8 = "";
            var rest: []const u8 = out;
            while (std.mem.indexOf(u8, rest, pair[0])) |at| {
                next = next ++ rest[0..at] ++ pair[1];
                rest = rest[at + pair[0].len ..];
            }
            out = next ++ rest;
        }
        return out;
    }
}

/// Substitutions of the dictionary programs' templates.
fn dictionaryTokens(comptime lang: Lang) [12][2][]const u8 {
    const D = Dialect(lang);
    return .{
        .{ "$INLINE", D.inline_fn },
        .{ "$UINT", D.uint_t },
        .{ "$IN", D.in },
        .{ "$OUT", D.out },
        .{ "$SFLOAT", D.shared_float_ptr },
        .{ "$SUINT", D.shared_uint_ptr },
        .{ "$BARRIER", D.barrier },
        .{ "$THREADS", fmt("{d}", .{advance_threads}) },
        .{ "$HALF_THREADS", fmt("{d}", .{advance_threads / 2}) },
        .{ "$STRIDE", fmt("{d}", .{Dictionary.stride}) },
        .{ "$FMIN", if (lang == .metal) "fmin" else "fminf" },
        .{ "$ALLOWANCE", "14.0f" },
    };
}

/// Helpers of the biased walk: each thread owns phrases `tid, tid +
/// threads, ...` and their match slots; picks and flags reduce across the
/// workgroup. Emitted once, with the F32 program.
fn dictionaryHelpers(comptime lang: Lang) []const u8 {
    return substitute(
        \\$INLINE bool antfly_dictionary_before($IN phrases, $UINT plain, float ca, $UINT a, float cb, $UINT b) {
        \\    if (ca != cb) return ca > cb;
        \\    const bool plain_a = ($UINT)phrases[a] == plain, plain_b = ($UINT)phrases[b] == plain;
        \\    if (plain_a != plain_b) return plain_a;
        \\    const $UINT ta = a % $STRIDEu, tb = b % $STRIDEu;
        \\    if (ta != tb) return ta > tb;
        \\    return a < b;
        \\}
        \\$INLINE $UINT antfly_dictionary_choose($IN phrases, $IN live, $UINT count, $IN row, $UINT plain, $UINT blank, $SFLOAT *vals, $SUINT *ids, $UINT tid) {
        \\    const float limit = plain == blank ? 2.0f : 8.0f;
        \\    const float best = row[plain];
        \\    float score = 0.0f;
        \\    $UINT pick = 0xffffffffu;
        \\    for ($UINT q = tid; q < count; q += $THREADSu) {
        \\        const $UINT base = q * $STRIDEu, len = ($UINT)phrases[base];
        \\        for ($UINT t = 1u; t < len; ++t) {
        \\            const $UINT s = base + 1u + t;
        \\            if (live[2u * s] == 0.0f) continue;
        \\            const $UINT id = ($UINT)phrases[s];
        \\            const float budget = $FMIN($ALLOWANCE - live[2u * s + 1u], limit);
        \\            const float candidate = budget - (best - row[id]);
        \\            if (!(candidate > 0.0f)) continue;
        \\            if (pick == 0xffffffffu || antfly_dictionary_before(phrases, plain, candidate, s, score, pick)) { pick = s; score = candidate; }
        \\        }
        \\    }
        \\    vals[tid] = score;
        \\    ids[tid] = pick;
        \\    $BARRIER
        \\    for ($UINT stride = $HALF_THREADSu; stride != 0u; stride >>= 1u) {
        \\        if (tid < stride) {
        \\            const $UINT other = ids[tid + stride];
        \\            if (other != 0xffffffffu && (ids[tid] == 0xffffffffu || antfly_dictionary_before(phrases, plain, vals[tid + stride], other, vals[tid], ids[tid]))) {
        \\                vals[tid] = vals[tid + stride];
        \\                ids[tid] = other;
        \\            }
        \\        }
        \\        $BARRIER
        \\    }
        \\    const $UINT found = ids[0];
        \\    $BARRIER
        \\    return found == 0xffffffffu ? plain : ($UINT)phrases[found];
        \\}
        \\$INLINE $UINT antfly_dictionary_or($UINT value, $SUINT *ids, $UINT tid) {
        \\    ids[tid] = value;
        \\    $BARRIER
        \\    for ($UINT stride = $HALF_THREADSu; stride != 0u; stride >>= 1u) {
        \\        if (tid < stride) ids[tid] |= ids[tid + stride];
        \\        $BARRIER
        \\    }
        \\    const $UINT result = ids[0];
        \\    $BARRIER
        \\    return result;
        \\}
        \\$INLINE $UINT antfly_dictionary_advance($IN phrases, $OUT live, $UINT count, $UINT id, float debt, bool allow_start, $SUINT *ids, $UINT tid) {
        \\    $UINT complete = 0u;
        \\    for ($UINT q = tid; q < count; q += $THREADSu) {
        \\        const $UINT base = q * $STRIDEu, len = ($UINT)phrases[base];
        \\        for ($UINT t = len; t > 1u;) {
        \\            --t;
        \\            const $UINT s = base + 1u + t;
        \\            if (live[2u * s] == 0.0f) continue;
        \\            live[2u * s] = 0.0f;
        \\            const float sum = live[2u * s + 1u] + debt;
        \\            if (($UINT)phrases[s] != id || sum > $ALLOWANCE) continue;
        \\            if (t + 1u == len) {
        \\                complete = 1u;
        \\            } else {
        \\                live[2u * s + 2u] = 1.0f;
        \\                live[2u * s + 3u] = sum;
        \\            }
        \\        }
        \\        if (allow_start && len > 1u && ($UINT)phrases[base + 1u] == id) {
        \\            live[2u * (base + 2u)] = 1.0f;
        \\            live[2u * (base + 2u) + 1u] = debt;
        \\        }
        \\    }
        \\    return antfly_dictionary_or(complete, ids, tid);
        \\}
        \\$INLINE $UINT antfly_dictionary_any($IN live, $UINT count, $SUINT *ids, $UINT tid) {
        \\    $UINT active = 0u;
        \\    for ($UINT q = tid; q < count; q += $THREADSu)
        \\        for ($UINT k = 0u; k < $STRIDEu; ++k) if (live[2u * (q * $STRIDEu + k)] != 0.0f) active = 1u;
        \\    return antfly_dictionary_or(active, ids, tid);
        \\}
        \\$INLINE void antfly_dictionary_copy($OUT to, $IN from, $UINT count, $UINT tid) {
        \\    for ($UINT q = tid; q < count; q += $THREADSu)
        \\        for ($UINT k = 0u; k < 2u * $STRIDEu; ++k) to[2u * q * $STRIDEu + k] = from[2u * q * $STRIDEu + k];
        \\}
        \\$INLINE void antfly_dictionary_clear($OUT live, $UINT count, $UINT tid) {
        \\    for ($UINT q = tid; q < count; q += $THREADSu)
        \\        for ($UINT k = 0u; k < $STRIDEu; ++k) live[2u * (q * $STRIDEu + k)] = 0.0f;
        \\}
        \\
    , dictionaryTokens(lang));
}

/// The greedy walk with dictionary biasing (`biasedAdvance`).
fn biasedSource(comptime lang: Lang, comptime half_table: bool) []const u8 {
    const D = Dialect(lang);
    const name = if (half_table) biased_kernel_f16 else biased_kernel;
    const table_t = if (half_table) D.in_half else D.in;
    const signature = if (lang == .metal) fmt(
        \\kernel void {s}({s}logits{s}, {s}table{s}, {s}state{s}, {s}log{s}, {s}input{s}, {s}phrases{s}, {s}block{s}, constant AntflyTransducerBiasedAdvanceParams &bp{s}, uint tid [[thread_position_in_threadgroup]], uint sequence [[threadgroup_position_in_grid]])
    , .{ name, D.in, bind(lang, 0), table_t, bind(lang, 1), D.out, bind(lang, 2), D.out, bind(lang, 3), D.out, bind(lang, 4), D.in, bind(lang, 5), D.out, bind(lang, 6), bind(lang, 7) }) else fmt(
        \\extern "C" __global__ void __launch_bounds__({d}) {s}({s}logits, {s}table, {s}state, {s}log, {s}input, {s}phrases, {s}block, const AntflyTransducerBiasedAdvanceParams bp)
    , .{ advance_threads, name, D.in, table_t, D.out, D.out, D.out, D.in, D.out });
    const prologue = if (lang == .metal)
        "    constant AntflyTransducerAdvanceParams &p = bp.advance;\n"
    else
        "    const unsigned int tid = threadIdx.x, sequence = blockIdx.x;\n    const AntflyTransducerAdvanceParams &p = bp.advance;\n";
    const body = substitute(
        \\    if (sequence >= p.batch) return;
        \\    logits += sequence * p.window * p.outputs;
        \\    state += sequence * $STATE_LENu;
        \\    log += sequence * p.log_capacity * $LOG_STRIDEu;
        \\    input += sequence * p.width;
        \\    phrases += sequence * bp.phrase_capacity * $STRIDEu;
        \\    block += sequence * ($HEADERu + 4u * bp.phrase_capacity * $STRIDEu);
        \\    $LOCAL live = block + $HEADERu;
        \\    $LOCAL saved = live + 2u * bp.phrase_capacity * $STRIDEu;
        \\    $SHARED_FLOAT vals[$THREADS];
        \\    $SHARED_UINT ids[$THREADS];
        \\    $UINT frame = ($UINT)state[0];
        \\    $UINT symbols = ($UINT)state[1];
        \\    const $UINT frames = ($UINT)state[2];
        \\    $UINT count = ($UINT)state[3];
        \\    $UINT steps = ($UINT)state[5];
        \\    $UINT pending = state[7] != 0.0f ? 1u : 0u;
        \\    const $UINT phrase_count = ($UINT)block[0];
        \\    $UINT rejected = ($UINT)block[1];
        \\    $UINT saved_frame = ($UINT)block[2], saved_symbols = ($UINT)block[3], saved_count = ($UINT)block[4];
        \\    $UINT saved_plain = ($UINT)block[5], saved_duration = ($UINT)block[6], saved_step = ($UINT)block[7];
        \\    $UINT action = 0u, emitted = 0u, token = 0u;
        \\    if (frame < frames || pending != 0u) {
        \\        const $UINT start = frame;
        \\        const $UINT end = min(start + p.window, frames);
        \\        while (true) {
        \\            $UINT rewind = 0u, id = 0u, duration = 0u;
        \\            if (pending != 0u && frame >= frames) {
        \\                rewind = 1u;
        \\            } else {
        \\                if (frame >= end) break;
        \\                steps += 1u;
        \\                $IN row = logits + (frame - start) * p.outputs;
        \\                const $UINT plain = antfly_transducer_first_max(row, p.vocab, vals, ids, tid);
        \\                id = plain;
        \\                duration = p.durations[antfly_transducer_first_max(row + p.vocab, p.duration_count, vals, ids, tid)];
        \\                if (phrase_count != 0u && rejected < $MAX_REJECTEDu) {
        \\                    $UINT complete = 0u;
        \\                    id = antfly_dictionary_choose(phrases, live, phrase_count, row, plain, p.blank, vals, ids, tid);
        \\                    if (id != p.blank) {
        \\                        if (plain != id && pending == 0u) {
        \\                            pending = 1u;
        \\                            saved_frame = frame;
        \\                            saved_symbols = symbols;
        \\                            saved_count = count;
        \\                            saved_plain = plain;
        \\                            saved_duration = duration;
        \\                            saved_step = steps;
        \\                            antfly_dictionary_copy(saved, live, phrase_count, tid);
        \\                            action = $SAVEu;
        \\                        }
        \\                        complete = antfly_dictionary_advance(phrases, live, phrase_count, id, row[plain] - row[id], pending == 0u, ids, tid);
        \\                    }
        \\                    if (pending != 0u) {
        \\                        if (complete != 0u) {
        \\                            pending = 0u;
        \\                            antfly_dictionary_clear(live, phrase_count, tid);
        \\                        } else {
        \\                            const $UINT active = antfly_dictionary_any(live, phrase_count, ids, tid);
        \\                            if (active == 0u || frame - saved_frame >= $MAX_SPANu || count - saved_count >= $MAX_TOKENSu) rewind = 1u;
        \\                        }
        \\                    }
        \\                }
        \\            }
        \\            if (rewind != 0u) {
        \\                antfly_dictionary_copy(live, saved, phrase_count, tid);
        \\                rejected += steps - saved_step;
        \\                pending = 0u;
        \\                count = saved_count;
        \\                frame = saved_frame;
        \\                symbols = saved_symbols;
        \\                id = saved_plain;
        \\                duration = saved_duration;
        \\                if (id != p.blank && rejected < $MAX_REJECTEDu) antfly_dictionary_advance(phrases, live, phrase_count, id, 0.0f, true, ids, tid);
        \\                action = action == $SAVEu ? 0u : $RESTOREu;
        \\            }
        \\            if (id != p.blank) {
        \\                if (tid == 0u && count < p.log_capacity) {
        \\                    log[count * $LOG_STRIDEu + 0u] = (float)id;
        \\                    log[count * $LOG_STRIDEu + 1u] = (float)frame;
        \\                    log[count * $LOG_STRIDEu + 2u] = (float)duration;
        \\                    log[count * $LOG_STRIDEu + 3u] = 0.0f;
        \\                }
        \\                count += 1u;
        \\                symbols += 1u;
        \\                emitted = 1u;
        \\                token = id;
        \\            } else if (duration == 0u) duration = 1u;
        \\            if (duration == 0u && symbols >= p.max_symbols) duration = 1u;
        \\            if (duration > 0u) symbols = 0u;
        \\            frame += duration;
        \\            if (emitted != 0u || rewind != 0u) break;
        \\        }
        \\    }
        \\    $BARRIER
        \\    if (tid == 0u) {
        \\        state[0] = (float)frame;
        \\        state[1] = (float)symbols;
        \\        state[3] = (float)count;
        \\        state[4] = (float)emitted;
        \\        state[5] = (float)steps;
        \\        state[6] = (float)action;
        \\        state[7] = (float)pending;
        \\        block[1] = (float)rejected;
        \\        block[2] = (float)saved_frame;
        \\        block[3] = (float)saved_symbols;
        \\        block[4] = (float)saved_count;
        \\        block[5] = (float)saved_plain;
        \\        block[6] = (float)saved_duration;
        \\        block[7] = (float)saved_step;
        \\    }
        \\    if (emitted != 0u) for ($UINT j = tid; j < p.width; j += $THREADSu) input[j] = $WIDEN(table[token * p.width + j]);
        \\}
        \\
    , dictionaryTokens(lang) ++ [_][2][]const u8{
        .{ "$STATE_LEN", fmt("{d}", .{State.len}) },
        .{ "$LOCAL", if (lang == .metal) "device float *" else "float *" },
        .{ "$LOG_STRIDE", fmt("{d}", .{log_stride}) },
        .{ "$HEADER", fmt("{d}", .{Dictionary.header}) },
        .{ "$SHARED_FLOAT", D.shared_float },
        .{ "$SHARED_UINT", D.shared_uint },
        .{ "$MAX_REJECTED", fmt("{d}", .{Dictionary.max_rejected_steps}) },
        .{ "$MAX_SPAN", fmt("{d}", .{Dictionary.max_span_frames}) },
        .{ "$MAX_TOKENS", fmt("{d}", .{Dictionary.max_speculative_tokens}) },
        .{ "$SAVE", fmt("{d}", .{Checkpoint.save}) },
        .{ "$RESTORE", fmt("{d}", .{Checkpoint.restore}) },
        .{ "$WIDEN", if (half_table) D.half_to_float else "" },
    });
    return (if (half_table) "" else dictionaryHelpers(lang)) ++ signature ++ " {\n" ++ prologue ++ body;
}

/// `checkpointRows`: one workgroup per sequence.
fn checkpointSource(comptime lang: Lang) []const u8 {
    const D = Dialect(lang);
    const signature = if (lang == .metal) fmt(
        \\kernel void {s}({s}hidden{s}, {s}cell{s}, {s}saved{s}, {s}state{s}, constant AntflyTransducerCheckpointParams &p{s}, uint tid [[thread_position_in_threadgroup]], uint sequence [[threadgroup_position_in_grid]])
    , .{ checkpoint_kernel, D.out, bind(lang, 0), D.out, bind(lang, 1), D.out, bind(lang, 2), D.in, bind(lang, 3), bind(lang, 4) }) else fmt(
        \\extern "C" __global__ void __launch_bounds__({d}) {s}({s}hidden, {s}cell, {s}saved, {s}state, const AntflyTransducerCheckpointParams p)
    , .{ advance_threads, checkpoint_kernel, D.out, D.out, D.out, D.in });
    const prologue = if (lang == .metal) "" else "    const unsigned int tid = threadIdx.x, sequence = blockIdx.x;\n";
    return signature ++ " {\n" ++ prologue ++ fmt(
        \\    if (sequence >= p.batch) return;
        \\    const float action = state[sequence * {1d}u + {2d}u];
        \\    if (action != {3d}.0f && action != {4d}.0f) return;
        \\    const {0s} w = p.width;
        \\    hidden += sequence * w;
        \\    cell += sequence * w;
        \\    saved += sequence * 2u * w;
        \\    for ({0s} j = tid; j < w; j += {5d}u) {{
        \\        if (action == {3d}.0f) {{
        \\            saved[j] = hidden[j];
        \\            saved[w + j] = cell[j];
        \\        }} else {{
        \\            hidden[j] = saved[j];
        \\            cell[j] = saved[w + j];
        \\        }}
        \\    }}
        \\}}
        \\
    , .{ D.uint_t, State.len, State.checkpoint, Checkpoint.save, Checkpoint.restore, advance_threads });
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
        return prelude ++ structs(lang) ++ stepSource(lang) ++ jointSource(lang) ++ advanceSource(lang, false) ++
            halfHelpers(lang) ++ stepSourceHalf(lang) ++ jointSourceHalf(lang) ++ advanceSource(lang, true) ++ headSource(lang) ++
            if (lang == .metal or cuda_biased) biasedSource(lang, false) ++ biasedSource(lang, true) ++ checkpointSource(lang) else "";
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
    inline for (.{ joint_kernel, advance_kernel, step_kernel, joint_kernel_f16, advance_kernel_f16, step_kernel_f16, head_kernel_f16, biased_kernel, biased_kernel_f16, checkpoint_kernel }) |name| {
        try std.testing.expect(std.mem.indexOf(u8, metal, "kernel void " ++ name ++ "(") != null);
        try std.testing.expect(std.mem.indexOf(u8, cuda, name ++ "(") != null or !cuda_biased);
    }
    try std.testing.expect(std.mem.indexOf(u8, cuda, "__shared__ float vals[256]") != null);
    try std.testing.expect(std.mem.indexOf(u8, metal, "threadgroup float vals[256]") != null);
    try std.testing.expect(std.mem.indexOf(u8, cuda, "threadgroup") == null);
    try std.testing.expect(std.mem.indexOf(u8, metal, "__shared__") == null);
    try std.testing.expectEqual(@as(usize, 68), @sizeOf(AdvanceParams));
    try std.testing.expectEqual(@as(usize, 72), @sizeOf(BiasedAdvanceParams));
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

/// A phrase table and live match set of `entries` (`[length, tokens...]`
/// each) for the dictionary tests.
fn testDictionary(comptime entries: []const []const u32) struct { phrases: [entries.len * Dictionary.stride]f32, live: [2 * entries.len * Dictionary.stride]f32 } {
    var phrases: [entries.len * Dictionary.stride]f32 = @splat(0);
    for (entries, 0..) |entry, q| {
        phrases[q * Dictionary.stride] = @floatFromInt(entry.len);
        for (entry, 0..) |id, t| phrases[q * Dictionary.stride + 1 + t] = @floatFromInt(id);
    }
    return .{ .phrases = phrases, .live = @splat(0) };
}

test "dictionary keeps a partial across blanks and limits total shortfall" {
    var d = testDictionary(&.{&.{ 1, 2, 3 }});
    const blank = 4;
    try std.testing.expect(!dictionaryAdvance(&d.phrases, &d.live, 1, 1, 0, true));
    try std.testing.expectEqual(@as(u32, blank), dictionaryChoose(&d.phrases, &d.live, 1, &.{ 3, 0, 6.5, 0, 9 }, blank, blank));
    try std.testing.expectEqual(@as(u32, 2), dictionaryChoose(&d.phrases, &d.live, 1, &.{ 9, 0, 1.5, 0, -1 }, 0, blank));
    try std.testing.expect(!dictionaryAdvance(&d.phrases, &d.live, 1, 2, 7.5, false));
    try std.testing.expectEqual(@as(u32, 0), dictionaryChoose(&d.phrases, &d.live, 1, &.{ 9, 0, 0, 2.25, -1 }, 0, blank));
    try std.testing.expectEqual(@as(u32, 3), dictionaryChoose(&d.phrases, &d.live, 1, &.{ 9, 0, 0, 3, -1 }, 0, blank));
    try std.testing.expect(dictionaryAdvance(&d.phrases, &d.live, 1, 3, 6, false));
}

test "dictionary cannot confirm an edit with an unrelated phrase" {
    var d = testDictionary(&.{ &.{ 1, 2, 3 }, &.{ 2, 4 } });
    try std.testing.expect(!dictionaryAdvance(&d.phrases, &d.live, 2, 1, 0, true));
    const alternative = dictionaryChoose(&d.phrases, &d.live, 2, &.{ 9, 0, 8, 0, 0, -1 }, 0, 5);
    try std.testing.expectEqual(@as(u32, 2), alternative);
    try std.testing.expect(!dictionaryAdvance(&d.phrases, &d.live, 2, alternative, 1, false));
    try std.testing.expect(!dictionaryAdvance(&d.phrases, &d.live, 2, 4, 0, false));
}

test "dictionary does not force a start or displace an equally supported prefix" {
    var d = testDictionary(&.{ &.{ 1, 2 }, &.{ 1, 3 } });
    try std.testing.expectEqual(@as(u32, 0), dictionaryChoose(&d.phrases, &d.live, 2, &.{ 9, 8.5, 0, 0, -1 }, 0, 4));
    try std.testing.expect(!dictionaryAdvance(&d.phrases, &d.live, 2, 1, 0, true));
    try std.testing.expectEqual(@as(u32, 3), dictionaryChoose(&d.phrases, &d.live, 2, &.{ 0, 0, 8, 9, -1 }, 3, 4));
}

test "dictionary can complete an active phrase against blank but not start one" {
    var d = testDictionary(&.{&.{ 1, 2 }});
    const blank = 3;
    const logits = &[_]f32{ 0, 8.75, 7.5, 9 };
    try std.testing.expectEqual(@as(u32, blank), dictionaryChoose(&d.phrases, &d.live, 1, logits, blank, blank));
    try std.testing.expect(!dictionaryAdvance(&d.phrases, &d.live, 1, 1, 0, true));
    const continuation = dictionaryChoose(&d.phrases, &d.live, 1, logits, blank, blank);
    try std.testing.expectEqual(@as(u32, 2), continuation);
    try std.testing.expect(dictionaryAdvance(&d.phrases, &d.live, 1, continuation, logits[blank] - logits[continuation], false));
}

test "dictionary ties go to the earlier match: more tokens matched, then the lower phrase" {
    // Phrase 0 waits for token 2 after two tokens, phrase 1 and 2 for
    // tokens 3 and 4 after one; all three have the same shortfall.
    var d = testDictionary(&.{ &.{ 5, 1, 2 }, &.{ 1, 3 }, &.{ 1, 4 } });
    try std.testing.expect(!dictionaryAdvance(&d.phrases, &d.live, 3, 5, 0, true));
    try std.testing.expect(!dictionaryAdvance(&d.phrases, &d.live, 3, 1, 0, true));
    const row = &[_]f32{ 9, 0, 5, 5, 5, 0, -1 };
    try std.testing.expectEqual(@as(u32, 2), dictionaryChoose(&d.phrases, &d.live, 3, row, 0, 6));
    // Without phrase 0's match, the lower phrase.
    d.live[2 * (0 * Dictionary.stride + 1 + 2)] = 0;
    try std.testing.expectEqual(@as(u32, 3), dictionaryChoose(&d.phrases, &d.live, 3, row, 0, 6));
}

test "biased advance rewinds an unconfirmed edit and stops after the rejected-step limit" {
    // Vocabulary 4 (blank 3), durations {0, 1}. Even frames emit a plain 0
    // just ahead of 1, odd frames are blank. The phrase [0, 1, 2] starts on
    // a 0, then prefers 1 over the next plain 0; 2 never wins, so each edit
    // rewinds and the plain token is taken.
    const v = 4;
    const outputs = v + 2;
    var p = AdvanceParams{ .window = 1, .vocab = v, .outputs = outputs, .blank = 3, .max_symbols = 4, .duration_count = 2, .width = 1, .log_capacity = 64, .batch = 1, .durations = @splat(0) };
    p.durations[1] = 1;
    const bp = BiasedAdvanceParams{ .advance = p, .phrase_capacity = 1 };
    var d = testDictionary(&.{&.{ 0, 1, 2 }});
    var block: [Dictionary.blockLen(1)]f32 = @splat(0);
    block[Dictionary.phrases] = 1;
    const emit = [_]f32{ 5, 4.5, -9, 0, 0, 9 };
    const quiet = [_]f32{ 0, 0, -9, 9, 0, 9 };
    const table = [_]f32{ 10, 11, 12, 13 };
    var state: [State.len]f32 = @splat(0);
    state[State.frames] = 40;
    var log: [64 * log_stride]f32 = @splat(0);
    var input = [_]f32{0};
    // Frame 0 emits 0 and starts the phrase.
    biasedAdvance(f32, &emit, &table, &state, &log, &input, &d.phrases, &block, bp);
    try std.testing.expectEqual(@as(f32, 0), state[State.pending]);
    try std.testing.expectEqual(@as(f32, 0), log[0]);
    var rewinds: usize = 0;
    var iterations: usize = 0;
    while ((state[State.frame] < state[State.frames] or state[State.pending] != 0) and iterations < 1000) : (iterations += 1) {
        const row: []const f32 = if (@as(u32, @intFromFloat(state[State.frame])) % 2 == 0) &emit else &quiet;
        biasedAdvance(f32, row, &table, &state, &log, &input, &d.phrases, &block, bp);
        if (state[State.checkpoint] == Checkpoint.restore) rewinds += 1;
    }
    try std.testing.expect(rewinds > 0);
    try std.testing.expect(block[Dictionary.rejected] >= Dictionary.max_rejected_steps);
    // Every committed token is the plain one: 0 on even frames.
    const count: usize = @intFromFloat(state[State.count]);
    for (0..count) |i| try std.testing.expectEqual(@as(f32, 0), log[i * log_stride]);
}

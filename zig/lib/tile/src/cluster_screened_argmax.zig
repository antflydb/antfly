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

//! Cluster-screened vocabulary argmax: the greedy token of `W x` scored
//! only over the rows of the best-scoring token clusters, one schedule for
//! Metal and CUDA.
//!
//! The vocabulary is ordered into `clusters` equal clusters of `size =
//! vocab / clusters` tokens (`ordering[c * size + j]` is a token id, stored
//! as F32). A centroid matrix `C` (`clusters` x `hidden`) screens them: the
//! `top_k` clusters with the highest `C x` are kept, and only their
//! `top_k * size` token rows of `W` are scored. Gemma 4's E2B and E4B MTP
//! assistants draft this way (`masked_embedding`); any head with the same
//! ordered-cluster layout can.
//!
//! Four stages, each its own launch:
//!
//! 1. `scores`: one 32-lane group per centroid row. Lane `l` takes
//!    elements `l, l + 32, ...` with an explicit FMA, the group sums by an
//!    xor butterfly (16, 8, 4, 2, 1).
//! 2. `select`: one 32-lane group per centroid computes its rank, the
//!    number of centroids with a higher score or an equal score and a lower
//!    index (NaN counts as negative infinity), and writes its index at that
//!    rank when the rank is below `top_k`. Ranks are distinct, so the kept
//!    ids are exact and ordered by score.
//! 3. `candidates`: one 32-lane group per candidate row `i` of the kept
//!    clusters (`ordering[ids[i / size] * size + i % size]`), the same dot as
//!    stage 1 against that token's row of `W`; an ordering entry that is not
//!    an integer token id scores negative infinity. The eight groups of a
//!    workgroup fold to the best (score, candidate) with ties to the lower
//!    candidate, one partial per workgroup.
//! 4. `final`: one 256-thread workgroup folds the partials, ties to the
//!    lower candidate, and writes the token (zero when nothing is finite).
//!
//! Every score is the same arithmetic on both backends, and the folds are
//! fixed trees, so Metal and CUDA pick the same token bit for bit.
//!
//! Weights: F32 (0), BF16 (1), F16 (3) or Q8_0 (4, 34-byte blocks of 32,
//! `hidden % 32 == 0`), chosen per matrix at launch.
//!
//! Launch contract (`antfly_cluster_screen_params` on Metal, by value on
//! CUDA):
//!
//! | kernel | grid | threads |
//! |--------|------|---------|
//! | scores | ceil(clusters / 8) | 256 |
//! | select | ceil(clusters / 8) | 256 |
//! | candidates | ceil(top_k * size / 8) | 256 |
//! | final | 1 | 256 |

const std = @import("std");
const template = @import("source_template.zig");

const fmt = std.fmt.comptimePrint;

pub const Lang = enum { metal, cuda };

pub const WeightType = enum(u32) { f32 = 0, bf16 = 1, f16 = 3, q8_0 = 4 };

pub const names = struct {
    pub const scores = "antfly_cluster_screen_scores";
    pub const select = "antfly_cluster_screen_select";
    pub const candidates = "antfly_cluster_screen_candidates";
    pub const final = "antfly_cluster_screen_final";
};

/// Workgroups the candidate stage launches, and so the partials `final` folds.
pub fn candidateGroups(top_k: usize, size: usize) usize {
    return (top_k * size + 7) / 8;
}

fn dialect(comptime lang: Lang) type {
    return struct {
        const dev = if (lang == .metal) "device " else "";
        const tg = if (lang == .metal) "threadgroup " else "";
        const uint = if (lang == .metal) "uint" else "unsigned int";
        const ulong = if (lang == .metal) "ulong" else "unsigned long long";
        const inl = if (lang == .metal) "inline" else "static __device__ __forceinline__";
        const barrier = if (lang == .metal) "threadgroup_barrier(mem_flags::mem_threadgroup)" else "__syncthreads()";
        const neg_inf = if (lang == .metal) "(-INFINITY)" else "(-__int_as_float(0x7f800000))";
        const bf16_load = if (lang == .metal) "as_type<float>(uint(((device const ushort *)w)[i]) << 16)" else "__uint_as_float(((unsigned int)((const unsigned short *)w)[i]) << 16)";
        const half_load = if (lang == .metal) "float(((device const half *)w)[i])" else "__half2float(((const __half *)w)[i])";
        const q8_d = if (lang == .metal) "float(as_type<half>(*(device const ushort *)b))" else "__half2float(__ushort_as_half(*(const unsigned short *)b))";
        const fma = if (lang == .metal) "fma" else "fmaf";
        const is_nan = if (lang == .metal) "isnan" else "isnan";
        const is_finite = if (lang == .metal) "isfinite" else "isfinite";
        fn shuffleXor(comptime v: []const u8, comptime off: []const u8) []const u8 {
            return if (lang == .metal) fmt("simd_shuffle_xor({s}, {s})", .{ v, off }) else fmt("__shfl_xor_sync(0xffffffffu, {s}, {s})", .{ v, off });
        }
    };
}

fn helpers(comptime lang: Lang) []const u8 {
    const w = dialect(lang);
    const params = if (lang == .metal)
        "struct antfly_cluster_screen_params { uint hidden, vocab, clusters, top_k, weight_type, centroid_type, partials; };\n"
    else
        "";
    return params ++ template.render(
        \\{{inl}} float antfly_cluster_screen_weight({{dev}}const unsigned char *w, {{uint}} row, {{uint}} col, {{uint}} hidden, {{uint}} type) {
        \\    if (type == 4u) {
        \\        {{dev}}const unsigned char *b = w + ({{ulong}})row * (hidden / 32u) * 34u + ({{ulong}})(col / 32u) * 34u;
        \\        return {{q8_d}} * float((({{dev}}const signed char *)(b + 2))[col % 32u]);
        \\    }
        \\    const {{ulong}} i = ({{ulong}})row * hidden + col;
        \\    if (type == 1u) return {{bf16}};
        \\    if (type == 3u) return {{f16}};
        \\    return (({{dev}}const float *)w)[i];
        \\}
        \\// Lane-strided FMA dot of `x` with row `row`, summed by an xor butterfly.
        \\{{inl}} float antfly_cluster_screen_dot({{dev}}const float *x, {{dev}}const unsigned char *w, {{uint}} row, {{uint}} hidden, {{uint}} type, {{uint}} lane) {
        \\    float sum = 0.0f;
        \\    for ({{uint}} c = lane; c < hidden; c += 32u) sum = {{fma}}(x[c], antfly_cluster_screen_weight(w, row, c, hidden, type), sum);
        \\    for ({{uint}} off = 16u; off > 0u; off >>= 1u) sum += {{xs}};
        \\    return sum;
        \\}
        \\{{inl}} bool antfly_cluster_screen_better(float score, {{uint}} index, float best, {{uint}} best_index) {
        \\    return score > best || (score == best && index < best_index);
        \\}
        \\{{inl}} void antfly_cluster_screen_scores_row({{dev}}const float *x, {{dev}}const unsigned char *w, {{dev}}float *scores, {{uint}} hidden, {{uint}} rows, {{uint}} type, {{uint}} row, {{uint}} lane) {
        \\    if (row >= rows) return;
        \\    const float sum = antfly_cluster_screen_dot(x, w, row, hidden, type, lane);
        \\    if (lane == 0u) scores[row] = sum;
        \\}
        \\{{inl}} void antfly_cluster_screen_select_row({{dev}}const float *scores, {{dev}}{{uint}} *ids, {{uint}} clusters, {{uint}} top_k, {{uint}} row, {{uint}} lane) {
        \\    if (row >= clusters) return;
        \\    float own = scores[row]; if ({{is_nan}}(own)) own = {{neg_inf}};
        \\    {{uint}} rank = 0u;
        \\    for ({{uint}} c = lane; c < clusters; c += 32u) {
        \\        float other = scores[c]; if ({{is_nan}}(other)) other = {{neg_inf}};
        \\        rank += (other > own || (other == own && c < row)) ? 1u : 0u;
        \\    }
        \\    for ({{uint}} off = 16u; off > 0u; off >>= 1u) rank += {{xr}};
        \\    if (lane == 0u && rank < top_k) ids[rank] = row;
        \\}
        \\
    , .{
        .inl = w.inl,
        .dev = w.dev,
        .uint = w.uint,
        .ulong = w.ulong,
        .q8_d = w.q8_d,
        .bf16 = w.bf16_load,
        .f16 = w.half_load,
        .fma = w.fma,
        .is_nan = w.is_nan,
        .neg_inf = w.neg_inf,
        .xs = w.shuffleXor("sum", "off"),
        .xr = w.shuffleXor("rank", "off"),
    });
}

/// The candidate and final stage bodies, written once over the dialect.
fn folds(comptime lang: Lang) []const u8 {
    const w = dialect(lang);
    return template.render(
        \\{{inl}} void antfly_cluster_screen_candidates_group({{dev}}const float *x, {{dev}}const unsigned char *w, {{dev}}const float *ordering, {{dev}}const {{uint}} *ids,
        \\        {{dev}}float *partial_scores, {{dev}}{{uint}} *partial_tokens, {{dev}}{{uint}} *partial_candidates,
        \\        {{tg}}float *group_score, {{tg}}{{uint}} *group_token, {{tg}}{{uint}} *group_candidate,
        \\        {{uint}} hidden, {{uint}} vocab, {{uint}} clusters, {{uint}} top_k, {{uint}} type, {{uint}} group, {{uint}} sg, {{uint}} lane) {
        \\    const {{uint}} size = vocab / clusters;
        \\    const {{uint}} candidate = group * 8u + sg;
        \\    float score = {{neg_inf}}; {{uint}} token = 0u;
        \\    if (candidate < top_k * size) {
        \\        const float mapped = ordering[ids[candidate / size] * size + candidate % size];
        \\        const bool valid = {{is_finite}}(mapped) && mapped >= 0.0f && mapped < float(vocab) && floor(mapped) == mapped;
        \\        if (valid) { token = ({{uint}})mapped; score = antfly_cluster_screen_dot(x, w, token, hidden, type, lane); }
        \\    }
        \\    if (lane == 0u) { group_score[sg] = score; group_token[sg] = token; group_candidate[sg] = candidate; }
        \\    {{barrier}};
        \\    if (sg == 0u && lane == 0u) {
        \\        float best = group_score[0]; {{uint}} best_token = group_token[0], best_candidate = group_candidate[0];
        \\        for ({{uint}} i = 1u; i < 8u; ++i) {
        \\            if (antfly_cluster_screen_better(group_score[i], group_candidate[i], best, best_candidate)) { best = group_score[i]; best_token = group_token[i]; best_candidate = group_candidate[i]; }
        \\        }
        \\        partial_scores[group] = best; partial_tokens[group] = best_token; partial_candidates[group] = best_candidate;
        \\    }
        \\}
        \\{{inl}} void antfly_cluster_screen_final_group({{dev}}const float *partial_scores, {{dev}}const {{uint}} *partial_tokens, {{dev}}const {{uint}} *partial_candidates, {{dev}}{{uint}} *token_out,
        \\        {{tg}}float *best_score, {{tg}}{{uint}} *best_token, {{tg}}{{uint}} *best_candidate, {{uint}} partials, {{uint}} tid) {
        \\    float best = {{neg_inf}}; {{uint}} token = 0u, candidate = 0xffffffffu;
        \\    for ({{uint}} i = tid; i < partials; i += 256u) {
        \\        if (antfly_cluster_screen_better(partial_scores[i], partial_candidates[i], best, candidate)) { best = partial_scores[i]; token = partial_tokens[i]; candidate = partial_candidates[i]; }
        \\    }
        \\    best_score[tid] = best; best_token[tid] = token; best_candidate[tid] = candidate;
        \\    {{barrier}};
        \\    for ({{uint}} stride = 128u; stride > 0u; stride >>= 1u) {
        \\        if (tid < stride && antfly_cluster_screen_better(best_score[tid + stride], best_candidate[tid + stride], best_score[tid], best_candidate[tid])) {
        \\            best_score[tid] = best_score[tid + stride]; best_token[tid] = best_token[tid + stride]; best_candidate[tid] = best_candidate[tid + stride];
        \\        }
        \\        {{barrier}};
        \\    }
        \\    if (tid == 0u) token_out[0] = best_score[0] > {{neg_inf}} ? best_token[0] : 0u;
        \\}
        \\
    , .{
        .inl = w.inl,
        .dev = w.dev,
        .tg = w.tg,
        .uint = w.uint,
        .neg_inf = w.neg_inf,
        .is_finite = w.is_finite,
        .barrier = w.barrier,
    });
}

fn entries(comptime lang: Lang) []const u8 {
    return switch (lang) {
        .metal => fmt(
            \\kernel void {0s}(device const float *x [[buffer(0)]], device const unsigned char *w [[buffer(1)]], device float *scores [[buffer(2)]], constant antfly_cluster_screen_params &p [[buffer(3)]], uint group [[threadgroup_position_in_grid]], ushort sg [[simdgroup_index_in_threadgroup]], ushort lane [[thread_index_in_simdgroup]]) {{
            \\    antfly_cluster_screen_scores_row(x, w, scores, p.hidden, p.clusters, p.centroid_type, group * 8u + uint(sg), uint(lane));
            \\}}
            \\kernel void {1s}(device const float *scores [[buffer(0)]], device uint *ids [[buffer(1)]], constant antfly_cluster_screen_params &p [[buffer(2)]], uint group [[threadgroup_position_in_grid]], ushort sg [[simdgroup_index_in_threadgroup]], ushort lane [[thread_index_in_simdgroup]]) {{
            \\    antfly_cluster_screen_select_row(scores, ids, p.clusters, p.top_k, group * 8u + uint(sg), uint(lane));
            \\}}
            \\kernel void {2s}(device const float *x [[buffer(0)]], device const unsigned char *w [[buffer(1)]], device const float *ordering [[buffer(2)]], device const uint *ids [[buffer(3)]], device float *partial_scores [[buffer(4)]], device uint *partial_tokens [[buffer(5)]], device uint *partial_candidates [[buffer(6)]], constant antfly_cluster_screen_params &p [[buffer(7)]], uint group [[threadgroup_position_in_grid]], ushort sg [[simdgroup_index_in_threadgroup]], ushort lane [[thread_index_in_simdgroup]]) {{
            \\    threadgroup float group_score[8]; threadgroup uint group_token[8]; threadgroup uint group_candidate[8];
            \\    antfly_cluster_screen_candidates_group(x, w, ordering, ids, partial_scores, partial_tokens, partial_candidates, group_score, group_token, group_candidate, p.hidden, p.vocab, p.clusters, p.top_k, p.weight_type, group, uint(sg), uint(lane));
            \\}}
            \\kernel void {3s}(device const float *partial_scores [[buffer(0)]], device const uint *partial_tokens [[buffer(1)]], device const uint *partial_candidates [[buffer(2)]], device uint *token_out [[buffer(3)]], constant antfly_cluster_screen_params &p [[buffer(4)]], uint tid [[thread_index_in_threadgroup]]) {{
            \\    threadgroup float best_score[256]; threadgroup uint best_token[256]; threadgroup uint best_candidate[256];
            \\    antfly_cluster_screen_final_group(partial_scores, partial_tokens, partial_candidates, token_out, best_score, best_token, best_candidate, p.partials, tid);
            \\}}
            \\
        , .{ names.scores, names.select, names.candidates, names.final }),
        .cuda => fmt(
            \\extern "C" __global__ void {0s}(const float *x, const unsigned char *w, float *scores, unsigned int hidden, unsigned int clusters, unsigned int centroid_type) {{
            \\    antfly_cluster_screen_scores_row(x, w, scores, hidden, clusters, centroid_type, blockIdx.x * 8u + (threadIdx.x >> 5), threadIdx.x & 31u);
            \\}}
            \\extern "C" __global__ void {1s}(const float *scores, unsigned int *ids, unsigned int clusters, unsigned int top_k) {{
            \\    antfly_cluster_screen_select_row(scores, ids, clusters, top_k, blockIdx.x * 8u + (threadIdx.x >> 5), threadIdx.x & 31u);
            \\}}
            \\extern "C" __global__ void {2s}(const float *x, const unsigned char *w, const float *ordering, const unsigned int *ids, float *partial_scores, unsigned int *partial_tokens, unsigned int *partial_candidates, unsigned int hidden, unsigned int vocab, unsigned int clusters, unsigned int top_k, unsigned int weight_type) {{
            \\    __shared__ float group_score[8]; __shared__ unsigned int group_token[8]; __shared__ unsigned int group_candidate[8];
            \\    antfly_cluster_screen_candidates_group(x, w, ordering, ids, partial_scores, partial_tokens, partial_candidates, group_score, group_token, group_candidate, hidden, vocab, clusters, top_k, weight_type, blockIdx.x, threadIdx.x >> 5, threadIdx.x & 31u);
            \\}}
            \\extern "C" __global__ void {3s}(const float *partial_scores, const unsigned int *partial_tokens, const unsigned int *partial_candidates, unsigned int *token_out, unsigned int partials) {{
            \\    __shared__ float best_score[256]; __shared__ unsigned int best_token[256]; __shared__ unsigned int best_candidate[256];
            \\    antfly_cluster_screen_final_group(partial_scores, partial_tokens, partial_candidates, token_out, best_score, best_token, best_candidate, partials, threadIdx.x);
            \\}}
            \\
        , .{ names.scores, names.select, names.candidates, names.final }),
    };
}

/// The family: helpers, folds and the four entries.
pub fn renderFamily(comptime lang: Lang) []const u8 {
    comptime {
        @setEvalBranchQuota(10_000_000);
        return helpers(lang) ++ folds(lang) ++ entries(lang);
    }
}

// ---------------------------------------------------------------------------
// CPU reference: the same arithmetic in the same order.

fn bf16ToF32(bits: u16) f32 {
    return @bitCast(@as(u32, bits) << 16);
}

pub fn weightAt(w: []const u8, row: usize, col: usize, hidden: usize, kind: WeightType) f32 {
    switch (kind) {
        .q8_0 => {
            const b = w[row * (hidden / 32) * 34 + (col / 32) * 34 ..];
            const d: f16 = @bitCast(std.mem.readInt(u16, b[0..2], .little));
            const q: i8 = @bitCast(b[2 + col % 32]);
            return @as(f32, @floatCast(d)) * @as(f32, @floatFromInt(q));
        },
        .bf16 => return bf16ToF32(std.mem.readInt(u16, w[(row * hidden + col) * 2 ..][0..2], .little)),
        .f16 => return @floatCast(@as(f16, @bitCast(std.mem.readInt(u16, w[(row * hidden + col) * 2 ..][0..2], .little)))),
        .f32 => return @bitCast(std.mem.readInt(u32, w[(row * hidden + col) * 4 ..][0..4], .little)),
    }
}

/// The 32 lane partials folded by the xor butterfly, as the kernels do.
pub fn dot(x: []const f32, w: []const u8, row: usize, hidden: usize, kind: WeightType) f32 {
    var lanes: [32]f32 = @splat(0);
    for (0..32) |lane| {
        var c = lane;
        while (c < hidden) : (c += 32) lanes[lane] = @mulAdd(f32, x[c], weightAt(w, row, c, hidden, kind), lanes[lane]);
    }
    var off: usize = 16;
    while (off > 0) : (off >>= 1) {
        var next: [32]f32 = undefined;
        for (0..32) |lane| next[lane] = lanes[lane] + lanes[lane ^ off];
        lanes = next;
    }
    return lanes[0];
}

pub const Problem = struct {
    x: []const f32,
    weight: []const u8,
    weight_type: WeightType,
    centroids: []const u8,
    centroid_type: WeightType,
    ordering: []const f32,
    hidden: usize,
    vocab: usize,
    clusters: usize,
    top_k: usize,
};

fn better(score: f32, index: usize, best: f32, best_index: usize) bool {
    return score > best or (score == best and index < best_index);
}

pub fn reference(p: Problem, scratch: []f32, ids: []u32) u32 {
    const scores = scratch[0..p.clusters];
    for (scores, 0..) |*s, row| s.* = dot(p.x, p.centroids, row, p.hidden, p.centroid_type);
    for (0..p.clusters) |row| {
        const own = if (std.math.isNan(scores[row])) -std.math.inf(f32) else scores[row];
        var rank: usize = 0;
        for (scores, 0..) |raw, c| {
            const other = if (std.math.isNan(raw)) -std.math.inf(f32) else raw;
            if (other > own or (other == own and c < row)) rank += 1;
        }
        if (rank < p.top_k) ids[rank] = @intCast(row);
    }
    const size = p.vocab / p.clusters;
    var best = -std.math.inf(f32);
    var best_token: u32 = 0;
    var best_candidate: usize = std.math.maxInt(u32);
    for (0..p.top_k * size) |candidate| {
        const mapped = p.ordering[ids[candidate / size] * size + candidate % size];
        if (!std.math.isFinite(mapped) or mapped < 0 or mapped >= @as(f32, @floatFromInt(p.vocab)) or @floor(mapped) != mapped) continue;
        const token: u32 = @intFromFloat(mapped);
        const score = dot(p.x, p.weight, token, p.hidden, p.weight_type);
        if (better(score, candidate, best, best_candidate)) {
            best = score;
            best_token = token;
            best_candidate = candidate;
        }
    }
    return if (best > -std.math.inf(f32)) best_token else 0;
}

test "cluster screen keeps the best clusters and their best token" {
    // 4 clusters of 8 tokens over hidden 64; cluster 2 scores highest, then 0.
    const hidden = 64;
    const vocab = 32;
    const clusters = 4;
    var x: [hidden]f32 = @splat(0);
    x[0] = 1;
    x[1] = 1;
    var centroids: [clusters * hidden * 4]u8 = @splat(0);
    const cscore = [_]f32{ 3, 1, 5, 2 };
    for (cscore, 0..) |s, c| std.mem.writeInt(u32, centroids[(c * hidden) * 4 ..][0..4], @bitCast(s), .little);
    var weight: [vocab * hidden * 2]u8 = @splat(0);
    for (0..vocab) |t| {
        const v: f32 = @floatFromInt((t * 7) % 13);
        std.mem.writeInt(u16, weight[(t * hidden + 1) * 2 ..][0..2], @truncate(@as(u32, @bitCast(v)) >> 16), .little);
    }
    var ordering: [vocab]f32 = undefined;
    for (&ordering, 0..) |*o, i| o.* = @floatFromInt(vocab - 1 - i);
    var scratch: [clusters]f32 = undefined;
    var ids: [2]u32 = undefined;
    const token = reference(.{ .x = &x, .weight = &weight, .weight_type = .bf16, .centroids = &centroids, .centroid_type = .f32, .ordering = &ordering, .hidden = hidden, .vocab = vocab, .clusters = clusters, .top_k = 2 }, &scratch, &ids);
    try std.testing.expectEqualSlices(u32, &.{ 2, 0 }, &ids);
    // Best over the tokens of clusters 2 and 0, ties to the earlier candidate.
    var want: u32 = 0;
    var best = -std.math.inf(f32);
    for ([_]usize{ 2, 0 }) |c| for (0..8) |j| {
        const t: u32 = @intFromFloat(ordering[c * 8 + j]);
        const v: f32 = @floatFromInt((t * 7) % 13);
        if (v > best) {
            best = v;
            want = t;
        }
    };
    try std.testing.expectEqual(want, token);
}

test "cluster screen renders both dialects" {
    inline for (.{ Lang.metal, Lang.cuda }) |lang| {
        const source = comptime renderFamily(lang);
        inline for (.{ names.scores, names.select, names.candidates, names.final }) |name| {
            try std.testing.expect(std.mem.indexOf(u8, source, name ++ "(") != null);
        }
    }
}

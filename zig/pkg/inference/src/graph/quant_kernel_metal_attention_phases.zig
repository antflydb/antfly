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

//! Native attention phases shared by dense and paged compatibility schedules.
//! Emit before native compilation: original storage, operations and barriers
//! remain byte-identical. Launch admission and K/V acquisition stay with callers.
const std = @import("std");
const gpu = @import("quant_kernel_gpu_operator_renderer.zig");

pub const Owner = struct {
    pub const path = "src/backends/metal_kernels.m";
    pub const begin = "// quant-kernel-codegen:begin Metal attention phase owners";
    pub const end = "// quant-kernel-codegen:end Metal attention phase owners";
    pub fn render(allocator: std.mem.Allocator) ![]u8 {
        var out: std.ArrayList(u8) = .empty;
        errdefer out.deinit(allocator);
        for (phases) |phase| {
            try out.appendSlice(allocator, "#define ANTFLY_MSL_ATTENTION_");
            for (phase.name) |c| try out.append(allocator, std.ascii.toUpper(c));
            try out.appendSlice(allocator, " \\\n");
            const quoted = try gpu.quoteMetalIndented(allocator, phase.source, 4);
            defer allocator.free(quoted);
            var lines = std.mem.splitScalar(u8, std.mem.trimEnd(u8, quoted, "\n"), '\n');
            while (lines.next()) |line| {
                try out.appendSlice(allocator, line);
                try out.appendSlice(allocator, if (lines.peek() != null) " \\\n" else "\n");
            }
        }
        return out.toOwnedSlice(allocator);
    }
};

/// Resolve whole-line native phase references for standalone/runtime templates.
/// Unknown references fail generation rather than shipping an incomplete kernel.
pub fn expand(allocator: std.mem.Allocator, template: []const u8) ![]u8 {
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(allocator);
    var lines = std.mem.splitScalar(u8, template, '\n');
    while (lines.next()) |line| {
        if (line.len == 0 and lines.peek() == null) break;
        const prefix = "// @attention-phase ";
        if (std.mem.startsWith(u8, line, prefix)) {
            const name = line[prefix.len..];
            for (phases) |phase| {
                if (std.mem.eql(u8, name, phase.name)) {
                    try out.appendSlice(allocator, phase.source);
                    break;
                }
            } else return error.UnknownMetalAttentionPhase;
        } else {
            try out.appendSlice(allocator, line);
            try out.append(allocator, '\n');
        }
    }
    return out.toOwnedSlice(allocator);
}

pub const row32_update =
    \\            if (allowed) { uint key_pos = p.kv_position_offset + ki; allowed = key_pos <= query_pos; if (p.sliding_window != 0u && allowed) allowed = (query_pos - key_pos) < p.sliding_window; }
    \\            float sc = allowed ? ss[j * 32u + kk] : -3.402823466e+38f; if (!isfinite(sc)) sc = -3.402823466e+38f;
    \\            float m_old; float m_new; float corr; float row_sum;
    \\            antfly_attention_online_row32(sc, sM, j, sp, j * 32u + kk, m_old, m_new, corr, row_sum);
    \\
;

pub const online_init =
    \\    if (tid < 8u) { sM[tid] = -3.402823466e+38f; sS[tid] = 0.0f; }
    \\    if (tid < 64u) sdiag[tid] = 0.0f;
    \\
;

pub const accumulator_init =
    \\    simdgroup_float8x8 mo[8];
    \\    for (uint i = 0u; i < 8u; ++i) mo[i] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\
;

pub const normalization =
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    if (tid < 8u) { float denom = sS[tid]; sdiag[uint(tid) * 8u + uint(tid)] = denom > 0.0f ? 1.0f / denom : 0.0f; }
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    simdgroup_float8x8 minv; simdgroup_load(minv, sdiag, 8u);
    \\
;

const Phase = struct { name: []const u8, source: []const u8 };
const phases = [_]Phase{
    .{ .name = "staging", .source =
    \\    threadgroup half *sq = (threadgroup half *)shmem;
    \\    threadgroup half *skv = sq + 8u * hd;
    \\    threadgroup char *fb = shmem + (8u + 32u) * hd * 2u;
    \\    threadgroup float *ss = (threadgroup float *)fb;
    \\    threadgroup half *sp = (threadgroup half *)(fb + 1024u);
    \\
    },
    .{ .name = "accumulators", .source =
    \\    for (uint i = uint(tid); i < 8u * hd; i += 128u) { uint j = i / hd; uint d = i - j * hd; uint qi = q0 + j; sq[i] = qi < p.q_len ? half(q[qi * q_stride + h * hd + d] * scale) : half(0.0f); }
    \\
    ++ online_init ++
        \\    const uint dslice = uint(sgitg) * (hd / 4u);
        \\
    ++ accumulator_init ++
        \\    const uint d_tiles = hd / 32u;
        \\
    },
    .{ .name = "score_rows", .source =
    \\        simdgroup_store(ms, ss + uint(sgitg) * 8u, 32u, 0, false);
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        for (uint jj = 0u; jj < 2u; ++jj) {
    \\            uint j = uint(sgitg) + jj * 4u; uint qi = q0 + j; uint query_pos = p.query_position_offset + qi; uint kk = uint(lane); uint ki = kc + kk;
    \\
    },
    .{ .name = "online_weights", .source =
    \\
    ++ row32_update ++
        \\            if (lane == 0u) { sS[j] = sS[j] * corr + row_sum; sM[j] = m_new; sdiag[j * 8u + j] = corr; }
        \\        }
        \\        threadgroup_barrier(mem_flags::mem_threadgroup);
        \\        simdgroup_float8x8 mcorr; simdgroup_load(mcorr, sdiag, 8u);
        \\        for (uint i = 0u; i < d_tiles; ++i) { simdgroup_float8x8 scaled; simdgroup_multiply(scaled, mcorr, mo[i]); mo[i] = scaled; }
        \\        threadgroup_barrier(mem_flags::mem_threadgroup);
        \\
    },
    .{ .name = "publish", .source =
    \\
    ++ normalization ++
        \\    threadgroup float *so = (threadgroup float *)skv;
        \\    for (uint dt = 0u; dt < d_tiles; ++dt) { simdgroup_float8x8 scaled; simdgroup_multiply(scaled, minv, mo[dt]); simdgroup_store(scaled, so + uint(sgitg) * (8u * (hd / 4u)) + dt * 8u, hd / 4u, 0, false); }
        \\    threadgroup_barrier(mem_flags::mem_threadgroup);
        \\    for (uint i = uint(tid); i < 8u * hd; i += 128u) { uint j = i / hd; uint d = i - j * hd; uint qi = q0 + j; if (qi >= p.q_len) continue; uint sg_of_d = d / (hd / 4u); uint d_in = d - sg_of_d * (hd / 4u); output[qi * q_stride + h * hd + d] = so[sg_of_d * (8u * (hd / 4u)) + j * (hd / 4u) + d_in]; }
        \\
    },
};

test "Metal attention phases reject unknown references and preserve surrounding source" {
    const a = std.testing.allocator;
    try std.testing.expectError(error.UnknownMetalAttentionPhase, expand(a, "// @attention-phase missing\n"));
    const text = try expand(a, "before\n// @attention-phase staging\nafter\n");
    defer a.free(text);
    const expected = try std.mem.concat(a, u8, &.{ "before\n", phases[0].source, "after\n" });
    defer a.free(expected);
    try std.testing.expectEqualStrings(expected, text);
}

/// Native format phase; arguments retain the caller's static tile/storage layout.
pub const flash_value_accumulation = "        for (uint kk8 = 0u; kk8 < {d}u; ++kk8) {{ uint {s} = antfly_flash_page_address(p, sphys, kc, kk8 * 8u); simdgroup_half8x8 mp; simdgroup_load(mp, sp + kk8 * 8u, {d}u); for (uint dt = 0u; dt < 8u; ++dt) {{ uint d8 = dslice + dt * 8u; simdgroup_half8x8 mv; if (kc + kk8 * 8u + 8u <= p.kv_tokens) {{ const device half *vbase = v_half + {s} * p.v_row_stride + kv_head_base + d8; simdgroup_load(mv, vbase, p.v_row_stride); }} else {{ threadgroup half *sv = (threadgroup half *)ss + uint(sgitg) * 64u; for (uint vi = uint(lane); vi < 64u; vi += 32u) {{ uint vr = vi / 8u; uint vc = vi - vr * 8u; uint vphys = antfly_flash_page_address(p, sphys, kc, kk8 * 8u + vr); sv[vi] = vphys != 0xffffffffu ? v_half[vphys * p.v_row_stride + kv_head_base + d8 + vc] : half(0.0f); }} simdgroup_barrier(mem_flags::mem_threadgroup); simdgroup_load(mv, sv, 8u); }} simdgroup_multiply_accumulate(mo[dt], mp, mv, mo[dt]); }} }}\n";

pub const flash_full_output = "    if (q0 + 8u <= p.q_len) {{ for (uint dt = 0u; dt < 8u; ++dt) simdgroup_store(mo[dt], output + q0 * q_stride + h * {d}u + dslice + dt * 8u, q_stride); return; }}\n";

pub const flash_tail_output = "    const uint valid_rows = p.q_len - q0; for (uint owner = 0u; owner < {d}u; ++owner) {{ threadgroup_barrier(mem_flags::mem_threadgroup); if (uint(sgitg) == owner) for (uint dt = 0u; dt < 8u; ++dt) simdgroup_store(mo[dt], so + dt * 8u, 64u); threadgroup_barrier(mem_flags::mem_threadgroup); for (uint i = uint(tid); i < valid_rows * 64u; i += {d}u) {{ uint j = i / 64u; uint d = i - j * 64u; output[(q0 + j) * q_stride + h * {d}u + owner * 64u + d] = so[i]; }} }}\n";

// Two heads from the same GQA group share each K and V matrix loaded by a
// SIMD group. The score, probability and running state are private to a head.
pub const flash_paired_prologue =
    \\    constexpr uint score_offset = 8u * hd * sizeof(half);
    \\    constexpr uint probability_offset = score_offset + 8u * key_chunk * sizeof(float);
    \\    constexpr uint page_offset = probability_offset + 8u * key_chunk * sizeof(half);
    \\    constexpr uint max_offset = page_offset + key_chunk * sizeof(uint);
    \\    constexpr uint sum_offset = max_offset + 8u * sizeof(float);
    \\    constexpr uint diagonal_offset = sum_offset + 8u * sizeof(float);
    \\    constexpr uint stride = diagonal_offset + (64u + 512u) * sizeof(float);
    \\#ifdef ANTFLY_FLASH_FRAGMENT_LOAD_MASK
    \\    constexpr bool fragment_load = (ANTFLY_FLASH_FRAGMENT_LOAD_MASK & (hd == 256u ? 1u : 2u)) != 0;
    \\#else
    \\    constexpr bool fragment_load = false;
    \\#endif
    \\    // Each SIMD lane owns two adjacent columns of an 8-by-8 matrix.
    \\    const uint fragment_row = ((uint(lane) / 4u) & 4u) + ((uint(lane) / 2u) % 4u);
    \\    const uint fragment_col = ((uint(lane) / 4u) & 2u) * 2u + (uint(lane) % 2u) * 2u;
    \\    const uint q0 = tg.x * 8u, h0 = tg.y * 2u;
    \\    if (q0 >= p.q_len || h0 + 1u >= p.num_heads || p.head_dim != hd ||
    \\        p.format != 3u || !p.page_size || (p.page_size & 7u) ||
    \\        !p.num_kv_heads || p.num_heads % p.num_kv_heads ||
    \\        (p.num_heads / p.num_kv_heads) % 2u) return;
    \\    const uint q_stride = p.num_heads * hd, k_stride = p.key_row_bytes / 2u;
    \\    const uint kv_head_base = h0 / (p.num_heads / p.num_kv_heads) * hd;
    \\    const float scale = rsqrt(float(hd));
    \\    threadgroup uint *sphys = (threadgroup uint *)(shmem + page_offset);
    \\    const bool direct_page_address = antfly_flash_direct_page_address(p);
    \\    device const half *k_half = (device const half *)encoded_key;
    \\    device const half *v_half = (device const half *)v_bytes;
    \\    simdgroup_float8x8 acc[2][8];
    \\    for (uint a = 0; a < 2; ++a) {
    \\        threadgroup char *state = shmem + a * stride;
    \\        threadgroup half *sq = (threadgroup half *)state;
    \\        threadgroup float *maxima = (threadgroup float *)(state + max_offset);
    \\        threadgroup float *sums = (threadgroup float *)(state + sum_offset);
    \\        threadgroup float *diag = (threadgroup float *)(state + diagonal_offset);
    \\        for (uint i = tid; i < (8u * hd); i += threads) {
    \\            uint row = q0 + i / hd;
    \\            sq[i] = row < p.q_len ? half(q[row * q_stride + (h0 + a) * hd + i % hd] * scale) : half(0);
    \\        }
    \\        if (tid < 8u) { maxima[tid] = -3.402823466e+38f; sums[tid] = 0.0f; }
    \\        if (tid < 64u) diag[tid] = 0.0f;
    \\        for (uint d = 0; d < 8; ++d) acc[a][d] = make_filled_simdgroup_matrix<float, 8>(0.0f);
    \\    }
    \\    const uint first_query = p.query_position_offset + q0;
    \\    const uint last_query = p.query_position_offset + min(q0 + 7u, p.q_len - 1u);
    \\    uint start = 0u;
    \\    if (key_chunk == 32u && p.swa_scan_clamp && p.sliding_window && first_query >= p.sliding_window - 1u) {
    \\        const uint earliest = first_query - (p.sliding_window - 1u);
    \\        if (earliest > p.kv_position_offset)
    \\            start = ((earliest - p.kv_position_offset) / key_chunk) * key_chunk;
    \\    }
    \\    for (uint kc = start; kc < p.kv_tokens; kc += key_chunk) {
    \\        const uint first_key = p.kv_position_offset + kc;
    \\        const uint last_key = p.kv_position_offset + min(kc + key_chunk - 1u, p.kv_tokens - 1u);
    \\        if (first_key > last_query) break;
    \\        if (p.sliding_window && first_query >= last_key && first_query - last_key >= p.sliding_window) continue;
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\
;

pub const flash_paired_body =
    \\        if (!direct_page_address) threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        uint phys = antfly_flash_page_address(p, sphys, kc, sgitg * 8u);
    \\        device const half *kbase = k_half + (phys != 0xffffffffu ? phys : 0u) * k_stride + kv_head_base;
    \\        simdgroup_float8x8 score[2] = {make_filled_simdgroup_matrix<float, 8>(0.0f),
    \\                                      make_filled_simdgroup_matrix<float, 8>(0.0f)};
    \\        for (uint d = 0; d < hd; d += 8u) {
    \\            simdgroup_half8x8 key;
    \\            if constexpr (fragment_load) {
    \\                const device half *k = kbase + fragment_col * k_stride + d + fragment_row;
    \\                reinterpret_cast<thread half2 &>(key.thread_elements()) = half2(k[0], k[k_stride]);
    \\            } else {
    \\                simdgroup_load(key, kbase + d, k_stride, 0, true);
    \\            }
    \\            for (uint a = 0; a < 2; ++a) {
    \\                simdgroup_half8x8 query;
    \\                simdgroup_load(query, (threadgroup half *)(shmem + a * stride) + d, hd);
    \\                simdgroup_multiply_accumulate(score[a], query, key, score[a]);
    \\            }
    \\        }
    \\        for (uint a = 0; a < 2; ++a)
    \\            simdgroup_store(score[a], (threadgroup float *)(shmem + a * stride + score_offset) + sgitg * 8u, key_chunk);
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\
;

pub const flash_paired_hd256_rows =
    \\        for (uint a = 0; a < 2; ++a) {
    \\            threadgroup char *state = shmem + a * stride;
    \\            threadgroup float *ss = (threadgroup float *)(state + score_offset);
    \\            threadgroup half *sp = (threadgroup half *)(state + probability_offset);
    \\            threadgroup float *sM = (threadgroup float *)(state + max_offset);
    \\            threadgroup float *sS = (threadgroup float *)(state + sum_offset);
    \\            threadgroup float *sdiag = (threadgroup float *)(state + diagonal_offset);
    \\            for (uint jj = 0u; jj < 2u; ++jj) {
    \\                const uint j = uint(sgitg) + jj * 4u, qi = q0 + j;
    \\                const uint query_pos = p.query_position_offset + qi, kk = lane, ki = kc + kk;
    \\                bool allowed = ki < p.kv_tokens && qi < p.q_len &&
    \\                    antfly_flash_page_address(p, sphys, kc, kk) != 0xffffffffu;
    \\
++ row32_update ++
    \\                if (lane == 0u) { sS[j] = sS[j] * corr + row_sum; sM[j] = m_new; sdiag[j * 8u + j] = corr; }
    \\            }
    \\        }
    \\
;

pub const flash_paired_hd512_rows =
    \\        const uint row = sgitg, query = q0 + row, qpos = p.query_position_offset + query;
    \\        for (uint a = 0; a < 2; ++a) {
    \\            threadgroup char *state = shmem + a * stride;
    \\            threadgroup float *ss = (threadgroup float *)(state + score_offset);
    \\            threadgroup half *sp = (threadgroup half *)(state + probability_offset);
    \\            threadgroup float *maxima = (threadgroup float *)(state + max_offset);
    \\            threadgroup float *sums = (threadgroup float *)(state + sum_offset);
    \\            threadgroup float *diag = (threadgroup float *)(state + diagonal_offset);
    \\            float scores[2], row_max = -3.402823466e+38f;
    \\            for (uint part = 0; part < 2; ++part) {
    \\                const uint kk = lane + part * 32u, key = kc + kk, kpos = p.kv_position_offset + key;
    \\                const bool allowed = query < p.q_len && key < p.kv_tokens && kpos <= qpos &&
    \\                    (!p.sliding_window || qpos - kpos < p.sliding_window) &&
    \\                    antfly_flash_page_address(p, sphys, kc, kk) != 0xffffffffu;
    \\                float value = allowed ? ss[row * 64u + kk] : -3.402823466e+38f;
    \\                if (!isfinite(value)) value = -3.402823466e+38f;
    \\                scores[part] = value;
    \\                row_max = max(row_max, value);
    \\            }
    \\            const float old_max = maxima[row], new_max = max(old_max, simd_max(row_max));
    \\            const float corr = new_max > -3.0e+38f ? (old_max > -3.0e+38f ? exp(old_max - new_max) : 0.0f) : 1.0f;
    \\            float local_sum = 0.0f;
    \\            for (uint part = 0; part < 2; ++part) {
    \\                const float value = scores[part];
    \\                const float prob = new_max > -3.0e+38f && value > -3.0e+38f ? exp(value - new_max) : 0.0f;
    \\                sp[row * 64u + lane + part * 32u] = half(prob);
    \\                local_sum += prob;
    \\            }
    \\            float row_sum = simd_sum(local_sum);
    \\            if (lane == 0) { sums[row] = sums[row] * corr + row_sum; maxima[row] = new_max; diag[row * 8u + row] = corr; }
    \\        }
    \\
;

pub const flash_paired_value_and_output =
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        for (uint a = 0; a < 2; ++a) {
    \\            simdgroup_float8x8 corr;
    \\            simdgroup_load(corr, (threadgroup float *)(shmem + a * stride + diagonal_offset), 8u);
    \\            for (uint d = 0; d < 8; ++d) {
    \\                simdgroup_float8x8 scaled;
    \\                simdgroup_multiply(scaled, corr, acc[a][d]);
    \\                acc[a][d] = scaled;
    \\            }
    \\        }
    \\        for (uint kk8 = 0; kk8 < key_chunk / 8u; ++kk8) {
    \\            const uint first = kk8 * 8u;
    \\            phys = antfly_flash_page_address(p, sphys, kc, first);
    \\            simdgroup_half8x8 probability[2];
    \\            for (uint a = 0; a < 2; ++a)
    \\                simdgroup_load(probability[a], (threadgroup half *)(shmem + a * stride + probability_offset) + first, key_chunk);
    \\            for (uint d = 0; d < 8; ++d) {
    \\                const uint column = kv_head_base + sgitg * 64u + d * 8u;
    \\                simdgroup_half8x8 value;
    \\                if (kc + first + 8u <= p.kv_tokens && phys != 0xffffffffu) {
    \\                    if constexpr (fragment_load) {
    \\                        const device half *v = v_half + (phys + fragment_row) * p.v_row_stride + column + fragment_col;
    \\                        reinterpret_cast<thread half2 &>(value.thread_elements()) = half2(*reinterpret_cast<device const packed_half2 *>(v));
    \\                    } else {
    \\                        simdgroup_load(value, v_half + phys * p.v_row_stride + column, p.v_row_stride);
    \\                    }
    \\                } else {
    \\                    threadgroup half *tail = (threadgroup half *)(shmem + score_offset) + sgitg * 64u;
    \\                    simdgroup_barrier(mem_flags::mem_threadgroup);
    \\                    for (uint el = lane; el < 64u; el += 32u) {
    \\                        const uint token = antfly_flash_page_address(p, sphys, kc, first + el / 8u);
    \\                        tail[el] = token == 0xffffffffu ? half(0) : v_half[token * p.v_row_stride + column + el % 8u];
    \\                    }
    \\                    simdgroup_barrier(mem_flags::mem_threadgroup);
    \\                    simdgroup_load(value, tail, 8u);
    \\                }
    \\                for (uint a = 0; a < 2; ++a)
    \\                    simdgroup_multiply_accumulate(acc[a][d], probability[a], value, acc[a][d]);
    \\            }
    \\        }
    \\    }
    \\    threadgroup_barrier(mem_flags::mem_threadgroup);
    \\    const uint valid = min(8u, p.q_len - q0);
    \\    for (uint a = 0; a < 2; ++a) {
    \\        threadgroup char *state = shmem + a * stride;
    \\        threadgroup float *sums = (threadgroup float *)(state + sum_offset);
    \\        threadgroup float *diag = (threadgroup float *)(state + diagonal_offset);
    \\        if (tid < 8u) diag[tid * 8u + tid] = sums[tid] > 0.0f ? 1.0f / sums[tid] : 0.0f;
    \\        threadgroup_barrier(mem_flags::mem_threadgroup);
    \\        simdgroup_float8x8 normalize;
    \\        simdgroup_load(normalize, diag, 8u);
    \\        device float *result = output + q0 * q_stride + (h0 + a) * hd + sgitg * 64u;
    \\        for (uint d = 0; d < 8; ++d) {
    \\            simdgroup_float8x8 scaled;
    \\            simdgroup_multiply(scaled, normalize, acc[a][d]);
    \\            if (valid == 8u) {
    \\                simdgroup_store(scaled, result + d * 8u, q_stride);
    \\            } else {
    \\                threadgroup float *tail = (threadgroup float *)(state + score_offset) + sgitg * 64u;
    \\                simdgroup_barrier(mem_flags::mem_threadgroup);
    \\                simdgroup_store(scaled, tail, 8u);
    \\                simdgroup_barrier(mem_flags::mem_threadgroup);
    \\                for (uint el = lane; el < valid * 8u; el += 32u)
    \\                    result[(el / 8u) * q_stride + d * 8u + el % 8u] = tail[el];
    \\            }
    \\        }
    \\    }
    \\}
    \\
;

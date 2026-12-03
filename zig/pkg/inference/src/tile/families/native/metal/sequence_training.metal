// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

// native-program:entry antfly_training_copy_rows
struct TrainingShape {
    uint rows, width, depth, stride, offset, flags, heads, groups;
    float scale, epsilon, clip, alpha;
};

// A contiguous span within each row. Reverse copies add to the input cotangent.
kernel void antfly_training_copy_rows(device const uchar *src, device uchar *dst,
                                      constant TrainingShape &p, uint i [[thread_position_in_grid]]) {
    if (i >= p.rows * p.width)
        return;
    uint wide = (i / p.width) * p.stride + p.offset + i % p.width;
    uint a = (p.flags & 1) ? wide : i, b = (p.flags & 1) ? i : wide;
    float x = (p.flags & 2) ? float(((device const bfloat *)src)[a]) : ((device const float *)src)[a];
    if (p.clip > 0) x = p.clip * precise::tanh(x / p.clip);
    if (p.flags & 4)
        ((device bfloat *)dst)[b] = bfloat(x);
    else if (p.flags & 8)
        ((device float *)dst)[b] += p.scale * x;
    else
        ((device float *)dst)[b] = x;
}

// native-program:entry antfly_training_fill_zero
kernel void antfly_training_fill_zero(device float *dst, constant TrainingShape &p,
                                      uint i [[thread_position_in_grid]]) {
    if (i < p.width)
        dst[i] = 0;
}

// native-program:entry antfly_training_matrix_product
// Row-major A[M,K] B[K,N]. Transposed physical operands retain their original
// leading dimension. Frozen BF16 matrices stay packed throughout reverse mode.
kernel void antfly_training_matrix_product(device const uchar *a, device const uchar *b,
                                           device float *c, constant TrainingShape &p,
                                           uint2 tile [[threadgroup_position_in_grid]],
                                           uint2 t [[thread_position_in_threadgroup]]) {
    if (p.flags & 32u) {
        // Four 8x8 matrices cover a 16x16 output tile. Both operands are
        // promoted to F32 before the matrix instruction, including BF16 base weights.
        threadgroup float xs[16 * 32], ws[32 * 16], result[16 * 16];
        uint tid = t.y * 16 + t.x, warp = tid / 32;
        uint r0 = tile.y * 16, c0 = tile.x * 16;
        simdgroup_float8x8 acc = make_filled_simdgroup_matrix<float, 8>(0.0f);
        for (uint start = 0; start < p.depth; start += 32) {
            for (uint j = tid; j < 512; j += 128) {
                uint r = r0 + j / 32, k = start + j % 32;
                ulong ai = (p.flags & 1) ? ulong(k) * p.rows + r : ulong(r) * p.depth + k;
                xs[j] = r < p.rows && k < p.depth
                    ? ((p.flags & 4) ? float(((device const bfloat *)a)[ai]) : ((device const float *)a)[ai]) : 0;
                k = start + j / 16;
                uint ccol = c0 + j % 16;
                ulong bi = (p.flags & 2) ? ulong(ccol) * p.depth + k : ulong(k) * p.width + ccol;
                ws[j] = ccol < p.width && k < p.depth
                    ? ((p.flags & 8) ? float(((device const bfloat *)b)[bi]) : ((device const float *)b)[bi]) : 0;
            }
            threadgroup_barrier(mem_flags::mem_threadgroup);
            for (uint k = 0; k < 32; k += 8) {
                simdgroup_float8x8 l, r;
                simdgroup_load(l, xs + (warp / 2) * 8 * 32 + k, 32);
                simdgroup_load(r, ws + k * 16 + (warp % 2) * 8, 16);
                simdgroup_multiply_accumulate(acc, l, r, acc);
            }
            threadgroup_barrier(mem_flags::mem_threadgroup);
        }
        simdgroup_store(acc, result + (warp / 2) * 8 * 16 + (warp % 2) * 8, 16);
        threadgroup_barrier(mem_flags::mem_threadgroup);
        for (uint j = tid; j < 256; j += 128) {
            uint r = r0 + j / 16, col = c0 + j % 16;
            if (r < p.rows && col < p.width) {
                ulong dest = ulong(r) * p.width + col;
                float value = result[j] * p.scale;
                c[dest] = (p.flags & 16) ? c[dest] + value : value;
            }
        }
        return;
    }
    threadgroup float left[16][16], right[16][16];
    uint row = tile.y * 16 + t.y, col = tile.x * 16 + t.x;
    float sum = 0;
    for (uint k = 0; k < p.depth; k += 16) {
        uint ak = k + t.x, bk = k + t.y;
        ulong ai = (p.flags & 1) ? ulong(ak) * p.rows + row : ulong(row) * p.depth + ak;
        ulong bi = (p.flags & 2) ? ulong(col) * p.depth + bk : ulong(bk) * p.width + col;
        left[t.y][t.x] = (row < p.rows && ak < p.depth)
                             ? ((p.flags & 4) ? float(((device const bfloat *)a)[ai])
                                              : ((device const float *)a)[ai])
                             : 0;
        right[t.y][t.x] = (col < p.width && bk < p.depth)
                              ? ((p.flags & 8) ? float(((device const bfloat *)b)[bi])
                                               : ((device const float *)b)[bi])
                              : 0;
        threadgroup_barrier(mem_flags::mem_threadgroup);
        for (uint j = 0; j < 16; ++j)
            sum = fma(left[t.y][j], right[j][t.x], sum);
        threadgroup_barrier(mem_flags::mem_threadgroup);
    }
    if (row < p.rows && col < p.width) {
        ulong i = ulong(row) * p.width + col;
        if (p.flags & 16)
            c[i] += sum * p.scale;
        else
            c[i] = sum * p.scale;
    }
}

// native-program:entry antfly_training_pairwise
// Elementwise forward and either input adjoint. Mode 0 adds, 1 multiplies,
// 2 multiplies by sigmoid(b), 3 multiplies by tanh(b), 4 by 1-tanh(b).
kernel void antfly_training_pairwise(device const float *a, device const float *b,
                                     device const float *dy, device float *out,
                                     constant TrainingShape &p, uint i [[thread_position_in_grid]]) {
    if (i >= p.width)
        return;
    float x = a[i], y = b[i], v, da, db;
    switch (p.flags) {
    case 0:
        v = x + y;
        da = 1;
        db = 1;
        break;
    case 1:
        v = x * y;
        da = y;
        db = x;
        break;
    case 2:
        da = 1 / (1 + precise::exp(-y));
        v = x * da;
        db = v * (1 - da);
        break;
    case 3:
        da = precise::tanh(y);
        v = x * da;
        db = x * (1 - da * da);
        break;
    case 4: {
        float h = precise::tanh(y);
        da = 1 - h;
        v = x * da;
        db = -x * (1 - h * h);
        break;
    }
    default:
        v = float(bfloat(x));
        da = 1;
        db = 0;
        break;
    }
    if (p.offset == 0)
        out[i] = v;
    else
        out[i] += (p.flags == 5 ? float(bfloat(dy[i])) : dy[i]) * (p.offset == 1 ? da : db);
}

// native-program:entry antfly_training_row_norm
// Flags specify optional pre/post scales, clipping, and BF16 publication.
// Preserve derivatives through BF16 casts and accumulate shared visit inputs.
kernel void antfly_training_row_norm(device const float *x, device const bfloat *gamma,
                                     device const float *dy, device float *out,
                                     constant TrainingShape &p,
                                     uint row [[threadgroup_position_in_grid]],
                                     uint lane [[thread_index_in_simdgroup]]) {
    ulong base = ulong(row) * p.width, gb = ulong(row % p.heads) * p.width;
    float ss = 0, dot = 0;
    float tau = p.stride && row / p.heads + 1 > p.stride
                    ? 1 + p.alpha * log(float(row / p.heads + 1) / float(p.stride))
                    : 1;
    for (uint j = lane; j < p.width; j += 32) {
        float g = p.flags & 3 ? float(gamma[gb + j]) : 1;
        float h = x[base + j] * (p.flags & 1 ? g : 1);
        ss = fma(h, h, ss);
        if (p.offset)
            dot = fma(h, (p.flags & 4 ? float(bfloat(dy[base + j])) : dy[base + j]) * (p.flags & 2 ? g : 1) * tau, dot);
    }
    ss = simd_sum(ss);
    dot = simd_sum(dot);
    float len = sqrt(ss),
          inv = p.clip > 0 ? min(1.0f, p.clip / (len + p.epsilon)) : rsqrt(ss / p.width + p.epsilon);
    float d = p.clip > 0 ? (inv < 1 && len > 0 ? dot / ((len + p.epsilon) * len) : 0)
                         : dot * inv * inv / p.width;
    for (uint j = lane; j < p.width; j += 32) {
        float g = p.flags & 3 ? float(gamma[gb + j]) : 1;
        float h = x[base + j] * (p.flags & 1 ? g : 1);
        if (p.offset)
            out[base + j] +=
                inv * ((p.flags & 4 ? float(bfloat(dy[base + j])) : dy[base + j]) * (p.flags & 2 ? g : 1) * tau - h * d) * (p.flags & 1 ? g : 1);
        else {
            float v = h * inv * (p.flags & 2 ? g : 1);
            out[base + j] = p.flags & 4 ? float(bfloat(float(bfloat(v)) * tau)) : v * tau;
        }
    }
}

// native-program:entry antfly_training_softmax
kernel void antfly_training_softmax(device const float *x, device const float *dy, device float *out,
                                    constant TrainingShape &p, uint r [[threadgroup_position_in_grid]],
                                    uint l [[thread_index_in_simdgroup]]) {
    ulong base = ulong(r) * p.width;
    float m = -INFINITY, sum = 0;
    if (!p.flags) {
        for (uint j = l; j < p.width; j += 32)
            m = max(m, x[base + j]);
        m = simd_max(m);
        for (uint j = l; j < p.width; j += 32)
            sum += exp(x[base + j] - m);
        sum = simd_sum(sum);
        for (uint j = l; j < p.width; j += 32)
            out[base + j] = exp(x[base + j] - m) / sum;
    } else {
        for (uint j = l; j < p.width; j += 32)
            sum += x[base + j] * dy[base + j];
        sum = simd_sum(sum);
        for (uint j = l; j < p.width; j += 32)
            out[base + j] += x[base + j] * (dy[base + j] - sum);
    }
}

// native-program:entry antfly_training_weighted_rows
kernel void antfly_training_weighted_rows(device const float *x, device const float *w,
                                          device const float *dy, device float *out,
                                          constant TrainingShape &p,
                                          uint i [[thread_position_in_grid]]) {
    if (p.flags == 2) {
        if (i >= p.rows * p.depth)
            return;
        float dot = 0;
        for (uint j = 0; j < p.width; ++j)
            dot = fma(dy[ulong(i / p.depth) * p.width + j], x[ulong(i) * p.width + j], dot);
        out[i] += dot;
    } else if (p.flags == 1) {
        if (i < p.rows * p.depth * p.width)
            out[i] += dy[ulong(i / (p.depth * p.width)) * p.width + i % p.width] * w[i / p.width];
    } else if (i < p.rows * p.width) {
        uint r = i / p.width;
        float sum = 0;
        for (uint s = 0; s < p.depth; ++s)
            sum = fma(w[r * p.depth + s], x[(ulong(r) * p.depth + s) * p.width + i % p.width], sum);
        out[i] = sum;
    }
}

// native-program:entry antfly_training_causal_taps
kernel void antfly_training_causal_taps(device const float *x, device const bfloat *w,
                                        device const float *taps, device const float *dy,
                                        device float *out, constant TrainingShape &p,
                                        uint i [[thread_position_in_grid]]) {
    bool dyn = p.flags != 0;
    if (p.offset == 2) {
        if (i >= p.rows * p.heads * 4)
            return;
        uint r = i / (p.heads * 4), h = (i / 4) % p.heads, k = i % 4;
        if (r < k)
            return;
        float d = 0;
        for (uint j = 0; j < p.width / p.heads; ++j) {
            uint c = h * (p.width / p.heads) + j;
            d = fma(float(bfloat(dy[r * p.width + c])), x[(r - k) * p.width + c], d);
        }
        out[i] += float(bfloat(p.scale * d));
        return;
    }
    if (i >= p.rows * p.width)
        return;
    uint r = i / p.width, c = i % p.width, h = c / (p.width / p.heads);
    float v = 0;
    for (uint k = 0; k < 4; ++k) {
        uint lag = dyn ? k : 3 - k;
        if (p.offset == 0 && lag > r)
            continue;
        if (p.offset && r + lag >= p.rows)
            continue;
        uint t = p.offset ? r + lag : r;
        float coeff =
            float(w[dyn ? k * p.width + c : c * 4 + k]) + (dyn ? taps[(t * p.heads + h) * 4 + k] : 0);
        v = fma(p.offset ? float(bfloat(dy[t * p.width + c])) : x[(r - lag) * p.width + c], coeff, v);
    }
    if (p.offset)
        out[i] += float(bfloat((v + float(bfloat(dy[i]))) * p.scale));
    else
        out[i] = float(bfloat((v + x[i]) * p.scale));
}

// native-program:entry antfly_training_relative_gqa_scores
// The extra key column holds the learned sink. Relative scores beyond the
// basis extent contribute zero. Each backward lane owns its output element.
kernel void antfly_training_relative_gqa_scores(device const float *q, device const float *k,
                                                device const float *rel, device const float *sink,
                                                device const float *dy, device float *out,
                                                constant TrainingShape &p,
                                                uint i [[thread_position_in_grid]]) {
    uint R = p.rows, H = p.heads, G = p.groups, D = p.width, S = R + 1;
    if (!p.flags) {
        if (i >= R * H * S)
            return;
        uint rh = i / S, t = rh / H, h = rh % H, j = i % S;
        if (j == R) {
            out[i] = sink[rh];
            return;
        }
        if (j > t || (p.stride && t - j >= p.stride)) {
            out[i] = -INFINITY;
            return;
        }
        float dot = 0;
        for (uint d = 0; d < D; ++d)
            dot = fma(q[ulong(rh) * D + d], k[(ulong(j) * G + h / (H / G)) * D + d], dot);
        out[i] = float(bfloat(antfly_relative_scaled_bf16(float(bfloat(dot)), p.scale) + (t - j < p.depth ? rel[ulong(rh) * p.depth + t - j] : 0)));
    } else if (p.flags == 1) {
        if (i >= R * H * D)
            return;
        uint rh = i / D, t = rh / H, h = rh % H;
        float v = 0;
        for (uint j = (p.stride && t + 1 > p.stride ? t + 1 - p.stride : 0); j <= t; ++j)
            v = fma(antfly_relative_scaled_bf16(float(bfloat(dy[ulong(rh) * S + j])), p.scale), k[(ulong(j) * G + h / (H / G)) * D + i % D], v);
        out[i] += float(bfloat(v));
    } else if (p.flags == 2) {
        if (i >= R * G * D)
            return;
        uint j = i / (G * D), g = i / D % G;
        float v = 0;
        for (uint l = 0; l < H / G; ++l) {
            float head = 0;
            for (uint t = j; t < R && (!p.stride || t - j < p.stride); ++t) {
                uint rh = t * H + g * (H / G) + l;
                head = fma(antfly_relative_scaled_bf16(float(bfloat(dy[ulong(rh) * S + j])), p.scale), q[ulong(rh) * D + i % D], head);
            }
            v += float(bfloat(head));
        }
        out[i] += float(bfloat(v));
    } else if (p.flags == 3) {
        if (i >= R * H * p.depth)
            return;
        uint rh = i / p.depth, t = rh / H, d = i % p.depth;
        if (d <= t && (!p.stride || d < p.stride))
            out[i] += float(bfloat(dy[ulong(rh) * S + t - d]));
    } else if (i < R * H)
        out[i] += float(bfloat(dy[ulong(i) * S + R]));
}

// native-program:entry antfly_training_gqa_context
kernel void antfly_training_gqa_context(device const float *prob, device const float *value,
                                        device const float *dy, device float *out,
                                        constant TrainingShape &p, uint i [[thread_position_in_grid]]) {
    uint R = p.rows, H = p.heads, G = p.groups, D = p.width, S = R + 1;
    if (!p.flags) {
        if (i >= R * H * D)
            return;
        uint rh = i / D, t = rh / H, g = (rh % H) / (H / G);
        float v = 0;
        for (uint j = 0; j <= t; ++j)
            v = fma(prob[ulong(rh) * S + j], value[(ulong(j) * G + g) * D + i % D], v);
        out[i] = v;
    } else if (p.flags == 1) {
        if (i >= R * H * S)
            return;
        uint rh = i / S, j = i % S, g = (rh % H) / (H / G);
        if (j > rh / H)
            return;
        float v = 0;
        for (uint d = 0; d < D; ++d)
            v = fma(dy[ulong(rh) * D + d], value[(ulong(j) * G + g) * D + d], v);
        out[i] += v;
    } else {
        if (i >= R * G * D)
            return;
        uint j = i / (G * D), g = i / D % G;
        float v = 0;
        for (uint l = 0; l < H / G; ++l) {
            float head = 0;
            for (uint t = j; t < R; ++t) {
                uint rh = t * H + g * (H / G) + l;
                head = fma(prob[ulong(rh) * S + j], dy[ulong(rh) * D + i % D], head);
            }
            v += float(bfloat(head));
        }
        out[i] += float(bfloat(v));
    }
}

// native-program:entry antfly_routed_block_scaled_input_vjp_f32
// The same weight decoder and outer-scale order as the resident BF16 forward.
// Repeat identifies routes that received the same upstream row.
kernel void antfly_routed_block_scaled_input_vjp_f32(device const float *dy, device const uchar *values,
                                                     device const uchar *scales, device const uint *ids,
                                                     device const float *amax, device const float *den,
                                                     device float *out, constant TrainingShape &p,
                                                     uint2 position [[thread_position_in_grid]],
                                                     uint2 tile [[threadgroup_position_in_grid]],
                                                     uint tid [[thread_index_in_threadgroup]],
                                                     uint warp [[simdgroup_index_in_threadgroup]]) {
    if (p.flags & 2u) {
        // The eight routes share one expert. Decode a weight tile once for
        // all eight cotangents, maintaining coalesced reads in stored order.
        threadgroup float xs[8 * 16], ws[16 * 32], result[8 * 32];
        const device uint *routes = ids + ulong(tile.y) * 9u + 1u;
        const uint expert = ids[ulong(tile.y) * 9u];
        const uint c0 = tile.x * 32u;
        const uint format = p.flags & 1u;
        const float outer_scale = format == 0 ? amax[expert] / den[0] : 1.0f;
        auto acc = make_filled_simdgroup_matrix<float, 8>(0.0f);
        for (uint start = 0; start < p.depth; start += 16u) {
            const uint route = routes[tid / 16u], k = start + tid % 16u;
            xs[tid] = route < p.rows && k < p.depth ? dy[ulong(route / p.stride) * p.depth + k] : 0.0f;
            for (uint j = tid; j < 512u; j += 128u) {
                const uint d = start + j / 32u, col = c0 + j % 32u;
                const ulong wr = ulong(expert) * p.depth + d;
                ws[j] = d < p.depth && col < p.width ? float(antfly_routed_weight(
                    values + wr * (p.width / (format == 0 ? 2u : 1u)),
                    scales + wr * (p.width / (format == 0 ? 16u : 32u)), col, format, outer_scale)) : 0.0f;
            }
            threadgroup_barrier(mem_flags::mem_threadgroup);
            for (uint j = 0; j < 16u; j += 8u) {
                simdgroup_float8x8 l, r;
                simdgroup_load(l, xs + j, 16);
                simdgroup_load(r, ws + j * 32u + warp * 8u, 32);
                simdgroup_multiply_accumulate(acc, l, r, acc);
            }
            threadgroup_barrier(mem_flags::mem_threadgroup);
        }
        simdgroup_store(acc, result + warp * 8u, 32);
        threadgroup_barrier(mem_flags::mem_threadgroup);
        for (uint j = tid; j < 256u; j += 128u) {
            const uint route = routes[j / 32u], col = c0 + j % 32u;
            if (route < p.rows && col < p.width) out[ulong(route) * p.width + col] = p.flags & 4u ? float(bfloat(result[j])) : result[j];
        }
        return;
    }
    const uint i = position.x;
    if (i >= p.rows * p.width) return;
    uint route = i / p.width, c = i % p.width, e = ids[route];
    bool fp4 = (p.flags & 1u) == 0;
    float outer = fp4 ? amax[e] / den[0] : 1, v = 0;
    for (uint j = 0; j < p.depth; ++j) {
        ulong wr = ulong(e) * p.depth + j;
        bfloat w = antfly_routed_weight(values + wr * (p.width / (fp4 ? 2u : 1u)),
                                        scales + wr * (p.width / (fp4 ? 16u : 32u)), c, p.flags & 1u, outer);
        v = fma(float(w), dy[ulong(route / p.stride) * p.depth + j], v);
    }
    out[i] = p.flags & 4u ? float(bfloat(v)) : v;
}

// native-program:entry antfly_routed_capped_gate_vjp
kernel void antfly_routed_capped_gate_vjp(device const bfloat *pair, device const float *weights,
                                          device const float *dy, device float *out,
                                          constant TrainingShape &p,
                                          uint i [[thread_position_in_grid]]) {
    if (p.flags == 2) {
        if (i >= p.rows) return;
        float dot = 0;
        for (uint j = 0; j < p.width; ++j) dot = fma(float(pair[ulong(i)*p.width+j]), float(bfloat(dy[ulong(i/p.stride)*p.width+j])), dot);
        out[i] = dot;
        return;
    }
    if (i >= p.rows * p.width)
        return;
    // The down projection publishes BF16. Its cotangent is rounded after
    // weighting each route and before multiplying by the transposed weight.
    if (p.flags == 3) {
        const uint route = i / p.width;
        out[i] = float(bfloat(float(bfloat(dy[ulong(route / p.stride) * p.width + i % p.width])) * weights[route]));
        return;
    }
    float x = float(pair[2ul * i]), y = float(pair[2ul * i + 1]);
    float g = precise::tanh(x / p.clip), u = precise::tanh(y / p.alpha), s = 1 / (1 + precise::exp(-x)), a = p.clip * g * s;
    float d = p.flags == 4 ? dy[i] : dy[i] * weights[i / p.width];
    if (p.flags == 1)
        out[i] = dy[i] * a * (p.alpha * u);
    else {
        float dg = d * (p.alpha * u) * (s * (1 - g * g) + a * (1 - s));
        float du = d * a * (1 - u * u);
        out[2ul * i] = p.flags == 4 ? float(bfloat(dg)) : dg;
        out[2ul * i + 1] = p.flags == 4 ? float(bfloat(du)) : du;
    }
}

// native-program:entry antfly_selected_log_sigmoid_vjp
kernel void antfly_selected_log_sigmoid_vjp(device const float *logits, device const uint *ids,
                                            device const float *weights, device const float *dw,
                                            device float *out, constant TrainingShape &p,
                                            uint i [[thread_position_in_grid]]) {
    if (i >= p.rows * p.width)
        return;
    uint t = i / p.width, e = i % p.width;
    float avg = 0;
    int selected = -1;
    for (uint l = 0; l < p.depth; ++l) {
        uint j = t * p.depth + l;
        avg += dw[j] * weights[j] / p.scale;
        if (ids[j] == e)
            selected = int(j);
    }
    out[i] = selected < 0 ? 0 : weights[selected] * (dw[selected] - avg) / (1 + exp(logits[i]));
}

// native-program:entry antfly_training_reduce_repeats
kernel void antfly_training_reduce_repeats(device const float *v, device float *out,
                                           constant TrainingShape &p,
                                           uint i [[thread_position_in_grid]]) {
    if (i >= p.rows * p.width)
        return;
    float s = 0;
    for (uint l = 0; l < p.depth; ++l)
        s += v[(ulong(i / p.width) * p.depth + l) * p.width + i % p.width];
    if (p.flags)
        out[i] += s;
    else
        out[i] = s;
}

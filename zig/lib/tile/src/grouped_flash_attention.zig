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

//! Grouped-query flash attention at head widths 256 and 512 for CUDA
//! (`attention.grouped_flash`), and the head-major F32 to token-major F16
//! key/value conversion that feeds it.
//!
//! Tile codegen writes this source into the regions of
//! `pkg/inference/src/ops/cuda/prototypes/unmasked_gqa_flash.cu`; its standalone image is
//! rebuilt from that file (CUDA 13.0, compute_80) and carries its SHA-256.
//! Both widths take F16 operands with F32 accumulation and an online
//! softmax; the comments in the source give the schedules.

/// One region per export, in file order.
pub const cuda_source =
    \\// native-program:entry antfly_unmasked_gqa_flash_hd256_f16kv_f32
    \\
    \\// Grouped-query flash attention for head widths 256 and 512. Unmasked, every
    \\// query row sees every key (a square segment, or query rows over a longer
    \\// key span); causal, query row r sits at position `query_offset + r` and
    \\// sees the keys up to it, the last `window` of them when `window` is set,
    \\// and a row inside a visible span (an image's soft tokens) also sees the
    \\// span's later rows.
    \\// Queries are token-major F32 rows of `heads * width` and the output the
    \\// same; keys and values are F16 rows of `kv_heads * width`, read either in
    \\// logical order or through a table of 16-row pages (`table`, with
    \\// `capacity` storage rows). The first `prefix` logical keys can come from a
    \\// second pair of dense F16 rows (`k_prefix`, `v_prefix`), so a constant
    \\// prefix converted once is never copied next to the current rows; the
    \\// table then names the pages of the keys after it.
    \\// Unmasked, `ranges` (null for none) gives each query row r its own keys
    \\// [ranges[6r], ranges[6r + 1]), with starts and ends non-decreasing over the
    \\// rows (compact items in order, each optionally windowed).
    \\
    \\// Width 256. A CTA takes 128 query rows of one query head on eight
    \\// warps (16 rows each): one CTA fills an SM's shared memory, so its warps
    \\// are the SM's only warps. It stages 32-key tiles of keys and values in shared
    \\// memory with cp.async, two tiles in flight, and runs both products on
    \\// m16n8k16 tensor-core steps with F16 operands and F32 accumulation: the
    \\// query is rounded to F16 once, the probabilities once per tile. The online
    \\// softmax keeps each row's maximum and sum in F32 and divides at the end.
    \\// Shared memory: 2 stages x (keys + values) x 32 rows x 264 halves (rows
    \\// padded by 16 bytes so a warp's eight key rows fall on distinct banks).
    \\
    \\namespace {
    \\constexpr unsigned kDim = 256, kPitch = kDim + 8, kQueryTile = 128, kKeyTile = 32, kThreads = 256;
    \\
    \\__device__ __forceinline__ void mma_f16_f32(float c[4], const unsigned a[4], unsigned b0, unsigned b1) {
    \\    asm volatile("mma.sync.aligned.m16n8k16.row.col.f32.f16.f16.f32 {%0,%1,%2,%3}, {%4,%5,%6,%7}, {%8,%9}, {%0,%1,%2,%3};\n"
    \\                 : "+f"(c[0]), "+f"(c[1]), "+f"(c[2]), "+f"(c[3])
    \\                 : "r"(a[0]), "r"(a[1]), "r"(a[2]), "r"(a[3]), "r"(b0), "r"(b1));
    \\}
    \\
    \\__device__ __forceinline__ void copy_16_zero_fill(void* shared, const void* global, bool valid) {
    \\    const unsigned address = (unsigned)__cvta_generic_to_shared(shared);
    \\    asm volatile("cp.async.cg.shared.global [%0], [%1], 16, %2;\n" ::"r"(address), "l"(global), "r"(valid ? 16 : 0));
    \\}
    \\
    \\__device__ __forceinline__ unsigned pack_half2(float x, float y) {
    \\    const half2 h = __floats2half2_rn(x, y);
    \\    return *reinterpret_cast<const unsigned*>(&h);
    \\}
    \\
    \\// Two adjacent query values as the F16 pair an MMA operand takes: F32
    \\// rounded once, or F16 rows read as they are (the same bits when those
    \\// rows were rounded the same way).
    \\__device__ __forceinline__ unsigned query_pair(const float* p) {
    \\    return pack_half2(p[0], p[1]);
    \\}
    \\__device__ __forceinline__ unsigned query_pair(const half* p) {
    \\    return *reinterpret_cast<const unsigned*>(p);
    \\}
    \\
    \\// Two adjacent output values: F32, or rounded once to BF16 for a
    \\// projection that reads BF16 rows next.
    \\__device__ __forceinline__ void store_pair(float* p, float x, float y) {
    \\    *reinterpret_cast<float2*>(p) = make_float2(x, y);
    \\}
    \\__device__ __forceinline__ void store_pair(__nv_bfloat16* p, float x, float y) {
    \\    *reinterpret_cast<__nv_bfloat162*>(p) = __floats2bfloat162_rn(x, y);
    \\}
    \\
    \\constexpr unsigned kNoRow = 0xffffffffu;
    \\
    \\// The storage row of logical key `key`: the key itself, or through a table
    \\// of 16-row pages. Keys past the span or past the storage read as zero rows.
    \\__device__ __forceinline__ unsigned physical_row(unsigned key, unsigned keys, const unsigned* table, unsigned capacity) {
    \\    if (key >= keys) return kNoRow;
    \\    const unsigned long long row = table == nullptr ? key : (unsigned long long)table[key >> 4] * 16u + (key & 15u);
    \\    return row < capacity ? (unsigned)row : kNoRow;
    \\}
    \\
    \\// Keys a row at `position` sees: all of them unmasked; causally those up to
    \\// `last` (its own position, or the end of its visible span), and of those
    \\// before it the last `window` when `window` is not zero.
    \\__device__ __forceinline__ bool visible(unsigned key, unsigned keys, unsigned position, unsigned last, unsigned window, unsigned causal) {
    \\    return key < keys && (!causal || (key <= last && (window == 0 || key > position || position - key < window)));
    \\}
    \\
    \\// The last key a causal row at `position` sees: its own, or the last of the
    \\// visible span holding it (`spans`: a count, then disjoint (first, end)
    \\// pairs; null for none), so the rows of one span see each other.
    \\__device__ __forceinline__ unsigned visible_last(const unsigned* spans, unsigned position) {
    \\    if (spans == nullptr) return position;
    \\    const unsigned count = spans[0];
    \\    for (unsigned i = 0; i < count; ++i) {
    \\        const unsigned first = spans[1 + 2 * i], end = spans[2 + 2 * i];
    \\        if (position >= first && position < end) return end - 1;
    \\    }
    \\    return position;
    \\}
    \\
    \\// The online-softmax shift of a row: its running maximum, or zero while
    \\// every key it has seen is masked, so exp2 gives zero rather than NaN.
    \\__device__ __forceinline__ float shift(float maximum) {
    \\    return maximum == -INFINITY ? 0.0f : maximum;
    \\}
    \\}  // namespace
    \\
    \\template <bool Causal, bool Prefixed, bool Ranged, typename QueryT = float, typename OutT = float>
    \\__device__ __forceinline__ void flash_hd256(
    \\    OutT* out, const QueryT* q, const half* k, const half* v, const unsigned* table, unsigned capacity, unsigned rows, unsigned keys, unsigned heads, unsigned kv_heads, float scale,
    \\    unsigned query_offset, unsigned window, const unsigned* spans, const half* k_prefix, const half* v_prefix, unsigned prefix,
    \\    const unsigned* ranges) {
    \\    constexpr unsigned causal = Causal;
    \\    constexpr bool prefixed = Prefixed, ranged = Ranged;
    \\    extern __shared__ __align__(16) half tiles[];
    \\    half* key_tiles = tiles;
    \\    half* value_tiles = tiles + 2 * kKeyTile * kPitch;
    \\    const unsigned lane = threadIdx.x & 31u, warp = threadIdx.x >> 5u, g = lane >> 2u, t = lane & 3u;
    \\    // CTAs of one KV head's query heads at one query tile run adjacently so
    \\    // they share each key tile in L2; causal tiles run longest first.
    \\    const unsigned group = heads / kv_heads, linear = blockIdx.y * gridDim.x + blockIdx.x;
    \\    const unsigned rest = linear / group, query_tile = causal ? gridDim.x - 1u - rest % gridDim.x : rest % gridDim.x;
    \\    const unsigned kv_head = rest / gridDim.x, head = kv_head * group + linear % group;
    \\    const unsigned row0 = query_tile * kQueryTile + warp * 16u;
    \\    const float log2_scale = scale * 1.4426950408889634f;
    \\    unsigned query[kDim / 16][4];
    \\#pragma unroll
    \\    for (unsigned s = 0; s < kDim / 16; ++s) {
    \\        const unsigned column = s * 16 + 2 * t;
    \\        const QueryT* upper = q + ((size_t)min(row0 + g, rows - 1) * heads + head) * kDim + column;
    \\        const QueryT* lower = q + ((size_t)min(row0 + g + 8, rows - 1) * heads + head) * kDim + column;
    \\        query[s][0] = query_pair(upper);
    \\        query[s][1] = query_pair(lower);
    \\        query[s][2] = query_pair(upper + 8);
    \\        query[s][3] = query_pair(lower + 8);
    \\    }
    \\    float acc[kDim / 8][4];
    \\#pragma unroll
    \\    for (unsigned j = 0; j < kDim / 8; ++j) acc[j][0] = acc[j][1] = acc[j][2] = acc[j][3] = 0.0f;
    \\    float max_upper = -INFINITY, max_lower = -INFINITY, sum_upper = 0.0f, sum_lower = 0.0f;
    \\    // Causal rows of this CTA see keys from the first row's window start to
    \\    // the last row's own position.
    \\    const unsigned cta_first = query_tile * kQueryTile, cta_last = min(cta_first + kQueryTile, rows) - 1;
    \\    const unsigned key_begin = ranged ? ranges[cta_first * 6u] : causal && window != 0 && query_offset + cta_first + 1 > window ? query_offset + cta_first + 1 - window : 0;
    \\    // A span holding an earlier row holds the last row too (spans are
    \\    // disjoint runs), so the last row's visible end bounds the CTA's keys.
    \\    const unsigned key_end = ranged ? min(keys, ranges[cta_last * 6u + 1u]) : causal ? min(keys, visible_last(spans, query_offset + cta_last) + 1) : keys;
    \\    const unsigned first_tile = key_begin / kKeyTile;
    \\    const unsigned key_tiles_count = (key_end + kKeyTile - 1) / kKeyTile;
    \\    const unsigned position_upper = query_offset + row0 + g, position_lower = position_upper + 8;
    \\    const unsigned last_upper = visible_last(spans, position_upper), last_lower = visible_last(spans, position_lower);
    \\    // Key intervals (`ranges`: stride 6, non-decreasing over rows): a row
    \\    // sees [first, end). A tile inside the last row's start and the first
    \\    // row's end needs no mask.
    \\    const unsigned range_upper = min(row0 + g, rows - 1), range_lower = min(row0 + g + 8, rows - 1);
    \\    const unsigned first_upper = ranged ? ranges[range_upper * 6u] : 0u, end_upper = ranged ? ranges[range_upper * 6u + 1u] : keys;
    \\    const unsigned first_lower = ranged ? ranges[range_lower * 6u] : 0u, end_lower = ranged ? ranges[range_lower * 6u + 1u] : keys;
    \\    const unsigned inner_first = ranged ? ranges[cta_last * 6u] : 0u, inner_end = ranged ? ranges[cta_first * 6u + 1u] : keys;
    \\    // A warp's 16 rows see keys from its first row's start to its last
    \\    // row's end; compact items packed in one CTA reach past them, so the
    \\    // warp skips the CTA's key tiles outside its own interval (their scores
    \\    // would all be masked: no change to the warp's maxima, sums or output).
    \\    const unsigned warp_first = ranged ? ranges[min(row0, rows - 1) * 6u] : 0u, warp_end = ranged ? ranges[min(row0 + 15u, rows - 1) * 6u + 1u] : keys;
    \\    auto fetch = [&](unsigned tile) {
    \\        if (tile < key_tiles_count) {
    \\            const unsigned stage = tile & 1u;
    \\#pragma unroll
    \\            for (unsigned piece = threadIdx.x; piece < kKeyTile * kDim / 8; piece += kThreads) {
    \\                const unsigned r = piece / (kDim / 8), column = piece % (kDim / 8), key = tile * kKeyTile + r;
    \\                const bool in_prefix = prefixed && key < prefix;
    \\                const unsigned row = in_prefix ? key : prefixed ? physical_row(key - prefix, keys - prefix, table, capacity) : physical_row(key, keys, table, capacity);
    \\                const bool valid = row != kNoRow;
    \\                const size_t offset = ((size_t)(valid ? row : 0) * kv_heads + kv_head) * kDim + column * 8;
    \\                const half* key_base = in_prefix ? k_prefix : k;
    \\                const half* value_base = in_prefix ? v_prefix : v;
    \\                copy_16_zero_fill(key_tiles + (stage * kKeyTile + r) * kPitch + column * 8, key_base + offset, valid);
    \\                copy_16_zero_fill(value_tiles + (stage * kKeyTile + r) * kPitch + column * 8, value_base + offset, valid);
    \\            }
    \\        }
    \\        asm volatile("cp.async.commit_group;\n" ::);
    \\    };
    \\    fetch(first_tile);
    \\    for (unsigned tile = first_tile; tile < key_tiles_count; ++tile) {
    \\        asm volatile("cp.async.wait_group 0;\n" ::);
    \\        __syncthreads();
    \\        fetch(tile + 1);
    \\        // Warp-uniform; every warp still reaches the next barrier and fetch.
    \\        if (ranged && ((tile + 1) * kKeyTile <= warp_first || tile * kKeyTile >= warp_end)) continue;
    \\        const half* key_tile = key_tiles + (tile & 1u) * kKeyTile * kPitch;
    \\        const half* value_tile = value_tiles + (tile & 1u) * kKeyTile * kPitch;
    \\        float score[kKeyTile / 8][4];
    \\#pragma unroll
    \\        for (unsigned j = 0; j < kKeyTile / 8; ++j) {
    \\            score[j][0] = score[j][1] = score[j][2] = score[j][3] = 0.0f;
    \\            // ldmatrix.x4 gives the key operands of two 16-deep steps.
    \\            const half* key = key_tile + (j * 8 + (lane & 7u)) * kPitch + (lane >> 3u) * 8;
    \\#pragma unroll
    \\            for (unsigned s = 0; s < kDim / 16; s += 2) {
    \\                unsigned b0, b1, b2, b3;
    \\                asm volatile("ldmatrix.sync.aligned.m8n8.x4.shared.b16 {%0,%1,%2,%3}, [%4];\n"
    \\                             : "=r"(b0), "=r"(b1), "=r"(b2), "=r"(b3)
    \\                             : "r"((unsigned)__cvta_generic_to_shared(key + s * 16)));
    \\                mma_f16_f32(score[j], query[s], b0, b1);
    \\                mma_f16_f32(score[j], query[s + 1], b2, b3);
    \\            }
    \\        }
    \\        // A tile wholly inside every row's visible keys needs no mask: within
    \\        // the span, at or before the CTA's first position, past no window.
    \\        const bool masked = (tile + 1) * kKeyTile > keys || (causal && (window != 0 || (tile + 1) * kKeyTile > query_offset + cta_first + 1)) ||
    \\            (ranged && (tile * kKeyTile < inner_first || (tile + 1) * kKeyTile > inner_end));
    \\        float next_upper = max_upper, next_lower = max_lower;
    \\#pragma unroll
    \\        for (unsigned j = 0; j < kKeyTile / 8; ++j) {
    \\            const unsigned key = tile * kKeyTile + j * 8 + 2 * t;
    \\            if (masked) {
    \\                if (!visible(key, keys, position_upper, last_upper, window, causal) || key < first_upper || key >= end_upper) score[j][0] = -INFINITY;
    \\                if (!visible(key + 1, keys, position_upper, last_upper, window, causal) || (key + 1) < first_upper || (key + 1) >= end_upper) score[j][1] = -INFINITY;
    \\                if (!visible(key, keys, position_lower, last_lower, window, causal) || key < first_lower || key >= end_lower) score[j][2] = -INFINITY;
    \\                if (!visible(key + 1, keys, position_lower, last_lower, window, causal) || (key + 1) < first_lower || (key + 1) >= end_lower) score[j][3] = -INFINITY;
    \\            }
    \\            next_upper = fmaxf(next_upper, fmaxf(score[j][0], score[j][1]));
    \\            next_lower = fmaxf(next_lower, fmaxf(score[j][2], score[j][3]));
    \\        }
    \\        next_upper = fmaxf(next_upper, __shfl_xor_sync(0xffffffffu, next_upper, 1));
    \\        next_upper = fmaxf(next_upper, __shfl_xor_sync(0xffffffffu, next_upper, 2));
    \\        next_lower = fmaxf(next_lower, __shfl_xor_sync(0xffffffffu, next_lower, 1));
    \\        next_lower = fmaxf(next_lower, __shfl_xor_sync(0xffffffffu, next_lower, 2));
    \\        const float alpha_upper = exp2f((max_upper - shift(next_upper)) * log2_scale);
    \\        const float alpha_lower = exp2f((max_lower - shift(next_lower)) * log2_scale);
    \\        max_upper = next_upper;
    \\        max_lower = next_lower;
    \\        next_upper = shift(next_upper);
    \\        next_lower = shift(next_lower);
    \\        float tile_upper = 0.0f, tile_lower = 0.0f;
    \\        unsigned probability[kKeyTile / 16][4];
    \\#pragma unroll
    \\        for (unsigned j = 0; j < kKeyTile / 8; ++j) {
    \\            const float p0 = exp2f((score[j][0] - next_upper) * log2_scale), p1 = exp2f((score[j][1] - next_upper) * log2_scale);
    \\            const float p2 = exp2f((score[j][2] - next_lower) * log2_scale), p3 = exp2f((score[j][3] - next_lower) * log2_scale);
    \\            tile_upper += p0 + p1;
    \\            tile_lower += p2 + p3;
    \\            probability[j / 2][(j & 1u) * 2] = pack_half2(p0, p1);
    \\            probability[j / 2][(j & 1u) * 2 + 1] = pack_half2(p2, p3);
    \\        }
    \\        sum_upper = sum_upper * alpha_upper + tile_upper;
    \\        sum_lower = sum_lower * alpha_lower + tile_lower;
    \\        // Rescaling by exactly one changes nothing; skip it when no row of
    \\        // the warp raised its maximum.
    \\        if (!__all_sync(0xffffffffu, alpha_upper == 1.0f && alpha_lower == 1.0f)) {
    \\#pragma unroll
    \\            for (unsigned j = 0; j < kDim / 8; ++j) {
    \\                acc[j][0] *= alpha_upper;
    \\                acc[j][1] *= alpha_upper;
    \\                acc[j][2] *= alpha_lower;
    \\                acc[j][3] *= alpha_lower;
    \\            }
    \\        }
    \\        // ldmatrix.x4.trans gives the value operands of two 8-wide column
    \\        // blocks: keys 0-7 and 8-15 of columns d..d+7, then of d+8..d+15.
    \\        const unsigned matrix_row = lane & 7u, matrix = lane >> 3u;
    \\#pragma unroll
    \\        for (unsigned s = 0; s < kKeyTile / 16; ++s) {
    \\#pragma unroll
    \\            for (unsigned j = 0; j < kDim / 16; ++j) {
    \\                const half* source = value_tile + (s * 16 + matrix_row + (matrix & 1u) * 8) * kPitch + j * 16 + (matrix >> 1u) * 8;
    \\                unsigned b0, b1, b2, b3;
    \\                asm volatile("ldmatrix.sync.aligned.m8n8.x4.trans.shared.b16 {%0,%1,%2,%3}, [%4];\n"
    \\                             : "=r"(b0), "=r"(b1), "=r"(b2), "=r"(b3)
    \\                             : "r"((unsigned)__cvta_generic_to_shared(source)));
    \\                mma_f16_f32(acc[2 * j], probability[s], b0, b1);
    \\                mma_f16_f32(acc[2 * j + 1], probability[s], b2, b3);
    \\            }
    \\        }
    \\    }
    \\    sum_upper += __shfl_xor_sync(0xffffffffu, sum_upper, 1);
    \\    sum_upper += __shfl_xor_sync(0xffffffffu, sum_upper, 2);
    \\    sum_lower += __shfl_xor_sync(0xffffffffu, sum_lower, 1);
    \\    sum_lower += __shfl_xor_sync(0xffffffffu, sum_lower, 2);
    \\    const unsigned upper = row0 + g, lower = row0 + g + 8;
    \\#pragma unroll
    \\    for (unsigned j = 0; j < kDim / 8; ++j) {
    \\        const unsigned column = j * 8 + 2 * t;
    \\        if (upper < rows) store_pair(out + ((size_t)upper * heads + head) * kDim + column, acc[j][0] / sum_upper, acc[j][1] / sum_upper);
    \\        if (lower < rows) store_pair(out + ((size_t)lower * heads + head) * kDim + column, acc[j][2] / sum_lower, acc[j][3] / sum_lower);
    \\    }
    \\}
    \\
    \\extern "C" __global__ void __launch_bounds__(256, 1) antfly_unmasked_gqa_flash_hd256_f16kv_f32(
    \\    float* out, const float* q, const half* k, const half* v, const unsigned* table, unsigned capacity, unsigned rows, unsigned keys, unsigned heads, unsigned kv_heads, float scale,
    \\    unsigned query_offset, unsigned window, unsigned causal, const unsigned* spans,
    \\    const half* k_prefix, const half* v_prefix, unsigned prefix, const unsigned* ranges) {
    \\    // Each mode is its own instantiation, so a call without a prefix or
    \\    // ranges runs exactly the code it ran before they existed.
    \\    if (causal) {
    \\        if (prefix != 0) flash_hd256<true, true, false>(out, q, k, v, table, capacity, rows, keys, heads, kv_heads, scale, query_offset, window, spans, k_prefix, v_prefix, prefix, ranges);
    \\        else flash_hd256<true, false, false>(out, q, k, v, table, capacity, rows, keys, heads, kv_heads, scale, query_offset, window, spans, k_prefix, v_prefix, prefix, ranges);
    \\    } else if (ranges != nullptr) {
    \\        if (prefix != 0) flash_hd256<false, true, true>(out, q, k, v, table, capacity, rows, keys, heads, kv_heads, scale, query_offset, window, spans, k_prefix, v_prefix, prefix, ranges);
    \\        else flash_hd256<false, false, true>(out, q, k, v, table, capacity, rows, keys, heads, kv_heads, scale, query_offset, window, spans, k_prefix, v_prefix, prefix, ranges);
    \\    } else {
    \\        if (prefix != 0) flash_hd256<false, true, false>(out, q, k, v, table, capacity, rows, keys, heads, kv_heads, scale, query_offset, window, spans, k_prefix, v_prefix, prefix, ranges);
    \\        else flash_hd256<false, false, false>(out, q, k, v, table, capacity, rows, keys, heads, kv_heads, scale, query_offset, window, spans, k_prefix, v_prefix, prefix, ranges);
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_unmasked_gqa_flash_hd512_f16kv_f32
    \\// Width 512: the 64-register query fragment and 256-register accumulator of
    \\// a whole row do not fit a warp, so a CTA of eight warps takes 32 query rows
    \\// as two groups of 16, and the four warps of a group split the width into
    \\// quarters of 128. Each warp scores its quarter of a 16-key tile into F32
    \\// partials, the four partials meet in shared memory and every warp of the
    \\// group adds them in quarter order, so the four keep identical row maxima,
    \\// sums and F16 probabilities; each then multiplies its 128 value columns.
    \\// Rows are (row, query head) pairs of one KV head, query heads fastest, so a
    \\// CTA's rows share every key and value tile it stages. Shared memory: two
    \\// stages of 16 key and 16 value rows of 520 halves, and the partial scores.
    \\// `Rows` (32, or 64 with sixteen warps) is the CTA's row count: a row's
    \\// arithmetic does not depend on it, only how many rows share a tile.
    \\namespace {
    \\constexpr unsigned kWideDim = 512, kWidePitch = kWideDim + 8, kWideRows = 32, kWideKeys = 16, kWideThreads = 256;
    \\constexpr unsigned kWideQuarter = kWideDim / 4;
    \\}  // namespace
    \\
    \\template <bool Causal, bool Prefixed, bool Ranged, typename QueryT = float, typename OutT = float, unsigned Rows = kWideRows>
    \\__device__ __forceinline__ void flash_hd512(
    \\    OutT* out, const QueryT* q, const half* k, const half* v, const unsigned* table, unsigned capacity, unsigned rows, unsigned keys, unsigned heads, unsigned kv_heads, float scale,
    \\    unsigned query_offset, unsigned window, const unsigned* spans, const half* k_prefix, const half* v_prefix, unsigned prefix,
    \\    const unsigned* ranges) {
    \\    constexpr unsigned causal = Causal;
    \\    constexpr bool prefixed = Prefixed, ranged = Ranged;
    \\    extern __shared__ __align__(16) half tiles[];
    \\    half* key_tiles = tiles;
    \\    half* value_tiles = tiles + 2 * kWideKeys * kWidePitch;
    \\    float* partials = reinterpret_cast<float*>(tiles + 4 * kWideKeys * kWidePitch);
    \\    const unsigned lane = threadIdx.x & 31u, warp = threadIdx.x >> 5u, g = lane >> 2u, t = lane & 3u;
    \\    const unsigned group_rows = warp >> 2u, quarter = warp & 3u, base = quarter * kWideQuarter;
    \\    const unsigned group = heads / kv_heads, kv_head = blockIdx.y, pairs = rows * group;
    \\    // Causal tiles run longest first.
    \\    const unsigned row_tile = causal ? gridDim.x - 1u - blockIdx.x : blockIdx.x;
    \\    const unsigned pair0 = row_tile * Rows + group_rows * 16u;
    \\    const unsigned pair_upper = min(pair0 + g, pairs - 1), pair_lower = min(pair0 + g + 8, pairs - 1);
    \\    const size_t q_upper = ((size_t)(pair_upper / group) * heads + kv_head * group + pair_upper % group) * kWideDim;
    \\    const size_t q_lower = ((size_t)(pair_lower / group) * heads + kv_head * group + pair_lower % group) * kWideDim;
    \\    const float log2_scale = scale * 1.4426950408889634f;
    \\    unsigned query[kWideQuarter / 16][4];
    \\#pragma unroll
    \\    for (unsigned s = 0; s < kWideQuarter / 16; ++s) {
    \\        const unsigned column = base + s * 16 + 2 * t;
    \\        const QueryT* upper = q + q_upper + column;
    \\        const QueryT* lower = q + q_lower + column;
    \\        query[s][0] = query_pair(upper);
    \\        query[s][1] = query_pair(lower);
    \\        query[s][2] = query_pair(upper + 8);
    \\        query[s][3] = query_pair(lower + 8);
    \\    }
    \\    float acc[kWideQuarter / 8][4];
    \\#pragma unroll
    \\    for (unsigned j = 0; j < kWideQuarter / 8; ++j) acc[j][0] = acc[j][1] = acc[j][2] = acc[j][3] = 0.0f;
    \\    float max_upper = -INFINITY, max_lower = -INFINITY, sum_upper = 0.0f, sum_lower = 0.0f;
    \\    // Causal rows of this CTA see keys from the first row's window start to
    \\    // the last row's own position.
    \\    const unsigned cta_first = row_tile * Rows / group, cta_last = (min(row_tile * Rows + Rows, pairs) - 1) / group;
    \\    const unsigned key_begin = ranged ? ranges[cta_first * 6u] : causal && window != 0 && query_offset + cta_first + 1 > window ? query_offset + cta_first + 1 - window : 0;
    \\    const unsigned key_end = ranged ? min(keys, ranges[cta_last * 6u + 1u]) : causal ? min(keys, visible_last(spans, query_offset + cta_last) + 1) : keys;
    \\    const unsigned first_tile = key_begin / kWideKeys;
    \\    const unsigned key_tiles_count = (key_end + kWideKeys - 1) / kWideKeys;
    \\    const unsigned position_upper = query_offset + pair_upper / group, position_lower = query_offset + pair_lower / group;
    \\    const unsigned last_upper = visible_last(spans, position_upper), last_lower = visible_last(spans, position_lower);
    \\    // Key intervals (`ranges`: stride 6, non-decreasing over rows): a row
    \\    // sees [first, end). A tile inside the last row's start and the first
    \\    // row's end needs no mask.
    \\    const unsigned range_upper = pair_upper / group, range_lower = pair_lower / group;
    \\    const unsigned first_upper = ranged ? ranges[range_upper * 6u] : 0u, end_upper = ranged ? ranges[range_upper * 6u + 1u] : keys;
    \\    const unsigned first_lower = ranged ? ranges[range_lower * 6u] : 0u, end_lower = ranged ? ranges[range_lower * 6u + 1u] : keys;
    \\    const unsigned inner_first = ranged ? ranges[cta_last * 6u] : 0u, inner_end = ranged ? ranges[cta_first * 6u + 1u] : keys;
    \\    auto fetch = [&](unsigned tile) {
    \\        if (tile < key_tiles_count) {
    \\            const unsigned stage = tile & 1u;
    \\#pragma unroll
    \\            for (unsigned piece = threadIdx.x; piece < kWideKeys * kWideDim / 8; piece += Rows * 8u) {
    \\                const unsigned r = piece / (kWideDim / 8), column = piece % (kWideDim / 8), key = tile * kWideKeys + r;
    \\                const bool in_prefix = prefixed && key < prefix;
    \\                const unsigned row = in_prefix ? key : prefixed ? physical_row(key - prefix, keys - prefix, table, capacity) : physical_row(key, keys, table, capacity);
    \\                const bool valid = row != kNoRow;
    \\                const size_t offset = ((size_t)(valid ? row : 0) * kv_heads + kv_head) * kWideDim + column * 8;
    \\                const half* key_base = in_prefix ? k_prefix : k;
    \\                const half* value_base = in_prefix ? v_prefix : v;
    \\                copy_16_zero_fill(key_tiles + (stage * kWideKeys + r) * kWidePitch + column * 8, key_base + offset, valid);
    \\                copy_16_zero_fill(value_tiles + (stage * kWideKeys + r) * kWidePitch + column * 8, value_base + offset, valid);
    \\            }
    \\        }
    \\        asm volatile("cp.async.commit_group;\n" ::);
    \\    };
    \\    // partials[group_rows][quarter][16 rows][16 keys]
    \\    float* mine = partials + (group_rows * 4u + quarter) * 256u;
    \\    const float* group_partials = partials + group_rows * 4u * 256u;
    \\    fetch(first_tile);
    \\    for (unsigned tile = first_tile; tile < key_tiles_count; ++tile) {
    \\        asm volatile("cp.async.wait_group 0;\n" ::);
    \\        __syncthreads();
    \\        fetch(tile + 1);
    \\        const half* key_tile = key_tiles + (tile & 1u) * kWideKeys * kWidePitch;
    \\        const half* value_tile = value_tiles + (tile & 1u) * kWideKeys * kWidePitch;
    \\        float score[kWideKeys / 8][4];
    \\#pragma unroll
    \\        for (unsigned j = 0; j < kWideKeys / 8; ++j) {
    \\            score[j][0] = score[j][1] = score[j][2] = score[j][3] = 0.0f;
    \\            // ldmatrix.x4 gives the key operands of two 16-deep steps.
    \\            const half* key = key_tile + (j * 8 + (lane & 7u)) * kWidePitch + base + (lane >> 3u) * 8;
    \\#pragma unroll
    \\            for (unsigned s = 0; s < kWideQuarter / 16; s += 2) {
    \\                unsigned b0, b1, b2, b3;
    \\                asm volatile("ldmatrix.sync.aligned.m8n8.x4.shared.b16 {%0,%1,%2,%3}, [%4];\n"
    \\                             : "=r"(b0), "=r"(b1), "=r"(b2), "=r"(b3)
    \\                             : "r"((unsigned)__cvta_generic_to_shared(key + s * 16)));
    \\                mma_f16_f32(score[j], query[s], b0, b1);
    \\                mma_f16_f32(score[j], query[s + 1], b2, b3);
    \\            }
    \\            *reinterpret_cast<float2*>(mine + g * 16 + j * 8 + 2 * t) = make_float2(score[j][0], score[j][1]);
    \\            *reinterpret_cast<float2*>(mine + (g + 8) * 16 + j * 8 + 2 * t) = make_float2(score[j][2], score[j][3]);
    \\        }
    \\        __syncthreads();
    \\#pragma unroll
    \\        for (unsigned j = 0; j < kWideKeys / 8; ++j) {
    \\            float2 upper = make_float2(0.0f, 0.0f), lower = make_float2(0.0f, 0.0f);
    \\#pragma unroll
    \\            for (unsigned part = 0; part < 4; ++part) {
    \\                const float2 a = *reinterpret_cast<const float2*>(group_partials + part * 256u + g * 16 + j * 8 + 2 * t);
    \\                const float2 b = *reinterpret_cast<const float2*>(group_partials + part * 256u + (g + 8) * 16 + j * 8 + 2 * t);
    \\                upper.x += a.x;
    \\                upper.y += a.y;
    \\                lower.x += b.x;
    \\                lower.y += b.y;
    \\            }
    \\            score[j][0] = upper.x;
    \\            score[j][1] = upper.y;
    \\            score[j][2] = lower.x;
    \\            score[j][3] = lower.y;
    \\        }
    \\        // A tile wholly inside every row's visible keys needs no mask.
    \\        const bool masked = (tile + 1) * kWideKeys > keys || (causal && (window != 0 || (tile + 1) * kWideKeys > query_offset + cta_first + 1)) ||
    \\            (ranged && (tile * kWideKeys < inner_first || (tile + 1) * kWideKeys > inner_end));
    \\        float next_upper = max_upper, next_lower = max_lower;
    \\#pragma unroll
    \\        for (unsigned j = 0; j < kWideKeys / 8; ++j) {
    \\            const unsigned key = tile * kWideKeys + j * 8 + 2 * t;
    \\            if (masked) {
    \\                if (!visible(key, keys, position_upper, last_upper, window, causal) || key < first_upper || key >= end_upper) score[j][0] = -INFINITY;
    \\                if (!visible(key + 1, keys, position_upper, last_upper, window, causal) || (key + 1) < first_upper || (key + 1) >= end_upper) score[j][1] = -INFINITY;
    \\                if (!visible(key, keys, position_lower, last_lower, window, causal) || key < first_lower || key >= end_lower) score[j][2] = -INFINITY;
    \\                if (!visible(key + 1, keys, position_lower, last_lower, window, causal) || (key + 1) < first_lower || (key + 1) >= end_lower) score[j][3] = -INFINITY;
    \\            }
    \\            next_upper = fmaxf(next_upper, fmaxf(score[j][0], score[j][1]));
    \\            next_lower = fmaxf(next_lower, fmaxf(score[j][2], score[j][3]));
    \\        }
    \\        next_upper = fmaxf(next_upper, __shfl_xor_sync(0xffffffffu, next_upper, 1));
    \\        next_upper = fmaxf(next_upper, __shfl_xor_sync(0xffffffffu, next_upper, 2));
    \\        next_lower = fmaxf(next_lower, __shfl_xor_sync(0xffffffffu, next_lower, 1));
    \\        next_lower = fmaxf(next_lower, __shfl_xor_sync(0xffffffffu, next_lower, 2));
    \\        const float alpha_upper = exp2f((max_upper - shift(next_upper)) * log2_scale);
    \\        const float alpha_lower = exp2f((max_lower - shift(next_lower)) * log2_scale);
    \\        max_upper = next_upper;
    \\        max_lower = next_lower;
    \\        next_upper = shift(next_upper);
    \\        next_lower = shift(next_lower);
    \\        float tile_upper = 0.0f, tile_lower = 0.0f;
    \\        unsigned probability[4];
    \\#pragma unroll
    \\        for (unsigned j = 0; j < kWideKeys / 8; ++j) {
    \\            const float p0 = exp2f((score[j][0] - next_upper) * log2_scale), p1 = exp2f((score[j][1] - next_upper) * log2_scale);
    \\            const float p2 = exp2f((score[j][2] - next_lower) * log2_scale), p3 = exp2f((score[j][3] - next_lower) * log2_scale);
    \\            tile_upper += p0 + p1;
    \\            tile_lower += p2 + p3;
    \\            probability[j * 2] = pack_half2(p0, p1);
    \\            probability[j * 2 + 1] = pack_half2(p2, p3);
    \\        }
    \\        sum_upper = sum_upper * alpha_upper + tile_upper;
    \\        sum_lower = sum_lower * alpha_lower + tile_lower;
    \\        // Rescaling by exactly one changes nothing.
    \\        if (!__all_sync(0xffffffffu, alpha_upper == 1.0f && alpha_lower == 1.0f)) {
    \\#pragma unroll
    \\            for (unsigned j = 0; j < kWideQuarter / 8; ++j) {
    \\                acc[j][0] *= alpha_upper;
    \\                acc[j][1] *= alpha_upper;
    \\                acc[j][2] *= alpha_lower;
    \\                acc[j][3] *= alpha_lower;
    \\            }
    \\        }
    \\        const unsigned matrix_row = lane & 7u, matrix = lane >> 3u;
    \\#pragma unroll
    \\        for (unsigned j = 0; j < kWideQuarter / 16; ++j) {
    \\            const half* source = value_tile + (matrix_row + (matrix & 1u) * 8) * kWidePitch + base + j * 16 + (matrix >> 1u) * 8;
    \\            unsigned b0, b1, b2, b3;
    \\            asm volatile("ldmatrix.sync.aligned.m8n8.x4.trans.shared.b16 {%0,%1,%2,%3}, [%4];\n"
    \\                         : "=r"(b0), "=r"(b1), "=r"(b2), "=r"(b3)
    \\                         : "r"((unsigned)__cvta_generic_to_shared(source)));
    \\            mma_f16_f32(acc[2 * j], probability, b0, b1);
    \\            mma_f16_f32(acc[2 * j + 1], probability, b2, b3);
    \\        }
    \\    }
    \\    sum_upper += __shfl_xor_sync(0xffffffffu, sum_upper, 1);
    \\    sum_upper += __shfl_xor_sync(0xffffffffu, sum_upper, 2);
    \\    sum_lower += __shfl_xor_sync(0xffffffffu, sum_lower, 1);
    \\    sum_lower += __shfl_xor_sync(0xffffffffu, sum_lower, 2);
    \\    const bool upper_valid = pair0 + g < pairs, lower_valid = pair0 + g + 8 < pairs;
    \\#pragma unroll
    \\    for (unsigned j = 0; j < kWideQuarter / 8; ++j) {
    \\        const unsigned column = base + j * 8 + 2 * t;
    \\        if (upper_valid) store_pair(out + q_upper + column, acc[j][0] / sum_upper, acc[j][1] / sum_upper);
    \\        if (lower_valid) store_pair(out + q_lower + column, acc[j][2] / sum_lower, acc[j][3] / sum_lower);
    \\    }
    \\}
    \\
    \\extern "C" __global__ void __launch_bounds__(256, 1) antfly_unmasked_gqa_flash_hd512_f16kv_f32(
    \\    float* out, const float* q, const half* k, const half* v, const unsigned* table, unsigned capacity, unsigned rows, unsigned keys, unsigned heads, unsigned kv_heads, float scale,
    \\    unsigned query_offset, unsigned window, unsigned causal, const unsigned* spans,
    \\    const half* k_prefix, const half* v_prefix, unsigned prefix, const unsigned* ranges) {
    \\    // Each mode is its own instantiation, so a call without a prefix or
    \\    // ranges runs exactly the code it ran before they existed.
    \\    if (causal) {
    \\        if (prefix != 0) flash_hd512<true, true, false>(out, q, k, v, table, capacity, rows, keys, heads, kv_heads, scale, query_offset, window, spans, k_prefix, v_prefix, prefix, ranges);
    \\        else flash_hd512<true, false, false>(out, q, k, v, table, capacity, rows, keys, heads, kv_heads, scale, query_offset, window, spans, k_prefix, v_prefix, prefix, ranges);
    \\    } else if (ranges != nullptr) {
    \\        if (prefix != 0) flash_hd512<false, true, true>(out, q, k, v, table, capacity, rows, keys, heads, kv_heads, scale, query_offset, window, spans, k_prefix, v_prefix, prefix, ranges);
    \\        else flash_hd512<false, false, true>(out, q, k, v, table, capacity, rows, keys, heads, kv_heads, scale, query_offset, window, spans, k_prefix, v_prefix, prefix, ranges);
    \\    } else {
    \\        if (prefix != 0) flash_hd512<false, true, false>(out, q, k, v, table, capacity, rows, keys, heads, kv_heads, scale, query_offset, window, spans, k_prefix, v_prefix, prefix, ranges);
    \\        else flash_hd512<false, false, false>(out, q, k, v, table, capacity, rows, keys, heads, kv_heads, scale, query_offset, window, spans, k_prefix, v_prefix, prefix, ranges);
    \\    }
    \\}
    \\
    \\// native-program:entry antfly_head_major_f32_to_token_f16
    \\// Head-major F32 rows [kv_heads][rows][width] to token-major F16 rows of
    \\// `kv_heads * width`, starting at token row `first`: one pass where a
    \\// concatenation, a transpose and a conversion would take three. A thread
    \\// converts eight values with round-to-nearest-even.
    \\extern "C" __global__ void __launch_bounds__(256) antfly_head_major_f32_to_token_f16(
    \\    half* dst, const float* src, unsigned rows, unsigned kv_heads, unsigned width, unsigned first) {
    \\    const unsigned head = blockIdx.y;
    \\    const size_t piece = (size_t)blockIdx.x * blockDim.x + threadIdx.x, pieces = (size_t)rows * width / 8;
    \\    if (piece >= pieces) return;
    \\    const size_t row = piece * 8 / width, column = piece * 8 % width;
    \\    const float4* source = reinterpret_cast<const float4*>(src + ((size_t)head * rows + row) * width + column);
    \\    const float4 low = source[0], high = source[1];
    \\    uint4 packed;
    \\    packed.x = pack_half2(low.x, low.y);
    \\    packed.y = pack_half2(low.z, low.w);
    \\    packed.z = pack_half2(high.x, high.y);
    \\    packed.w = pack_half2(high.z, high.w);
    \\    *reinterpret_cast<uint4*>(dst + ((first + row) * kv_heads + head) * width + column) = packed;
    \\}
    \\
    \\// native-program:entry antfly_unmasked_gqa_flash_hd256_f16qkv_bf16
    \\// Width 256 over compact ranged rows with F16 queries (rows a head
    \\// preparation already rounded to F16) and a BF16 output for the
    \\// projection that reads it. The schedule and arithmetic are those of the
    \\// ranged form of `antfly_unmasked_gqa_flash_hd256_f16kv_f32`: the query
    \\// bits the MMA sees are the same when the F32 queries round to these F16
    \\// rows, and the output is that entry's F32 values rounded once to BF16.
    \\// Only the ranged, unprefixed form: `ranges` must be set.
    \\extern "C" __global__ void __launch_bounds__(256, 1) antfly_unmasked_gqa_flash_hd256_f16qkv_bf16(
    \\    __nv_bfloat16* out, const half* q, const half* k, const half* v, unsigned rows, unsigned keys, unsigned heads, unsigned kv_heads, float scale,
    \\    const unsigned* ranges) {
    \\    flash_hd256<false, false, true, half, __nv_bfloat16>(out, q, k, v, nullptr, keys, rows, keys, heads, kv_heads, scale, 0u, 0u, nullptr, nullptr, nullptr, 0u, ranges);
    \\}
    \\
    \\// native-program:entry antfly_unmasked_gqa_flash_hd512_f16qkv_bf16
    \\// Width 512, as the width 256 entry above: the ranged form of
    \\// `antfly_unmasked_gqa_flash_hd512_f16kv_f32` with F16 queries and a BF16
    \\// output.
    \\extern "C" __global__ void __launch_bounds__(256, 1) antfly_unmasked_gqa_flash_hd512_f16qkv_bf16(
    \\    __nv_bfloat16* out, const half* q, const half* k, const half* v, unsigned rows, unsigned keys, unsigned heads, unsigned kv_heads, float scale,
    \\    const unsigned* ranges) {
    \\    flash_hd512<false, false, true, half, __nv_bfloat16>(out, q, k, v, nullptr, keys, rows, keys, heads, kv_heads, scale, 0u, 0u, nullptr, nullptr, nullptr, 0u, ranges);
    \\}
    \\
    \\// native-program:entry antfly_unmasked_gqa_flash_hd512_r64_f16kv_f32
    \\// `antfly_unmasked_gqa_flash_hd512_f16kv_f32` with 64 rows a CTA (sixteen
    \\// warps, four groups of 16 rows): each staged key and value tile serves
    \\// twice the rows. Every row's result is bit-identical to the 32-row entry.
    \\extern "C" __global__ void __launch_bounds__(512, 1) antfly_unmasked_gqa_flash_hd512_r64_f16kv_f32(
    \\    float* out, const float* q, const half* k, const half* v, const unsigned* table, unsigned capacity, unsigned rows, unsigned keys, unsigned heads, unsigned kv_heads, float scale,
    \\    unsigned query_offset, unsigned window, unsigned causal, const unsigned* spans,
    \\    const half* k_prefix, const half* v_prefix, unsigned prefix, const unsigned* ranges) {
    \\    if (causal) {
    \\        if (prefix != 0) flash_hd512<true, true, false, float, float, 64>(out, q, k, v, table, capacity, rows, keys, heads, kv_heads, scale, query_offset, window, spans, k_prefix, v_prefix, prefix, ranges);
    \\        else flash_hd512<true, false, false, float, float, 64>(out, q, k, v, table, capacity, rows, keys, heads, kv_heads, scale, query_offset, window, spans, k_prefix, v_prefix, prefix, ranges);
    \\    } else if (ranges != nullptr) {
    \\        if (prefix != 0) flash_hd512<false, true, true, float, float, 64>(out, q, k, v, table, capacity, rows, keys, heads, kv_heads, scale, query_offset, window, spans, k_prefix, v_prefix, prefix, ranges);
    \\        else flash_hd512<false, false, true, float, float, 64>(out, q, k, v, table, capacity, rows, keys, heads, kv_heads, scale, query_offset, window, spans, k_prefix, v_prefix, prefix, ranges);
    \\    } else {
    \\        if (prefix != 0) flash_hd512<false, true, false, float, float, 64>(out, q, k, v, table, capacity, rows, keys, heads, kv_heads, scale, query_offset, window, spans, k_prefix, v_prefix, prefix, ranges);
    \\        else flash_hd512<false, false, false, float, float, 64>(out, q, k, v, table, capacity, rows, keys, heads, kv_heads, scale, query_offset, window, spans, k_prefix, v_prefix, prefix, ranges);
    \\    }
    \\}
    \\
;

const std = @import("std");

test "grouped flash attention source carries its six exports in order" {
    const names = [_][]const u8{ "antfly_unmasked_gqa_flash_hd256_f16kv_f32", "antfly_unmasked_gqa_flash_hd512_f16kv_f32", "antfly_head_major_f32_to_token_f16", "antfly_unmasked_gqa_flash_hd256_f16qkv_bf16", "antfly_unmasked_gqa_flash_hd512_f16qkv_bf16", "antfly_unmasked_gqa_flash_hd512_r64_f16kv_f32" };
    var cursor: usize = 0;
    for (names) |name| {
        cursor = (std.mem.indexOfPos(u8, cuda_source, cursor, "// native-program:entry ") orelse return error.MissingEntry) + "// native-program:entry ".len;
        try std.testing.expect(std.mem.startsWith(u8, cuda_source[cursor..], name));
        try std.testing.expect(std.mem.indexOfPos(u8, cuda_source, cursor, "extern \"C\" __global__ void __launch_bounds__(") != null);
    }
    try std.testing.expectEqual(names.len, std.mem.count(u8, cuda_source, "// native-program:entry "));
}

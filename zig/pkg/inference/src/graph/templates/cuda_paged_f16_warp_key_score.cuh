#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
template<unsigned Width>
__device__ __forceinline__ void antfly_paged_score_f16_warp_per_key(ANTFLY_GQA_SCORE_PARAMS) {
    if (decode_scalars) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }
    if (batch != 1 || q_seq_len != 1 || format != 2 ||
        query_position_offset < kv_position_offset || !kv_seq_len) return;

    const unsigned tiles_per_head = (score_capacity + 7) / 8;
    const unsigned head = blockIdx.x / tiles_per_head;
    const unsigned offset = (blockIdx.x % tiles_per_head) * 8 + threadIdx.x / 32;
    unsigned begin = 0, end = 0;
    ANTFLY_CAUSAL_KEY_WINDOW(const unsigned, query_position_offset, kv_seq_len,
        kv_position_offset, sliding_window, begin, end)
    if (offset >= end - begin || end - begin > score_capacity) return;
    const unsigned row = antfly_tq_physical_token(begin + offset, block_table,
        block_count, page_size_tokens, physical_token_capacity);
    if (row == 0xffffffffu) return;

    const unsigned lane = threadIdx.x % 32;
    const unsigned kv_head = head / (num_heads / num_kv_heads);
    const half* key = (const half*)(k + (size_t)row * key_row_bytes) + kv_head * Width;
    float partial = 0;
    // Match the original block-wide two-stage sum with one warp per key.
    #pragma unroll
    for (unsigned group = 0; group < Width / 32; ++group) {
        const unsigned i = group * 32 + lane;
        const float product = __fmul_rn(q[head * Width + i], __half2float(key[i]));
        const float sum = __shfl_sync(0xffffffffu, antfly_device_warp_reduce_sum_f32(product), 0);
        if (lane == group) partial = sum;
    }
    const float dot = antfly_device_warp_reduce_sum_f32(partial);
    // The baseline uses a device reciprocal square root of the runtime dimension.
    float scale;
    asm volatile("rsqrt.approx.f32 %0, %1;" : "=f"(scale) : "f"((float)head_dim));
    if (lane == 0) scores[(size_t)head * score_capacity + offset] = dot * scale;
}

extern "C" __global__ void antfly_paged_score_f16_hd256_warp_per_key(ANTFLY_GQA_SCORE_PARAMS) {
    antfly_paged_score_f16_warp_per_key<256>(ANTFLY_GQA_SCORE_ARGS);
}
extern "C" __global__ void antfly_paged_score_f16_hd512_warp_per_key(ANTFLY_GQA_SCORE_PARAMS) {
    antfly_paged_score_f16_warp_per_key<512>(ANTFLY_GQA_SCORE_ARGS);
}

template<unsigned Count, typename Element>
struct alignas(Count * sizeof(Element)) antfly_score_vector { Element data[Count]; };

// A lane owns a consecutive vector within a 32-column dot. Each warp covers
// all Width columns. The register and subwarp folds reproduce the two trees
// in antfly_paged_score_f16_warp_per_key, including each F32 rounding point.
template<unsigned Width, unsigned Heads, unsigned Vector>
__device__ __forceinline__ void antfly_score_f16_contiguous_vector(ANTFLY_GQA_SCORE_PARAMS) {
    if (decode_scalars) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }
    if (!kv_seq_len || query_position_offset < kv_position_offset) return;
    unsigned begin = 0, end = 0;
    ANTFLY_CAUSAL_KEY_WINDOW(const unsigned, query_position_offset, kv_seq_len,
        kv_position_offset, sliding_window, begin, end)

    constexpr unsigned groups = Width / 32;
    constexpr unsigned lanes = 32 / groups;
    constexpr unsigned vectors = groups / Vector;
    const unsigned tiles = (score_capacity + 7) / 8;
    const unsigned head = blockIdx.x / tiles * Heads;
    const unsigned offset = blockIdx.x % tiles * 8 + threadIdx.x / 32;
    if (end > physical_token_capacity || offset >= end - begin || end - begin > score_capacity) return;

    const unsigned lane = threadIdx.x % 32;
    const unsigned base = lane / lanes * 32 + lane % lanes * Vector;
    const unsigned kv_head = head / (num_heads / num_kv_heads);
    const half* key = (const half*)(k + size_t(offset + begin) * key_row_bytes) + kv_head * Width;
    float products[Heads][vectors][Vector];
    #pragma unroll
    for (unsigned a = 0; a < vectors; ++a) {
        const unsigned col = base + a * lanes * Vector;
        auto keys = *reinterpret_cast<const antfly_score_vector<Vector, half>*>(key + col);
        #pragma unroll
        for (unsigned h = 0; h < Heads; ++h) {
            auto queries = *reinterpret_cast<const antfly_score_vector<Vector, float>*>(q + (head + h) * Width + col);
            #pragma unroll
            for (unsigned v = 0; v < Vector; ++v)
                products[h][a][v] = __fmul_rn(queries.data[v], __half2float(keys.data[v]));
        }
    }
    #pragma unroll
    for (unsigned h = 0; h < Heads; ++h) {
        #pragma unroll
        for (unsigned step = vectors / 2; step; step /= 2) {
            #pragma unroll
            for (unsigned a = 0; a < step; ++a) {
                #pragma unroll
                for (unsigned v = 0; v < Vector; ++v)
                    products[h][a][v] = __fadd_rn(products[h][a][v], products[h][a + step][v]);
            }
        }
        #pragma unroll
        for (unsigned step = lanes / 2; step; step /= 2) {
            #pragma unroll
            for (unsigned v = 0; v < Vector; ++v) {
                float peer = __shfl_down_sync(0xffffffffu, products[h][0][v], step, lanes);
                products[h][0][v] = __fadd_rn(products[h][0][v], peer);
            }
        }
        #pragma unroll
        for (unsigned step = Vector / 2; step; step /= 2) {
            #pragma unroll
            for (unsigned v = 0; v < step; ++v)
                products[h][0][v] = __fadd_rn(products[h][0][v], products[h][0][v + step]);
        }
        float dot = products[h][0][0];
        #pragma unroll
        for (unsigned step = 16; step >= lanes; step /= 2)
            dot = __fadd_rn(dot, __shfl_down_sync(0xffffffffu, dot, step));
        float scale;
        asm volatile("rsqrt.approx.f32 %0, %1;" : "=f"(scale) : "f"((float)head_dim));
        if (!lane) scores[(head + h) * score_capacity + offset] = __fmul_rn(dot, scale);
    }
}

extern "C" __global__ void antfly_contiguous_score_f16_hd256_vec2(ANTFLY_GQA_SCORE_PARAMS) {
    antfly_score_f16_contiguous_vector<256, 1, 2>(ANTFLY_GQA_SCORE_ARGS);
}
extern "C" __global__ void antfly_contiguous_score_f16_hd512_pair_vec8(ANTFLY_GQA_SCORE_PARAMS) {
    antfly_score_f16_contiguous_vector<512, 2, 8>(ANTFLY_GQA_SCORE_ARGS);
}
#endif

#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
extern "C" __global__ void antfly_paged_value_f16_warp_prefix(ANTFLY_GQA_SCORE_CONSUMER_PARAMS) {
    if (decode_scalars) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }
    const unsigned columns = blockDim.x;
    const unsigned tiles = head_dim / columns;
    const unsigned head = blockIdx.x / tiles;
    const unsigned column = blockIdx.x % tiles * columns + threadIdx.x;
    const unsigned kv_head = head / (num_heads / num_kv_heads);
    const unsigned lane = threadIdx.x % 32;
    unsigned begin = 0, end = 0;
    if (kv_seq_len && query_position_offset >= kv_position_offset) {
        ANTFLY_CAUSAL_KEY_WINDOW(const unsigned, query_position_offset, kv_seq_len,
            kv_position_offset, sliding_window, begin, end)
    }
    if (end - begin > score_capacity) return;

    // Each warp owns 32 output columns. Compute coefficients for 32 keys in
    // parallel, then apply them in key order to preserve the online F32 sum.
    const float floor = -3.402823466e38f;
    float maximum = floor, denominator = 0, sum = 0;
    for (unsigned base = begin; base < end; base += 32) {
        const unsigned key = base + lane;
        const unsigned physical = key < end ? antfly_tq_physical_token(key,
            block_table, block_count, page_size_tokens, physical_token_capacity) : 0xffffffffu;
        const bool valid = physical != 0xffffffffu;
        const float score = valid ? scores[(size_t)head * score_capacity + key - begin] : floor;
        const float peak = antfly_gqa_warp_prefix_max(fmaxf(maximum, score));
        const float previous = __shfl_up_sync(0xffffffffu, peak, 1);
        const float alpha = valid ? expf((lane ? previous : maximum) - peak) : 1.0f;
        const float beta = valid ? expf(score - peak) : 0.0f;
        maximum = __shfl_sync(0xffffffffu, peak, 31);
        const unsigned count = min(32u, end - base);
        for (unsigned group = 0; group < count; group += 8) {
            float values[8], alphas[8], betas[8];
            #pragma unroll
            for (unsigned j = 0; j < 8; ++j) {
                const unsigned source = group + j;
                const unsigned row = __shfl_sync(0xffffffffu, physical, source);
                alphas[j] = __shfl_sync(0xffffffffu, alpha, source);
                betas[j] = __shfl_sync(0xffffffffu, beta, source);
                values[j] = row == 0xffffffffu ? 0.0f :
                    __half2float(((const half*)(v + (size_t)row * value_row_bytes))[kv_head * head_dim + column]);
            }
            #pragma unroll
            for (unsigned j = 0; j < 8; ++j) {
                if (group + j < count) {
                    sum = __fmaf_rn(betas[j], values[j], __fmul_rn(sum, alphas[j]));
                    denominator = __fmaf_rn(denominator, alphas[j], betas[j]);
                }
            }
        }
    }
    dst[head * head_dim + column] = denominator > 0 ? sum / denominator : 0;
}

// Both schedules prefetch 32 chronological F16 rows and preserve the same F32
// recurrence. The two-column schedule converts each pair at prefetch
// time. The four-column schedule retains the packed eight-byte load until use.
template<bool Rescale>
__device__ __forceinline__ void antfly_accumulate_value_pair(float2 value, float beta, float alpha, float* sum) {
    sum[0] = __fmaf_rn(beta, value.x, Rescale ? __fmul_rn(sum[0], alpha) : sum[0]);
    sum[1] = __fmaf_rn(beta, value.y, Rescale ? __fmul_rn(sum[1], alpha) : sum[1]);
}

template<unsigned Columns> struct antfly_contiguous_value_load;

template<> struct antfly_contiguous_value_load<2> {
    using Type = float2;
    __device__ static __forceinline__ Type read(const half* value, bool valid) {
        return valid ? __half22float2(*reinterpret_cast<const half2*>(value)) : make_float2(0, 0);
    }
    template<bool Rescale>
    __device__ static __forceinline__ void accumulate(Type value, float beta, float alpha, float* sum) {
        antfly_accumulate_value_pair<Rescale>(value, beta, alpha, sum);
    }
};

template<> struct antfly_contiguous_value_load<4> {
    struct alignas(8) Type { half2 low, high; };
    __device__ static __forceinline__ Type read(const half* value, bool valid) {
        return valid ? *reinterpret_cast<const Type*>(value) : Type{};
    }
    template<bool Rescale>
    __device__ static __forceinline__ void accumulate(Type value, float beta, float alpha, float* sum) {
        antfly_accumulate_value_pair<Rescale>(__half22float2(value.low), beta, alpha, sum);
        antfly_accumulate_value_pair<Rescale>(__half22float2(value.high), beta, alpha, sum + 2);
    }
};

// Full 32-key tiles can issue every value load unconditionally. The final
// partial tile masks each load and accumulation. Both apply keys in order.
template<unsigned Columns, bool Full>
__device__ __forceinline__ void antfly_value_contiguous_tile(
    unsigned begin, unsigned base, unsigned count, unsigned lane, const float* head_scores,
    const unsigned char* v, unsigned value_row_bytes, unsigned head_offset,
    float& maximum, float& denominator, float (&sum)[Columns]) {
    constexpr float floor = -3.402823466e+38f;
    const bool valid = Full || lane < count;
    const float score = valid ? head_scores[base + lane - begin] : floor;
    const bool raised = __any_sync(0xffffffffu, score > maximum);
    if (!raised && isfinite(maximum)) {
        const float beta = valid ? expf(score - maximum) : 0.0f;
        typename antfly_contiguous_value_load<Columns>::Type values[32];
        float betas[32];
        #pragma unroll
        for (unsigned j = 0; j < 32; ++j) {
            betas[j] = __shfl_sync(0xffffffffu, beta, j);
            const half* value = reinterpret_cast<const half*>(v + size_t(base + j) * value_row_bytes) + head_offset;
            values[j] = antfly_contiguous_value_load<Columns>::read(value, Full || j < count);
        }
        #pragma unroll
        for (unsigned j = 0; j < 32; ++j) {
            if (Full || j < count) {
                antfly_contiguous_value_load<Columns>::template accumulate<false>(values[j], betas[j], 1.0f, sum);
                denominator = __fadd_rn(denominator, betas[j]);
            }
        }
    } else {
        const float peak = antfly_gqa_warp_prefix_max(fmaxf(maximum, score));
        const float previous = __shfl_up_sync(0xffffffffu, peak, 1);
        const float alpha = valid ? expf((lane ? previous : maximum) - peak) : 1.0f;
        const float beta = valid ? expf(score - peak) : 0.0f;
        maximum = __shfl_sync(0xffffffffu, peak, 31);
        typename antfly_contiguous_value_load<Columns>::Type values[32];
        float alphas[32], betas[32];
        #pragma unroll
        for (unsigned j = 0; j < 32; ++j) {
            alphas[j] = __shfl_sync(0xffffffffu, alpha, j);
            betas[j] = __shfl_sync(0xffffffffu, beta, j);
            const half* value = reinterpret_cast<const half*>(v + size_t(base + j) * value_row_bytes) + head_offset;
            values[j] = antfly_contiguous_value_load<Columns>::read(value, Full || j < count);
        }
        #pragma unroll
        for (unsigned j = 0; j < 32; ++j) {
            if (Full || j < count) {
                antfly_contiguous_value_load<Columns>::template accumulate<true>(values[j], betas[j], alphas[j], sum);
                denominator = __fmaf_rn(denominator, alphas[j], betas[j]);
            }
        }
    }
}

template<unsigned Columns, bool SeparateFullTiles = false>
__device__ __forceinline__ void antfly_value_contiguous_prefetch32_warp_prefix(ANTFLY_GQA_SCORE_CONSUMER_PARAMS) {
    if (decode_scalars) {
        ANTFLY_DECODE_REPLAY_TOTAL(decode_scalars)
    }
    const unsigned columns = Columns * blockDim.x;
    if (head_dim % columns || block_count != 0 || (value_row_bytes & 7u) != 0) return;
    const unsigned tiles = head_dim / columns;
    const unsigned head = blockIdx.x / tiles;
    const unsigned column = blockIdx.x % tiles * columns + Columns * threadIdx.x;
    const unsigned kv_head = head / (num_heads / num_kv_heads);
    const unsigned lane = threadIdx.x % 32;
    unsigned begin = 0, end = 0;
    if (kv_seq_len && query_position_offset >= kv_position_offset) {
        ANTFLY_CAUSAL_KEY_WINDOW(const unsigned, query_position_offset, kv_seq_len,
            kv_position_offset, sliding_window, begin, end)
    }
    if (end - begin > score_capacity || end > physical_token_capacity) return;

    constexpr float floor = -3.402823466e+38f;
    float maximum = floor, denominator = 0;
    float sum[Columns] = {};
    const unsigned head_offset = kv_head * head_dim + column;
    const float* head_scores = scores + size_t(head) * score_capacity;
    unsigned base = begin;
    if constexpr (SeparateFullTiles) {
        for (; end - base >= 32; base += 32)
            antfly_value_contiguous_tile<Columns, true>(begin, base, 32, lane, head_scores, v,
                value_row_bytes, head_offset, maximum, denominator, sum);
    }
    for (; base < end; base += 32)
        antfly_value_contiguous_tile<Columns, false>(begin, base, min(32u, end - base), lane,
            head_scores, v, value_row_bytes, head_offset, maximum, denominator, sum);
    #pragma unroll
    for (unsigned i = 0; i < Columns; ++i)
        dst[head * head_dim + column + i] = denominator > 0 ? sum[i] / denominator : 0;
}

extern "C" __global__ void antfly_value_contiguous_f16_pair2_prefetch32_warp_prefix(ANTFLY_GQA_SCORE_CONSUMER_PARAMS) {
    antfly_value_contiguous_prefetch32_warp_prefix<2>(ANTFLY_GQA_SCORE_CONSUMER_ARGS);
}

extern "C" __global__ void antfly_value_contiguous_f16_cols4_prefetch32_warp_prefix(ANTFLY_GQA_SCORE_CONSUMER_PARAMS) {
    antfly_value_contiguous_prefetch32_warp_prefix<4>(ANTFLY_GQA_SCORE_CONSUMER_ARGS);
}
extern "C" __global__ void antfly_value_contiguous_f16_cols4_full_tiles_warp_prefix(ANTFLY_GQA_SCORE_CONSUMER_PARAMS) {
    antfly_value_contiguous_prefetch32_warp_prefix<4, true>(ANTFLY_GQA_SCORE_CONSUMER_ARGS);
}
#endif

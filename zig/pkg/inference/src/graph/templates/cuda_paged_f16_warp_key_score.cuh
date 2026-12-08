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
#endif

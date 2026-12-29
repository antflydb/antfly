// Default-off generated split-K online decode from graph/quant_kernel_compiler.zig.
// plan_id=cuda/attention/decode_1x/splitk-online/sm89/hd256/gqa8/split64/t128/page16/swa512/f32q-f16kv-f32o
// source_id=antfly_gqa_attention_decode_splitk_online_sm89_hd256_swa512_f16_f32_v1
// kernel_id=antfly_gqa_attention_decode_splitk_online_sm89_hd256_swa512_f16_f32_v1
// production_baseline=antfly_gqa_attention_decode_turboquant_fast_f32
// runtime_default_enabled=false
// exact_token_parity_qualified=false
#include "../../../../../../lib/tile/src/templates/cuda_attention_scalar_phases.cuh"

#define ANTFLY_SPLITK_ONLINE_NAMESPACE antfly_splitk_online_decode_sm89_hd256_swa512_f16_f32_v1
#define ANTFLY_SPLITK_ONLINE_KERNEL antfly_gqa_attention_decode_splitk_online_sm89_hd256_swa512_f16_f32_v1
#define ANTFLY_SPLITK_ONLINE_HEAD_DIM 256
#define ANTFLY_SPLITK_ONLINE_SLIDING_WINDOW 512
#define ANTFLY_SPLITK_ONLINE_MAX_VISIBLE_TOKENS 512
#include "../../../../../../lib/tile/src/templates/cuda_gqa_decode_splitk_online_sm89.cuh"
#undef ANTFLY_SPLITK_ONLINE_MAX_VISIBLE_TOKENS
#undef ANTFLY_SPLITK_ONLINE_SLIDING_WINDOW
#undef ANTFLY_SPLITK_ONLINE_HEAD_DIM
#undef ANTFLY_SPLITK_ONLINE_KERNEL
#undef ANTFLY_SPLITK_ONLINE_NAMESPACE

// Default-off generated Flash prefill from graph/quant_kernel_compiler.zig.
// plan_id=cuda/attention/prefill_flash/sm89/e4b/hd256/gqa8-kv2/page16/q2-8192-kv128k/swa512/f32q-f16kv-hmma
// source_id=antfly_gqa_attention_prefill_flash_sm89_e4b_hd256_swa512_f32_v1
// kernel_id=antfly_gqa_attention_prefill_flash_sm89_e4b_hd256_swa512_f32_v1
// production_baseline=antfly_gqa_attention_prefill_turboquant_fast_f32
// runtime_default_enabled=false
// exact_token_parity_qualified=false
#include "../../../../../../lib/tile/src/templates/cuda_attention_scalar_phases.cuh"

#define ANTFLY_FLASH_NAMESPACE antfly_flash_prefill_sm89_e4b_hd256_swa512_f32_v1
#define ANTFLY_FLASH_KERNEL antfly_gqa_attention_prefill_flash_sm89_e4b_hd256_swa512_f32_v1
#define ANTFLY_FLASH_QUERY_HEADS 8
#define ANTFLY_FLASH_KV_HEADS 2
#define ANTFLY_FLASH_HEAD_DIM 256
#define ANTFLY_FLASH_SLIDING_WINDOW 512
#include "../../../../../../lib/tile/src/templates/cuda_gqa_flash_prefill_f16_sm89.cuh"
#undef ANTFLY_FLASH_SLIDING_WINDOW
#undef ANTFLY_FLASH_QUERY_HEADS
#undef ANTFLY_FLASH_KV_HEADS
#undef ANTFLY_FLASH_HEAD_DIM
#undef ANTFLY_FLASH_KERNEL
#undef ANTFLY_FLASH_NAMESPACE

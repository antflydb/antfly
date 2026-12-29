// Production generated Flash prefill from graph/quant_kernel_compiler.zig.
// plan_id=cuda/attention/prefill_flash/sm89/hd256/gqa8/page16/q512-or-q3/swa512/f32q-f16kv-hmma
// source_id=antfly_gqa_attention_prefill_flash_sm89_hd256_swa512_f32_v1
// kernel_id=antfly_gqa_attention_prefill_flash_sm89_hd256_swa512_f32_v1
// production_baseline=antfly_gqa_attention_prefill_tiled_f16_warp_f32
// runtime_default_enabled=true
// exact_token_parity_qualified=true
// Default-on automatic SM89 selection; rollback: ANTFLY_INFERENCE_CUDA_GQA_PREFILL_PROFILE=off.
#include "../../../../../../lib/tile/src/templates/cuda_attention_scalar_phases.cuh"

#define ANTFLY_FLASH_NAMESPACE antfly_flash_prefill_sm89_hd256_swa512_f32_v1
#define ANTFLY_FLASH_KERNEL antfly_gqa_attention_prefill_flash_sm89_hd256_swa512_f32_v1
#define ANTFLY_FLASH_QUERY_HEADS 8
#define ANTFLY_FLASH_KV_HEADS 1
#define ANTFLY_FLASH_HEAD_DIM 256
#define ANTFLY_FLASH_SLIDING_WINDOW 512
#include "../../../../../../lib/tile/src/templates/cuda_gqa_flash_prefill_f16_sm89.cuh"
#undef ANTFLY_FLASH_SLIDING_WINDOW
#undef ANTFLY_FLASH_QUERY_HEADS
#undef ANTFLY_FLASH_KV_HEADS
#undef ANTFLY_FLASH_HEAD_DIM
#undef ANTFLY_FLASH_KERNEL
#undef ANTFLY_FLASH_NAMESPACE

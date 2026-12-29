// Default-off generated Flash prefill from graph/quant_kernel_compiler.zig.
// plan_id=cuda/attention/prefill_flash/sm121/hd512/gqa16-kv2/page16/q2-2048-kv4k/swa0/f32q-f16kv-hmma
// source_id=antfly_gqa_attention_prefill_flash_sm121_q16_kv2_hd512_global_f32_v1
// kernel_id=antfly_gqa_attention_prefill_flash_sm121_q16_kv2_hd512_global_f32_v1
// production_baseline=antfly_gqa_attention_prefill_turboquant_fast_f32
// runtime_default_enabled=false
// exact_token_parity_qualified=false
#include "../../../../../../lib/tile/src/templates/cuda_attention_scalar_phases.cuh"

#if defined(__CUDA_ARCH__) && (__CUDA_ARCH__ == 1200 || __CUDA_ARCH__ == 1210)
#define ANTFLY_FLASH_NAMESPACE antfly_flash_prefill_sm121_q16_kv2_hd512_global_f32_v1
#define ANTFLY_FLASH_KERNEL antfly_gqa_attention_prefill_flash_sm121_q16_kv2_hd512_global_f32_v1
#define ANTFLY_FLASH_QUERY_HEADS 16
#define ANTFLY_FLASH_KV_HEADS 2
#define ANTFLY_FLASH_HEAD_DIM 512
#define ANTFLY_FLASH_SLIDING_WINDOW 0
#include "../../../../../../lib/tile/src/templates/cuda_gqa_flash_prefill_f16_sm89.cuh"
#undef ANTFLY_FLASH_SLIDING_WINDOW
#undef ANTFLY_FLASH_QUERY_HEADS
#undef ANTFLY_FLASH_KV_HEADS
#undef ANTFLY_FLASH_HEAD_DIM
#undef ANTFLY_FLASH_KERNEL
#undef ANTFLY_FLASH_NAMESPACE
#endif

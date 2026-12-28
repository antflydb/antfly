#!/usr/bin/env bash
# Copyright 2026 Antfly, Inc.
# SPDX-License-Identifier: Apache-2.0
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set -euo pipefail

usage() {
  printf 'usage: %s [--check|--write|--check-source-policy] [--portable|--fatbin|--sm89|--all]\n' "$0"
  printf 'Set NVCC to CUDA 13.2.86. For --all or --sm89, set GLINER_NVCC to CUDA 13.2.78.\n'
  printf 'Fatbin uses fast compression (format floor CUDA 12.4); deployment requires CUDA 13 native / 13.2 PTX driver support.\n'
}

mode="check"
artifact_mode="all"
source_policy_only="false"
while [ $# -gt 0 ]; do
  case "$1" in
    --help|-h)
      usage
      exit 0
      ;;
    --check)
      mode="check"
      ;;
    --check-source-policy)
      source_policy_only="true"
      ;;
    --write)
      mode="write"
      ;;
    --portable)
      artifact_mode="portable"
      ;;
    --fatbin)
      artifact_mode="fatbin"
      ;;
    --sm89)
      artifact_mode="sm89"
      ;;
    --all)
      artifact_mode="all"
      ;;
    *)
      usage
      exit 2
      ;;
  esac
  shift
done

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
pkg_dir="$(cd "$script_dir/.." && pwd)"
repo_dir="$(cd "$pkg_dir/../../.." && pwd)"
artifact_src_dir="$pkg_dir/src/ops/cuda/artifacts"
dev_generated_src_dir="$pkg_dir/src/ops/cuda/generated"
src="$pkg_dir/src/ops/cuda/artifacts/inference_cuda_kernels.cu"
ptx_dst="$pkg_dir/src/ops/cuda/artifacts/inference_cuda_kernels.ptx"
fatbin_dst="$pkg_dir/src/ops/cuda/artifacts/inference_cuda_kernels.fatbin"
sm89_dst="$pkg_dir/src/ops/cuda/artifacts/inference_cuda_kernels_sm89.cubin"

check_source_policy() {
  if [ ! -f "$src" ]; then
    printf 'error: CUDA artifact source does not exist: %s\n' "$src" >&2
    exit 1
  fi

  case "$src" in
    "$artifact_src_dir"/*) ;;
    *)
      printf 'error: CUDA artifact source must live under %s\n' "$artifact_src_dir" >&2
      printf 'found: %s\n' "$src" >&2
      exit 1
      ;;
  esac

  case "$src" in
    "$dev_generated_src_dir"/*)
      printf 'error: standalone dev-generated CUDA files are not direct artifact inputs: %s\n' "$src" >&2
      exit 1
      ;;
  esac

  if grep -Eq '^[[:space:]]*#include[[:space:]]*[<"][^">]*generated/' "$src"; then
    printf 'error: CUDA artifact source must not directly include standalone generated kernels\n' >&2
    exit 1
  fi

  # Benchmark-qualified generated kernels live in the canonical section.
  # Dev-only runtime-wired candidates are permitted only in the compiler-owned
  # marker region; standalone generated files must never be copied wholesale.
  if grep -Eq 'Dev-only generated .*candidate from graph/quant_kernel_compiler\.zig|^[[:space:]]*//[[:space:]]*production_enabled=false' "$src"; then
    printf 'error: standalone dev-only source was copied into the CUDA artifact bundle; use the compiler-managed runtime region\n' >&2
    exit 1
  fi

  local runtime_dev_begin='// quant-kernel-codegen:begin generated CUDA runtime-wired dev matmul candidates (do not edit; run: zig build quant-kernel-codegen -- --write)'
  local runtime_dev_end='// quant-kernel-codegen:end generated CUDA runtime-wired dev matmul candidates'
  local runtime_dev_begin_count runtime_dev_end_count runtime_dev_candidate_count
  runtime_dev_begin_count=$(grep -Fxc "$runtime_dev_begin" "$src" || true)
  runtime_dev_end_count=$(grep -Fxc "$runtime_dev_end" "$src" || true)
  runtime_dev_candidate_count=$(grep -Fc '// Opt-in runtime-wired generated CUDA matmul candidate from graph/quant_kernel_compiler.zig.' "$src" || true)
  if [ "$runtime_dev_begin_count" -ne 1 ] || [ "$runtime_dev_end_count" -ne 1 ]; then
    printf 'error: CUDA artifact source must contain one compiler-managed runtime-wired candidate region (found begin=%s end=%s)\n' \
      "$runtime_dev_begin_count" "$runtime_dev_end_count" >&2
    exit 1
  fi

  CUDA_RUNTIME_WIRED_DEV_CANDIDATE_COUNT="$runtime_dev_candidate_count"
}

check_source_policy
if [ "$source_policy_only" = "true" ]; then
  python3 "$script_dir/regen-gliner25-fast-f32.py" --check-source-policy
  python3 "$script_dir/regen-gliner25-bf16.py" --check-source-policy
fi
if [ "$source_policy_only" = "true" ]; then
  printf 'CUDA artifact source policy passes: %s (%s compiler-managed dev-only runtime-wired candidates included)\n' \
    "$src" "$CUDA_RUNTIME_WIRED_DEV_CANDIDATE_COUNT"
  exit 0
fi

# Artifact freshness is meaningful only after the compiler-owned source and
# manifest regions are current. Fail before invoking nvcc so --check cannot
# bless stale CUDA source and --write cannot publish artifacts from it. Source
# regeneration remains a separate, explicit review step:
#   zig build quant-kernel-codegen -- --write
if [ -n "${ZIG_BIN:-}" ]; then
  zig_bin="$ZIG_BIN"
elif [ -n "${ANTFLY_ZIG:-}" ]; then
  zig_bin="$ANTFLY_ZIG"
elif [ -n "${ZIG:-}" ]; then
  zig_bin="$ZIG"
elif [ -x "$repo_dir/.tools/zig-x86_64-linux-0.17.0/zig" ]; then
  zig_bin="$repo_dir/.tools/zig-x86_64-linux-0.17.0/zig"
elif command -v zig >/dev/null 2>&1; then
  zig_bin="$(command -v zig)"
else
  zig_bin="zig"
fi
if [ ! -x "$zig_bin" ]; then
  printf 'error: Zig compiler is not executable: %s\n' "$zig_bin" >&2
  printf 'set ZIG_BIN, ANTFLY_ZIG, or ZIG to the pinned compiler path\n' >&2
  exit 1
fi
(
  cd "$pkg_dir"
  "$zig_bin" build quant-kernel-codegen tile-kernel-codegen -- --check
)

cuda_home="${CUDA_HOME:-}"

if [ -n "${NVCC:-}" ]; then
  nvcc="$NVCC"
elif [ -n "$cuda_home" ] && [ -x "$cuda_home/bin/nvcc" ]; then
  nvcc="$cuda_home/bin/nvcc"
elif [ -x /usr/local/cuda-13.2/bin/nvcc ]; then
  nvcc="/usr/local/cuda-13.2/bin/nvcc"
else
  nvcc="$(command -v nvcc || true)"
fi

if [ -z "$nvcc" ]; then
  printf 'error: nvcc not found. Set CUDA_HOME or NVCC to the CUDA 13.2.86 toolkit.\n' >&2
  exit 1
fi

version="$("$nvcc" --version)"
case "$version" in
  *"release 13.2, V13.2.86"*) ;;
  *)
    printf 'error: expected CUDA toolkit 13.2.86 for canonical artifact regeneration.\n' >&2
    printf '%s\n' "$version" >&2
    exit 1
    ;;
esac

# The checked-in GLiNER cubins use a different pinned toolkit. Check it
# before generating or publishing any artifact in an aggregate run.
if [ "$artifact_mode" = "all" ] || [ "$artifact_mode" = "sm89" ]; then
  gliner_nvcc="$(command -v "${GLINER_NVCC:-}" 2>/dev/null || true)"
  if [ -z "$gliner_nvcc" ]; then
    printf 'error: set GLINER_NVCC to the CUDA 13.2.78 nvcc for the GLiNER cubins.\n' >&2
    exit 1
  fi
  gliner_version="$("$gliner_nvcc" --version)"
  case "$gliner_version" in
    *"release 13.2, V13.2.78"*) ;;
    *)
      printf 'error: expected GLINER_NVCC from CUDA 13.2.78.\n%s\n' "$gliner_version" >&2
      exit 1
      ;;
  esac
fi

cuobjdump=""
if [ -n "${CUOBJDUMP:-}" ]; then
  cuobjdump="$CUOBJDUMP"
elif [ -n "$cuda_home" ] && [ -x "$cuda_home/bin/cuobjdump" ]; then
  cuobjdump="$cuda_home/bin/cuobjdump"
elif [ -x /usr/local/cuda-13.2/bin/cuobjdump ]; then
  cuobjdump="/usr/local/cuda-13.2/bin/cuobjdump"
else
  cuobjdump="$(command -v cuobjdump || true)"
fi

scratch_root="$repo_dir/.zig-cache/cuda-artifacts"
mkdir -p "$scratch_root"
tmp_root="$(mktemp -d "$scratch_root/profile.XXXXXX")"
export TMPDIR="$tmp_root"
tmp_ptx="$tmp_root/kernels.ptx"
tmp_fatbin="$tmp_root/kernels.fatbin"
tmp_sm89="$tmp_root/kernels.sm89.cubin"
trap 'rm -rf "$tmp_root"' EXIT

required_symbols=(
  antfly_cross_split_hd64_f32
  antfly_cross_split_hd64_f16
  antfly_cross_split_hd64_merge_f32
  antfly_linear_f16_rowpair_f32
  antfly_linear_f16_rowpair_gelu_f32
  antfly_linear_f16_rowpair_qkv_f32
  antfly_add_bias_gelu_rows_f32
  antfly_add_layer_norm_sum_f32
  antfly_im2col_nct_k3_s1_p1_f32
  antfly_im2col_ntc_k3_s1_p1_f32
  antfly_im2col_nct_k3_s2_p1_f32
  antfly_im2col_ntc_k3_s2_p1_f32
  antfly_gemma4_vision_norm_rope_f32
  antfly_attention_register_tiles_f16_d64
  antfly_linear_gemma4_q4_0_bf16_raw
  antfly_audio_logmel_f32
  antfly_audio_fft512_f32
  antfly_audio_conv_tiled_f32
  antfly_audio_conv_bf16_wmma
  antfly_audio_frontend_f32
  antfly_embedding_gemma2_split_columns_bf16
  antfly_embedding_gemma2_vision_rope_pack_bf16
  antfly_spatial_pool_gemm_f32_bf16_phases
  antfly_embedding_gemma2_spatial_pool_f32
  antfly_embedding_gemma2_packed_heads_bf16
  antfly_embedding_gemma2_packed_gelu_bf16
  antfly_embedding_gemma2_audio_segment_conv_f32
  antfly_embedding_gemma2_native_vision_bf16
  antfly_embedding_gemma2_norm_residual_bf16
  antfly_embedding_gemma2_lookup_bf16
  antfly_embedding_gemma2_pillow_horizontal_rgb8
  antfly_embedding_gemma2_pillow_vertical_patches_f32
  antfly_gemma4_audio_local_attention_f32
  antfly_local_relative_attention_independent_f32
  antfly_local_relative_source_pack_f32
  antfly_local_relative_source_softmax_f32
  antfly_local_relative_source_publish_bf16_values_f32
  antfly_gemma4_audio_clamp_f32
  antfly_gemma4_audio_glu_rows_f32
  antfly_causal_depthwise_f32
  antfly_embedding_gemma2_rms_norm_bf16
  antfly_embedding_gemma2_training_rms_norm_bf16
  antfly_rms_contiguous_source_bf16
  antfly_rms_contiguous_source_bf16_values_f32
  antfly_round_bf16_f32
  antfly_source_pack_bf16_kernel
  antfly_pack_batched_bf16_matrices
  antfly_source_widen_bf16
  antfly_source_softplus_bf16_values_f32_kernel
  antfly_layer_norm_source_bf16_values_f32_kernel
  antfly_rms_channel_source_bf16_values_f32_kernel
  antfly_rms_channel_source_finish_bf16_values_f32_kernel
  antfly_source_sinusoidal_bf16_values_f32_kernel
  antfly_source_clamp_bf16_values_f32_kernel
  antfly_embedding_gemma2_rms_norm_input_vjp_f32
  antfly_embedding_gemma2_training_rms_norm_input_vjp_f32
  antfly_embedding_gemma2_training_pack_bhsd_bf16
  antfly_embedding_gemma2_training_unpack_bhsd_bf16
  antfly_embedding_gemma2_rope_bf16
  antfly_embedding_gemma2_rope_vjp_f32
  antfly_embedding_gemma2_training_rope_bf16
  antfly_embedding_gemma2_training_rope_vjp_f32
  antfly_embedding_gemma2_attention_bf16
  antfly_embedding_gemma2_attention_local_flash_bf16
  antfly_attention_split_merge_bf16
  antfly_attention_efficient_bf16_hd256
  antfly_embedding_gemma2_attention_softmax_bf16
  antfly_score_softmax_rows_keys_legacy_bf16_warp256
  antfly_score_softmax_prefix_bf16_warp256
  antfly_embedding_gemma2_attention_normalized_softmax_bf16
  antfly_embedding_gemma2_matmul_bf16
  antfly_embedding_gemma2_gelu_mul_bf16
  antfly_embedding_gemma2_gelu_mul_vjp_f32
  antfly_embedding_gemma2_bf16_to_f32
  antfly_embedding_gemma2_f32_to_bf16
  antfly_embedding_gemma2_scale_bf16
  antfly_embedding_gemma2_scale_device_bf16
  antfly_embedding_gemma2_residual_bf16
  antfly_embedding_gemma2_residual_vjp_f32
  antfly_embedding_gemma2_contrastive_prob_f32
  antfly_embedding_gemma2_contrastive_query_vjp_f32
  antfly_embedding_gemma2_contrastive_candidate_vjp_f32
  antfly_embedding_gemma2_training_contrastive_ce_f32
  antfly_embedding_gemma2_training_softmax_f32
  antfly_embedding_gemma2_training_softmax_vjp_f32
  antfly_embedding_gemma2_mean_l2_f32
  antfly_embedding_gemma2_training_mean_l2_f32
  antfly_embedding_gemma2_mean_l2_vjp_f32
  antfly_prefix_l2_normalize_f32
  antfly_prefix_l2_accumulate_vjp_f32
  antfly_embedding_gemma2_mrl_normalize_f32
  antfly_embedding_gemma2_mrl_normalize_vjp_f32
  antfly_embedding_gemma2_pack_bshd_bf16_f32
  antfly_embedding_gemma2_pack_bshd_f32
  antfly_embedding_gemma2_unpack_bhsd_f32
  antfly_embedding_gemma2_unpack_bhsd_f32_bf16
  antfly_embedding_gemma2_scale_device_f32_bf16
  antfly_embedding_gemma2_accumulate_f32
  antfly_embedding_gemma2_accumulate_bf16_boundary_f32
  antfly_attention_window_rows_f32
  antfly_gliner_qkv_rope_f32
  antfly_attention_window_tiles_f16_d64
  antfly_attention_window_tiles_f16_m64_d64
  antfly_flash_attention_unmasked_f16_hd64_w8
  antfly_head_major_attention_f32
  antfly_attention_tiles_bf16_d72_token_major
  antfly_attention_tiles_bf16_d72_head_major
  antfly_gliner_boundary_attention_f32
  antfly_gliner25_attention_softmax_f32_v2
  antfly_gliner25_attention_pointer_views_f32_v1
  antfly_gliner25_attention_stage_bf16_v1
  antfly_gliner25_attention_pointer_views_bf16_v2
  antfly_gliner25_attention_softmax_bf16_v2
  antfly_gliner25_ffn_bias_gelu_bf16_v1
  antfly_gliner25_boundary_parallel_f32_v1
  antfly_gliner25_boundary_banded_f32_v1
  antfly_gliner25_norm_bf16_mirror_v1
  antfly_gliner_boundary_attention_tc_f16
  antfly_gliner_boundary_attention_tc_f16_m64
  antfly_gliner_boundary_attention_tc_f16_compact
  antfly_laya_packed_geglu_f32
  antfly_laya_action_features_f32
  antfly_fill_f32
  antfly_copy_f32
  antfly_copy_u8
  antfly_f32_to_bf16
  antfly_f32_to_f16
  antfly_bf16_to_f16_in_place
  antfly_f32_to_i32
  antfly_round_f32
  antfly_primitive_transpose_2d_f32
  antfly_primitive_gather_bf16_f32
  antfly_add_bias_relu_rows_f32
  antfly_add_weighted_scalars_f32
  antfly_linear_bf16_weight_f32_tiled
  antfly_linear_f16_weight_f32_tiled
  antfly_embedding_lookup_bf16_weight_f32
  antfly_embedding_lookup_f16_weight_f32
  antfly_embedding_lookup_i32_bf16_weight_f32
  antfly_embedding_lookup_i32_f16_weight_f32
  antfly_attention_dense_rows_f32_token_major
  antfly_attention_dense_rows_f32_head_major
  antfly_attention_dense_threads_f32_token_major
  antfly_attention_dense_threads_f32_head_major
  antfly_qwen3vl_vision_attention_tc_bf16_m32n16
  antfly_attention_exact_rows_f32_d64
  antfly_attention_exact_query_tile8_f32_d64
  antfly_attention_exact_query_tile16_f32_d64
  antfly_cross_attention_f32
  antfly_cross_attention_q1_f32
  antfly_token_to_nchw_f32
  antfly_nchw_to_token_f32
  antfly_pack_windows_f32
  antfly_unpad_windows_f32
  antfly_channel_scores_softmax_f32
  antfly_channel_apply_f32
  antfly_florence_vision_tail_sources_f32
  antfly_linear_q4_k_pair_bias_f32_tc_hmma
  antfly_deberta_attention_f32
  antfly_deberta_attention_fused_f32
  antfly_deberta_attention_tc_f16_m16n32
  antfly_deberta_attention_tc_f16_m32n16
  antfly_deberta_attention_backward_scores_f32
  antfly_deberta_attention_backward_f32
  antfly_training_accumulate_f32
  antfly_training_adamw_f32
  antfly_training_sum_squares_f32
  antfly_training_validate_f32
  antfly_training_validate_finish
  antfly_masked_bce_accumulate_f32
  antfly_masked_bce_finalize_f32
  antfly_masked_bce_backward_f32
  antfly_elementwise_broadcast_f32
  antfly_primitive_where_f32
  antfly_primitive_batched_dot_f32
  antfly_short_row_matmul_f32
  antfly_tiled_row_matmul_f32
  antfly_wide_tiled_row_matmul_f32
  antfly_attention_region_rows_f32_head_major
  antfly_attention_region_rows_f32_head_major_key_columns
  antfly_attention_score_softmax_f32_t32
  antfly_attention_score_softmax_f32_t1024
  antfly_primitive_reduce_f32
  antfly_primitive_broadcast_f32
  antfly_layer_norm_backward_f32
  antfly_primitive_softmax_f32
  antfly_selected_token_logprobs_f32
  antfly_gliner25_layer_norm_f32
  antfly_gliner25_softmax_f32
  antfly_primitive_gather_f32
  antfly_primitive_gather_f32_i32
  antfly_primitive_gather_f32_i64
  antfly_primitive_gather_bf16_f32_i32
  antfly_primitive_gather_bf16_f32_i64
  antfly_primitive_scatter_add_axis0_f32_i32
  antfly_primitive_scatter_add_axis0_f32_i64
  antfly_primitive_scatter_add_axis0_f32
  antfly_primitive_transpose_f32
  antfly_primitive_concat_f32
  antfly_primitive_slice_f32
  antfly_gliner_gather_concat_relu_f32
  antfly_gliner_gru_combine_f32
  antfly_concat_lastdim_f32
  antfly_take_rows_f32
  antfly_split_last_dim3_f32
  antfly_qwen3vl_mrope_f32
  antfly_rotary_axis_bf16_values_f32
  antfly_softmax_scores_bf16_prefix
  antfly_attention_bf16_bshd_native_masked_m32n16
  antfly_attention_bf16_bshd_prefix_rf_q64_k64_hd64
  antfly_rotary_pair_i32_bf16_source
  antfly_qwen3vl_vision_rope_f32
  antfly_rope_per_item_f32
  antfly_rope_decode_scalars_f32
  antfly_rope_scaled_decode_scalars_f32
  antfly_rms_norm_heads_rope_decode_scalars_f32
  antfly_activation_multiply_slice_last_dim_f32
  antfly_gqa_attention_decode_scalars_fast_f32
  antfly_gqa_attention_prefill_fast_f32
  antfly_gqa_attention_decode_scalars_f32
  antfly_gqa_attention_decode_scalars_hd256_f32_v1
  antfly_gqa_attention_decode_split_kv_hd256_f32_stage1_v1
  antfly_gqa_attention_decode_split_kv_hd256_f32_stage2_v1
  antfly_gqa_attention_decode_scalars_hd512_f32_v1
  antfly_gqa_attention_decode_split_kv_hd512_f32_stage1_v1
  antfly_gqa_attention_decode_split_kv_hd512_f32_stage2_v1
  antfly_gqa_attention_decode_scalars_split2_hd256_f32_v1
  antfly_gqa_attention_decode_split2_kv_hd256_f32_stage1_v1
  antfly_gqa_attention_decode_split2_kv_hd256_f32_stage2_v1
  antfly_gqa_attention_decode_scalars_split2_hd512_f32_v1
  antfly_gqa_attention_decode_split2_kv_hd512_f32_stage1_v1
  antfly_gqa_attention_decode_split2_kv_hd512_f32_stage2_v1
  antfly_gqa_attention_decode_scalars_split4_hd256_f32_v1
  antfly_gqa_attention_decode_split4_kv_hd256_f32_stage1_v1
  antfly_gqa_attention_decode_split4_kv_hd256_f32_stage2_v1
  antfly_gqa_attention_decode_scalars_split4_hd512_f32_v1
  antfly_gqa_attention_decode_split4_kv_hd512_f32_stage1_v1
  antfly_gqa_attention_decode_split4_kv_hd512_f32_stage2_v1
  antfly_gqa_attention_decode_turboquant_score_prework_hd256_f32_v1
  antfly_gqa_attention_decode_turboquant_score_prework_serial_hd256_f32_v1
  antfly_gqa_attention_decode_turboquant_score_prework_tiled64_hd256_f32_v1
  antfly_gqa_attention_decode_turboquant_score_prework_hd512_f32_v1
  antfly_gqa_attention_decode_turboquant_score_prework_serial_hd512_f32_v1
  antfly_gqa_attention_decode_turboquant_score_prework_tiled64_hd512_f32_v1
  antfly_gqa_attention_prefill_flash_sm89_hd256_swa512_f32_v1
  antfly_gqa_attention_prefill_flash_sm89_hd512_global_f32_v1
  antfly_gqa_attention_prefill_flash_sm89_e4b_hd256_swa512_f32_v1
  antfly_gqa_attention_prefill_flash_sm89_e4b_hd512_global_f32_v1
  antfly_gqa_repeat_prefill_exact_hd256_f32
  antfly_gqa_repeat_prefill_exact_hd512_f32
  antfly_gqa_repeat_split_scores_f32
  antfly_gqa_repeat_split_coefficients_f32
  antfly_gqa_repeat_split_values_f32
  antfly_gqa_attention_decode_splitk_online_sm89_hd256_swa512_f16_f32_v1
  antfly_gqa_attention_decode_splitk_online_sm89_hd512_global_f16_f32_v1
  antfly_kv_write_suffix_decode_scalars_f32
  antfly_gqa_attention_decode_turboquant_fast_f32
  antfly_gqa_attention_prefill_turboquant_fast_f32
  antfly_gqa_attention_prefill_turboquant_tiled_f32
  antfly_gqa_attention_prefill_turboquant_mma_f32
  antfly_gqa_attention_prefill_turbo3_mma_f32
  antfly_gqa_attention_prefill_turboquant_mma_m32_f32
  antfly_gqa_attention_prefill_turbo3_mma_m32_f32
  antfly_gqa_attention_prefill_tiled_f16_exact_f32
  antfly_gqa_attention_prefill_tiled_f16_warp_f32
  antfly_dequant_q4_0_bf16
  antfly_linear_q6_k_q8_1_f32_tile8_e4b
  antfly_gqa_attention_decode_turboquant_split_stage1_f32
  antfly_gqa_attention_decode_turbo3_split_stage1_f32
  antfly_gqa_attention_decode_f16_warp_stage1_f32
  antfly_gqa_attention_decode_f16_staged_group_stage1_f32
  antfly_gqa_attention_decode_turboquant_split_stage1_polar4_int8_identity_f32
  antfly_gqa_attention_decode_turboquant_split_stage2_f32
  antfly_gqa_attention_decode_turboquant_f32
  antfly_kv_write_suffix_turboquant_f32
  antfly_gemma4_mtp_preproject_f32
  antfly_cluster_screen_scores
  antfly_cluster_screen_scores_row
  antfly_cluster_screen_select
  antfly_cluster_screen_select_row
  antfly_cluster_screen_candidates
  antfly_cluster_screen_candidates_group
  antfly_cluster_screen_final
  antfly_cluster_screen_final_group
  antfly_probability_top8_f32_128
  antfly_gemma4_mtp_verify_commit_u32
  antfly_linear_q8_0_argmax_rows_stage1_tile4
  antfly_linear_q4_0_argmax_rows_stage1_tile4
  antfly_linear_q4_0_argmax_rows_stage1_tile16
  antfly_linear_q4_k_argmax_rows_stage1_tile4
  antfly_argmax_reduce_rows_pairs_f32
  antfly_linear_q8_0_f32_tile4_r2
  antfly_linear_q6_k_f32_tile4
  antfly_linear_q6_k_gated_down_f32_tile4
  antfly_linear_q8_0_bias_f32_tile4_r2
  antfly_linear_q8_0_bias_gelu_f32_tile4_r2
  antfly_linear_q8_0_bias_add_f32_tile4_r2
  antfly_linear_q8_0_f32_fast_r2c8
  antfly_linear_q8_0_bias_f32_fast_r2c8
  antfly_linear_q8_0_bias_gelu_f32_fast_r2c8
  antfly_linear_q8_0_bias_add_f32_fast_r2c8
  antfly_linear_q8_0_f32_fast_r4c4
  antfly_linear_q8_0_bias_f32_fast_r4c4
  antfly_linear_q8_0_bias_gelu_f32_fast_r4c4
  antfly_linear_q8_0_bias_add_f32_fast_r4c4
  antfly_linear_q8_0_f32_tc_hmma
  antfly_linear_q8_0_bias_f32_tc_hmma
  antfly_linear_q8_0_bias_gelu_f32_tc_hmma
  antfly_linear_q8_0_bias_add_f32_tc_hmma
  antfly_linear_q4_0_f32_tc_hmma
  antfly_linear_q4_0_f32_tc_hmma_bf16
  antfly_linear_q4_0_bf16_staged
  antfly_linear_q4_0_bf16_staged_64x64
  antfly_activation_multiply_fused_gate_up_f32
  antfly_rms_norm_add_weighted_embedding_i32_q6_k_f32
  antfly_rms_norm_f32_bf16
  antfly_rms_q8_1_2560_tile256
  antfly_gemma4_e4b_head_prefetch_l2
  antfly_gemma4_e4b_pair_prefetch_l2
  antfly_gemma4_e4b_down_prefetch_l2
  antfly_rms_add_q8_1_2560_tile256
  antfly_rms_add_scale_q8_1_2560_tile256
  antfly_rms_norm_add_f32_bf16
  antfly_linear_q4_0_gated_down_f32_tile4_w4
  antfly_linear_q4_0_activation_slice_last_dim_f32_tile4
  antfly_linear_q4_0_activation_slice_last_dim_f32_tile4_w4
  antfly_linear_q4_0_pair_nobias_f32_tile4_w4
  antfly_linear_q4_0_pair_activation_f32_tile4_w4
  antfly_linear_q4_0_f32_tile8
  antfly_linear_q4_0_q8_1_f32_tile4_w10_e4b_down
  antfly_linear_q4_0_q8_1_f32_tile4_w8_rows2
  antfly_linear_q4_0_q8_1_f32_tile4_w8_rows4
  antfly_linear_q4_0_q8_1_f32_tile4_w8_rows8_c4
  antfly_linear_q4_0_q8_1_f32_tile4_w8_e4b_down_rows
  antfly_q4_0_pair_activation_q8_1_e2b_6144_mmv_v1
  antfly_q4_0_pair_activation_q8_1_e2b_12288_mmv_v1
  antfly_q4_0_down_q8_1_e2b_6144_mmv_v1
  antfly_q4_0_down_q8_1_e2b_12288_mmv_v1
  antfly_quantize_f32_ggml_q8_1_rows_v1
  antfly_q4_0_pair_activation_ggml_q8_1_e2b_6144_mmv_v1
  antfly_q4_0_pair_activation_ggml_q8_1_e2b_12288_mmv_v1
  antfly_q4_0_down_ggml_q8_1_e2b_6144_mmv_v1
  antfly_q4_0_down_ggml_q8_1_e2b_12288_mmv_v1
  antfly_q4_0_q8_1_argmax_rows_stage1_tile8_v1
  antfly_q6_k_q8_1_argmax_rows1_k2560_tile8_v1
  antfly_q6_k_q8_1_argmax_rows1_k3840_tile8_v1
  antfly_linear_q4_0_pair_activation_q8_1_f32_tile4_w5_e4b_ffn
  antfly_gemma4_small_ffn_pair_q8_1_f32
  antfly_gemma4_small_ffn_down_q8_1_f32
  antfly_gemma4_small_ple_gate_q8_1_f32
  antfly_gemma4_small_ple_projection_q8_1_f32
  antfly_linear_q4_0_pair_activation_q8_1_q8_1_tile32_w5_e4b_ffn
  antfly_linear_q4_0_pair_activation_q8_1_q8_1_tile32_w5_e4b_ffn_rows2
  antfly_linear_q4_0_pair_activation_q8_1_q8_1_tile32_w5_e4b_ffn_rows4
  antfly_linear_q4_0_pair_activation_q8_1_q8_1_tile32_w5_e4b_ffn_rows8_c2
  antfly_linear_q4_0_pair_activation_q8_1_q8_1_tile32_w5_e4b_ffn_rows16_c1
  antfly_linear_q4_0_pair_nobias_f32_tile8
  antfly_linear_q4_0_qkv_nobias_f32_tile8
  antfly_linear_q4_0_qkv_nobias_q8_1_f32_tile8_rows4
  antfly_linear_q4_0_gated_down_f32_tile8
  antfly_linear_q4_0_gated_down_f32_tile16
  antfly_linear_q4_k_bias_gelu_f32_tile4_r2
  antfly_linear_q4_k_bias_add_f32_tile4_r2
  antfly_linear_q4_k_bias_f32_fast_r2c8
  antfly_linear_q4_k_bias_gelu_f32_fast_r2c8
  antfly_linear_q4_k_bias_add_f32_fast_r2c8
  antfly_linear_q4_k_bias_f32_fast_r4c4
  antfly_linear_q4_k_bias_gelu_f32_fast_r4c4
  antfly_linear_q4_k_bias_add_f32_fast_r4c4
  antfly_linear_q4_k_f32_tc_hmma
  antfly_linear_q4_k_bias_f32_tc_hmma
  antfly_linear_q4_k_bias_gelu_f32_tc_hmma
  antfly_linear_q4_k_bias_add_f32_tc_hmma
  antfly_linear_q4_k_bias_quick_gelu_f32_tc_hmma
  antfly_linear_q4_k_bias_relu_f32_tc_hmma
  antfly_linear_q4_k_span_bias_f32_tile8_r2
  antfly_linear_q4_k_span_bias_relu_f32_tile8_r2
  antfly_linear_q4_k_span_bias_f32_tile4_r8
  antfly_linear_q4_k_span_bias_relu_f32_tile4_r8
  antfly_linear_q4_k_span_pair_bias_f32_tile8_r2
  antfly_linear_q4_k_span_pair_bias_relu_f32_tile8_r2
  antfly_linear_q4_k_span_pair2_bias_f32_tile8_r2
  antfly_linear_bf16_weight_f32_qkv_nobias_tiled
  antfly_linear_q4_k_q4_k_f32_qkv_nobias_tiled
  antfly_embedding_lookup_i32_q4_k_f32
  antfly_embedding_lookup_q6_k_f32
  antfly_embedding_lookup_i32_q6_k_f32
  antfly_embedding_add_weighted_i32_q6_k_f32
  antfly_q4_0_mmv_f32_v1
  antfly_q4_0_mm_f32_v1
  antfly_q4_0_pair_mmv_f32_v1
  antfly_q4_0_pair_activation_q8_1_mmv_v1
  antfly_q4_0_down_q8_1_mmv_v1
)

# Retire unreachable epilogues and the duplicate GELU export. Model adapters
# share one GELU product; no-bias and Q4_K/Q8 epilogues remain reachable.
retired_symbols=(
  antfly_flash_attention_unmasked_f16_hd64_w4
  antfly_attention_f32_bert_prefill_s256_hd64
  antfly_attention_f32_bert_prefill_s256_hd64_q8
  antfly_attention_f32_bert_prefill_s256_hd64_q16
  antfly_attention_f32_bert_prefill_s256_hd64_mma
  antfly_attention_f32
  antfly_attention_f32_block
  antfly_laya_local_attention_f32
  antfly_gemma4_vision_attention_registers
  antfly_gliner_encoder_attention_tc_f16
  antfly_gliner_encoder_attention_tc_f16_m64
  antfly_gliner_encoder_attention_f32
  antfly_laya_attention_warp_f32
  antfly_embedding_gemma2_gelu_ple_bf16
  antfly_linear_q4_0_bias_f32_tc_hmma
  antfly_linear_q4_0_bias_gelu_f32_tc_hmma
  antfly_linear_q4_0_bias_add_f32_tc_hmma
  antfly_linear_q4_0_bias_f32_tc_hmma_bf16
  antfly_linear_q4_0_bias_gelu_f32_tc_hmma_bf16
  antfly_linear_q4_0_bias_add_f32_tc_hmma_bf16
  antfly_gemma4_mtp_masked_select_f32
  antfly_gemma4_mtp_centroid_scores_hidden_f32
  antfly_gemma4_mtp_centroid_topk_u32
  antfly_gemma4_mtp_restricted_lm_head_scores_f32
  antfly_gemma4_mtp_reduce_token_scores_f32
  antfly_gemma4_mtp_masked_argmax_f32
)

check_required_symbols() {
  local file="$1"
  local symbols
  case "$file" in
    *.ptx)
      symbols="$(sed -nE 's/^[[:space:]]*\.visible[[:space:]]+\.entry[[:space:]]+([[:alnum:]_]+).*/\1/p' "$file")"
      ;;
    *)
      if [ -z "$cuobjdump" ]; then
        printf 'error: cuobjdump is required to verify binary CUDA exports\n' >&2
        exit 1
      fi
      # Raw byte searches cannot inspect compressed images. Decode the symbol
      # table once and match exact exported kernel entry names.
      symbols="$("$cuobjdump" --dump-elf-symbols "$file" | awk '$1 == "STT_FUNC" && ($2 == "STB_GLOBAL" || $2 == "STB_WEAK") && $3 == "STO_ENTRY" {print $NF}' | sort -u)"
      ;;
  esac
  for symbol in "${required_symbols[@]}"; do
    if ! grep -F -x -q "$symbol" <<<"$symbols"; then
      printf 'error: generated CUDA artifact is missing symbol %s\n' "$symbol" >&2
      exit 1
    fi
  done
  for symbol in "${retired_symbols[@]}"; do
    if grep -F -x -q "$symbol" <<<"$symbols"; then
      printf 'error: generated CUDA artifact retains retired symbol %s\n' "$symbol" >&2
      exit 1
    fi
  done
}

write_or_check() {
  local tmp="$1"
  local dst="$2"
  local label="$3"
  if [ "$mode" = "write" ]; then
    cp "$tmp" "$dst"
    chmod 0644 "$dst"
    printf 'wrote %s\n' "$dst"
  else
    if cmp -s "$tmp" "$dst"; then
      printf 'CUDA %s artifact is up to date: %s\n' "$label" "$dst"
    else
      printf 'error: CUDA %s artifact is stale: %s\n' "$label" "$dst" >&2
      printf 'run %s --write --%s with CUDA 13.2 after reviewing the diff\n' "$0" "$label" >&2
      exit 1
    fi
  fi
}

build_portable_ptx() {
  "$nvcc" -ptx -arch=compute_75 "$src" -o "$tmp_ptx"
  perl -0pi -e 's/[ \t]+\n/\n/g; s/\n+\z/\n/' "$tmp_ptx"

  if ! grep -q '^\.version 9\.2' "$tmp_ptx"; then
    printf 'error: generated PTX is not PTX ISA 9.2\n' >&2
    exit 1
  fi
  if ! grep -q '^\.target sm_75' "$tmp_ptx"; then
    printf 'error: generated PTX target is not .target sm_75\n' >&2
    exit 1
  fi
  check_required_symbols "$tmp_ptx"
  write_or_check "$tmp_ptx" "$ptx_dst" "portable"
}

build_fatbin() {
  # Compress every embedded image, favoring fast module decompression.
  # Native instructions are unchanged; this format needs CUDA 12.4+ drivers.
  "$nvcc" -fatbin --compress-mode=speed -Xfatbin=-compress-all "$src" -o "$tmp_fatbin" \
    -gencode=arch=compute_75,code=sm_75 \
    -gencode=arch=compute_80,code=sm_80 \
    -gencode=arch=compute_89,code=sm_89 \
    -gencode=arch=compute_90,code=sm_90 \
    -gencode=arch=compute_100,code=sm_100 \
    -gencode=arch=compute_110,code=sm_110 \
    -gencode=arch=compute_120,code=sm_120 \
    -gencode=arch=compute_75,code=compute_75

  if [ ! -s "$tmp_fatbin" ]; then
    printf 'error: generated fatbin is empty\n' >&2
    exit 1
  fi
  check_required_symbols "$tmp_fatbin"
  if [ -n "$cuobjdump" ]; then
    dump="$("$cuobjdump" --list-elf "$tmp_fatbin" 2>/dev/null || true)"
    for arch in sm_75 sm_80 sm_89 sm_90 sm_100 sm_110 sm_120; do
      if ! grep -q "$arch" <<<"$dump"; then
        printf 'error: generated fatbin is missing %s\n' "$arch" >&2
        exit 1
      fi
    done
    if ! "$cuobjdump" --list-ptx "$tmp_fatbin" | grep -q 'sm_75'; then
      printf 'error: generated fatbin is missing compute_75 fallback PTX\n' >&2
      exit 1
    fi
  fi
  write_or_check "$tmp_fatbin" "$fatbin_dst" "fatbin"
}

build_sm89() {
  "$nvcc" -cubin -arch=sm_89 "$src" -o "$tmp_sm89"

  if [ ! -s "$tmp_sm89" ]; then
    printf 'error: generated sm89 cubin is empty\n' >&2
    exit 1
  fi
  check_required_symbols "$tmp_sm89"
  if [ -n "$cuobjdump" ]; then
    dump="$("$cuobjdump" --dump-elf "$tmp_sm89" 2>/dev/null || true)"
    if ! grep -q "sm_89" <<<"$dump"; then
      printf 'error: generated sm89 cubin is missing sm_89\n' >&2
      exit 1
    fi
  fi
  NVCC="$gliner_nvcc" python3 "$script_dir/regen-gliner25-fast-f32.py" "--$mode"
  NVCC="$gliner_nvcc" python3 "$script_dir/regen-gliner25-bf16.py" "--$mode"
  write_or_check "$tmp_sm89" "$sm89_dst" "sm89"
}

case "$artifact_mode" in
  portable)
    build_portable_ptx
    ;;
  fatbin)
    build_fatbin
    ;;
  sm89)
    build_sm89
    ;;
  all)
    build_portable_ptx
    build_fatbin
    build_sm89
    ;;
  *)
    printf 'error: invalid artifact mode\n' >&2
    exit 2
    ;;
esac

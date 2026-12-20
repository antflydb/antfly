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

// native-program:entry antfly_gemma4_mtp_preproject_f32
extern "C" __global__ void antfly_gemma4_mtp_preproject_f32(ANTFLY_CUDA_GEMMA4_MTP_PREPROJECT_F32_PARAMS) {
    __shared__ float partial[256];
    unsigned int row = blockIdx.x;
    unsigned int tid = threadIdx.x;
    if (row >= draft_hidden || backbone_hidden == 0u) return;

    unsigned int in_dim = backbone_hidden * 2u;
    unsigned int row_base = row * in_dim;
    float sum = 0.0f;
    for (unsigned int i = tid; i < backbone_hidden; i += blockDim.x) {
        float first = target_embedding[i];
        float second = activation[i];
        if (concat_order == 1u) {
            first = activation[i];
            second = target_embedding[i];
        }
        sum += first * antfly_mtp_load_preproject_weight(weight, row_base + i, weight_dtype);
        sum += second * antfly_mtp_load_preproject_weight(weight, row_base + backbone_hidden + i, weight_dtype);
    }
    partial[tid] = sum;
    __syncthreads();
    {{selection_score_sum}}
    if (tid == 0u) dst[row] = partial[0];
}
// native-program:entry antfly_gemma4_mtp_masked_select_f32
extern "C" __global__ void antfly_gemma4_mtp_masked_select_f32(ANTFLY_CUDA_GEMMA4_MTP_MASKED_SELECT_F32_PARAMS) {
    antfly_mtp_masked_select_impl(dst, assistant_hidden, antfly_mtp_logits_score{logits}, centroid_weight, token_ordering, hidden_size, vocab_size, num_centroids, top_k, use_inverse_ordering, centroid_weight_dtype);
}
// native-program:entry antfly_gemma4_mtp_centroid_scores_hidden_f32
extern "C" __global__ void antfly_gemma4_mtp_centroid_scores_hidden_f32(
    float* centroid_scores,
    const float* assistant_hidden,
    const void* centroid_weight,
    unsigned int hidden_size,
    unsigned int num_centroids,
    unsigned int centroid_weight_dtype
) {
    __shared__ float partial[256];
    unsigned int centroid = blockIdx.x;
    unsigned int tid = threadIdx.x;
    if (centroid >= num_centroids || hidden_size == 0u) return;

    unsigned int row_base = centroid * hidden_size;
    float sum = 0.0f;
    for (unsigned int i = tid; i < hidden_size; i += blockDim.x) {
        sum += assistant_hidden[i] * antfly_mtp_load_preproject_weight(centroid_weight, row_base + i, centroid_weight_dtype);
    }
    partial[tid] = sum;
    __syncthreads();
    {{selection_score_sum}}
    if (tid == 0u) centroid_scores[centroid] = partial[0];
}
// native-program:entry antfly_gemma4_mtp_centroid_topk_u32
extern "C" __global__ void antfly_gemma4_mtp_centroid_topk_u32(
    unsigned int* top_centroids,
    const float* centroid_scores,
    unsigned int num_centroids,
    unsigned int top_k
) {
    __shared__ float top_scores[128];
    __shared__ unsigned int top_ids[128];
    if (threadIdx.x != 0u) return;
    if (top_k > 128u) top_k = 128u;
    if (top_k == 0u) return;
    for (unsigned int i = 0u; i < top_k; ++i) {
        top_scores[i] = -3.402823466e+38f;
        top_ids[i] = 0u;
    }
    for (unsigned int centroid = 0u; centroid < num_centroids; ++centroid) {
        float score = centroid_scores[centroid];
        unsigned int insert_at = top_k;
        for (unsigned int i = 0u; i < top_k; ++i) {
            if (score > top_scores[i]) {
                insert_at = i;
                break;
            }
        }
        if (insert_at == top_k) continue;
        for (unsigned int i = top_k - 1u; i > insert_at; --i) {
            top_scores[i] = top_scores[i - 1u];
            top_ids[i] = top_ids[i - 1u];
        }
        top_scores[insert_at] = score;
        top_ids[insert_at] = centroid;
    }
    for (unsigned int i = 0u; i < top_k; ++i) top_centroids[i] = top_ids[i];
}
// native-program:entry antfly_gemma4_mtp_restricted_lm_head_scores_f32
extern "C" __global__ void antfly_gemma4_mtp_restricted_lm_head_scores_f32(
    float* partial_values,
    unsigned int* partial_tokens,
    const float* assistant_hidden,
    const void* lm_head_weight,
    const float* token_ordering,
    const unsigned int* top_centroids,
    unsigned int hidden_size,
    unsigned int vocab_size,
    unsigned int num_centroids,
    unsigned int top_k,
    unsigned int lm_head_dtype
) {
    __shared__ float partial[256];
    unsigned int candidate = blockIdx.x;
    unsigned int tid = threadIdx.x;
    unsigned int cluster_size = num_centroids == 0u ? 0u : vocab_size / num_centroids;
    unsigned int candidate_count = top_k * cluster_size;
    if (candidate >= candidate_count || cluster_size == 0u || hidden_size == 0u) return;

    unsigned int top_slot = candidate / cluster_size;
    unsigned int offset = candidate - top_slot * cluster_size;
    unsigned int ordered_pos = top_centroids[top_slot] * cluster_size + offset;
    float token_f = ordered_pos < vocab_size ? token_ordering[ordered_pos] : -1.0f;
    unsigned int token = token_f >= 0.0f ? (unsigned int)token_f : 0u;
    bool valid = token_f >= 0.0f && token < vocab_size;

    float sum = valid ? 0.0f : -3.402823466e+38f;
    if (valid) {
        unsigned int row_base = token * hidden_size;
        for (unsigned int i = tid; i < hidden_size; i += blockDim.x) {
            sum += assistant_hidden[i] * antfly_mtp_load_preproject_weight(lm_head_weight, row_base + i, lm_head_dtype);
        }
    }
    partial[tid] = sum;
    __syncthreads();
    {{selection_score_sum}}
    if (tid == 0u) {
        partial_values[candidate] = partial[0];
        partial_tokens[candidate] = token;
    }
}
// native-program:entry antfly_gemma4_mtp_reduce_token_scores_f32
extern "C" __global__ void antfly_gemma4_mtp_reduce_token_scores_f32(
    unsigned int* dst,
    const float* partial_values,
    const unsigned int* partial_tokens,
    unsigned int candidate_count
) {
    __shared__ float block_values[256];
    __shared__ unsigned int block_indices[256];
    unsigned int tid = threadIdx.x;
    float best_score = -3.402823466e+38f;
    unsigned int best_token = 0u;
    for (unsigned int i = tid; i < candidate_count; i += blockDim.x) {
        float score = partial_values[i];
        unsigned int token = partial_tokens[i];
        if (score > best_score || (score == best_score && token < best_token)) {
            best_score = score;
            best_token = token;
        }
    }
    block_values[tid] = best_score;
    block_indices[tid] = best_token;
    __syncthreads();
{{selection_index_maximum}}
    if (tid == 0u) dst[0] = block_indices[0];
}
// native-program:entry antfly_gemma4_mtp_masked_argmax_f32
extern "C" __global__ void antfly_gemma4_mtp_masked_argmax_f32(
    unsigned int* dst,
    const float* logits,
    const float* centroid_logits,
    const float* token_ordering,
    unsigned int vocab_size,
    unsigned int num_centroids,
    unsigned int top_k,
    unsigned int use_inverse_ordering
) {

    if (vocab_size == 0u || num_centroids == 0u || top_k == 0u) {
        if (threadIdx.x == 0u) dst[0] = 0u;
        return;
    }
    if (top_k > 128u) top_k = 128u;
    unsigned int cluster_size = vocab_size / num_centroids;
    if (cluster_size == 0u) {
        if (threadIdx.x == 0u) dst[0] = 0u;
        return;
    }

    antfly_mtp_rank_and_select(dst, antfly_mtp_logits_score{logits}, centroid_logits, token_ordering, vocab_size, num_centroids, top_k, use_inverse_ordering, cluster_size);
}
// native-program:entry antfly_gemma4_mtp_verify_commit_u32
extern "C" __global__ void antfly_gemma4_mtp_verify_commit_u32(
    unsigned int* result,
    const unsigned int* target_choices,
    const long long* draft_tokens,
    const int* eos_token_ids,
    unsigned int draft_count,
    unsigned int eos_count,
    unsigned int accept_bonus
) {
    if (threadIdx.x != 0u || blockIdx.x != 0u) return;

    unsigned int matched_drafts = 0u;
    unsigned int accepted = 0u;
    unsigned int correction_added = 0u;
    unsigned int had_bonus = 0u;
    unsigned int bonus_skipped = 0u;
    unsigned int hit_eos = 0u;
    unsigned int correction_token = 0u;
    unsigned int bonus_token = 0u;
    unsigned int invalid_model_output = 0u;

    for (unsigned int i = 0u; i < draft_count; ++i) {
        long long draft_raw = draft_tokens[i];
        if (draft_raw < 0ll) {
            invalid_model_output = 1u;
            break;
        }
        unsigned int draft = (unsigned int)draft_raw;
        unsigned int target_choice = target_choices[i];
        if (target_choice == draft) {
            matched_drafts += 1u;
            accepted += 1u;
            if (antfly_gemma4_mtp_token_is_eos_u32(target_choice, eos_token_ids, eos_count)) {
                hit_eos = 1u;
                break;
            }
        } else {
            correction_added = 1u;
            correction_token = target_choice;
            accepted = matched_drafts + 1u;
            if (antfly_gemma4_mtp_token_is_eos_u32(target_choice, eos_token_ids, eos_count)) {
                hit_eos = 1u;
            }
            break;
        }
    }

    unsigned int can_bonus = (invalid_model_output == 0u && matched_drafts == draft_count && hit_eos == 0u) ? 1u : 0u;
    if (can_bonus != 0u && accept_bonus != 0u) {
        had_bonus = 1u;
        bonus_token = target_choices[draft_count];
        accepted += 1u;
        if (antfly_gemma4_mtp_token_is_eos_u32(bonus_token, eos_token_ids, eos_count)) {
            hit_eos = 1u;
        }
    } else if (can_bonus != 0u) {
        bonus_skipped = 1u;
    }

    unsigned int commit_forward_required = (correction_added != 0u || had_bonus != 0u) ? 1u : 0u;
    unsigned int accepted_hidden_valid = (accepted != 0u && commit_forward_required == 0u) ? 1u : 0u;
    unsigned int accepted_hidden_row = accepted_hidden_valid != 0u ? accepted - 1u : 0xffffffffu;

    result[0] = matched_drafts;
    result[1] = accepted;
    result[2] = correction_added;
    result[3] = had_bonus;
    result[4] = bonus_skipped;
    result[5] = hit_eos;
    result[6] = commit_forward_required;
    result[7] = accepted_hidden_valid;
    result[8] = accepted_hidden_row;
    result[9] = correction_token;
    result[10] = bonus_token;
    result[11] = invalid_model_output;
}
// native-program:entry antfly_moe_topk_rows_f32
// Top `top_k` experts of each logits row (up to 1024 experts, ties to the
// lower id), weighted by the softmax over the selected logits and folded
// with the optional per-expert scale.
extern "C" __global__ void antfly_moe_topk_rows_f32(
    unsigned int* route_ids,
    float* route_weights,
    const float* logits,
    const float* expert_scale,
    unsigned int rows,
    unsigned int num_experts,
    unsigned int top_k,
    float logit_scale
) {
    const unsigned int row = blockIdx.x;
    const unsigned int tid = threadIdx.x;
    if (row >= rows || num_experts == 0u || num_experts > 1024u ||
        top_k == 0u || top_k > 8u || top_k > num_experts || blockDim.x != 128u) return;
    __shared__ float values[128];
    __shared__ unsigned int ids[128];
    __shared__ unsigned int selected_ids[8];
    __shared__ float selected_logits[8];

    for (unsigned int slot = 0u; slot < top_k; ++slot) {
        // Each thread's best unselected expert among tid, tid + 128, ...
        float candidate = -3.402823466e+38f;
        unsigned int candidate_id = 0xffffffffu;
        for (unsigned int expert = tid; expert < num_experts; expert += 128u) {
            bool already_selected = false;
            for (unsigned int prior = 0u; prior < slot; ++prior) already_selected |= selected_ids[prior] == expert;
            if (already_selected) continue;
            const float value = __fmul_rn(logits[(size_t)row * num_experts + expert], logit_scale);
            if (antfly_a4b_route_better(value, expert, candidate, candidate_id)) {
                candidate = value;
                candidate_id = expert;
            }
        }
        values[tid] = candidate;
        ids[tid] = candidate_id;
        __syncthreads();
        for (unsigned int stride = 64u; stride != 0u; stride >>= 1u) {
            if (tid < stride && antfly_a4b_route_better(values[tid + stride], ids[tid + stride], values[tid], ids[tid])) {
                values[tid] = values[tid + stride];
                ids[tid] = ids[tid + stride];
            }
            __syncthreads();
        }
        if (tid == 0u) {
            selected_ids[slot] = ids[0];
            selected_logits[slot] = values[0];
        }
        __syncthreads();
    }

    if (tid == 0u) {
        float selected_sum = 0.0f;
        float selected_exp[8];
        const float max_selected = selected_logits[0];
        for (unsigned int slot = 0u; slot < top_k; ++slot) {
            selected_exp[slot] = antfly_a4b_exp_approx_f32(__fsub_rn(selected_logits[slot], max_selected));
            selected_sum = __fadd_rn(selected_sum, selected_exp[slot]);
        }
        for (unsigned int slot = 0u; slot < top_k; ++slot) {
            const unsigned int expert = selected_ids[slot];
            float weight = selected_sum > 0.0f ? selected_exp[slot] / selected_sum : 0.0f;
            if (expert_scale != nullptr) weight = __fmul_rn(weight, expert_scale[expert]);
            route_ids[(size_t)row * top_k + slot] = expert;
            route_weights[(size_t)row * top_k + slot] = weight;
        }
    }
}

#if defined(__CUDA_ARCH__) && __CUDA_ARCH__ >= 1200
// Preserve the 128-entry reduction tree, including the lower-ID tie break.
extern "C" __global__ void antfly_top8_f32_warp_128(
    unsigned* route_ids, float* route_weights, const float* logits,
    const float* expert_scale, unsigned rows, unsigned num_experts, unsigned top_k, float logit_scale) {
    const unsigned lane = threadIdx.x;
    float local[4];
    unsigned local_id[4];
    #pragma unroll
    for (unsigned j = 0; j < 4; ++j) {
        local_id[j] = lane + 32 * j;
        local[j] = __fmul_rn(logits[local_id[j]], logit_scale);
    }
    unsigned winner = 0;
    float score = 0;
    #pragma unroll
    for (unsigned slot = 0; slot < 8; ++slot) {
        float first = local[0], second = local[1];
        unsigned i = local_id[0], j = local_id[1];
        if (antfly_a4b_route_better(local[2], local_id[2], first, i)) {
            first = local[2]; i = local_id[2];
        }
        if (antfly_a4b_route_better(local[3], local_id[3], second, j)) {
            second = local[3]; j = local_id[3];
        }
        if (antfly_a4b_route_better(second, j, first, i)) {
            first = second; i = j;
        }
        #pragma unroll
        for (unsigned stride = 16; stride; stride >>= 1) {
            const float rhs = __shfl_down_sync(0xffffffffu, first, stride);
            const unsigned rhs_id = __shfl_down_sync(0xffffffffu, i, stride);
            if (lane < stride && antfly_a4b_route_better(rhs, rhs_id, first, i)) {
                first = rhs; i = rhs_id;
            }
        }
        const unsigned selected = __shfl_sync(0xffffffffu, i, 0);
        const float selected_value = __shfl_sync(0xffffffffu, first, 0);
        if (lane == slot) { winner = selected; score = selected_value; }
        #pragma unroll
        for (unsigned k = 0; k < 4; ++k) {
            if (local_id[k] == selected) { local[k] = -3.402823466e38f; local_id[k] = 0xffffffffu; }
        }
    }
    float maximum = __shfl_sync(0xffffffffu, score, 0);
    float weight = antfly_a4b_exp_approx_f32(__fsub_rn(score, maximum));
    float sum = 0;
    #pragma unroll
    for (unsigned k = 0; k < 8; ++k) sum = __fadd_rn(sum, __shfl_sync(0xffffffffu, weight, k));
    if (lane < 8) {
        weight = sum > 0 ? weight / sum : 0;
        route_ids[lane] = winner;
        route_weights[lane] = expert_scale ? __fmul_rn(weight, expert_scale[winner]) : weight;
    }
}
#endif
// native-program:entry antfly_probability_top8_f32_128
extern "C" __global__ void antfly_probability_top8_f32_128(
    const float *probabilities, uint2 *routes) {
    __shared__ float scores[128];
    __shared__ unsigned ranked[8], gathered[8];
    const unsigned id = threadIdx.x;
    const float value = probabilities[blockIdx.x * 128u + id];
    scores[id] = value;
    const bool invalid = __syncthreads_or(!isfinite(value) || value < 0.f);
    if (invalid) {
        if (id < 8) routes[blockIdx.x * 8u + id] = make_uint2(128u, 0u);
        return;
    }
    // Only the best eight ranks matter. Equal probabilities at the cutoff
    // enter in expert-ID order, including on completely flat rows.
    unsigned rank = 0;
    for (unsigned peer = 0; peer < 128 && rank < 8; ++peer) {
        const float candidate = scores[peer];
        rank += candidate > value || (candidate == value && peer < id);
    }
    if (rank < 8) ranked[rank] = id;
    __syncthreads();
    if (id >= 32) return;
    if (id < 8) {
        const unsigned expert = ranked[id];
        const float cutoff = scores[ranked[7]];
        const bool tied = scores[expert] == cutoff;
        unsigned slot = 0;
        for (unsigned i = 0; i < 8; ++i) {
            const unsigned other = ranked[i];
            const bool other_tied = scores[other] == cutoff;
            slot += (other_tied < tied) || (other_tied == tied && other < expert);
        }
        gathered[slot] = expert;
    }
    __syncwarp();
    unsigned expert = id < 8 ? gathered[id] : 128u;
    // The upstream CUDA network swaps equal valid scores on descending
    // stages. Preserve those swaps and the original 32-lane padding.
    #pragma unroll
    for (unsigned span = 2; span <= 32; span *= 2) {
        #pragma unroll
        for (unsigned stride = span / 2; stride; stride /= 2) {
            const unsigned peer = __shfl_xor_sync(0xffffffffu, expert, stride);
            const unsigned left = (id & stride) ? peer : expert;
            const unsigned right = (id & stride) ? expert : peer;
            const bool left_first = right == 128u || (left != 128u && scores[left] > scores[right]);
            if (left_first != ((id & span) == 0u)) expert = peer;
        }
    }
    const float selected = id < 8 ? scores[expert] : 0.f;
    float sum = selected;
    #pragma unroll
    for (unsigned stride = 4; stride; stride /= 2)
        sum = __fadd_rn(sum, __shfl_down_sync(0xffffffffu, sum, stride));
    const float total = __shfl_sync(0xffffffffu, sum, 0);
    if (id < 8)
        routes[blockIdx.x * 8u + id] = total > 0.f
            ? make_uint2(expert, __float_as_uint(__fdiv_rn(selected, total)))
            : make_uint2(128u, 0u);
}

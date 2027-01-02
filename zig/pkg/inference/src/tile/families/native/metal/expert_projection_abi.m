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

// native-program:entry antfly_moe_route_select_tg
           ANTFLY_MSL_ABI_MOE_ROUTE(antfly_moe_route_select_tg) " threadgroup float shared_values[2]; threadgroup float expert_exps[128]; threadgroup float expert_probs[128]; threadgroup uint selected_ids_tg[8]; threadgroup float selected_probs_tg[8]; antfly_moe_route_select_tg_impl(logits, route_ids, route_weights, p, route_ids, route_ids, route_ids, false, shared_values, expert_exps, expert_probs, selected_ids_tg, selected_probs_tg, lane, tg); }\n"
// native-program:entry antfly_moe_route_select_tg_register
           ANTFLY_MSL_ABI_MOE_ROUTE(antfly_moe_route_select_tg_register) "\n"
           "    threadgroup float expert_exps[128];\n"
           "#if defined(ANTFLY_ORDERED_TOP8_128)\n"
           "    if (p.rows == 1u && p.num_experts == 128u && p.top_k == 8u && tg.x == 0u) {\n"
           "        float probability[4];\n"
           "        uint exponent = 0u;\n"
           "        float row_max = -FLT_MAX;\n"
           "        for (uint i = 0; i < 4u; ++i) {\n"
           "            probability[i] = logits[32u * i + lane] * p.logit_scale;\n"
           "            exponent = max(exponent, as_type<uint>(probability[i]) & 0x7f800000u);\n"
           "            row_max = max(row_max, probability[i]);\n"
           "        }\n"
           "        // Keep nonfinite rows on the original selection path.\n"
           "        if (simd_all(exponent != 0x7f800000u)) {\n"
           "            row_max = simd_max(row_max);\n"
           "            for (uint i = 0; i < 4u; ++i) {\n"
           "                // Use the same scale and subtraction expression as the precise control.\n"
           "                probability[i] = antfly_exp_approx(logits[32u * i + lane] * p.logit_scale - row_max);\n"
           "                expert_exps[32u * i + lane] = probability[i];\n"
           "            }\n"
           "            simdgroup_barrier(mem_flags::mem_threadgroup);\n"
           "            // Sum in expert-ID order, including when logits or probabilities tie.\n"
           "            float denominator = 0.0f;\n"
           "            if (lane == 0u) {\n"
           "                for (uint expert = 0; expert < 128u; ++expert) denominator += expert_exps[expert];\n"
           "            }\n"
           "            denominator = simd_broadcast(max(denominator, 1.0e-30f), 0u);\n"
           "            for (uint i = 0; i < 4u; ++i) probability[i] /= denominator;\n"
           "            float selected[8];\n"
           "            float selected_sum = 0.0f;\n"
           "            for (uint slot = 0; slot < 8u; ++slot) {\n"
           "                const float best = simd_max(max(max(probability[0], probability[1]), max(probability[2], probability[3])));\n"
           "                uint id = 0xffffffffu;\n"
           "                for (uint i = 0; i < 4u; ++i) {\n"
           "                    if (probability[i] == best) id = min(id, 32u * i + uint(lane));\n"
           "                }\n"
           "                id = simd_min(id);\n"
           "                if ((id & 31u) == lane) probability[id >> 5] = -FLT_MAX;\n"
           "                if (lane == 0u) {\n"
           "                    route_ids[slot] = id;\n"
           "                    selected[slot] = best;\n"
           "                    selected_sum += best;\n"
           "                }\n"
           "            }\n"
           "            if (lane == 0u) {\n"
           "                const float inv = selected_sum > 0.0f ? 1.0f / selected_sum : 0.0f;\n"
           "                for (uint slot = 0; slot < 8u; ++slot) route_weights[slot] = selected[slot] * inv;\n"
           "            }\n"
           "            return;\n"
           "        }\n"
           "    }\n"
           "#endif\n"
           "    const uint row = tg.x; if (row >= p.rows || p.num_experts == 0u || p.num_experts > 128u || p.top_k == 0u || p.top_k > 8u) return; const uint base = row * p.num_experts;\n"
           "    threadgroup float shared_values[2];\n"
           "    if (lane == 0u) { float row_max = -3.4028234663852886e+38f; for (uint expert = 0u; expert < p.num_experts; ++expert) row_max = max(row_max, logits[base + expert] * p.logit_scale); shared_values[0] = row_max; }\n"
           "    threadgroup_barrier(mem_flags::mem_threadgroup); const float row_max = shared_values[0];\n"
           "    for (uint expert = uint(lane); expert < p.num_experts; expert += 32u) expert_exps[expert] = antfly_exp_approx(logits[base + expert] * p.logit_scale - row_max);\n"
           "    threadgroup_barrier(mem_flags::mem_threadgroup);\n"
           "    if (lane == 0u) { float denom = 0.0f; for (uint expert = 0u; expert < p.num_experts; ++expert) denom += expert_exps[expert]; shared_values[1] = max(denom, 1.0e-30f); }\n"
           "    threadgroup_barrier(mem_flags::mem_threadgroup); const float denom = shared_values[1];\n"
           ANTFLY_MSL_MOE_ROUTE_SELECT
           ANTFLY_MSL_MOE_ROUTE_PUBLISH
           "}\n"
// native-program:entry antfly_moe_route_select_tg_register_v2
           ANTFLY_MSL_ABI_MOE_ROUTE(antfly_moe_route_select_tg_register_v2) "\n"
           "    const uint row = tg.x; if (row >= p.rows || p.num_experts == 0u || p.num_experts > 128u || p.top_k == 0u || p.top_k > 8u) return; const uint base = row * p.num_experts; threadgroup float expert_exps[128];\n"
           "    float row_max_lane = -3.4028234663852886e+38f; if (lane == 0u) for (uint expert = 0u; expert < p.num_experts; ++expert) row_max_lane = max(row_max_lane, logits[base + expert] * p.logit_scale); const float row_max = simd_broadcast(row_max_lane, 0u);\n"
           "    for (uint expert = uint(lane); expert < p.num_experts; expert += 32u) expert_exps[expert] = antfly_exp_approx(logits[base + expert] * p.logit_scale - row_max);\n"
           "    simdgroup_barrier(mem_flags::mem_threadgroup);\n"
           "    float denom_lane = 0.0f; if (lane == 0u) { for (uint expert = 0u; expert < p.num_experts; ++expert) denom_lane += expert_exps[expert]; denom_lane = max(denom_lane, 1.0e-30f); } const float denom = simd_broadcast(denom_lane, 0u);\n"
           ANTFLY_MSL_MOE_ROUTE_SELECT
           ANTFLY_MSL_MOE_ROUTE_PUBLISH
           "}\n"
// Top-k routes of one row per SIMD group, for any expert count up to 1024
// (32 per lane): each round takes the largest remaining logit, the lowest id
// on ties, and the weights are the softmax over the selected logits.
// native-program:entry antfly_moe_route_select_simd
           ANTFLY_MSL_ABI_MOE_ROUTE(antfly_moe_route_select_simd) "\n"
           "    const uint row = tg.x;\n"
           "    if (row >= p.rows || p.num_experts == 0u || p.num_experts > 1024u || p.top_k == 0u || p.top_k > 8u) return;\n"
           "    device const float *l = logits + row * p.num_experts;\n"
           "    uint taken = 0u; float chosen[8]; uint ids[8];\n"
           "    for (uint slot = 0u; slot < p.top_k; ++slot) {\n"
           "        float best = -INFINITY; uint best_id = 0xffffffffu;\n"
           "        uint i = 0u;\n"
           "        for (uint e = uint(lane); e < p.num_experts; e += 32u, ++i) {\n"
           "            if ((taken >> i) & 1u) continue;\n"
           "            const float v = l[e] * p.logit_scale;\n"
           "            if (v > best || best_id == 0xffffffffu) { best = v; best_id = e; }\n"
           "        }\n"
           "        const float top = simd_max(best);\n"
           "        const uint winner = simd_min(best == top ? best_id : 0xffffffffu);\n"
           "        if (winner != 0xffffffffu && (winner & 31u) == uint(lane)) taken |= 1u << (winner >> 5);\n"
           "        chosen[slot] = top; ids[slot] = winner;\n"
           "    }\n"
           "    if (lane != 0u) return;\n"
           "    float total = 0.0f; float e[8];\n"
           "    for (uint slot = 0u; slot < p.top_k; ++slot) { e[slot] = exp(chosen[slot] - chosen[0]); total += e[slot]; }\n"
           "    const uint base = row * p.top_k;\n"
           "    for (uint slot = 0u; slot < p.top_k; ++slot) { route_ids[base + slot] = ids[slot]; route_weights[base + slot] = e[slot] / total; }\n"
           "}\n"

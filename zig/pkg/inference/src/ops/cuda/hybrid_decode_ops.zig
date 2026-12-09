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

pub const Op = enum {
    conv_prefill,
    group_list,
    grouped4,
    grouped6,
    router_proj,
    gates,
    swiglu_quant,
    down4,
    down6,
    flatpack4,
    flatpack6,
    flat4,
    flat6,
    pack4,
    pack6,
    membership,
    dense_vector,
    pack_activation,
    expand_bf16,
    embed,
    ple_lookup,
    rownorm,
    rownorm_pack_bf16,
    lowact,
    lowact_pack_bf16,
    dense,
    quant,
    quant_pack_bf16,
    route,
    swiglu_pack_q8,
    swiglu_pack_bf16,
    combine,
    ple_gate,
    ple_conv,
    conv,
    l2,
    recur_prefill,
    recur,
    gdngate,
    rotary,
    repeat_kv_half,
    tiled_attention,
    attention_output_gate,
    decode_attention_scores,
    decode_attention_values,
    attend,
    argmax_parts,
    finish,
    mean,
    add,
};

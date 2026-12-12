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

// argv: GGUF, host-local little-endian prompt IDs, prompt length, batch size.
#include "llama.h"
#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <vector>
int main(int argc, char **argv) {
    if (argc != 5) return 2;
    const int rows = std::atoi(argv[3]);
    const int batch_size = std::atoi(argv[4]);
    if (rows <= 0 || batch_size <= 0) return 2;
    std::vector<llama_token> ids(rows);
    std::ifstream input(argv[2], std::ios::binary);
    if (!input.read(reinterpret_cast<char *>(ids.data()), rows * sizeof(llama_token)) || input.peek() != EOF) return 2;
    llama_backend_init();
    auto mp = llama_model_default_params();
    mp.n_gpu_layers = 999;
    auto *model = llama_model_load_from_file(argv[1], mp);
    if (!model) return 1;
    auto p = llama_context_default_params();
    p.n_ctx = 4352;
    p.n_batch = p.n_ubatch = batch_size;
    p.flash_attn_type = LLAMA_FLASH_ATTN_TYPE_ENABLED;
    p.type_k = p.type_v = GGML_TYPE_F16;
    int first_id = -1;
    for (int repeat = 0; repeat < 2; ++repeat) {
        auto *ctx = llama_init_from_model(model, p);
        if (!ctx) return 1;
        const auto begin = std::chrono::steady_clock::now();
        for (int i = 0; i < rows; i += batch_size) {
            auto b = llama_batch_get_one(ids.data() + i, std::min(rows-i, batch_size));
            std::vector<int8_t> outputs(b.n_tokens, 0);
            if (i + b.n_tokens == rows) outputs.back() = 1;
            b.logits = outputs.data();
            if (llama_decode(ctx, b)) return 1;
        }
        llama_synchronize(ctx);
        const double ms = std::chrono::duration<double,std::milli>(std::chrono::steady_clock::now()-begin).count();
        auto *logits = llama_get_logits_ith(ctx,-1);
        if (!logits) return 1;
        const int id = std::max_element(logits, logits+llama_vocab_n_tokens(llama_model_get_vocab(model)))-logits;
        std::printf("request=%d rows=%d prefill_ms=%.3f argmax=%d\n", repeat+1, rows, ms, id);
        if (repeat && first_id != id) return 1;
        first_id=id;
        llama_free(ctx);
    }
    llama_model_free(model);
    llama_backend_free();
    return 0;
}

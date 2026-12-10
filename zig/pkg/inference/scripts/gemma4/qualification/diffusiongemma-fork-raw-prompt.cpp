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

#include "llama-model.h"
#include "ggml-backend.h"
#include <cmath>
#include <cstring>
#include <functional>
#include <stdexcept>
#include <vector>

size_t diffusion_project_media(llama_model *, const char *, const char *, float, int,
                               const std::function<void(const float *, size_t)> &);

std::vector<float> diffusion_raw_prompt(llama_model *model, const llama_token *ids, size_t count,
                                        const char *projector, const char *path, const char *placeholder,
                                        int tokens_per_frame) {
    const auto *table = model->tok_embd;
    const auto *vocab = llama_model_get_vocab(model);
    const int32_t width = llama_model_n_embd_inp(model);
    if (!projector || !placeholder || !table || table->type != GGML_TYPE_BF16 ||
        width != 2816 || table->ne[0] != width || table->nb[0] != sizeof(ggml_bf16_t))
        throw std::runtime_error("invalid raw-media projection configuration");
    if (count > std::vector<float>().max_size() / size_t(width))
        throw std::runtime_error("prompt embedding size overflow");
    std::vector<float> rows(count * width);
    std::vector<ggml_bf16_t> text_row(width);
    std::vector<size_t> locations;
    for (size_t i = 0; i < count; ++i) {
        const auto id = ids[i];
        if (id < 0 || id >= llama_vocab_n_tokens(vocab) || id >= table->ne[1])
            throw std::runtime_error("invalid expanded token ID");
        if (std::strcmp(llama_vocab_get_text(vocab, id), placeholder) == 0) {
            locations.push_back(i);
        } else {
            ggml_backend_tensor_get(table, text_row.data(), size_t(id) * table->nb[1],
                                    width * sizeof(ggml_bf16_t));
            ggml_bf16_to_fp32_row(text_row.data(), rows.data() + i * width, width);
        }
    }
    if (locations.empty()) throw std::runtime_error("no media placeholders");
    size_t written = 0;
    const float scale = std::sqrt(float(width));
    diffusion_project_media(model, projector, path, 1.0f, tokens_per_frame, [&](const float *media, size_t n) {
        if (n > locations.size() - written) throw std::runtime_error("too many projected rows");
        for (size_t j = 0; j < n; ++j) {
            float *row = rows.data() + locations[written++] * width;
            for (int32_t k = 0; k < width; ++k) row[k] = media[j * width + k] / scale;
        }
    });
    if (written != locations.size()) throw std::runtime_error("missing projected rows");
    return rows;
}

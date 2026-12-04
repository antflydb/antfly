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

// Score each output ID on its own prefix, or generate a reference of the same
// length. Build with the pinned llama.cpp headers and link libllama and
// libggml.
#include "ggml-backend.h"
#include "llama.h"

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <fstream>
#include <memory>
#include <string_view>
#include <vector>

static bool read_ids(const char *path, std::vector<llama_token> &ids) {
  std::ifstream input(path);
  if (!input)
    return false;
  while (input >> std::ws && input.peek() != std::ifstream::traits_type::eof()) {
    llama_token id;
    if (!(input >> id))
      return false;
    ids.push_back(id);
  }
  return input.eof() && !ids.empty();
}

int main(int argc, char **argv) {
  bool greedy = argc == 5 && std::string_view(argv[4]) == "--greedy";
  if (!(argc == 4 || greedy)) {
    std::fprintf(
        stderr,
        "usage: %s MODEL.gguf PROMPT_IDS.txt OUTPUT_IDS.txt [--greedy]\n",
        argv[0]);
    return 2;
  }
  constexpr size_t context = 4352, batch_size = 512;
  std::vector<llama_token> prompt, output;
  if (!read_ids(argv[2], prompt) || !read_ids(argv[3], output) ||
      prompt.size() + output.size() > context) {
    std::fprintf(stderr,
                 "Expected two nonempty whitespace-separated ID files fitting "
                 "%zu context slots\n",
                 context);
    return 2;
  }
  ggml_backend_load_all();
  llama_backend_init();
  auto mp = llama_model_default_params();
  mp.n_gpu_layers = 999;
  std::unique_ptr<llama_model, decltype(&llama_model_free)> model(
      llama_model_load_from_file(argv[1], mp), llama_model_free);
  if (!model)
    return 3;
  const int vocab = llama_vocab_n_tokens(llama_model_get_vocab(model.get()));
  const auto valid = [vocab](llama_token id) { return id >= 0 && id < vocab; };
  if (!std::all_of(prompt.begin(), prompt.end(), valid) ||
      !std::all_of(output.begin(), output.end(), valid))
    return 2;
  auto cp = llama_context_default_params();
  cp.n_ctx = context;
  cp.n_batch = cp.n_ubatch = batch_size;
  cp.flash_attn_type = LLAMA_FLASH_ATTN_TYPE_ENABLED;
  cp.type_k = cp.type_v = GGML_TYPE_F16;
  std::unique_ptr<llama_context, decltype(&llama_free)> ctx(
      llama_init_from_model(model.get(), cp), llama_free);
  if (!ctx)
    return 4;
  for (size_t offset = 0; offset < prompt.size(); offset += batch_size) {
    const int count =
        static_cast<int>(std::min(batch_size, prompt.size() - offset));
    if (llama_decode(ctx.get(),
                     llama_batch_get_one(prompt.data() + offset, count)))
      return 5;
  }
  std::puts("position,token,rank,argmax,log_probability,margin_to_argmax");
  for (size_t i = 0; i < output.size(); ++i) {
    const float *logits = llama_get_logits_ith(ctx.get(), -1);
    if (!logits)
      return 6;
    const int best =
        static_cast<int>(std::max_element(logits, logits + vocab) - logits);
    if (greedy)
      output[i] = best;
    const int token = output[i];
    int rank = 1;
    double mass = 0.0;
    for (int t = 0; t < vocab; ++t) {
      rank += logits[t] > logits[token];
      mass += std::exp(static_cast<double>(logits[t]) - logits[best]);
    }
    const double margin = static_cast<double>(logits[best]) - logits[token];
    std::printf("%zu,%d,%d,%d,%.8f,%.8f\n", i + 1, token, rank, best,
                -margin - std::log(mass), margin);
    if (i + 1 < output.size() &&
        llama_decode(ctx.get(), llama_batch_get_one(output.data() + i, 1)))
      return 5;
  }
  ctx.reset();
  model.reset();
  llama_backend_free();
  return 0;
}

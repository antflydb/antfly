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

// Qualification baseline built with the unmodified llama.cpp release.
#include "ggml-backend.h"
#include "llama.h"
#include <chrono>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <string_view>
#include <vector>
using Clock = std::chrono::steady_clock;
void bench(llama_model *model, llama_context *ctx, const char *path,
           const char *prefix, int steps) {
  std::ifstream file(path);
  if (!file)
    throw std::runtime_error("Cannot read prompt");
  std::string prompt((std::istreambuf_iterator<char>(file)), {});
  auto *vocab = llama_model_get_vocab(model);
  int n = -llama_tokenize(vocab, prompt.data(), prompt.size(), nullptr, 0, true,
                          true);
  std::vector<llama_token> ids(n);
  if (llama_tokenize(vocab, prompt.data(), prompt.size(), ids.data(), n, true,
                     true) != n ||
      n == 0 || steps < 1 || n + steps > int(llama_n_ctx(ctx)))
    throw std::runtime_error("Invalid workload");
  std::ofstream input(std::string(prefix) + ".input", std::ios::binary);
  input.write((char *)ids.data(), 4 * n);
  auto *batch = llama_batch_ext_init(ctx);
  int pos = 0;
  auto step = [&](const llama_token *x, int size) {
    llama_batch_ext_clear(batch);
    for (int k = 0; k < size; k++) {
      int i = llama_batch_ext_add_token(batch, 0, x[k]);
      llama_pos at = pos + k;
      llama_batch_ext_set_pos(batch, i, &at);
    }
    llama_batch_ext_set_output_logits(batch, size - 1, true);
    if (llama_process(ctx, LLAMA_PROCESS_TYPE_DECODE, batch))
      throw std::runtime_error("Decode failed");
    auto next = llama_get_sampled_token_ith(ctx, -1);
    if (next == LLAMA_TOKEN_NULL)
      throw std::runtime_error("No GPU sample");
    pos += size;
    return next;
  };
  for (int trial = 0; trial < 8; trial++) {
    llama_memory_clear(llama_get_memory(ctx), true);
    llama_synchronize(ctx);
    pos = 0;
    std::vector<llama_token> gen(steps + 1);
    auto begin = Clock::now();
    gen[0] = step(ids.data(), n);
    auto mid = Clock::now();
    for (int i = 0; i < steps; i++)
      gen[i + 1] = step(&gen[i], 1);
    auto end = Clock::now();
    double pp = std::chrono::duration<double>(mid - begin).count(),
           tg = std::chrono::duration<double>(end - mid).count();
    std::cout << prefix << " " << trial << " " << n << " " << steps << " " << pp
              << " " << tg << " " << n / pp << " " << steps / tg << std::endl;
    if (!trial) {
      std::ofstream out(std::string(prefix) + ".output", std::ios::binary);
      out.write((char *)gen.data(), gen.size() * 4);
    }
  }
  llama_batch_ext_free(batch);
}
int main(int argc, char **argv) {
  auto p = llama_context_default_params();
  int first_case = 2;
  if (argc > 3 && std::string_view(argv[2]) == "--ubatch") {
    int ubatch = std::stoi(argv[3]);
    if (ubatch < 1 || ubatch > 2048)
      return 2;
    p.n_ubatch = ubatch;
    first_case = 4;
  }
  if (argc < first_case + 3 || (argc - first_case) % 3 != 0)
    return 2;
  ggml_backend_load_all();
  llama_backend_init();
  auto mp = llama_model_default_params();
  mp.n_gpu_layers = 999;
  auto *model = llama_model_load_from_file(argv[1], mp);
  if (!model)
    return 1;
  auto *chain = llama_sampler_chain_init(llama_sampler_chain_default_params());
  llama_sampler_chain_add(chain, llama_sampler_init_greedy());
  llama_sampler_seq_config config{0, chain};
  p.n_ctx = 2048;
  p.n_batch = 2048;
  p.n_seq_max = 1;
  p.n_threads = 8;
  p.n_threads_batch = 8;
  p.flash_attn_type = LLAMA_FLASH_ATTN_TYPE_ENABLED;
  p.n_samplers = 1;
  p.samplers = &config;
  auto *ctx = llama_init_from_model(model, p);
  if (!ctx)
    return 1;
  for (int i = first_case; i < argc; i += 3)
    bench(model, ctx, argv[i], argv[i + 1], std::stoi(argv[i + 2]));
  llama_free(ctx);
  llama_sampler_free(chain);
  llama_model_free(model);
  llama_backend_free();
}

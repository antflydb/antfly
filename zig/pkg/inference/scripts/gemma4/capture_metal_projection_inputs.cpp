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

// Capture the two inputs to the grouped projection replay with b1b770d90.
#include <ggml-backend.h>
#include <llama.h>

#include <array>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <string>
#include <vector>

namespace {
constexpr size_t rows = 896;
constexpr size_t topk = 8;
constexpr size_t width = 2816;

struct Capture {
  std::filesystem::path dir;
  bool ids = false;
  bool hidden = false;
  bool activated = false;
  bool failed = false;
};

bool collect(ggml_tensor *tensor, bool ask, void *user_data) {
  auto &capture = *static_cast<Capture *>(user_data);
  const char *name = ggml_get_name(tensor);
  const bool ids = std::strcmp(name, "ffn_moe_topk-15") == 0;
  const bool hidden = std::strcmp(name, "ffn_norm_2-15") == 0;
  const bool activated = std::strcmp(name, "ffn_moe_geglu-15") == 0;
  if (ask || !(ids || hidden || activated))
    return ids || hidden || activated;
  const size_t values = ids ? topk : (activated ? 704u : width);
  const size_t row_bytes = values * sizeof(float);
  const size_t lanes = activated ? topk : 1u;
  if (tensor->type != (ids ? GGML_TYPE_I32 : GGML_TYPE_F32) ||
      tensor->ne[0] != values || tensor->ne[1] != (activated ? lanes : rows) ||
      tensor->ne[2] != (activated ? rows : 1u) || tensor->ne[3] != 1 ||
      tensor->nb[0] != 4 || tensor->nb[1] < row_bytes) {
    capture.failed = true;
    return false;
  }
  std::vector<char> bytes(ggml_nbytes(tensor));
  ggml_backend_tensor_get(tensor, bytes.data(), 0, bytes.size());
  const char *filename = ids         ? "reference-layer15.u32"
                         : activated ? "reference-layer15-geglu.f32"
                                     : "reference-layer15-hidden.f32";
  std::ofstream out(capture.dir / filename, std::ios::binary);
  for (size_t row = 0; row < rows; ++row) {
    for (size_t lane = 0; lane < lanes; ++lane) {
      const auto offset = activated ? row * tensor->nb[2] + lane * tensor->nb[1]
                                    : row * tensor->nb[1];
      out.write(bytes.data() + offset, row_bytes);
    }
  }
  out.close();
  if (ids)
    capture.ids = out.good();
  else if (activated)
    capture.activated = out.good();
  else
    capture.hidden = out.good();
  return out.good();
}
} // namespace

int main(int argc, char **argv) {
  if (argc != 4) {
    std::fprintf(stderr,
                 "usage: %s MODEL.gguf FIRST_896_TOKENS.i32 OUTPUT_DIR\n",
                 argv[0]);
    return 2;
  }
  std::array<llama_token, rows> tokens{};
  std::ifstream prompt(argv[2], std::ios::binary);
  if (!prompt.read(reinterpret_cast<char *>(tokens.data()), sizeof(tokens)) ||
      prompt.peek() != std::char_traits<char>::eof())
    return 2;
  Capture capture{argv[3]};
  std::filesystem::create_directories(capture.dir);
  ggml_backend_load_all();
  llama_backend_init();
  auto mp = llama_model_default_params();
  mp.n_gpu_layers = 999;
  auto *model = llama_model_load_from_file(argv[1], mp);
  if (!model)
    return 1;
  auto cp = llama_context_default_params();
  cp.n_ctx = 1024;
  cp.n_batch = cp.n_ubatch = rows;
  cp.flash_attn_type = LLAMA_FLASH_ATTN_TYPE_ENABLED;
  cp.cb_eval = collect;
  cp.cb_eval_user_data = &capture;
  auto *ctx = llama_init_from_model(model, cp);
  bool ok = false;
  if (ctx) {
    auto batch = llama_batch_get_one(tokens.data(), tokens.size());
    ok = llama_decode(ctx, batch) == 0;
    llama_synchronize(ctx);
    llama_free(ctx);
  }
  llama_model_free(model);
  llama_backend_free();
  return ok && !capture.failed && capture.ids && capture.hidden &&
                 capture.activated
             ? 0
             : 1;
}

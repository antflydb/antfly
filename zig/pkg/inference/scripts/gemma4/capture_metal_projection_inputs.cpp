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

// Capture layer-15 expert operands during prefill or forced-history decode with
// b1b770d90.
#include <ggml-backend.h>
#include <gguf.h>
#include <llama.h>

#include <algorithm>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <limits>
#include <string>
#include <vector>

namespace {
constexpr size_t chunk = 896;
constexpr size_t topk = 8;
constexpr size_t width = 2816;

struct Capture {
  std::filesystem::path dir;
  size_t rows = chunk;
  bool enabled = true;
  bool ids = false;
  bool hidden = false;
  bool activated = false;
  bool failed = false;
  bool head = false;
  bool gate_up = false;
  bool down = false;
  bool router = false;
  bool capture_phases = false;
  unsigned phase_mask = 0;
};

// ggml attention inputs are views. Preserve strides, masked padding and
// physical bytes so the pinned backend can recreate its original graph.
bool write_phase_tensor(const std::filesystem::path &path,
                        ggml_tensor *tensor) {
  std::vector<char> data(ggml_nbytes(tensor));
  ggml_backend_tensor_get(tensor, data.data(), 0, data.size());
  std::ofstream bytes(path, std::ios::binary);
  bytes.write(data.data(), data.size());
  bytes.close();
  std::ofstream meta(path.string() + ".meta");
  meta << tensor->type;
  for (auto dim : tensor->ne)
    meta << ' ' << dim;
  for (auto stride : tensor->nb)
    meta << ' ' << stride;
  meta << '\n';
  meta.close();
  return bytes.good() && meta.good();
}

int decode_phase(ggml_tensor *tensor) {
  if (!tensor->src[0])
    return -1;
  const std::string source = ggml_get_name(tensor->src[0]);
  if (tensor->op == GGML_OP_FLASH_ATTN_EXT) {
    if (source == "Qcur_pos-0 (view) (permuted)")
      return 0;
    if (source == "Qcur_pos-5 (view) (permuted)")
      return 1;
  }
  if (tensor->op == GGML_OP_MUL_MAT) {
    if (source == "blk.15.ffn_gate.weight")
      return 2;
    if (source == "blk.15.ffn_up.weight")
      return 3;
    if (source == "blk.15.ffn_down.weight")
      return 4;
  }
  return -1;
}

bool write_phase(Capture &capture, ggml_tensor *tensor, unsigned phase) {
  const auto name = phase == 0   ? "local"
                    : phase == 1 ? "global"
                                 : ggml_get_name(tensor->src[0]);
  const auto prefix = capture.dir / name;
  const auto output = prefix.string() + ".-1";
  if (!write_phase_tensor(output, tensor))
    return false;
  std::ofstream params(output + ".params", std::ios::binary);
  params.write(reinterpret_cast<const char *>(tensor->op_params),
               sizeof(tensor->op_params));
  params.close();
  if (!params.good())
    return false;
  const int inputs = phase < 2 ? 4 : 2;
  for (int i = 0; i < inputs; ++i) {
    if (!tensor->src[i] ||
        !write_phase_tensor(prefix.string() + "." + std::to_string(i),
                            tensor->src[i]))
      return false;
  }
  capture.phase_mask |= 1u << phase;
  return true;
}

bool collect(ggml_tensor *tensor, bool ask, void *user_data) {
  auto &capture = *static_cast<Capture *>(user_data);
  if (!capture.enabled)
    return false;
  if (capture.capture_phases) {
    const int phase = decode_phase(tensor);
    if (phase >= 0) {
      if (ask)
        return true;
      if (!write_phase(capture, tensor, static_cast<unsigned>(phase)))
        capture.failed = true;
      return !capture.failed;
    }
  }
  const auto rows = capture.rows;
  const char *name = ggml_get_name(tensor);
  const bool ids = std::strcmp(name, "ffn_moe_topk-15") == 0;
  const bool hidden = std::strcmp(name, "ffn_norm_2-15") == 0;
  const bool activated = std::strcmp(name, "ffn_moe_geglu-15") == 0;
  const bool head =
      rows == 1 && tensor->op == GGML_OP_MUL_MAT && tensor->src[0] &&
      std::strcmp(ggml_get_name(tensor->src[0]), "token_embd.weight") == 0;
  const char *weights = tensor->src[0] ? ggml_get_name(tensor->src[0]) : "";
  const bool indexed = rows == 1 && tensor->op == GGML_OP_MUL_MAT_ID;
  const bool gate_up =
      indexed && std::strcmp(weights, "blk.15.ffn_gate_up_exps.weight") == 0;
  const bool down =
      indexed && std::strcmp(weights, "blk.15.ffn_down_exps.weight") == 0;
  const bool router = rows == 1 && tensor->op == GGML_OP_MUL_MAT &&
                      std::strcmp(weights, "blk.15.ffn_gate_inp.weight") == 0;
  const bool wanted =
      ids || hidden || activated || head || gate_up || down || router;
  if (ask || !wanted)
    return wanted;
  if (head || gate_up || down || router) {
    const auto *value = (head || router) ? tensor->src[1] : tensor;
    const size_t count =
        (head || router) ? width : topk * (gate_up ? 1408 : width);
    if (!value || value->type != GGML_TYPE_F32 ||
        ggml_nelements(value) != int64_t(count) || !ggml_is_contiguous(value)) {
      capture.failed = true;
      return false;
    }
    std::vector<float> data(count);
    ggml_backend_tensor_get(value, data.data(), 0, count * sizeof(float));
    const char *file = head      ? "reference-head-input.f32"
                       : router  ? "reference-router-input.f32"
                       : gate_up ? "reference-gate-up.f32"
                                 : "reference-down.f32";
    std::ofstream out(capture.dir / file, std::ios::binary);
    out.write(reinterpret_cast<const char *>(data.data()),
              count * sizeof(float));
    out.close();
    if (head)
      capture.head = out.good();
    else if (router)
      capture.router = out.good();
    else if (gate_up)
      capture.gate_up = out.good();
    else
      capture.down = out.good();
    return out.good();
  }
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
  // The optional history ends with the forced token whose one-row expert
  // inputs we capture. All preceding tokens only populate the KV cache.
  const bool phases = argc == 6 && std::strcmp(argv[5], "--phase-inputs") == 0;
  if (argc != 4 && argc != 5 && !phases) {
    std::fprintf(stderr,
                 "usage: %s MODEL.gguf PROMPT.i32 OUTPUT_DIR [HISTORY.i32 "
                 "[--phase-inputs]]\n",
                 argv[0]);
    return 2;
  }
  const bool decode = argc >= 5;
  std::vector<llama_token> tokens;
  auto append = [&](const char *path) {
    std::ifstream file(path, std::ios::binary | std::ios::ate);
    const std::streamoff size = file.tellg();
    if (size <= 0 || size % sizeof(llama_token) != 0 ||
        size_t(size) / sizeof(llama_token) >
            size_t(std::numeric_limits<int32_t>::max()) - tokens.size())
      return false;
    const size_t start = tokens.size();
    tokens.resize(start + size_t(size) / sizeof(llama_token));
    file.seekg(0);
    return bool(
        file.read(reinterpret_cast<char *>(tokens.data() + start), size));
  };
  if (!append(argv[2]))
    return 2;
  const size_t prompt_size = tokens.size();
  if (decode ? !append(argv[4]) : prompt_size != chunk)
    return 2;
  Capture capture{argv[3], decode ? 1u : chunk, !decode};
  capture.capture_phases = phases;
  std::filesystem::create_directories(capture.dir);
  if (decode) {
    gguf_init_params params{};
    params.no_alloc = true;
    auto *meta = gguf_init_from_file(argv[1], params);
    if (!meta)
      return 1;
    std::ofstream offsets(capture.dir / "weight-offsets.tsv");
    for (auto name :
         {"blk.15.ffn_gate_up_exps.weight", "blk.15.ffn_down_exps.weight",
          "token_embd.weight", "blk.15.ffn_gate_inp.weight"}) {
      const auto idx = gguf_find_tensor(meta, name);
      const auto type = std::strcmp(name, "token_embd.weight") == 0
                            ? GGML_TYPE_Q6_K
                        : std::strcmp(name, "blk.15.ffn_gate_inp.weight") == 0
                            ? GGML_TYPE_F32
                            : GGML_TYPE_Q4_0;
      if (idx < 0 || gguf_get_tensor_type(meta, idx) != type) {
        gguf_free(meta);
        return 1;
      }
      offsets << name << '\t'
              << gguf_get_data_offset(meta) + gguf_get_tensor_offset(meta, idx)
              << '\n';
    }
    gguf_free(meta);
    offsets.close();
    if (!offsets.good())
      return 1;
  }
  ggml_backend_load_all();
  llama_backend_init();
  auto mp = llama_model_default_params();
  mp.n_gpu_layers = 999;
  auto *model = llama_model_load_from_file(argv[1], mp);
  if (!model)
    return 1;
  auto cp = llama_context_default_params();
  cp.n_ctx = uint32_t(std::max(size_t(1024), tokens.size()));
  cp.n_batch = cp.n_ubatch = chunk;
  cp.flash_attn_type = LLAMA_FLASH_ATTN_TYPE_ENABLED;
  cp.cb_eval = collect;
  cp.cb_eval_user_data = &capture;
  auto *ctx = llama_init_from_model(model, cp);
  bool ok = false;
  if (ctx) {
    ok = true;
    if (decode) {
      for (size_t offset = 0; ok && offset < prompt_size; offset += chunk) {
        auto batch =
            llama_batch_get_one(tokens.data() + offset,
                                int32_t(std::min(chunk, prompt_size - offset)));
        ok = llama_decode(ctx, batch) == 0;
      }
      for (size_t i = prompt_size; ok && i + 1 < tokens.size(); ++i) {
        auto batch = llama_batch_get_one(tokens.data() + i, 1);
        ok = llama_decode(ctx, batch) == 0;
      }
      llama_synchronize(ctx);
      capture.enabled = true;
    }
    if (ok) {
      auto batch = llama_batch_get_one(decode ? &tokens.back() : tokens.data(),
                                       int32_t(capture.rows));
      ok = llama_decode(ctx, batch) == 0;
    }
    llama_synchronize(ctx);
    llama_free(ctx);
  }
  llama_model_free(model);
  llama_backend_free();
  return ok && (!phases || capture.phase_mask == 31u) && !capture.failed &&
                 capture.ids && capture.hidden && capture.activated &&
                 (!decode || (capture.head && capture.gate_up && capture.down &&
                              capture.router))
             ? 0
             : 1;
}

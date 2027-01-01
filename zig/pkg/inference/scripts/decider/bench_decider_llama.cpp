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

//
// Offline baseline using llama.cpp's C API and BF16 PplxDeciderModel GGUF.
// Bypass the single-question template. Feed the publisher's joint token IDs
// and request only the marker rows, with full attention set to non-causal.
#include <llama.h>
#include <nlohmann/json.hpp>

#include <algorithm>
#include <chrono>
#include <cmath>
#include <fstream>
#include <iostream>
#include <stdexcept>
#include <vector>

using json = nlohmann::json;
using clock_type = std::chrono::steady_clock;

static std::vector<double> probabilities(std::vector<double> values, double temperature) {
    const double max_value = *std::max_element(values.begin(), values.end());
    double sum = 0;
    for (auto &value : values) {
        value = std::exp((value - max_value) / temperature);
        sum += value;
    }
    if (!std::isfinite(sum) || sum <= 0)
        throw std::runtime_error("invalid logits");
    for (auto &value : values) value /= sum;
    return values;
}

static void measure(llama_context *ctx, const json &config, const json &cases, int runs) {
    auto *batch = llama_batch_ext_init(ctx);
    const auto codes = config.at("token_ids").get<std::vector<int>>();
    const double temperature = config.at("temperature");
    std::vector<int> outputs;
    std::vector<std::vector<double>> reference;
    int tokens = 0;
    for (size_t row = 0; row < cases.size(); ++row) {
        const auto &item = cases.at(row);
        const auto &markers = item.at("markers");
        const auto &ids = item.at("ids");
        size_t q = 0;
        for (int pos = 0; pos < (int)ids.size(); ++pos) {
            const int idx = llama_batch_ext_add_token(batch, row, ids.at(pos));
            const bool marker = q < markers.size() && pos == markers.at(q);
            if (idx != tokens++ || !llama_batch_ext_set_pos(batch, idx, &pos) ||
                !llama_batch_ext_set_output_logits(batch, idx, marker))
                throw std::runtime_error("invalid batch");
            if (marker) {
                outputs.push_back(idx);
                reference.push_back(probabilities(item.at("logits").at(q++), temperature));
            }
        }
        if (q != markers.size())
            throw std::runtime_error("missing marker");
    }

    std::vector<int64_t> ns;
    auto got = reference;
    for (int rep = -3; rep < runs; ++rep) {
        const auto start = clock_type::now();
        llama_memory_clear(llama_get_memory(ctx), false);
        if (llama_process(ctx, LLAMA_PROCESS_TYPE_DECODE, batch) != 0)
            throw std::runtime_error("llama_process failed");
        for (size_t q = 0; q < outputs.size(); ++q) {
            auto *logits = llama_get_logits_ith(ctx, outputs[q]);
            if (!logits)
                throw std::runtime_error("missing logits");
            for (size_t j = 0; j < got[q].size(); ++j) got[q][j] = logits[codes.at(j)];
            got[q] = probabilities(got[q], temperature);
        }
        const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(clock_type::now() - start);
        if (rep >= 0)
            ns.push_back(elapsed.count());
    }
    llama_batch_ext_free(batch);
    double error = 0;
    int flips = 0;
    auto best = [](const auto &v) { return std::max_element(v.begin(), v.end()) - v.begin(); };
    for (size_t q = 0; q < got.size(); ++q) {
        flips += best(got[q]) != best(reference[q]);
        for (size_t j = 0; j < got[q].size(); ++j) error = std::max(error, std::abs(got[q][j] - reference[q][j]));
    }
    std::cout << "DECIDER_BENCH "
              << json{{"engine", "llama.cpp"},
                      {"batch", cases.size()},
                      {"tokens", tokens},
                      {"decisions", outputs.size()},
                      {"ns", ns},
                      {"max_dprob", error},
                      {"flips", flips}}
                     .dump()
              << std::endl;
}

int main(int argc, char **argv) {
    if (argc != 5) {
        std::cerr << "usage: bench-llama MODEL.gguf decision_config.json fixture.json RUNS\n";
        return 2;
    }
    const auto config = json::parse(std::ifstream(argv[2]));
    const auto cases = json::parse(std::ifstream(argv[3]));
    const int runs = std::stoi(argv[4]);
    if (runs < 1 || cases.empty())
        return 2;
    llama_backend_init();
    auto mp = llama_model_default_params();
    mp.n_gpu_layers = 999;
    auto *model = llama_model_load_from_file(argv[1], mp);
    if (!model || !llama_supports_gpu_offload())
        return 1;
    auto cp = llama_context_default_params();
    cp.n_seq_max = cases.size();
    uint32_t longest = 0, total = 0;
    for (const auto &item : cases) {
        const uint32_t n = item.at("ids").size();
        longest = std::max(longest, n);
        total += n;
    }
    cp.n_ctx = ((longest + 255) / 256 * 256) * cp.n_seq_max;
    cp.n_batch = cp.n_ubatch = total;
    cp.attention_type = LLAMA_ATTENTION_TYPE_NON_CAUSAL;
    cp.flash_attn_type = LLAMA_FLASH_ATTN_TYPE_ENABLED;
    cp.n_threads = cp.n_threads_batch = 8;
    auto *ctx = llama_init_from_model(model, cp);
    if (!ctx || llama_get_causal_attn(ctx))
        return 1;
    for (const auto &item : cases) measure(ctx, config, json::array({item}), runs);
    measure(ctx, config, cases, runs);
    llama_free(ctx);
    llama_model_free(model);
    llama_backend_free();
}

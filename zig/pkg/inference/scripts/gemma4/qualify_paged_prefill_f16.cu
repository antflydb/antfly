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

#include <algorithm>
#include <cmath>
#include <cuda.h>
#include <cuda_fp16.h>
#include <cuda_runtime.h>
#include <vector>

#include <cstdio>
#include <cstring>
#define CK(x)                                                                  \
  do {                                                                         \
    auto err = (x);                                                            \
    if (err != cudaSuccess) {                                                  \
      printf("%s: %s\n", #x, cudaGetErrorString(err));                         \
      return 3;                                                                \
    }                                                                          \
  } while (0)
template <class... Args>
CUresult launch(CUfunction f, unsigned grid, unsigned block, unsigned smem,
                Args... a) {
  void *params[] = {(void *)(&a)...};
  return cuLaunchKernel(f, grid, 1, 1, block, 1, 1, smem, 0, params, nullptr);
}
int main(int argc, char **argv) {
  const bool page16 = argc == 4 && !std::strcmp(argv[3], "--two-pass-page16");
  const bool two_pass =
      page16 || (argc == 4 && !std::strcmp(argv[3], "--two-pass"));
  const unsigned page_size = page16 ? 16 : 32;
  if (argc != 3 && !two_pass) {
    std::fprintf(stderr,
                 "usage: %s CONTROL.fatbin CANDIDATE.fatbin "
                 "[--two-pass|--two-pass-page16]\n",
                 argv[0]);
    return 5;
  }
  std::puts("query_rows,live_keys,head_dim,kv_heads,page_layout,checked,max_"
            "abs_error");
  CK(cudaFree(0));
  CUmodule module;
  CUfunction fn;
  if (cuModuleLoad(&module, argv[1]) ||
      cuModuleGetFunction(&fn, module,
                          "termite_gqa_attention_decode_turboquant_f32"))
    return 6;
  CUmodule cand;
  CUfunction candidate;
  if (cuModuleLoad(&cand, argv[2]) ||
      cuModuleGetFunction(&candidate, cand,
                          "antfly_paged_attention_f16_q2_f32"))
    return 6;
  CUfunction scores_kernel, local_scores_kernel, values_kernel,
      wide_values_kernel;
  float *weights = nullptr;
  constexpr size_t scratch_bytes = 32U << 20;
  if (two_pass) {
    if (cuModuleGetFunction(&scores_kernel, cand,
                            "antfly_paged_weights_f16_q2_f32") ||
        cuModuleGetFunction(&values_kernel, cand,
                            "antfly_paged_values_f16_q8_c128_f32"))
      return 6;
    if (page16 &&
        cuModuleGetFunction(&local_scores_kernel, cand,
                            "antfly_paged_weights_f16_hd256_page16_q2_f32"))
      return 6;
    if (cuModuleGetFunction(&wide_values_kernel, cand,
                            "antfly_paged_values_f16_q4_c256_f32"))
      return 6;
    CK(cudaMalloc(&weights, scratch_bytes));
  }
  for (unsigned n : {17, 256, 1024})
    for (unsigned d : {256, 512})
      // Identity, mapped, sparse reversed, all missing, and queries preceding
      // the KV origin.
      for (unsigned layout : {0, 1, 2, 3, 4}) {
        constexpr unsigned kvn = 3750, kv_origin = 17;
        const unsigned query_origin =
            layout == 4 ? kv_origin - 2 : kv_origin + kvn - n;
        unsigned window = d == 256 ? 1024 : 0;
        unsigned h = 16, kvh = d == 256 || layout == 2 ? 8 : 2,
                 capacity = kvn - 3;
        size_t nq = (size_t)n * h * d, nk = (size_t)capacity * kvh * d;
        std::vector<float> q(nq), a(nq), b(nq);
        std::vector<half> k(nk), v(nk);
        unsigned rng = 12345;
        auto r = [&]() {
          rng = 1664525 * rng + 1013904223;
          return (int(rng >> 12) - 524288) / 524288.0f;
        };
        for (auto &x : q)
          x = r();
        for (auto &x : k)
          x = __float2half(r());
        for (auto &x : v)
          x = __float2half(r());
        float *qg, *out;
        half *kg, *vg;
        unsigned *tab;
        std::vector<unsigned> blocks((capacity + page_size - 1) / page_size);
        for (unsigned i = 0; i < blocks.size(); ++i)
          blocks[i] = layout == 3 || (layout == 2 && i % 3 == 1)
                          ? 0xffffffffu
                          : (layout == 1 ? i : blocks.size() - 1 - i);
        CK(cudaMalloc(&tab, blocks.size() * 4));
        CK(cudaMemcpy(tab, blocks.data(), blocks.size() * 4,
                      cudaMemcpyHostToDevice));
        CK(cudaMalloc(&qg, nq * 4));
        CK(cudaMalloc(&out, nq * 4));
        CK(cudaMalloc(&kg, nk * 2));
        CK(cudaMalloc(&vg, nk * 2));
        CK(cudaMemcpy(qg, q.data(), nq * 4, cudaMemcpyHostToDevice));
        CK(cudaMemcpy(kg, k.data(), nk * 2, cudaMemcpyHostToDevice));
        CK(cudaMemcpy(vg, v.data(), nk * 2, cudaMemcpyHostToDevice));

#define ARGS(dst, src, count, pos)                                             \
  dst, src, (unsigned char *)kg, (unsigned char *)vg,                          \
      (layout == 0 ? nullptr : tab), nullptr, nullptr, 1, count, kvn, h, kvh,  \
      d, pos, kv_origin, window, kvn + kv_origin, 0, 0, kvh * d * 2,           \
      kvh * d * 2, kvh * d * 2, (unsigned)blocks.size(), page_size, 2, 2,      \
      capacity, nullptr

        for (unsigned mode = 0; mode < (two_pass ? 3u : 2u); ++mode) {
          CK(cudaMemset(out, 255, nq * 4));
          if (mode == 2) {
            const size_t scratch_rows =
                scratch_bytes / (h * (kvn + 1) * sizeof(float));
            for (unsigned offset = 0; offset < n;) {
              unsigned count = std::min<size_t>(n - offset, scratch_rows);
              const size_t index = size_t(offset) * h * d;
              const unsigned value_rows = count >= 128 ? 4 : 8;
              const unsigned value_columns = count >= 128 ? 256 : 128;
              const unsigned value_blocks =
                  ((count + value_rows - 1) / value_rows) * h *
                  (d / value_columns);
              if (launch(page16 && d == 256 ? local_scores_kernel
                                            : scores_kernel,
                         ((count + 1) / 2) * h, 128, 0,
                         ARGS(weights, qg + index, count,
                              query_origin + offset)) != CUDA_SUCCESS ||
                  launch(count >= 128 ? wide_values_kernel : values_kernel,
                         value_blocks, 64, 0,
                         ARGS(out + index, weights, count,
                              query_origin + offset)) != CUDA_SUCCESS)
                return 7;
              offset += count;
            }
          } else if (mode) {
            if (launch(candidate, ((n + 1) / 2) * h, 256, kvn * 8,
                       ARGS(out, qg, n, query_origin)) != CUDA_SUCCESS)
              return 7;
          } else if (launch(fn, n * h, d, kvn * 4,
                            ARGS(out, qg, n, query_origin)) != CUDA_SUCCESS)
            return 7;

          CK(cudaMemcpy(b.data(), out, nq * 4, cudaMemcpyDeviceToHost));
          if (!mode) {
            a = b;
            for (float x : a)
              if (!isfinite(x))
                return 11;
          }
          if (mode == 1) {
            double maxerr = 0;
            unsigned checked = 0;
            for (unsigned qi : {0u, n / 2, n - 1})
              for (unsigned head : {0u, h / 2, h - 1}) {
                unsigned end =
                    query_origin + qi < kv_origin
                        ? 0
                        : std::min(kvn, query_origin + qi - kv_origin + 1);
                unsigned start = window && end > window ? end - window : 0;
                std::vector<double> dots(end - start, -INFINITY), av(d, 0);
                double mx = -INFINITY, den = 0;
                for (unsigned j = start; j < end; j++) {
                  unsigned p = layout ? blocks[j / page_size] : j / page_size;
                  if (p >= blocks.size() ||
                      page_size * p + j % page_size >= capacity)
                    continue;
                  size_t at = ((size_t)(page_size * p + j % page_size) * kvh +
                               head / (h / kvh)) *
                              d;
                  double dot = 0;
                  for (unsigned col = 0; col < d; ++col)
                    dot += (double)q[((size_t)qi * h + head) * d + col] *
                           __half2float(k[at + col]);
                  dots[j - start] = dot / std::sqrt((double)d);
                  mx = std::max(mx, dots[j - start]);
                }
                for (unsigned j = start; j < end; j++) {
                  if (!std::isfinite(dots[j - start]))
                    continue;
                  double weight = std::exp(dots[j - start] - mx);
                  den += weight;
                  unsigned p = layout ? blocks[j / page_size] : j / page_size;
                  size_t at = ((size_t)(page_size * p + j % page_size) * kvh +
                               head / (h / kvh)) *
                              d;
                  for (unsigned col = 0; col < d; ++col)
                    av[col] += weight * __half2float(v[at + col]);
                }
                for (unsigned col = 0; col < d; ++col) {
                  double diff = std::abs(b[((size_t)qi * h + head) * d + col] -
                                         (den ? av[col] / den : 0));
                  maxerr = std::max(maxerr, diff);
                  ++checked;
                }
              }
            printf("%u,%u,%u,%u,%u,%u,%.12g\n", n, kvn, d, kvh, layout, checked,
                   maxerr);
            if (maxerr > 0.00001)
              return 12;
          }

          if (mode && memcmp(a.data(), b.data(), nq * sizeof(float))) {
            printf("MISMATCH %u %u %u\n", n, d, window);
            return 4;
          }
        }
        CK(cudaFree(tab));
        CK(cudaFree(out));
        CK(cudaFree(qg));
        CK(cudaFree(kg));
        CK(cudaFree(vg));
      }
  if (weights)
    CK(cudaFree(weights));
}

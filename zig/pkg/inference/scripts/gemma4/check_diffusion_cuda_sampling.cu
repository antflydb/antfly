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
#include <cerrno>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <cuda_bf16.h>
#include <cuda_runtime.h>
#include <random>
#include <vector>
#define CK(call)                                                               \
  do {                                                                         \
    cudaError_t e = (call);                                                    \
    if (e != cudaSuccess) {                                                    \
      fprintf(stderr, "%s: %s\n", #call, cudaGetErrorString(e));               \
      return 2;                                                                \
    }                                                                          \
  } while (0)
// One outcome per canvas position. Both token IDs and the entropy feed the next
// refinement.
struct Outcome {
  unsigned argmax, sample;
  float entropy;
};
__global__ void sample_canvas(const float *logits, unsigned short *signal,
                              float *weights, const float *uniforms,
                              Outcome *out, unsigned vocab, float temp) {
  // Contiguous vocabulary spans preserve the CDF order for categorical
  // sampling.
  constexpr int T = 256;
  __shared__ double sums[T], moments[T];
  __shared__ float peaks[T];
  __shared__ unsigned ids[T];
  unsigned lane = threadIdx.x, row = blockIdx.x;
  size_t offset = (size_t)row * vocab;
  unsigned span = (vocab + T - 1) / T, begin = min(vocab, span * lane),
           end = min(vocab, begin + span);
  float peak = -INFINITY;
  unsigned best = begin;
  for (unsigned j = begin; j < end; j++) {
    float v = __fdiv_rn(logits[offset + j], temp);
    signal[offset + j] = __bfloat16_as_ushort(__float2bfloat16_rn(v));
    if (v > peak) {
      peak = v;
      best = j;
    }
  }
  peaks[lane] = peak;
  ids[lane] = best;
  __syncthreads();
  for (unsigned k = T / 2; k; k /= 2) {
    if (lane < k &&
        (peaks[lane + k] > peaks[lane] ||
         (peaks[lane + k] == peaks[lane] && ids[lane + k] < ids[lane]))) {
      peaks[lane] = peaks[lane + k];
      ids[lane] = ids[lane + k];
    }
    __syncthreads();
  }
  peak = peaks[0];
  double sum = 0, moment = 0;
  for (unsigned j = begin; j < end; j++) {
    float delta = __fdiv_rn(logits[offset + j], temp) - peak;
    float weight = expf(delta);
    weights[offset + j] = weight;
    sum += weight;
    if (weight > 0)
      moment += (double)weight * delta;
  }
  sums[lane] = sum;
  moments[lane] = moment;
  __syncthreads();
  if (!lane) {
    double total = 0, weighted = 0;
    for (unsigned i = 0; i < T; i++) {
      double mass = sums[i];
      sums[i] = total;
      total += mass;
      weighted += moments[i];
    }
    moments[0] = total * uniforms[row];
    out[row].argmax = ids[0];
    out[row].entropy = log(total) - weighted / total;
    // One lane owns the selected cumulative-mass interval.
    unsigned owner = 0;
    while (owner + 1 < T && sums[owner + 1] <= moments[0])
      owner++;
    ids[0] = owner;
  }
  __syncthreads();
  if (lane == ids[0]) {
    double cumulative = sums[lane];
    for (unsigned j = begin; j < end; j++) {
      cumulative += weights[offset + j];
      if (cumulative > moments[0]) {
        out[row].sample = j;
        break;
      }
    }
  }
}
int main(int argc, char **argv) {
  if (argc != 3) {
    fprintf(stderr,
            "usage: %s first-refinement.safetensors first-logits-byte-offset\n",
            argv[0]);
    return 1;
  }
  const unsigned rows = 256, vocab = 262144;
  const size_t count = (size_t)rows * vocab;
  std::vector<float> x(count), scratch(vocab), u(rows);
  std::vector<unsigned short> bits(count);
  std::vector<Outcome> pred(rows);
  char *end = nullptr;
  errno = 0;
  const long long offset = std::strtoll(argv[2], &end, 10);
  if (errno || end == argv[2] || *end || offset < 8) {
    fprintf(stderr, "invalid offset for first_logits\n");
    return 1;
  }
  FILE *f = fopen(argv[1], "rb");
  if (!f || fseeko(f, offset, SEEK_SET) ||
      fread(x.data(), sizeof(float), count, f) != count) {
    fprintf(stderr, "cannot read the 256 by 262144 float32 logit matrix\n");
    return 1;
  }
  fclose(f);
  float *dx, *dw, *du;
  unsigned short *ds;
  Outcome *dy;
  CK(cudaMalloc(&dx, count * 4));
  CK(cudaMalloc(&dw, count * 4));
  CK(cudaMalloc(&ds, count * 2));
  CK(cudaMalloc(&du, rows * 4));
  CK(cudaMalloc(&dy, rows * sizeof(Outcome)));
  CK(cudaMemcpy(dx, x.data(), count * 4, cudaMemcpyHostToDevice));
  std::mt19937 rng(17);
  for (unsigned i = 0; i < rows; i++)
    u[i] = float(rng() >> 8) * 0x1p-24f;
  u[0] = 0;
  u[1] = std::nextafter(1.f, 0.f);
  u[2] = 0.5f;
  CK(cudaMemcpy(du, u.data(), rows * 4, cudaMemcpyHostToDevice));
  cudaEvent_t a, b;
  CK(cudaEventCreate(&a));
  CK(cudaEventCreate(&b));
  for (float t : {0.5f, 1.f, 1.5f}) {
    CK(cudaMemset(dy, 0xff, rows * sizeof(Outcome)));
    auto launch = [&]() {
      sample_canvas<<<rows, 256>>>(dx, ds, dw, du, dy, vocab, t);
    };
    launch();
    CK(cudaDeviceSynchronize());
    CK(cudaMemcpy(pred.data(), dy, rows * sizeof(Outcome),
                  cudaMemcpyDeviceToHost));
    CK(cudaMemcpy(bits.data(), ds, count * 2, cudaMemcpyDeviceToHost));
    double maxerr = 0;
    unsigned wrong = 0;
    size_t changed = 0;
    for (unsigned r = 0; r < rows; r++) {
      unsigned best = 0;
      float peak = -INFINITY;
      for (unsigned j = 0; j < vocab; j++) {
        size_t pos = (size_t)r * vocab + j;
        float v = x[pos] / t;
        if (!std::isfinite(v))
          return 3;
        uint32_t word;
        memcpy(&word, &v, 4);
        unsigned short bf = (word + 0x7fffu + ((word >> 16) & 1u)) >> 16;
        changed += bits[pos] != bf;
        if (v > peak) {
          peak = v;
          best = j;
        }
        scratch[j] = v;
      }
      double sum = 0, moment = 0;
      for (float &w : scratch) {
        float delta = w - peak;
        w = std::exp(delta);
        sum += w;
        if (w > 0)
          moment += (double)w * delta;
      }
      double acc = 0;
      unsigned j = 0;
      for (; j < vocab; j++) {
        acc += scratch[j];
        if (acc > u[r] * sum)
          break;
      }
      wrong += (best != pred[r].argmax || j != pred[r].sample);
      if (!std::isfinite(pred[r].entropy))
        return 4;
      maxerr = std::max(maxerr, std::abs((double)pred[r].entropy -
                                         (std::log(sum) - moment / sum)));
    }
    printf("temp=%.1f token_errors=%u conditioning_errors=%zu "
           "entropy_max_abs=%.9g",
           t, wrong, changed, maxerr);
    for (int rep = 0; rep < 5; rep++) {
      CK(cudaEventRecord(a));
      launch();
      CK(cudaEventRecord(b));
      CK(cudaEventSynchronize(b));
      float ms;
      CK(cudaEventElapsedTime(&ms, a, b));
      printf(" %.3f", ms);
    }
    puts("");
    fflush(stdout);
    if (wrong || changed || maxerr > 0.00001)
      return 4;
  }
}

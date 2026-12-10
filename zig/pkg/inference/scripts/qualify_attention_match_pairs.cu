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

// CUDA regression for fitting, rejection, storage rounding and logical append.
// nvcc -std=c++17 -arch=sm_121 -O2 qualify_attention_match_pairs.cu -o qualify
#include "../src/ops/cuda/kernels/attention_match_pairs.cu"
#include <algorithm>
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <numeric>
#include <string>
#include <vector>

static void check(cudaError_t e) {
  if (e != cudaSuccess) {
    fprintf(stderr, "%s\n", cudaGetErrorString(e));
    exit(1);
  }
}
template <typename T> struct Mirror {
  std::vector<T> host;
  T *device;
  explicit Mirror(size_t count) : host(count) {
    check(cudaMalloc(&device, count * sizeof(T)));
  }
  ~Mirror() { check(cudaFree(device)); }
  void upload() {
    check(cudaMemcpy(device, host.data(), host.size() * sizeof(T),
                     cudaMemcpyHostToDevice));
  }
  void download() {
    check(cudaMemcpy(host.data(), device, host.size() * sizeof(T),
                     cudaMemcpyDeviceToHost));
  }
  T &operator[](size_t i) { return host[i]; }
};
template <bool BF> static unsigned short bits(float value) {
  if constexpr (BF)
    return __bfloat16_as_ushort(__float2bfloat16_rn(value));
  return __half_as_ushort(__float2half_rn(value));
}

template <bool BF, unsigned D> static void verify() {
  const unsigned heads = 2, groups = 3, prefix = 48, capacity = 56, protect = 4,
                 pairs = 18;
  const unsigned training = 3, heldout = 2, width = heads * D;
  PairParams p{};
  p.heads = heads;
  p.groups = groups;
  p.dim = D;
  p.protected_rows = protect;
  p.pairs = pairs;
  p.capacity = capacity;
  p.prefix = prefix;
  p.count = training;
  p.formats = 3;
  Mirror<unsigned short> keys(capacity * width), values(capacity * width),
      fit_k(pairs * width), fit_v(pairs * width);
  p.keys = keys.device;
  p.values = values.device;
  p.fit_k = fit_k.device;
  p.fit_v = fit_v.device;
  Mirror<float> errors(4 * heldout * heads * groups);
  p.errors = errors.device;
  Mirror<uint2> members(pairs * heads);
  p.members = members.device;
  Mirror<float> risk(pairs * heads);
  Mirror<unsigned> order(pairs * heads);
  p.risk = risk.device;
  p.order = order.device;
  using Query = typename std::conditional<BF, unsigned short, float>::type;
  Mirror<Query> queries((training + heldout) * groups * width);
  p.queries = queries.device;
  for (unsigned row = 0; row < capacity; ++row)
    for (unsigned h = 0; h < heads; ++h)
      for (unsigned d = 0; d < D; ++d) {
        unsigned i = (row * heads + h) * D + d;
        // Identical keys, distinct values in head zero. Head one has two keys
        // distinguished only by the held-out queries; pairing must reject it.
        keys[i] = bits<BF>(h && !d ? (row % 2 ? 4.f : -4.f) : .125f);
        values[i] = bits<BF>(row % 2 ? .25f : .75f);
      }
  for (unsigned r = 0; r < training + heldout; ++r)
    for (unsigned h = 0; h < heads * groups; ++h)
      for (unsigned d = 0; d < D; ++d) {
        float x = (r >= training && !d) ? sqrtf(float(D)) : 0.f;
        queries[(r * heads * groups + h) * D + d] =
            BF ? Query(bits<BF>(x)) : Query(x);
      }
  keys.upload();
  values.upload();
  queries.upload();
  if constexpr (BF)
    match_rows_bf16<<<dim3((pairs + 15) / 16, heads), 256>>>(p);
  else
    match_rows_f16_f32<<<dim3((pairs + 15) / 16, heads), 256>>>(p);
  if constexpr (BF)
    fit_pairs_bf16<<<dim3(pairs, heads), 32>>>(p);
  else
    fit_pairs_f16_f32<<<dim3(pairs, heads), 32>>>(p);
  rank_pair_mass_risk<<<heads, 256>>>(p);
  p.start = training;
  if constexpr (BF)
    validate_pairs_d128_bf16<<<dim3(heads * groups, heldout), 32>>>(p);
  else
    validate_pairs_d256_f16_f32<<<dim3(heads * groups, heldout), 32>>>(p);
  check(cudaDeviceSynchronize());
  errors.download();
  for (unsigned i = 0; i < heldout * heads * groups; ++i) {
    bool difficult = (i / groups) % heads == 1;
    assert(difficult ? errors[4 * i] > .5f : errors[4 * i] < 1e-5f);
    assert(difficult ? errors[4 * i + 1] > .05f : errors[4 * i + 1] < 1e-5f);
    assert(errors[4 * i + 2] < 1e-5f && errors[4 * i + 3] < 1e-5f);
  }
  Mirror<unsigned> offsets(5);
  offsets[0] = 0;
  offsets[1] = capacity - pairs + pairs / 4;
  offsets[2] = offsets[1] + capacity - pairs;
  offsets[3] = 1;
  offsets[4] = 2;
  offsets.upload();
  p.offsets = offsets.device;
  Mirror<unsigned short> store_k(offsets[2] * D), store_v(offsets[2] * D);
  p.store_k = store_k.device;
  p.store_v = store_v.device;
  pack_pair_cache_u16<<<dim3(prefix, heads), 128>>>(p);
  check(cudaDeviceSynchronize());
  const auto original = keys.host;
  const auto original_values = values.host;
  check(cudaMemset(p.keys, 0, capacity * width * 2));
  check(cudaMemset(p.values, 0, capacity * width * 2));
  p.start = prefix;
  expand_pair_cache_u16<<<dim3(capacity, heads), 128>>>(p);
  check(cudaDeviceSynchronize());
  keys.download();
  values.download();
  for (unsigned t = 0; t < prefix; ++t)
    for (unsigned h = 0; h < heads; ++h)
      for (unsigned d = 0; d < D; ++d) {
        unsigned i = (t * heads + h) * D + d;
        assert(keys[i] == original[i]);
        float v =
            !h && t >= protect + 2 * (pairs / 4) && t < protect + 2 * pairs
                ? .5f
                : (t % 2 ? .25f : .75f);
        assert(values[i] == bits<BF>(v));
      }
  Mirror<unsigned> position(1);
  position[0] = prefix;
  position.upload();
  p.position = position.device;
  for (unsigned d = 0; d < width; ++d)
    keys[prefix * width + d] = values[prefix * width + d] = bits<BF>(3.f);
  keys.upload();
  values.upload();
  append_pair_cache_u16<<<dim3(1, heads), 128>>>(p);
  check(cudaDeviceSynchronize());
  ++position[0];
  position.upload();
  check(cudaMemset(p.keys, 0, capacity * width * 2));
  expand_pair_cache_u16<<<dim3(capacity, heads), 128>>>(p);
  check(cudaDeviceSynchronize());
  keys.download();
  for (unsigned d = 0; d < width; ++d)
    assert(keys[prefix * width + d] == bits<BF>(3.f));
  // Give the matcher observable logits on the alternating keys. It must
  // group equal keys across nonadjacent positions, including the short block.
  keys.host = original;
  const unsigned rare = protect + 2 * pairs - 1;
  keys[rare * width] = bits<BF>(4.f);
  values.host = original_values;
  keys.upload();
  values.upload();
  for (unsigned r = 0; r < training; ++r)
    for (unsigned h = 0; h < heads * groups; ++h)
      queries[(r * heads * groups + h) * D] =
          BF ? Query(bits<BF>(1.f)) : Query(1.f);
  queries.upload();
  if constexpr (BF)
    match_rows_bf16<<<dim3((pairs + 15) / 16, heads), 256>>>(p);
  else
    match_rows_f16_f32<<<dim3((pairs + 15) / 16, heads), 256>>>(p);
  members.download();
  std::vector<bool> seen(2 * pairs);
  for (unsigned i = 0; i < pairs; ++i) {
    uint2 pair = members[i * heads + 1];
    assert(pair.x < 2 * pairs && pair.y < 2 * pairs && pair.x != pair.y &&
           (pair.x % 2) == (pair.y % 2));
    assert(!seen[pair.x] && !seen[pair.y]);
    seen[pair.x] = seen[pair.y] = true;
  }
  // The late outlier has the greatest logit disagreement in head zero.
  // It must survive the permutation exactly, alongside compressed rows.
  if constexpr (BF)
    fit_pairs_bf16<<<dim3(pairs, heads), 32>>>(p);
  else
    fit_pairs_f16_f32<<<dim3(pairs, heads), 32>>>(p);
  rank_pair_mass_risk<<<heads, 256>>>(p);
  order.download();
  auto most = members[order[0] * heads];
  assert(protect + most.x == rare || protect + most.y == rare);
  assert(order[0] != 0);
  auto attention = [&](const std::vector<unsigned short> &ks,
                       const std::vector<unsigned short> &vs) {
    auto scalar = [](unsigned short v) {
      if constexpr (BF)
        return __bfloat162float(__ushort_as_bfloat16(v));
      else
        return __half2float(__ushort_as_half(v));
    };
    double mass = 0, weighted = 0;
    for (unsigned r = protect; r < protect + 2 * pairs; ++r) {
      double w = exp(double(scalar(ks[r * width])));
      mass += w;
      weighted += w * scalar(vs[r * width]);
    }
    return std::make_pair(mass, weighted / mass);
  };
  const auto reference = attention(keys.host, values.host);
  p.position = nullptr;
  p.start = prefix;
  pack_pair_cache_u16<<<dim3(prefix, heads), 128>>>(p);
  check(cudaMemset(p.keys, 0, capacity * width * 2));
  check(cudaMemset(p.values, 0, capacity * width * 2));
  expand_pair_cache_u16<<<dim3(prefix, heads), 128>>>(p);
  keys.download();
  values.download();
  assert(keys[(protect + (protect + most.y == rare)) * width] == bits<BF>(4.f));
  const auto actual = attention(keys.host, values.host);
  assert(fabs(actual.first / reference.first - 1) < 1e-6);
  assert(fabs(actual.second - reference.second) < 1e-6);
}
// Scalar reference for normalized GQA votes, zero-padded mean pooling,
// deterministic per-head selection, chronological gather and logical append.
template <bool BF, unsigned D> static void verify_snap() {
  constexpr unsigned heads = 2, groups = 3, obs = 16, first = 4, eligible = 70,
                     drop = 32, prefix = 100;
  constexpr unsigned width = heads * D, qheads = heads * groups,
                     retain = eligible - drop;
  using Query = typename std::conditional<BF, unsigned short, float>::type;
  Mirror<unsigned short> k((prefix + 1) * width), v((prefix + 1) * width),
      compact_k((prefix + 1 - drop) * width),
      compact_v((prefix + 1 - drop) * width);
  Mirror<Query> q(obs * qheads * D);
  Mirror<float> prob(obs * qheads * eligible), votes(eligible * heads),
      pooled(eligible * heads);
  Mirror<unsigned> order(eligible * heads), selected(retain * heads), pos(1),
      compact_pos(1);
  std::vector<double> ref(eligible * heads);
  for (unsigned r = 0; r <= prefix; ++r)
    for (unsigned h = 0; h < heads; ++h)
      for (unsigned d = 0; d < D; ++d) {
        k[r * width + h * D + d] = bits<BF>(d == 0 ? float(r) / 16 : 0);
        v[r * width + h * D + d] = bits<BF>(float((r * 11 + h + d) % 123));
      }
  for (unsigned i = 0; i < obs; ++i)
    for (unsigned g = 0; g < qheads; ++g) {
      unsigned h = g / groups;
      float strength = (1 + i % 4 + g % groups) * (h ? -1.f : 1.f);
      q[(i * qheads + g) * D] =
          BF ? Query(bits<BF>(strength)) : Query(strength);
      double denom = 0;
      for (unsigned r = 0; r < eligible; ++r)
        denom += exp(strength * (first + r) / (16 * sqrt(double(D))));
      for (unsigned r = 0; r < eligible; ++r)
        ref[r * heads + h] +=
            exp(strength * (first + r) / (16 * sqrt(double(D)))) / denom;
    }
  k.upload();
  v.upload();
  q.upload();
  pos[0] = prefix;
  pos.upload();
  SnapParams p{k.device,
               v.device,
               q.device,
               prob.device,
               votes.device,
               pooled.device,
               order.device,
               selected.device,
               compact_k.device,
               compact_v.device,
               pos.device,
               compact_pos.device,
               heads,
               groups,
               D,
               first,
               eligible,
               drop,
               obs,
               prefix};
  if constexpr (BF)
    snap_observe_bf16<<<dim3(qheads, obs), 256>>>(p);
  else
    snap_observe_f16_f32<<<dim3(qheads, obs), 256>>>(p);
  snap_sum_votes<<<dim3(1, heads), 128>>>(p);
  snap_pool_votes<<<dim3(1, heads), 128>>>(p);
  snap_select<<<heads, 256>>>(p);
  snap_pack<<<dim3(prefix - drop, heads), 128>>>(p);
  snap_append_positioned<<<dim3(1, heads), 128>>>(p);
  votes.download();
  pooled.download();
  selected.download();
  compact_pos.download();
  compact_k.download();
  compact_v.download();
  assert(compact_pos[0] == prefix - drop);
  for (unsigned h = 0; h < heads; ++h) {
    std::vector<unsigned> ids(eligible);
    std::iota(ids.begin(), ids.end(), 0);
    std::vector<double> average(eligible);
    for (unsigned r = 0; r < eligible; ++r) {
      assert(fabs(votes[r * heads + h] - ref[r * heads + h]) < 2e-5);
      for (int j = std::max(0, int(r) - 2);
           j <= std::min(int(eligible) - 1, int(r) + 2); ++j)
        average[r] += ref[j * heads + h] / 5;
      assert(fabs(pooled[r * heads + h] - average[r]) < 2e-5);
    }
    std::stable_sort(ids.begin(), ids.end(), [&](unsigned a, unsigned b) {
      return average[a] > average[b];
    });
    ids.resize(retain);
    std::sort(ids.begin(), ids.end());
    for (unsigned r = 0; r < retain; ++r)
      assert(ids[r] == selected[r * heads + h]);
    for (unsigned r = 0; r <= prefix - drop; ++r) {
      unsigned src = r < first            ? r
                     : r < first + retain ? first + ids[r - first]
                                          : r + drop;
      for (unsigned d = 0; d < D; ++d) {
        assert(compact_k[r * width + h * D + d] == k[src * width + h * D + d]);
        assert(compact_v[r * width + h * D + d] == v[src * width + h * D + d]);
      }
    }
  }
  // A non-finite score must never select a padding entry from the sorting
  // network.
  check(cudaMemset(pooled.device, 0xff, eligible * heads * sizeof(float)));
  snap_select<<<heads, 256>>>(p);
  selected.download();
  for (unsigned h = 0; h < heads; ++h)
    for (unsigned r = 0; r < retain; ++r)
      assert(selected[r * heads + h] == r);
}
// Run the production per-head fitter and validation kernels on a saved exact
// trajectory. The first eight validation rows are the online publication
// window. Later rows are disjoint generated queries used only for measurement.
template <typename T>
static void load_slice(std::string path, size_t start, Mirror<T> &dst) {
  std::ifstream input(path, std::ios::binary);
  input.seekg(start * sizeof(T));
  const size_t bytes = dst.host.size() * sizeof(T);
  input.read(reinterpret_cast<char *>(dst.host.data()), bytes);
  if (!input || size_t(input.gcount()) != bytes) {
    fprintf(stderr, "Incomplete trace %s\n", path.c_str());
    exit(1);
  }
  dst.upload();
}
template <bool BF, unsigned D>
static void audit(const std::string &dir, unsigned cut) {
  constexpr unsigned heads = BF ? 8 : 2, groups = BF ? 3 : 8, protect = 16,
                     recent = BF ? 1024 : 128;
  if (cut <= protect + recent + 24 || cut > 8192)
    exit(1);
  const unsigned pairs = (cut - protect - recent - 24) / 2, width = heads * D,
                 qheads = heads * groups;
  using Query = typename std::conditional<BF, unsigned short, float>::type;
  for (unsigned slot : {0u, 3u, BF ? 7u : 9u}) {
    const auto path = dir + "/future-" + std::to_string(slot) + "-";
    std::ifstream source(path + "q.bin", std::ios::binary | std::ios::ate);
    const auto bytes = source.tellg();
    if (!source || bytes <= 0 || bytes % (qheads * D * sizeof(Query)))
      exit(1);
    const size_t rows = size_t(bytes) / (qheads * D * sizeof(Query));
    if (rows <= cut || rows > 8192)
      exit(1);
    unsigned evaluated = 8 + rows - cut;
    Mirror<unsigned short> k(cut * width), v(cut * width), fit_k(pairs * width),
        fit_v(pairs * width);
    Mirror<Query> q((16 + evaluated) * qheads * D);
    Mirror<unsigned> order(pairs * heads);
    Mirror<uint2> members(pairs * heads);
    Mirror<float> risk(pairs * heads), errors(4 * evaluated * qheads);
    load_slice(path + "q.bin", size_t(cut - 24) * qheads * D, q);
    load_slice(path + "k.bin", 0, k);
    load_slice(path + "v.bin", 0, v);
    PairParams p{};
    p.heads = heads;
    p.groups = groups;
    p.dim = D;
    p.protected_rows = protect;
    p.pairs = pairs;
    p.capacity = cut;
    p.prefix = cut;
    p.count = 16;
    p.formats = 3;
    p.keys = k.device;
    p.values = v.device;
    p.queries = q.device;
    p.fit_k = fit_k.device;
    p.fit_v = fit_v.device;
    p.members = members.device;
    p.risk = risk.device;
    p.order = order.device;
    p.errors = errors.device;
    if constexpr (BF) {
      match_rows_bf16<<<dim3((pairs + 15) / 16, heads), 256>>>(p);
      fit_pairs_bf16<<<dim3(pairs, heads), 32>>>(p);
    } else {
      match_rows_f16_f32<<<dim3((pairs + 15) / 16, heads), 256>>>(p);
      fit_pairs_f16_f32<<<dim3(pairs, heads), 32>>>(p);
    }
    rank_pair_mass_risk<<<heads, 256>>>(p);
    p.start = 16;
    if constexpr (BF)
      validate_pairs_d128_bf16<<<dim3(qheads, evaluated), 32>>>(p);
    else
      validate_pairs_d256_f16_f32<<<dim3(qheads, evaluated), 32>>>(p);
    errors.download();
    for (unsigned h = 0; h < heads; ++h) {
      float maximum[2][2][2] = {};
      for (unsigned r = 0; r < evaluated; ++r)
        for (unsigned g = 0; g < groups; ++g)
          for (unsigned m = 0; m < 2; ++m)
            for (unsigned j = 0; j < 2; ++j) {
              float x = errors[4 * ((r * heads + h) * groups + g) + 2 * m + j];
              if (!std::isfinite(x))
                exit(1);
              auto &mx = maximum[r >= 8][m][j];
              mx = std::max(x, mx);
            }
      const char *format = "exact";
      float mass = 0, output = 0;
      for (unsigned m = 0; m < 2; ++m)
        if (maximum[0][m][0] <= .05f && maximum[0][m][1] <= .05f) {
          format = m ? "fp8" : "pairs";
          mass = maximum[1][m][0];
          output = maximum[1][m][1];
          break;
        }
      printf("{\"slot\":%u,\"head\":%u,\"format\":\"%s\",\"max_mass_error\":%."
             "9g,\"max_eligible_output_error\":%.9g,\"future_queries\":%u}\n",
             slot, h, format, mass, output, evaluated - 8);
    }
  }
}
int main(int argc, char **argv) {
  if (argc != 1) {
    if (argc != 5 || std::string(argv[1]) != "--trace") {
      fprintf(stderr, "usage: qualify [--trace DIR qwen4|inkling2-mini CUT]\n");
      return 1;
    }
    if (std::string(argv[3]) == "qwen4")
      audit<false, 256>(argv[2], std::stoul(argv[4]));
    else if (std::string(argv[3]) == "inkling2-mini")
      audit<true, 128>(argv[2], std::stoul(argv[4]));
    else
      return 1;
    return 0;
  }

  verify<false, 256>();
  verify<true, 128>();
  verify_snap<false, 256>();
  verify_snap<true, 128>();
  puts("SnapKV scalar oracle, packed decoding positions and both geometries "
       "passed. ");
  puts("Both geometries passed fit, held-out rejection, FP8 fallback, "
       "expansion and append.");
}

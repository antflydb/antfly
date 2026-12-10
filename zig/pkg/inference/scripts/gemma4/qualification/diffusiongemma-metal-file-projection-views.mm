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

// Compile beside the packaged provider source.
#include "bf16_mps.mm"
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <unistd.h>
#include <vector>

static bool check(id<MTLDevice> device, FILE *file, size_t rows, size_t width, size_t columns) {
  auto buffer = [&](size_t bytes) {
    return [device newBufferWithLength:bytes options:MTLResourceStorageModeShared];
  };
  const size_t inputBytes = rows * width * sizeof(float);
  const size_t outputBytes = rows * columns * sizeof(float);
  const size_t inputOffset = 3 * width * sizeof(float);
  const size_t outputOffset = 5 * columns * sizeof(float);
  auto input = buffer(inputBytes), output = buffer(outputBytes);
  auto bankInput = buffer(inputOffset + inputBytes + 256);
  auto bankOutput = buffer(outputOffset + outputBytes + 256);
  if (!input || !output || !bankInput || !bankOutput) return false;
  uint32_t state = 41;
  auto sample = [&]() {
    state = 1664525u * state + 1013904223u;
    return float(int32_t(state)) / 2147483648.0f;
  };
  for (size_t i = 0; i < rows * width; ++i) ((float *)input.contents)[i] = sample();
  std::memset(bankInput.contents, 0xff, bankInput.length);
  std::memcpy((uint8_t *)bankInput.contents + inputOffset, input.contents, inputBytes);
  const size_t fileOffset = 256;
  std::vector<uint16_t> weights(width * columns);
  for (auto &w : weights) {
    float f = sample();
    uint32_t bits;
    std::memcpy(&bits, &f, sizeof(f));
    w = uint16_t((bits + 0x7fffu + ((bits >> 16) & 1u)) >> 16);
  }
  if (fseek(file, fileOffset, SEEK_SET) ||
      fwrite(weights.data(), sizeof(uint16_t), weights.size(), file) != weights.size() ||
      fflush(file)) return false;
  const int fd = fileno(file);
  auto run = [&](size_t in, size_t out) {
    return antfly_bf16_file_projection_f32_views((__bridge void *)bankInput, in,
        (__bridge void *)bankOutput, out, fd, fileOffset, rows, width, columns);
  };
  for (const char *map : {"0", "1"}) {
    setenv("ANTFLY_DIFFUSIONGEMMA_METAL_MAP_EXPERT_MATRIX", map, 1);
    setenv("ANTFLY_DIFFUSIONGEMMA_METAL_MAP_EXPERT_VECTOR", map, 1);
    std::memset(output.contents, 0xaa, outputBytes);
    std::memset(bankOutput.contents, 0x55, bankOutput.length);
    if (antfly_reference_bf16_matrix_file_weight((__bridge void *)input, (__bridge void *)output,
          fd, fileOffset, rows, width, columns) || run(inputOffset, outputOffset)) return false;
    if (!run(inputOffset + 1, outputOffset) || !run(inputOffset, outputOffset + 2) ||
        !run(bankInput.length, outputOffset) || !run(inputOffset, bankOutput.length)) return false;
    auto data = (uint8_t *)bankOutput.contents;
    if (std::memcmp(data + outputOffset, output.contents, outputBytes)) return false;
    for (size_t i = 0; i < outputOffset; ++i) if (data[i] != 0x55) return false;
    for (size_t i = outputOffset + outputBytes; i < bankOutput.length; ++i)
      if (data[i] != 0x55) return false;
    std::printf("%zu,%zu,%zu,%s,%zu\n", rows, width, columns, map, rows * columns);
  }
  return true;
}

static constexpr auto async_vectors = "ANTFLY_DIFFUSIONGEMMA_METAL_ASYNC_EXPERT_VECTORS";
static constexpr auto mapped_runs = "ANTFLY_INFERENCE_METAL_MAP_BF16_FILE_RUNS";
static constexpr auto shared_command = "ANTFLY_INFERENCE_METAL_SHARE_BF16_FILE_COMMAND";

static bool checkBatch(id<MTLDevice> device, FILE *file, size_t width, size_t columns,
                       const char *candidate) {
  const size_t counts[] = {2, 0, 1, 1, 4, 0, 1, 10};
  const size_t rows = 19;
  const size_t prefix = 256;
  const size_t weightBytes = width * columns * sizeof(uint16_t);
  const size_t outBytes = rows * columns * sizeof(float);
  uint64_t offsets[8];
  auto buffer = [&](size_t bytes) {
    return [device newBufferWithLength:bytes options:MTLResourceStorageModeShared];
  };
  auto x = buffer(prefix + rows * width * sizeof(float));
  auto y = buffer(prefix + outBytes + 256);
  if (!x || !y) return false;
  for (size_t i = 0; i < x.length / sizeof(float); ++i)
    ((float *)x.contents)[i] = float(int(i % 67) - 33) / 19.0f;
  std::vector<uint16_t> weight(width * columns);
  for (size_t i = 0; i < 8; ++i) {
    offsets[i] = prefix + i * weightBytes;
    for (size_t j = 0; j < weight.size(); ++j)
      weight[j] = uint16_t(0x3e00 + (i * 31 + j * 13) % 481);
    if (fseek(file, offsets[i], SEEK_SET) ||
        fwrite(weight.data(), sizeof(uint16_t), weight.size(), file) != weight.size()) return false;
  }
  if (fflush(file)) return false;
  const int fd = fileno(file);
  unsetenv("ANTFLY_DIFFUSIONGEMMA_METAL_MAP_EXPERT_MATRIX");
  unsetenv("ANTFLY_DIFFUSIONGEMMA_METAL_MAP_EXPERT_VECTOR");
  unsetenv(async_vectors);
  unsetenv(mapped_runs);
  unsetenv(shared_command);
  if (candidate == mapped_runs) {
    for (const size_t first : {2u, 6u}) {
      const size_t count = first == 2 ? 3 : 2;
      size_t offsetInBuffer = 0;
      auto mapped = mappedBf16Buffer(device, fd, offsets[first],
                                     weightBytes * count, &offsetInBuffer);
      if (!mapped || offsetInBuffer % 4 != 0) return false;
      for (size_t i = 0; i < count; ++i) {
        if (!mappedBf16WeightView(mapped, offsetInBuffer + i * weightBytes,
                                  columns, width))
          return false;
      }
    }
  }
  std::vector<uint8_t> expected(y.length, 0x55);
  for (int rep = 0; rep < 3; ++rep) {
    for (int step = 0; step < 3; ++step) {
      const int schedule = (rep + step) % 3;
      setenv(candidate, schedule == 2 ? "1" : "0", 1);
      std::memset(y.contents, 0x55, y.length);
      auto start = std::chrono::steady_clock::now();
      if (schedule != 0) {
        if (antfly_bf16_file_projection_batch_f32_views((__bridge void *)x, prefix,
              (__bridge void *)y, prefix, fd, offsets, counts, 8, width, columns)) return false;
      } else {
        size_t first = 0;
        for (size_t i = 0; i < 8; ++i) {
          if (!counts[i]) continue;
          if (antfly_bf16_file_projection_f32_views((__bridge void *)x,
                prefix + first * width * sizeof(float), (__bridge void *)y,
                prefix + first * columns * sizeof(float), fd, offsets[i], counts[i],
                width, columns)) return false;
          first += counts[i];
        }
      }
      const auto elapsed = std::chrono::duration<double, std::milli>(
          std::chrono::steady_clock::now() - start).count();
      if (rep == 0 && schedule == 0)
        std::memcpy(expected.data() + prefix, (uint8_t *)y.contents + prefix, outBytes);
      if (std::memcmp(y.contents, expected.data(), y.length)) return false;
      std::printf("batch,%zu,%zu,%d,%d,%.6f,%zu\n", width, columns, rep, schedule, elapsed, rows * columns);
    }
  }

  // A later read failure still drains earlier encodes before returning.
  setenv(candidate, "1", 1);
  std::memset(y.contents, 0x55, y.length);
  const uint64_t brokenOffsets[] = {offsets[2], UINT64_MAX};
  const size_t brokenCounts[] = {1, 1};
  const size_t vectorInput = prefix + 2 * width * sizeof(float);
  const size_t vectorOutput = prefix + 2 * columns * sizeof(float);
  if (!antfly_bf16_file_projection_batch_f32_views((__bridge void *)x, vectorInput,
        (__bridge void *)y, vectorOutput, fd, brokenOffsets, brokenCounts, 2,
        width, columns)) return false;
  const size_t vectorBytes = columns * sizeof(float);
  auto data = (const uint8_t *)y.contents;
  if (std::memcmp(data + vectorOutput, expected.data() + vectorOutput, vectorBytes)) return false;
  for (size_t i = 0; i < y.length; ++i)
    if ((i < vectorOutput || i >= vectorOutput + vectorBytes) && data[i] != 0x55) return false;
  return true;
}

int main(int argc, const char **argv) {
  @autoreleasepool {
    auto device = MTLCreateSystemDefaultDevice();
    FILE *file = tmpfile();
    if (!device || !file) return 1;
    const char *candidate = nullptr;
    if (argc == 2) {
      if (!std::strcmp(argv[1], "--batch")) candidate = async_vectors;
      if (!std::strcmp(argv[1], "--mapped-runs")) candidate = mapped_runs;
      if (!std::strcmp(argv[1], "--shared-command")) candidate = shared_command;
    }
    if (candidate) {
      std::puts("kind,width,columns,rotation,schedule,milliseconds,exact_output_words");
      const bool ok = checkBatch(device, file, 2816, 1408, candidate) &&
                      checkBatch(device, file, 704, 2816, candidate);
      fclose(file);
      return ok ? 0 : 3;
    }
    std::puts("rows,width,columns,mapped,exact_output_words");
    for (size_t rows : {1, 3, 16, 64})
      if (!check(device, file, rows, 2816, 1408) || !check(device, file, rows, 704, 2816)) return 2;
    fclose(file);
  }
  return 0;
}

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

enum class BatchComparison { serial, pool, deferred };

static bool checkBatch(id<MTLDevice> device, FILE *file, size_t width, size_t columns,
                       BatchComparison comparison = BatchComparison::serial,
                       bool singletonHeavy = false) {
  const bool comparePool = comparison == BatchComparison::pool;
  const bool compareDeferred = comparison == BatchComparison::deferred;
  const size_t mixedCounts[] = {2, 0, 1, 7, 4, 0, 2, 3};
  const size_t singletonCounts[] = {1, 0, 1, 2, 1, 0, 1, 1};
  const size_t *counts = singletonHeavy ? singletonCounts : mixedCounts;
  const size_t rows = singletonHeavy ? 7 : 19;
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
  std::vector<uint8_t> expected(y.length, 0x55);
  for (int rep = 0; rep < (comparison == BatchComparison::serial ? 3 : 8); ++rep) {
    if (comparison != BatchComparison::serial) {
      // Refill the same extents with distinct values so retaining an earlier
      // batch without rereading its bytes cannot pass the oracle.
      for (size_t j = 0; j < weight.size(); ++j)
        weight[j] = uint16_t(0x3f00 + (rep * 17 + j * 13) % 128);
      if (fseek(file, offsets[0], SEEK_SET) ||
          fwrite(weight.data(), sizeof(uint16_t), weight.size(), file) != weight.size() ||
          fflush(file)) return false;
    }
    for (int step = 0; step < 2; ++step) {
      const bool second = (step ^ (rep & 1)) != 0;
      const bool batch = comparison != BatchComparison::serial || second;
      if (comparePool)
        setenv("ANTFLY_INFERENCE_METAL_REUSE_PARALLEL_BF16_STAGING", second ? "1" : "0", 1);
      if (compareDeferred)
        setenv("ANTFLY_DIFFUSIONGEMMA_METAL_ASYNC_EXPERT_VECTORS", second ? "1" : "0", 1);
      std::memset(y.contents, 0x55, y.length);
      auto start = std::chrono::steady_clock::now();
      if (batch) {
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
      if (comparison != BatchComparison::serial ? step == 0 : rep == 0 && !second)
        std::memcpy(expected.data() + prefix, (uint8_t *)y.contents + prefix, outBytes);
      if (std::memcmp(y.contents, expected.data(), y.length)) return false;
      std::printf("%s,%zu,%zu,%d,%d,%.6f,%zu\n", compareDeferred ? (singletonHeavy ? "singletons" : "deferred") : comparePool ? "pool" : "batch", width, columns, rep, int(second), elapsed, rows * columns);
    }
  }
  if (comparison != BatchComparison::serial) {
    std::memset(y.contents, 0x55, y.length);
    offsets[0] = UINT64_MAX;
    if (!antfly_bf16_file_projection_batch_f32_views((__bridge void *)x, prefix,
          (__bridge void *)y, prefix, fd, offsets, counts, 8, width, columns)) return false;
    const auto *bytes = static_cast<const uint8_t *>(y.contents);
    for (size_t i = 0; i < y.length; ++i) if (bytes[i] != 0x55) return false;
  }
  if (compareDeferred && singletonHeavy) {
    // The first singleton fits, but the next one fails before submission.
    // Neither deferred row should reach the output buffer.
    setenv("ANTFLY_DIFFUSIONGEMMA_METAL_ASYNC_EXPERT_VECTORS", "1", 1);
    offsets[0] = prefix;
    const size_t lastRow = y.length - columns * sizeof(float);
    for (const char *shared : {"0", "1"}) {
      setenv("ANTFLY_INFERENCE_METAL_SHARE_BF16_FILE_COMMAND", shared, 1);
      if (!antfly_bf16_file_projection_batch_f32_views((__bridge void *)x, prefix,
            (__bridge void *)y, lastRow, fd, offsets, counts, 8, width, columns)) return false;
      const auto *bytes = static_cast<const uint8_t *>(y.contents);
      for (size_t i = 0; i < y.length; ++i) if (bytes[i] != 0x55) return false;
    }
    unsetenv("ANTFLY_INFERENCE_METAL_SHARE_BF16_FILE_COMMAND");
  }
  return true;
}

int main(int argc, const char **argv) {
  @autoreleasepool {
    auto device = MTLCreateSystemDefaultDevice();
    FILE *file = tmpfile();
    if (!device || !file) return 1;
    if (argc == 2 && !std::strcmp(argv[1], "--pool")) {
      setenv("ANTFLY_INFERENCE_METAL_PARALLEL_BF16_FILE_READS", "1", 1);
      std::puts("kind,width,columns,rotation,reused,milliseconds,exact_output_words");
      const bool ok = checkBatch(device, file, 2816, 1408, BatchComparison::pool) &&
          checkBatch(device, file, 704, 2816, BatchComparison::pool);
      fclose(file);
      return ok ? 0 : 4;
    }
    if (argc == 2 && !std::strcmp(argv[1], "--deferred")) {
      setenv("ANTFLY_INFERENCE_METAL_PARALLEL_BF16_FILE_READS", "1", 1);
      setenv("ANTFLY_INFERENCE_METAL_REUSE_PARALLEL_BF16_STAGING", "1", 1);
      std::puts("kind,width,columns,rotation,deferred,milliseconds,exact_output_words");
      const bool ok = checkBatch(device, file, 2816, 1408, BatchComparison::deferred) &&
          checkBatch(device, file, 704, 2816, BatchComparison::deferred) &&
          checkBatch(device, file, 2816, 1408, BatchComparison::deferred, true) &&
          checkBatch(device, file, 704, 2816, BatchComparison::deferred, true);
      fclose(file);
      return ok ? 0 : 5;
    }
    if (argc == 2 && (!std::strcmp(argv[1], "--mapped-runs") || !std::strcmp(argv[1], "--shared-command"))) {
      const char *option = !std::strcmp(argv[1], "--mapped-runs") ?
          "ANTFLY_INFERENCE_METAL_MAP_BF16_FILE_RUNS" : "ANTFLY_INFERENCE_METAL_SHARE_BF16_FILE_COMMAND";
      setenv(option, "1", 1);
      const bool ok = checkBatch(device, file, 2816, 1408) && checkBatch(device, file, 704, 2816);
      fclose(file);
      return ok ? 0 : 6;
    }
    if (argc == 2 && !std::strcmp(argv[1], "--batch")) {
      std::puts("kind,width,columns,rotation,batched,milliseconds,exact_output_words");
      const bool ok = checkBatch(device, file, 2816, 1408) && checkBatch(device, file, 704, 2816);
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

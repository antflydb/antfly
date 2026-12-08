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

// Include src/ops/metal in the Objective-C++ compiler search path.
#include "bf16_mps.mm"
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <unistd.h>
#include <vector>

extern "C" int antfly_reference_bf16_matrix_file_weight(void *, void *, int,
    uint64_t, size_t, size_t, size_t);
extern "C" int antfly_reference_device_bf16_matrix(void *, void *, void *,
    size_t, size_t, size_t);

static bool replay(id<MTLDevice> device, size_t width, size_t columns, size_t rows, size_t offset, FILE *file) {
  auto buffer = [&](size_t bytes) {
    return [device newBufferWithLength:bytes options:MTLResourceStorageModeShared];
  };
  auto x = buffer(rows * width * 4);
  auto copied = buffer(rows * columns * 4), mapped = buffer(rows * columns * 4);
  if (!x || !copied || !mapped) return false;
  std::vector<uint16_t> words(width * columns);
  uint32_t state = 79;
  for (size_t i = 0; i < words.size(); ++i) {
    state = state * 1664525u + 1013904223u;
    float value = static_cast<float>(static_cast<int32_t>(state)) / 2147483648.0f;
    if (i < rows * width) reinterpret_cast<float *>(x.contents)[i] = value;
    uint32_t bits;
    std::memcpy(&bits, &value, sizeof(bits));
    words[i] = (bits + 0x7fffu + ((bits >> 16) & 1u)) >> 16;
  }

  if (fseek(file, offset, SEEK_SET) || fwrite(words.data(), sizeof(uint16_t), words.size(), file) != words.size() ||
      fflush(file)) return false;
  // Verify the mapped path is available for this exact offset and shape.
  if (!mappedBf16Weight(device, fileno(file), offset, columns, width)) return false;
  for (unsigned rep = 0; rep < 7; ++rep) {
    double ms[2] = {};
    for (unsigned arm = 0; arm < 2; ++arm) {
      unsigned packed = (arm + rep) % 2;
      auto dst = packed ? mapped : copied;
      setenv("ANTFLY_DIFFUSIONGEMMA_METAL_MAP_EXPERT_MATRIX", packed ? "1" : "0", 1);
      std::memset(dst.contents, packed ? 0xff : 0x55, rows * columns * 4);
      auto start = std::chrono::steady_clock::now();
      int status = antfly_reference_bf16_matrix_file_weight((__bridge void *)x,
          (__bridge void *)dst, fileno(file), offset, rows, width, columns);
      if (status) return false;
      ms[packed] = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();
    }
    if (std::memcmp(copied.contents, mapped.contents, rows * columns * 4)) return false;
    std::printf("%zu,%zu,%zu,%zu,%u,%zu,%.6f,%.6f\n", width, columns, rows, offset, rep, rows * columns, ms[0], ms[1]);
  }
  // A truncated slice must fail without publishing a partial matrix.
  if (ftruncate(fileno(file), offset + words.size() * 2 - 1)) return false;
  return antfly_reference_bf16_matrix_file_weight((__bridge void *)x, (__bridge void *)mapped,
      fileno(file), offset, rows, width, columns) != 0;
}
int main() {
  @autoreleasepool {
    FILE *file = tmpfile();
    if (!file) return 1;
    id<MTLDevice> device = MTLCreateSystemDefaultDevice();
    setenv("ANTFLY_DIFFUSIONGEMMA_MPS_BOUND_RESULT", "1", 1);
    std::puts("width,columns,rows,offset,rep,exact_words,copy_ms,map_ms");
    for (size_t offset : {size_t(0), size_t(256)}) {
      for (size_t rows : {size_t(2), size_t(16), size_t(64)}) {
        if (!replay(device, 2816, 1408, rows, offset, file) ||
            !replay(device, 704, 2816, rows, offset, file)) return 2;
      }
    }
    fclose(file);
  }
  return 0;
}

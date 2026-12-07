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

// Link with the packaged bf16_mps.mm source on the qualification Mac.
#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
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

static bool replay(id<MTLDevice> device, size_t width, size_t columns, FILE *file) {
  auto buffer = [&](size_t bytes) {
    return [device newBufferWithLength:bytes options:MTLResourceStorageModeShared];
  };
  auto x = buffer(width * 4), w = buffer(columns * width * 4);
  auto widened = buffer(columns * 4), compact = buffer(columns * 4);
  if (!x || !w || !widened || !compact) return false;
  std::vector<uint16_t> words(width * columns);
  uint32_t state = 79;
  for (size_t i = 0; i < words.size(); ++i) {
    state = state * 1664525u + 1013904223u;
    float value = static_cast<float>(static_cast<int32_t>(state)) / 2147483648.0f;
    if (i < width) reinterpret_cast<float *>(x.contents)[i] = value;
    uint32_t bits;
    std::memcpy(&bits, &value, sizeof(bits));
    words[i] = (bits + 0x7fffu + ((bits >> 16) & 1u)) >> 16;
    reinterpret_cast<uint32_t *>(w.contents)[i] = uint32_t(words[i]) << 16;
  }
  constexpr size_t offset = 37;
  if (fseek(file, offset, SEEK_SET) || fwrite(words.data(), sizeof(uint16_t), words.size(), file) != words.size() ||
      fflush(file)) return false;
  for (unsigned rep = 0; rep < 7; ++rep) {
    double ms[2] = {};
    for (unsigned arm = 0; arm < 2; ++arm) {
      unsigned packed = (arm + rep) % 2;
      auto dst = packed ? compact : widened;
      std::memset(dst.contents, packed ? 0xff : 0x55, columns * 4);
      auto start = std::chrono::steady_clock::now();
      int status = packed
          ? antfly_reference_bf16_matrix_file_weight((__bridge void *)x, (__bridge void *)dst,
              fileno(file), offset, 1, width, columns)
          : antfly_reference_device_bf16_matrix((__bridge void *)x, (__bridge void *)w,
              (__bridge void *)dst, 1, width, columns);
      if (status) return false;
      ms[packed] = std::chrono::duration<double, std::milli>(std::chrono::steady_clock::now() - start).count();
    }
    if (std::memcmp(widened.contents, compact.contents, columns * 4)) return false;
    std::printf("%zu,%zu,%u,%zu,%.6f,%.6f\n", width, columns, rep, columns, ms[0], ms[1]);
  }
  // A truncated slice must fail without publishing a partial vector.
  if (ftruncate(fileno(file), offset + words.size() * 2 - 1)) return false;
  return antfly_reference_bf16_matrix_file_weight((__bridge void *)x, (__bridge void *)compact,
      fileno(file), offset, 1, width, columns) != 0;
}
int main() {
  @autoreleasepool {
    FILE *file = tmpfile();
    if (!file) return 1;
    id<MTLDevice> device = MTLCreateSystemDefaultDevice();
    std::puts("width,columns,rep,exact_words,resident_widened_ms,file_compact_ms");
    bool ok = device && replay(device, 2816, 1408, file) && replay(device, 704, 2816, file);
    fclose(file);
    return ok ? 0 : 2;
  }
}

// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0
// Pass the MSL emitted by assemble_metal_grouped_projection.py.
#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#include <array>
#include <cstdint>
#include <cstdio>
#include <cstring>

static bool compare(id<MTLDevice> device, id<MTLCommandQueue> queue,
                    id<MTLComputePipelineState> control, id<MTLComputePipelineState> wide,
                    uint32_t rows, uint32_t width, uint32_t columns) {
    auto alloc = [&](size_t n) { return [device newBufferWithLength:n options:MTLResourceStorageModeShared]; };
    auto x = alloc(size_t(rows) * width * sizeof(float));
    auto w = alloc(size_t(columns) * (width / 32) * 18);
    auto y = alloc(size_t(rows) * columns * sizeof(float)), z = alloc(y.length);
    if (!x || !w || !y || !z) return false;
    uint32_t state = 12345;
    auto next = [&] { state = state * 1664525u + 1013904223u; return state; };
    for (size_t i = 0; i < size_t(rows) * width; ++i)
        ((float *)x.contents)[i] = float(int32_t(next())) / 2147483648.f;
    for (size_t i = 0; i < w.length; i += 18) {
        uint8_t *block = (uint8_t *)w.contents + i;
        const uint16_t scale = 0x2000u + (next() & 0x1fffu);
        std::memcpy(block, &scale, sizeof(scale));
        for (size_t j = 2; j < 18; ++j) block[j] = next() >> 24;
    }
    const uint32_t params[] = {rows, width, columns, width / 32, 0, 0};
    for (unsigned rep = 0; rep < 7; ++rep) {
        double ms[2];
        for (unsigned arm = 0; arm < 2; ++arm) {
            unsigned candidate = (rep + arm) % 2;
            auto output = candidate ? z : y;
            std::memset(output.contents, candidate ? 0xff : 0x55, output.length);
            auto cmd = [queue commandBuffer];
            auto enc = [cmd computeCommandEncoder];
            [enc setComputePipelineState:candidate ? wide : control];
            [enc setBuffer:x offset:0 atIndex:0];
            [enc setBuffer:w offset:0 atIndex:1];
            [enc setBuffer:output offset:0 atIndex:2];
            [enc setBytes:params length:sizeof(params) atIndex:3];
            [enc setThreadgroupMemoryLength:candidate ? 8192 : 6144 atIndex:0];
            [enc dispatchThreadgroups:MTLSizeMake(columns / 64, rows / (candidate ? 64 : 32), 1)
                threadsPerThreadgroup:MTLSizeMake(candidate ? 256 : 128, 1, 1)];
            [enc endEncoding];
            [cmd commit];
            [cmd waitUntilCompleted];
            if (cmd.status != MTLCommandBufferStatusCompleted) return false;
            ms[candidate] = 1000 * (cmd.GPUEndTime - cmd.GPUStartTime);
        }
        if (std::memcmp(y.contents, z.contents, y.length)) return false;
        std::printf("%u,%u,%u,%u,%zu,%.6f,%.6f\n", rows, width, columns, rep,
                    size_t(rows) * columns, ms[0], ms[1]);
        std::fflush(stdout);
    }
    return true;
}

int main(int argc, char **argv) {
    if (argc != 2) return 1;
    @autoreleasepool {
        NSError *error = nil;
        auto device = MTLCreateSystemDefaultDevice();
        NSString *source = [NSString stringWithContentsOfFile:@(argv[1]) encoding:NSUTF8StringEncoding error:&error];
        if (!device || !source) return 2;
        auto lib = [device newLibraryWithSource:source options:nil error:&error];
        if (!lib) { std::fprintf(stderr, "%s\n", error.localizedDescription.UTF8String); return 3; }
        auto control = [device newComputePipelineStateWithFunction:[lib newFunctionWithName:@"termite_q4_0_linear_mm_sg_aligned"] error:&error];
        auto wide = [device newComputePipelineStateWithFunction:[lib newFunctionWithName:@"q4_0_f32_dense_projection_64x64"] error:&error];
        auto queue = [device newCommandQueue];
        if (!control || !wide || !queue || wide.maxTotalThreadsPerThreadgroup < 256) return 4;
        std::puts("rows,width,columns,rep,exact_words,rows32_ms,rows64_ms");
        for (auto shape : {std::array<uint32_t, 2>{2816, 4096}, {2816, 1024}, {4096, 2816},
                           {2816, 8192}, {2816, 2048}, {8192, 2816}, {2112, 2816}}) {
            @autoreleasepool {
                if (!compare(device, queue, control, wide, 896, shape[0], shape[1])) return 5;
            }
        }
        return 0;
    }
}

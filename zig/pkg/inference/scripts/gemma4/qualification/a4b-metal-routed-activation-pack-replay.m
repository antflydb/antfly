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

// Compile the production MSL library and compare split FP32 activation with
// the routed pack. Pass -I zig/pkg/inference/src/backends and link Foundation,
// Metal, MetalPerformanceShaders and CoreFoundation. Use -Wl,-dead_strip
// -Wl,-undefined,dynamic_lookup to omit unrelated runtime entry points.
#import "metal_kernels.m"

typedef struct {
    termite_metal_linear_params linear;
    uint32_t first_row, expert;
} TestPlane;
_Static_assert(sizeof(TestPlane) == 32, "Grouped plane ABI");

int main(void) {
    @autoreleasepool {
        id<MTLDevice> device = MTLCreateSystemDefaultDevice();
        if (!device) return 2;
        id<MTLLibrary> precise = termite_metal_make_library(device, YES);
        id<MTLLibrary> ordinary = termite_metal_make_library(device, NO);
        if (!precise || !ordinary) return 3;
        id<MTLComputePipelineState> activate =
            termite_metal_make_pipeline(device, precise, @"termite_apply_activation_1x");
        id<MTLComputePipelineState> multiply =
            termite_metal_make_pipeline(device, ordinary, @"termite_apply_multiply_1x");
        id<MTLComputePipelineState> pack =
            termite_metal_make_pipeline(device, precise, @"termite_apply_routed_activation_pack");
        id<MTLComputePipelineState> pack_four =
            termite_metal_make_pipeline(device, precise, @"termite_apply_routed_activation_pack_four");
        id<MTLComputePipelineState> project[2] = {
            termite_metal_make_pipeline(device, ordinary, @"q4_0_f32_grouped_projection_32x64"),
            termite_metal_make_pipeline(device, ordinary, @"q4_0_f16_grouped_projection_32x64"),
        };
        if (!activate || !multiply || !pack || !pack_four || !project[0] || !project[1]) return 4;
        enum { short_rows = 7, rows = 74, dim = 704, width = 2816, expert_bytes = width * (dim / 32) * 18 };
        const TestPlane planes[3] = {
            {{7, dim, width, dim / 32, 0, 0}, 0, 0},
            {{32, dim, width, dim / 32, 0, 0}, 7, 1},
            {{35, dim, width, dim / 32, 0, 0}, 39, 2},
        };
        const uint32_t tiles[6] = {1, 0, 2, 0, 2, 1};
        const uint32_t runs[12] = {0, short_rows, 0, 0, 7, 32, 0, 1, 39, 35, 1, 2};
        const uint32_t stride = expert_bytes;
        const termite_metal_apply_activation_params params = {
            .activation_kind = 0, .rows = rows, .dim = dim,
        };
        id<MTLBuffer> (^buffer)(size_t) = ^id<MTLBuffer>(size_t bytes) {
            return [device newBufferWithLength:bytes options:MTLResourceStorageModeShared];
        };
        const size_t activation_bytes = rows * dim * sizeof(float);
        const size_t output_bytes = rows * width * sizeof(float);
        id<MTLBuffer> gate[3] = {buffer(activation_bytes), buffer(activation_bytes), buffer(activation_bytes)};
        id<MTLBuffer> up = buffer(activation_bytes);
        id<MTLBuffer> packed[2] = {buffer(rows * dim * sizeof(uint16_t)), buffer(rows * dim * sizeof(uint16_t))};
        id<MTLBuffer> weights = buffer(3 * expert_bytes);
        id<MTLBuffer> ids = buffer(rows * sizeof(uint32_t));
        id<MTLBuffer> forward = buffer(rows * sizeof(uint32_t));
        id<MTLBuffer> outputs[3] = {buffer(output_bytes), buffer(output_bytes), buffer(output_bytes)};
        id<MTLBuffer> directory = [device newBufferWithBytes:runs length:sizeof(runs)
                                                   options:MTLResourceStorageModeShared];
        if (!gate[0] || !gate[1] || !gate[2] || !up || !packed[0] || !packed[1] || !weights ||
            !ids || !forward || !outputs[0] || !outputs[1] || !outputs[2] || !directory) return 5;
        for (unsigned i = 0; i < rows * dim; ++i) {
            const float gate_value = ((int)(i % 251) - 125) / 64.0f;
            ((float *)gate[0].contents)[i] = gate_value;
            ((float *)gate[1].contents)[i] = gate_value;
            ((float *)gate[2].contents)[i] = gate_value;
            ((float *)up.contents)[i] = ((int)(i % 379) - 189) / 64.0f;
        }
        for (unsigned i = 0; i < rows; ++i) {
            const uint32_t route = rows - 1 - i;
            ((uint32_t *)forward.contents)[i] = route;
            ((uint32_t *)ids.contents)[route] = i < short_rows ? 0 : i < 39 ? 1 : 2;
        }
        for (unsigned i = 0; i < 3 * expert_bytes; i += 18) {
            uint8_t *block = (uint8_t *)weights.contents + i;
            block[0] = 0;
            block[1] = 0x24;
            for (unsigned j = 2; j < 18; ++j) block[j] = (i / 18u + j * 37u) % 251u;
        }
        id<MTLCommandQueue> queue = [device newCommandQueue];
        for (unsigned arm = 0; arm < 3; ++arm) {
            id<MTLCommandBuffer> cmd = [queue commandBuffer];
            id<MTLComputeCommandEncoder> e = [cmd computeCommandEncoder];
            MTLSize activation_grid = MTLSizeMake(rows * dim, 1, 1);
            MTLSize group = MTLSizeMake(128, 1, 1);
            if (arm == 0) {
                [e setComputePipelineState:activate];
                termite_metal_bind_two_buffers(e, gate[0], 0, gate[0], 0, &params, sizeof(params));
                [e dispatchThreads:activation_grid threadsPerThreadgroup:group];
                [e endEncoding];
                e = [cmd computeCommandEncoder];
                [e setComputePipelineState:multiply];
                const termite_metal_apply_add_params shape = {.rows = rows, .dim = dim};
                termite_metal_bind_three_buffers(e, gate[0], 0, up, 0, gate[0], 0, &shape, sizeof(shape));
            } else {
                [e setComputePipelineState:(arm == 2 ? pack_four : pack)];
                termite_metal_bind_three_buffers(e, gate[arm], 0, up, 0, packed[arm - 1], 0, &params, sizeof(params));
                [e setBuffer:forward offset:0 atIndex:4];
                [e setBuffer:ids offset:0 atIndex:5];
                [e setBuffer:directory offset:0 atIndex:6];
            }
            if (arm == 2) {
                [e dispatchThreads:MTLSizeMake(dim / 4, rows, 1)
                    threadsPerThreadgroup:MTLSizeMake(32, 4, 1)];
            } else {
                [e dispatchThreads:activation_grid threadsPerThreadgroup:group];
            }
            [e endEncoding];
            e = [cmd computeCommandEncoder];
            [e setComputePipelineState:project[arm != 0]];
            [e setBuffer:(arm ? packed[arm - 1] : gate[0]) offset:0 atIndex:0];
            [e setBuffer:weights offset:0 atIndex:1];
            [e setBuffer:outputs[arm] offset:0 atIndex:2];
            [e setBytes:planes length:sizeof(planes) atIndex:3];
            [e setBytes:tiles length:sizeof(tiles) atIndex:4];
            [e setBytes:&stride length:sizeof(stride) atIndex:5];
            [e setThreadgroupMemoryLength:8192 atIndex:0];
            [e dispatchThreadgroups:MTLSizeMake(width / 64, 3, 1) threadsPerThreadgroup:group];
            [e endEncoding];
            [cmd commit];
            [cmd waitUntilCompleted];
            if (cmd.error) {
                NSLog(@"%@", cmd.error);
                return 6;
            }
        }
        const unsigned short_words = short_rows * dim;
        const unsigned tiled_offset = short_rows * width;
        const unsigned tiled_words = (rows - short_rows) * width;
        if (memcmp(gate[0].contents, gate[1].contents, short_words * sizeof(float))) return 7;
        if (memcmp((float *)outputs[0].contents + tiled_offset,
                   (float *)outputs[1].contents + tiled_offset, tiled_words * sizeof(float))) return 8;
        if (memcmp(gate[1].contents, gate[2].contents, short_words * sizeof(float))) return 9;
        const unsigned packed_offset = short_rows * dim;
        const unsigned packed_words = (rows - short_rows) * dim;
        if (memcmp((uint16_t *)packed[0].contents + packed_offset,
                   (uint16_t *)packed[1].contents + packed_offset,
                   packed_words * sizeof(uint16_t))) return 10;
        if (memcmp((float *)outputs[1].contents + tiled_offset,
                   (float *)outputs[2].contents + tiled_offset, tiled_words * sizeof(float))) return 11;
        printf("%s: %u short F32 words, %u packed F16 words and %u projected F32 words exactly match\n",
               device.name.UTF8String, short_words, packed_words, tiled_words);
    }
}

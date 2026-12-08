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

#import <Foundation/Foundation.h>
#import <Metal/Metal.h>

typedef struct {
    uint32_t rows, in_dim, out_dim, row_blocks, weight_offset, second_weight_offset;
} LinearParams;

typedef struct {
    NSString *name;
    uint32_t rows, cols;
} Schedule;

static float sample(uint32_t *state) {
    *state = *state * 1664525u + 1013904223u;
    return (float)((*state >> 8) & 0xffffff) * 0x1p-23f - 1.0f;
}

static double run(id<MTLCommandQueue> queue, id<MTLComputePipelineState> pipeline,
                  Schedule tile, const LinearParams *p,
                  NSArray<id<MTLBuffer>> *inputs, id<MTLBuffer> output) {
    id<MTLCommandBuffer> buffer = [queue commandBuffer];
    id<MTLComputeCommandEncoder> encoder = [buffer computeCommandEncoder];
    [encoder setComputePipelineState:pipeline];
    for (NSUInteger i = 0; i < inputs.count; ++i) [encoder setBuffer:inputs[i] offset:0 atIndex:i];
    [encoder setBuffer:output offset:0 atIndex:3];
    [encoder setBytes:p length:sizeof(*p) atIndex:4];
    [encoder dispatchThreadgroups:MTLSizeMake((p->out_dim + tile.cols - 1)/tile.cols,
                                             (p->rows + tile.rows - 1)/tile.rows, 1)
            threadsPerThreadgroup:MTLSizeMake(256,1,1)];
    [encoder endEncoding];
    [buffer commit];
    [buffer waitUntilCompleted];
    if (buffer.status != MTLCommandBufferStatusCompleted) {
        fprintf(stderr, "%s\n", buffer.error.localizedDescription.UTF8String);
        exit(2);
    }
    return (buffer.GPUEndTime - buffer.GPUStartTime) * 1e3;
}

int main(int argc, const char **argv) {
    @autoreleasepool {
        if (argc != 2) return 1;
        NSError *error = nil;
        NSString *source = [NSString stringWithContentsOfFile:@(argv[1]) encoding:NSUTF8StringEncoding error:&error];
        id<MTLDevice> device = MTLCreateSystemDefaultDevice();
        MTLCompileOptions *options = [MTLCompileOptions new];
        options.mathMode = MTLMathModeSafe;
        id<MTLLibrary> library = [device newLibraryWithSource:source options:options error:&error];
        if (!library) { fprintf(stderr, "%s\n", error.localizedDescription.UTF8String); return 2; }
        const Schedule schedules[] = {
            {@"termite_apply_linear_bf16_mm_m64_n32_vec4",64,32},
            {@"replay_m32_n64",32,64}, {@"replay_m64_n64",64,64},
            {@"replay_m64_n64_n16",64,64}, {@"replay_m64_n96",64,96}, {@"replay_m96_n32",96,32},
        };
        NSMutableArray<id<MTLComputePipelineState>> *pipelines = [NSMutableArray array];
        for (NSUInteger i=0;i<sizeof(schedules)/sizeof(*schedules);++i) {
            id<MTLComputePipelineState> pipeline = [device newComputePipelineStateWithFunction:
                [library newFunctionWithName:schedules[i].name] error:&error];
            if (!pipeline || pipeline.maxTotalThreadsPerThreadgroup<256 ||
                pipeline.staticThreadgroupMemoryLength>device.maxThreadgroupMemoryLength) {
                fprintf(stderr, "%s or unsupported scratch placement\n", error.localizedDescription.UTF8String);
                return 2;
            }
            [pipelines addObject:pipeline];
        }
        const LinearParams shapes[] = {
            {2268,1152,1152,0,0,0}, {2268,1152,4304,0,0,0},
            {2268,4304,1152,0,0,0}, {252,1152,2816,0,0,0},
        };
        id<MTLCommandQueue> queue = [device newCommandQueue];
        puts("rows,in,out,arm,pair,words,exact,control_ms,candidate_ms");
        for (NSUInteger shape=0;shape<sizeof(shapes)/sizeof(*shapes);++shape) @autoreleasepool {
            const LinearParams *p = &shapes[shape];
            const NSUInteger words = (NSUInteger)p->rows*p->out_dim;
            id<MTLBuffer> x = [device newBufferWithLength:(NSUInteger)p->rows*p->in_dim*4 options:MTLResourceStorageModeShared];
            id<MTLBuffer> w = [device newBufferWithLength:(NSUInteger)p->out_dim*p->in_dim*2 options:MTLResourceStorageModeShared];
            id<MTLBuffer> bias = [device newBufferWithLength:(NSUInteger)p->out_dim*4 options:MTLResourceStorageModeShared];
            id<MTLBuffer> control = [device newBufferWithLength:words*4 options:MTLResourceStorageModeShared];
            id<MTLBuffer> candidate = [device newBufferWithLength:words*4 options:MTLResourceStorageModeShared];
            if (!x || !w || !bias || !control || !candidate) return 3;
            uint32_t state = 2968041;
            for (NSUInteger i=0;i<x.length/4;++i) ((float *)x.contents)[i]=sample(&state);
            for (NSUInteger i=0;i<w.length/2;++i) {
                float v=sample(&state);
                uint32_t bits;
                memcpy(&bits,&v,sizeof(bits));
                ((uint16_t *)w.contents)[i]=(uint16_t)(bits>>16);
            }
            memset(bias.contents,0,bias.length);
            NSArray *inputs = @[x,w,bias];
            run(queue,pipelines[0],schedules[0],p,inputs,control);
            for (NSUInteger i=1;i<pipelines.count;++i) {
                run(queue,pipelines[i],schedules[i],p,inputs,candidate);
                unsigned long exact=0;
                for (NSUInteger word=0;word<words;++word)
                    exact+=((uint32_t *)control.contents)[word]==((uint32_t *)candidate.contents)[word];
                for (NSUInteger pair=0;pair<8;++pair) {
                    double a,b;
                    if (pair%2) {
                        b=run(queue,pipelines[i],schedules[i],p,inputs,candidate);
                        a=run(queue,pipelines[0],schedules[0],p,inputs,control);
                    } else {
                        a=run(queue,pipelines[0],schedules[0],p,inputs,control);
                        b=run(queue,pipelines[i],schedules[i],p,inputs,candidate);
                    }
                    printf("%u,%u,%u,%s,%lu,%lu,%lu,%.6f,%.6f\n",p->rows,p->in_dim,p->out_dim,
                           schedules[i].name.UTF8String,pair,words,exact,a,b);
                }
            }
        }
    }
}

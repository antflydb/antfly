// Copyright 2026 Antfly, Inc.
// SPDX-License-Identifier: Apache-2.0

// Compare the precise paged kernel with and without the ordered HD256 switch.
// Pass the generated attention_decode_1x.metal file and its native template.
#import <Foundation/Foundation.h>
#import <Metal/Metal.h>
#include <algorithm>
#include <cstdint>
#include <cstring>
#include <cstdio>
#include <vector>

struct Params {
    uint32_t q_len, kv_tokens, num_heads, num_kv_heads, head_dim;
    uint32_t key_row_bytes, base_key_row_bytes, query_position_offset, kv_position_offset;
    uint32_t sliding_window, v_row_stride, page_size, block_count;
    uint32_t contiguous_base_token, contiguous_blocks, format, v_element_bytes, has_sinks;
    float softcap;
    uint32_t swa_scan_clamp, has_explicit_positions;
};
static_assert(sizeof(Params)==84);
static uint32_t random_word(uint32_t &s) {
    s ^= s<<13; s ^= s>>17; s ^= s<<5; return s;
}
static float sample(uint32_t &s) {
    return float(int(random_word(s) % 4096)-2048)/2048.0f;
}

int main(int argc, char **argv) {
    @autoreleasepool {
        const bool window_scratch = argc == 4 && std::strcmp(argv[3], "--window-scratch") == 0;
        if (argc != 3 && !window_scratch) {
            std::fprintf(stderr,"usage: %s generated.metal native-template.metal [--window-scratch]\n", argv[0]);
            return 2;
        }
        id<MTLDevice> device=MTLCreateSystemDefaultDevice();
        if (!device) { std::fprintf(stderr,"No Metal device\n"); return 3; }
        id<MTLCommandQueue> queue = [device newCommandQueue];
        NSError *err=nil;
        NSString *generated=[NSString stringWithContentsOfFile:[NSString stringWithUTF8String:argv[1]]
                                                        encoding:NSUTF8StringEncoding error:&err];
        if (!generated) { std::fprintf(stderr,"%s\n",err.localizedDescription.UTF8String); return 4; }
        NSString *nativeTemplate=[NSString stringWithContentsOfFile:[NSString stringWithUTF8String:argv[2]]
                                                             encoding:NSUTF8StringEncoding error:&err];
        if (!nativeTemplate) { std::fprintf(stderr,"%s\n",err.localizedDescription.UTF8String); return 4; }
        NSString *include=@"#include \"../../../../../../lib/tile/src/templates/metal_paged_decode_native.metal\"";
        if ([generated rangeOfString:include].location==NSNotFound) return 5;
        NSString *source=[generated stringByReplacingOccurrencesOfString:include withString:nativeTemplate];
        id<MTLComputePipelineState> pipelines[2];
        for (unsigned arm=0; arm<2; ++arm) {
            MTLCompileOptions *opts=[MTLCompileOptions new];
            opts.mathMode=MTLMathModeSafe;
            opts.preprocessorMacros=arm==0
                ? @{@"ANTFLY_PAGED_PREFILL_FOUR_VALUES":@1}
                : @{@"ANTFLY_PAGED_PREFILL_FOUR_VALUES":@1,@"ANTFLY_PAGED_PREFILL_ORDERED_HD256":@1};
            if (window_scratch) {
                NSMutableDictionary<NSString *, NSObject *> *macros = [@{
                    @"ANTFLY_PAGED_PREFILL_FOUR_VALUES": @1,
                    @"ANTFLY_PAGED_PREFILL_ORDERED_HD256": @1,
                } mutableCopy];
                opts.preprocessorMacros = macros;
            }
            NSString *arm_source = source;
            if (window_scratch && arm == 1) {
                arm_source = [source stringByReplacingOccurrencesOfString:@"antfly_paged_decode_body<antfly_paged_attention_1x_params, 256u>("
                        withString:@"antfly_paged_decode_body<antfly_paged_attention_1x_params, 256u, true>("];
                if ([arm_source isEqualToString:source]) return 6;
            }
            id<MTLLibrary> lib=[device newLibraryWithSource:arm_source options:opts error:&err];
            if (!lib) { std::fprintf(stderr,"%s\n",err.localizedDescription.UTF8String); return 5; }
            id<MTLFunction> fn=[lib newFunctionWithName:@"antfly_paged_attention_1x_generated_msl_v1"];
            if (!fn) return 6;
            pipelines[arm]=[device newComputePipelineStateWithFunction:fn error:&err];
            if (!pipelines[arm]) { std::fprintf(stderr,"%s\n",err.localizedDescription.UTF8String); return 7; }
        }

        struct Case { const char *name; uint32_t q,kv,qpos,kpos; bool contiguous; };
        std::vector<Case> cases={
            {"medium-affine",870,870,0,0,true},
            {"medium-paged",870,870,0,0,false},
            {"long-tail-affine",166,3750,3584,0,true},
            {"long-chunk-paged",896,1792,896,0,false},
            {"last-full-chunk-paged",896,3584,2688,0,false},
            {"clamped-full-chunk-paged",896,1920,2688,1664,false},
            {"clamped-tail-affine",166,1190,3584,2560,true},
            {"masked-empty-prefix",32,1024,103,116,true},
            {"one-row-control",1,870,869,0,true},
        };
        std::printf("device %s\n",device.name.UTF8String);
        for (const auto &c:cases) @autoreleasepool {
            constexpr uint32_t heads=16, kvheads=8, width=256, page=16, base=16, threads=256;
            const uint32_t pages=(c.kv+page-1)/page;
            const size_t kv_elems=(base+pages*page)*kvheads*width;
            const size_t q_elems=c.q*heads*width;
            Params p={c.q,c.kv,heads,kvheads,width,kvheads*width*2,kvheads*width*2,c.qpos,c.kpos,
                      1024,kvheads*width,page,pages,c.contiguous?base:0,c.contiguous?1u:0u,3,2,0,0,1,0};
            id<MTLBuffer> q=[device newBufferWithLength:q_elems*4 options:MTLResourceStorageModeShared];
            id<MTLBuffer> k=[device newBufferWithLength:kv_elems*2 options:MTLResourceStorageModeShared];
            id<MTLBuffer> v=[device newBufferWithLength:kv_elems*2 options:MTLResourceStorageModeShared];
            id<MTLBuffer> table=[device newBufferWithLength:pages*4 options:MTLResourceStorageModeShared];
            id<MTLBuffer> sink=[device newBufferWithLength:4 options:MTLResourceStorageModeShared];
            id<MTLBuffer> outputs[2]={
                [device newBufferWithLength:q_elems*4 options:MTLResourceStorageModeShared],
                [device newBufferWithLength:q_elems*4 options:MTLResourceStorageModeShared]};
            if (!q || !k || !v || !table || !sink || !outputs[0] || !outputs[1]) return 8;
            uint32_t rng=0x4a91b72d;
            for (size_t i=0;i<q_elems;++i) ((float *)q.contents)[i]=sample(rng);
            for (size_t i=0;i<kv_elems;++i) {
                ((_Float16 *)k.contents)[i]=(_Float16)sample(rng);
                ((_Float16 *)v.contents)[i]=(_Float16)sample(rng);
            }
            for (uint32_t i=0;i<pages;++i) ((uint32_t *)table.contents)[i]=base+(c.contiguous?i:pages-i-1)*page;
            *(float *)sink.contents=0.0f;
            std::vector<double> ms[2];
            unsigned matching=0;
            for (unsigned pair=0;pair<6;++pair) {
                for (unsigned j=0;j<2;++j) {
                    unsigned arm=(j+pair)%2;
                    id<MTLCommandBuffer> cmd=[queue commandBuffer];
                    id<MTLComputeCommandEncoder> enc=[cmd computeCommandEncoder];
                    [enc setComputePipelineState:pipelines[arm]];
                    id<MTLBuffer> buf[]={q,k,v,table,sink,outputs[arm]};
                    for (NSUInteger idx=0;idx<6;++idx) [enc setBuffer:buf[idx] offset:0 atIndex:idx];
                    [enc setBytes:&p length:sizeof(p) atIndex:6];
                    const bool compact = window_scratch && arm == 1 && c.q > 1;
                    const uint32_t scratch_keys = compact ? std::min(c.kv, p.sliding_window + threads - 1) : c.kv;
                    const NSUInteger scratch = ((2 * scratch_keys + threads) * sizeof(float) + 15) & ~15ull;
                    [enc setThreadgroupMemoryLength:scratch atIndex:0];
                    [enc dispatchThreadgroups:MTLSizeMake(c.q,heads,1) threadsPerThreadgroup:MTLSizeMake(threads,1,1)];
                    [enc endEncoding]; [cmd commit]; [cmd waitUntilCompleted];
                    if (cmd.status!=MTLCommandBufferStatusCompleted) {
                        std::fprintf(stderr,"%s %s\n",c.name,cmd.error.localizedDescription.UTF8String); return 9;
                    }
                    if (pair) ms[arm].push_back(1000.0*(cmd.GPUEndTime-cmd.GPUStartTime));
                }
                if (std::memcmp(outputs[0].contents,outputs[1].contents,q_elems*4)!=0) {
                    auto a=(const uint32_t *)outputs[0].contents;
                    auto b=(const uint32_t *)outputs[1].contents;
                    size_t n=0;for(size_t i=0;i<q_elems;++i) n+=a[i]!=b[i];
                    std::fprintf(stderr,"%s mismatch %zu/%zu\n",c.name,n,q_elems); return 10;
                }
                ++matching;
            }
            for (auto &samples:ms) std::sort(samples.begin(),samples.end());
            std::printf("%s %u exact pairs, %zu outputs each, %.4f / %.4f ms\n",
                        c.name,matching,q_elems,ms[0][2],ms[1][2]);
            std::fflush(stdout);
        }
    }
}

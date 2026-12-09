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

static bool verify_packed_projection_output(id<MTLBuffer> output, size_t rows, size_t columns, float expected) {
    const float *values = output.contents;
    for (size_t i = 0; i < rows * columns; ++i) {
        if (values[i] != expected) {
            fprintf(stderr, "output[%zu]=%g expected=%g\n", i, values[i], expected);
            return false;
        }
    }
    return true;
}

static int check_packed_projection_cache(termite_metal_decode_runtime *runtime) {
    @autoreleasepool {
        const size_t k = 1536, n = 256, bytes = n * k / 32 * 18;
        id<MTLDevice> device = runtime->device;
        if (@available(macOS 26.1, *)) {
            if (![device.name hasPrefix:@"Apple M4"]) {
                fprintf(stderr, "Packed Q4 cache check requires Apple M4 TensorOps\n");
                return 0;
            }
        } else {
            fprintf(stderr, "Packed Q4 cache check requires macOS 26.1\n");
            return 0;
        }
        // Exercise the M4 Pro route on this M4 Max with an actual Metal queue.
        runtime->apple_m4_pro = YES;
        runtime->workload_profile_active = 1;
        id<MTLBuffer> weights[2];
        for (size_t bank = 0; bank < 2; ++bank) {
            weights[bank] = [device newBufferWithLength:bytes options:MTLResourceStorageModeShared];
            if (weights[bank] == nil) return 1;
            uint8_t *blocks = weights[bank].contents;
            for (size_t i = 0; i < bytes; i += 18) {
                blocks[i] = 0;
                blocks[i + 1] = 0x3c;
                memset(blocks + i + 2, bank == 0 ? 0x99 : 0xaa, 16);
            }
        }
        id<MTLBuffer> input = [device newBufferWithLength:193 * k * sizeof(float) options:MTLResourceStorageModeShared];
        if (input == nil) return 1;
        float *x = input.contents;
        for (size_t i = 0; i < 193 * k; ++i) x[i] = 1.0f;
        const size_t rows[] = {128, 193, 129};
        id<MTLBuffer> output[3];
        for (size_t i = 0; i < 3; ++i) {
            output[i] = [device newBufferWithLength:rows[i] * n * sizeof(float) options:MTLResourceStorageModeShared];
            if (output[i] == nil) return 1;
        }
        termite_metal_decode_runtime_prepare_quantized_linear_slot_from_buffer(runtime,
            TERMITE_METAL_QUANT_FORMAT_Q4_0, 0, weights[0], 0, k, n, 32, 18);
        id<MTLCommandBuffer> command = [runtime->queue commandBufferWithUnretainedReferences];
        if (command == nil || command.retainedReferences) return 2;
        antfly_metal_publish_active_frame(runtime, command);
        id<MTLComputeCommandEncoder> encoder = [command computeCommandEncoder];
        if (encoder == nil) return 2;
        @try {
            termite_metal_quant_matmul_descriptor descriptor = {
                .slot = 0, .format = TERMITE_METAL_QUANT_FORMAT_Q4_0,
                .activation_dtype = TERMITE_METAL_QUANT_MATMUL_ACTIVATION_F32,
                .input_dtype = TERMITE_METAL_QUANT_MATMUL_ACTIVATION_F32,
                .output_dtype = TERMITE_METAL_QUANT_MATMUL_ACTIVATION_F32,
                .epilogue = TERMITE_METAL_QUANT_MATMUL_EPILOGUE_NONE,
                .input_buffer = input, .weight_buffer = weights[1], .output_buffer = output[0],
                .rows = rows[0], .in_dim = k, .out_dim = n, .values_per_block = 32,
                .bytes_per_block = 18, .failure_code = -1,
            };
            if (antfly_metal_encode_tiled_q4_projection(runtime, encoder, &descriptor)) return 3;
            descriptor.weight_buffer = weights[0];
            for (size_t i = 0; i < 3; ++i) {
                if (i == 2) {
                    termite_metal_decode_runtime_prepare_quantized_linear_slot_from_buffer(runtime,
                        TERMITE_METAL_QUANT_FORMAT_Q4_0, 0, weights[1], 0, k, n, 32, 18);
                    if (runtime->tiled_weight_bytes != 0 || runtime->tiled_weights[0].packed != nil) return 4;
                    descriptor.weight_buffer = weights[1];
                }
                descriptor.rows = rows[i];
                descriptor.output_buffer = output[i];
                if (termite_metal_encode_quant_matmul_generic_none_on_encoder(runtime, encoder, &descriptor) != 0) return 5;
                if (runtime->tiled_weights[0].source != descriptor.weight_buffer ||
                    runtime->tiled_weights[0].producer != command ||
                    runtime->tiled_input.length < rows[i] * k * sizeof(uint16_t)) {
                    fprintf(stderr, "tiled route declined rows=%zu device=%s\n", rows[i], device.name.UTF8String);
                    return 6;
                }
                // The previous allocations may be replaced while their dispatches
                // are still pending in this unretained command buffer.
                CFArrayRef retained = runtime->active_frame_retained_resources;
                if (retained == NULL) return 6;
                const CFRange range = CFRangeMake(0, CFArrayGetCount(retained));
                if (!CFArrayContainsValue(retained, range, (__bridge const void *)runtime->tiled_input) ||
                    !CFArrayContainsValue(retained, range, (__bridge const void *)runtime->tiled_weights[0].packed)) return 6;
            }
        } @finally {
            [encoder endEncoding];
            [command commit];
            [command waitUntilCompleted];
            antfly_metal_publish_active_frame(runtime, nil);
        }
        if (command.status != MTLCommandBufferStatusCompleted) {
            fprintf(stderr, "%s\n", command.error.description.UTF8String);
            return 7;
        }
        for (size_t i = 0; i < 3; ++i)
            if (!verify_packed_projection_output(output[i], rows[i], n, (float)(k * (i == 2 ? 2 : 1)))) return 8;
        size_t profiled = 0;
        for (size_t i = 0; i < TERMITE_METAL_WORKLOAD_PROFILE_CAPACITY; ++i) {
            const termite_metal_workload_profile_entry *entry = &runtime->workload_profile_entries[i];
            if (entry->occupied && entry->format == TERMITE_METAL_QUANT_FORMAT_Q4_0 &&
                entry->dispatch == TERMITE_METAL_QUANT_MATMUL_DISPATCH_MM) profiled += entry->call_count;
        }
        if (profiled != 3) return 9;
        puts("Metal packed Q4 projection passed raw-weight decline, unretained scratch growth, and slot rebind");
        return 0;
    }
}

static int check_bounded_q6_cache(termite_metal_decode_runtime *runtime) {
    @autoreleasepool {
        id<MTLDevice> device = runtime->device;
        if (![device.name hasPrefix:@"Apple M4"]) return 0;
        runtime->q6_screen.pack = termite_metal_make_pipeline(device, runtime->precise_library, @"antfly_q6_k_prepare_q4_bounds");
        runtime->q6_screen.seed = termite_metal_make_pipeline(device, runtime->precise_library, @"antfly_q6_k_argmax_seed");
        runtime->q6_screen.refine = termite_metal_make_pipeline(device, runtime->precise_library, @"antfly_q6_k_argmax_refine");
        const size_t vocab = 262144, width = 1536, larger_width = 2560;
        const size_t stride = width / 256 * 210;
        id<MTLBuffer> weights = [device newBufferWithLength:vocab * stride options:MTLResourceStorageModeShared];
        id<MTLBuffer> larger_weights = [device newBufferWithLength:vocab * (larger_width / 256) * 210 options:MTLResourceStorageModePrivate];
        id<MTLBuffer> input = [device newBufferWithLength:larger_width * sizeof(float) options:MTLResourceStorageModeShared];
        id<MTLBuffer> output = [device newBufferWithLength:vocab * sizeof(float) options:MTLResourceStorageModePrivate];
        const int32_t suppressed_token = 1;
        id<MTLBuffer> suppressed = [device newBufferWithBytes:&suppressed_token length:sizeof(suppressed_token) options:MTLResourceStorageModeShared];
        if (!weights || !larger_weights || !input || !output || !suppressed) return 10;
        uint8_t *data = weights.contents;
        memset(data, 0, weights.length);
        // Tokens 1, 2 and 3 all score 32 * width. Suppression removes token 1.
        for (size_t offset = stride; offset < 4 * stride; offset += 210) {
            memset(data + offset + 192, 0xff, 16);
            data[offset + 209] = 0x3c;
        }
        float *x = input.contents;
        for (size_t i = 0; i < larger_width; ++i) x[i] = 1.0f;
        termite_metal_decode_runtime_prepare_quantized_linear_slot_from_buffer(runtime,
            TERMITE_METAL_QUANT_FORMAT_Q6_K, 0, weights, 0, width, vocab, 256, 210);
        termite_metal_decode_runtime_prepare_quantized_linear_slot_from_buffer(runtime,
            TERMITE_METAL_QUANT_FORMAT_Q6_K, 1, larger_weights, 0, larger_width, vocab, 256, 210);
        if (termite_metal_decode_runtime_begin_frame(runtime) != 0) return 11;
        if (termite_metal_decode_runtime_begin_planned_compute_scope(runtime,
            TERMITE_METAL_COMPUTE_SOURCE_TAIL, TERMITE_METAL_COMPUTE_REGION_TAIL) != 0) return 11;
        id<MTLCommandBuffer> command = runtime->active_frame_cb;
        id<MTLComputeCommandEncoder> encoder = runtime->active_planned_compute_encoder;
        termite_metal_quant_matmul_descriptor descriptor = {
            .slot = 0, .format = TERMITE_METAL_QUANT_FORMAT_Q6_K,
            .activation_dtype = TERMITE_METAL_QUANT_MATMUL_ACTIVATION_F32,
            .input_dtype = TERMITE_METAL_QUANT_MATMUL_ACTIVATION_F32,
            .output_dtype = TERMITE_METAL_QUANT_MATMUL_ACTIVATION_F32,
            .epilogue = TERMITE_METAL_QUANT_MATMUL_EPILOGUE_NONE,
            .input_buffer = input, .weight_buffer = weights, .output_buffer = output,
            .rows = 1, .in_dim = width, .out_dim = vocab, .values_per_block = 256,
            .bytes_per_block = 210, .failure_code = -42,
        };
        if (antfly_metal_encode_greedy_q6_projection(runtime, command, encoder, &descriptor, suppressed, 1) != 0) return 12;
        id<MTLBuffer> original_proxy = runtime->q6_screen.proxy;
        if (original_proxy == nil || runtime->q6_screen.source != weights) return 12;

        termite_metal_quant_matmul_descriptor invalid = descriptor;
        invalid.slot = 1;
        invalid.in_dim = larger_width;
        invalid.weight_buffer = larger_weights;
        invalid.output_offset = output.length;
        // A larger proxy is needed, but access validation must decline before
        // publishing it under any cache identity.
        if (antfly_metal_encode_greedy_q6_projection(runtime, command, encoder, &invalid, suppressed, 1) != -42 ||
            runtime->q6_screen.proxy != original_proxy || runtime->q6_screen.source != weights) return 13;
        if (antfly_metal_encode_greedy_q6_projection(runtime, command, encoder, &descriptor, suppressed, 1) != 0 ||
            termite_metal_encode_argmax_logits_suppress_on_encoder(runtime, encoder, output, 0, vocab, suppressed, 1, -43) != 0) return 14;
        if (termite_metal_decode_runtime_end_planned_compute_scope(runtime) != 0 ||
            termite_metal_decode_runtime_submit_frame(runtime) != 0 ||
            termite_metal_decode_runtime_wait_frame(runtime) != 0) return 15;
        const uint32_t *winner = runtime->token_buffer.contents;
        if (winner == NULL || winner[0] != 2) return 16;
        puts("Metal bounded Q6 argmax passed failed replacement, cache reuse, ties, and suppression");
        return 0;
    }
}

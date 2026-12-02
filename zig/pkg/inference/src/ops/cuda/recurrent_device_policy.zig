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

//! Hardware/artifact requirements, independent of benchmark coverage.
const std = @import("std");

pub const VerifiedGreedyPair = struct {
    pub const max_pages = 16;

    pub fn enabled(config: @import("../../models/gpt.zig").Config) bool {
        return @import("antfly_platform").env.getenvBool("ANTFLY_INFERENCE_CUDA_VERIFIED_GREEDY_PAIR") and
            config.hasQwen35VisionArchitectureContract() and config.qwen35_device_only_state and
            config.hidden_size == 1024 and config.vocab_size == 248320 and config.num_attention_heads == 8 and
            config.effectiveKVHeads() == 2 and config.headDim() == 256 and config.sliding_window == 0 and
            @import("gated_delta.zig").packetGeometrySupported(config.qwen35_linear_num_key_heads, config.qwen35_linear_num_value_heads, config.qwen35_linear_key_head_dim, config.qwen35_linear_value_head_dim, config.qwen35_linear_conv_kernel_dim);
    }
};

pub const EagerGemmRows = struct {
    pub const max_bucket = 64;

    pub fn enabled() bool {
        return @import("antfly_platform").env.getenvBool("ANTFLY_CUDA_ENABLE_LIGHTON_GEMM_BUCKET_ROWS");
    }

    pub fn physical(rows: usize) usize {
        if (rows < 2 or rows > max_bucket) return rows;
        return std.math.ceilPowerOfTwoAssert(usize, rows);
    }

    /// A partial prefill or decode may submit any positive width up to the
    /// limit. The first width in the largest reachable bucket has the most pad.
    pub fn maxPadding(limit: usize) usize {
        return (physical(@min(limit, max_bucket)) / 2) -| 1;
    }
};

pub const Device = struct {
    major: i32,
    minor: i32,
    driver_version: i32,

    pub fn tensorCores(self: Device) bool {
        return self.major >= 8;
    }

    // The portable activation/vision/recurrent artifacts use PTX 9.0.
    pub fn portableKernels(self: Device) bool {
        return self.tensorCores() and self.driver_version >= 13000;
    }

    // These artifacts contain architecture-specific sm_121a instructions.
    pub fn specializedKernels(self: Device) bool {
        return self.major == 12 and self.minor == 1;
    }

    pub fn automatic(self: Device, model_supported: bool, cublaslt: bool, requested: ?bool) bool {
        return (requested orelse true) and model_supported and cublaslt and self.portableKernels();
    }
};

pub const GraphDecision = enum {
    enabled,
    operator_disabled,
    model_unsupported,
    compute_unsupported,
    driver_unsupported,
    attention_disabled,
    kv_write_disabled,
    recurrent_batch_disabled,
    ffn_block_disabled,
    ffn_inputs_disabled,
    state_pool_disabled,
    arithmetic_not_capturable,
    cublaslt_unavailable,
    plan_cache_too_small,
    execution_not_capturable,
};

test "LightOn CUDA automatic policy follows capabilities and preserves explicit disable" {
    for ([_]Device{
        .{ .major = 8, .minor = 0, .driver_version = 13000 }, // A100
        .{ .major = 8, .minor = 9, .driver_version = 13000 }, // L4
        .{ .major = 9, .minor = 0, .driver_version = 13000 }, // Hopper
        .{ .major = 12, .minor = 1, .driver_version = 13020 }, // Spark
    }) |device| {
        try std.testing.expect(device.automatic(true, true, null));
        try std.testing.expect(device.automatic(true, true, true));
        try std.testing.expect(!device.automatic(true, true, false));
        try std.testing.expect(!device.automatic(false, true, true));
        try std.testing.expect(!device.automatic(true, false, true));
        try std.testing.expectEqual(device.major == 12, device.specializedKernels());
    }
    const old_driver = Device{ .major = 8, .minor = 0, .driver_version = 12090 };
    const old_compute = Device{ .major = 7, .minor = 5, .driver_version = 13000 };
    try std.testing.expect(!old_driver.automatic(true, true, true));
    try std.testing.expect(!old_compute.automatic(true, true, true));
}

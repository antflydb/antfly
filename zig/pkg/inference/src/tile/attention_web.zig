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

//! The browser's WebGPU attention kernels as `antfly_tile` attention
//! descriptions (zig/lib/tile/src/attention.zig), rendered to WGSL by the
//! key-tile lowering (attention_gpu.zig `renderKeyTileWgsl`). Bindings and
//! params are the dispatch contract of web/webgpu-ops.js.

const attention = @import("antfly_tile").attention;
const attention_gpu = @import("antfly_tile").attention_gpu;

/// Flash attention over token rows `[batch, len, heads * head_dim]` with a
/// run-time head size up to `max_head_dim`, grouped key heads, a causal
/// limit offset for cached decode, a band window and a U32 key mask. A
/// workgroup is `queries` query rows by `keys` keys.
pub fn content(comptime name: []const u8, comptime queries: u32, comptime keys: u32) attention.Attention {
    return .{
        .name = name,
        .head_dim = 0,
        .max_head_dim = 256,
        .kv_group = 0,
        .mask = .{ .causal = .runtime, .window = true, .key_padding = .u32 },
        .dot = .{ .accumulate = .fma },
        .scale = .{ .source = .param, .apply = .score },
        .softmax = .{ .max_init = .lowest, .final = .reciprocal },
        .schedule = .{ .key_tile = .{ .queries = queries, .keys = keys } },
    };
}

/// FastConformer self-attention with shifted relative positions:
/// `softmax_j(scale * (qc_i . k_j + qp_i . pos_{t-1-i+j})) . v` per head.
pub fn shifted(comptime head_dim: u32) attention.Attention {
    return .{
        .name = "tile_relative_attention",
        .head_dim = head_dim,
        .mask = .{ .causal = .none },
        .position = .shifted,
        .dot = .{ .accumulate = .fma },
        .scale = .{ .source = .param, .apply = .score },
        .softmax = .{ .max_init = .lowest, .final = .reciprocal },
        .schedule = .{ .key_tile = .{ .queries = 16, .keys = 16 } },
    };
}

pub const flash = content("tile_flash_attention", 16, 16);
pub const flash_decode = content("tile_flash_attention_decode", 1, 64);
pub const relative_64 = shifted(64);
pub const relative_128 = shifted(128);

pub fn source(comptime desc: attention.Attention) []const u8 {
    return attention_gpu.renderKernel(desc, .wgsl);
}

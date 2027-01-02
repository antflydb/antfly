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

//! A media prompt's assembled rows: token ids, the rows that replace image,
//! audio or video soft tokens, and their attention visibility. Gemma 4 media
//! and Qwen 3.5 images fill it; generation prefills from it.

const std = @import("std");
const ops = @import("../ops/ops.zig");
const ComputeBackend = ops.ComputeBackend;

pub const PreparedPrompt = struct {
    allocator: std.mem.Allocator,
    token_ids: []i64,
    ple_token_ids: ?[]i64 = null,
    input_embeddings: ?ops.CT,
    attn_or_mask: ?[]u8,
    frame_visibility_on_sliding_layers: bool = false,
    /// Runs of soft tokens that see each other on sliding-window layers, as
    /// `[first, end)` positions, in place of a square mask (see
    /// `decoder_prefill.Runtime.EmbeddingRequest.visible_spans`).
    visible_spans: ?[][2]u32 = null,

    pub fn deinit(self: *PreparedPrompt, cb: *const ComputeBackend) void {
        self.allocator.free(self.token_ids);
        if (self.ple_token_ids) |ids| self.allocator.free(ids);
        if (self.input_embeddings) |embeddings| cb.free(embeddings);
        if (self.attn_or_mask) |mask| self.allocator.free(mask);
        if (self.visible_spans) |spans| self.allocator.free(spans);
    }
};

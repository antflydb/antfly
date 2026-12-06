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

const std = @import("std");
const generation = @import("generation.zig");
const tokenizer_mod = @import("inference_tokenizer");
const projector = @import("../architectures/gemma4_projector.zig");

pub fn projectorMemory(source: *projector.ProjectorStore) !struct { host: usize, backend: usize } {
    const store = source.gguf;
    const mapped = store.tensorStore().ggufArtifactBytes() orelse return error.InvalidCheckpoint;
    var backend_bytes: usize = 0;
    for (store.parsed.tensors) |tensor| {
        var bytes: usize = 4;
        for (tensor.dimensions) |dim| bytes = try std.math.mul(usize, bytes, std.math.cast(usize, dim) orelse return error.InvalidTensorShape);
        backend_bytes = try std.math.add(usize, backend_bytes, bytes);
    }
    return .{ .host = mapped.len, .backend = backend_bytes };
}

pub fn videoPlan(source: *projector.ProjectorStore, cuda: bool) !struct { host: usize, workspace: usize } {
    if (cuda and source.diffusion_source) return .{ .host = 0, .workspace = try projector.diffusionSourceVisionWorkspace(source, true) };
    const workspace = try projector.videoProjectionWorkspace(&source.gguf.parsed);
    if (!cuda and @import("../architectures/diffusion_gemma_mps_reference.zig").configuredPath() != null) {
        const staging = try projector.diffusionMpsAttentionStaging(source, null);
        return .{ .host = staging.host, .workspace = workspace +| staging.device };
    }
    return .{ .host = 0, .workspace = workspace };
}

/// Includes the encoded image, decoded RGBA, model-sized F32 pixels and device projection workspace.
pub fn imagePlan(source: *projector.ProjectorStore, bytes: []const u8, cuda: bool) !struct { tokens: usize, host: usize, workspace: usize } {
    const file = &source.gguf.parsed;
    const info = try @import("image.zig").inspectEncodedForInference(bytes, null);
    const shape = try projector.imageInputGeometry(file, @intCast(info.width), @intCast(info.height));
    const staging = if (!cuda and @import("../architectures/diffusion_gemma_mps_reference.zig").configuredPath() != null)
        try projector.diffusionMpsAttentionStaging(source, shape)
    else
        null;
    return .{
        .tokens = shape.tokenCount(),
        .host = bytes.len +| @as(usize, info.width) *| info.height *| 4 +| shape.width *| shape.height *| 12 +| (if (staging) |s| s.host else 0),
        .workspace = if (cuda and source.diffusion_source) try projector.diffusionSourceVisionWorkspace(source, false) else (try projector.imageTensorWorkspace(file, shape.width, shape.height, 1)) +| (if (staging) |s| s.device else 0),
    };
}

pub const PromptEncoding = struct {
    limit: usize,
    add_bos: bool,
    bos: []const u8,

    pub fn tokens(self: @This(), allocator: std.mem.Allocator, tokenizer: tokenizer_mod.Tokenizer, prompt: []const u8) ![]i64 {
        var encoded = try generation.encodeNativeGenerationPrompt(tokenizer, allocator, prompt, self.limit, self.add_bos, self.bos);
        defer encoded.deinit();
        const ids = try allocator.alloc(i64, std.mem.indexOfScalar(@TypeOf(encoded.attention_mask[0]), encoded.attention_mask, 0) orelse encoded.ids.len);
        for (ids, encoded.ids[0..ids.len]) |*out, id| out.* = id;
        return ids;
    }
};

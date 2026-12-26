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

pub const ProjectionBackend = enum { metal, metal_mps, cuda };

pub fn videoPlan(source: *projector.ProjectorStore, backend: ProjectionBackend) !struct { host: usize, workspace: usize } {
    if (backend == .cuda and source.diffusion_source) return .{ .host = 0, .workspace = try projector.diffusionSourceVisionWorkspace(source, true) };
    const workspace = try projector.videoProjectionWorkspace(&source.gguf.parsed);
    if (backend == .metal_mps) {
        const staging = try projector.diffusionMpsAttentionStaging(source, null);
        return .{ .host = staging.host, .workspace = workspace +| staging.device };
    }
    return .{ .host = 0, .workspace = workspace };
}

/// Includes the encoded image, decoded RGBA, model-sized F32 pixels and device projection workspace.
/// On Metal a request charges every image's `pixels` and `imagesWorkspace` once,
/// instead of summing `host` and `workspace` over its images.
pub fn imagePlan(source: *projector.ProjectorStore, bytes: []const u8, backend: ProjectionBackend) !struct { tokens: usize, host: usize, workspace: usize, geometry: projector.Geometry, pixels: usize } {
    const info = try @import("image.zig").inspectEncodedForInference(bytes, null);
    const shape = try projector.storeImageGeometry(source, @intCast(info.width), @intCast(info.height));
    const pixels = bytes.len +| @as(usize, info.width) *| info.height *| 4 +| shape.width *| shape.height *| 12;
    if (backend == .cuda) return .{
        .tokens = shape.tokenCount(),
        .host = pixels,
        .workspace = if (source.diffusion_source) try projector.diffusionSourceVisionWorkspace(source, false) else try projector.imageTensorWorkspace(&source.gguf.parsed, shape.width, shape.height, 1),
        .geometry = shape,
        .pixels = pixels,
    };
    const pass = try projector.imageCohortPlan(source, &.{shape}, backend == .metal_mps);
    return .{ .tokens = shape.tokenCount(), .host = pixels +| pass.host, .workspace = pass.device, .geometry = shape, .pixels = pixels };
}

/// What a request's images hold at once on Metal: every image's encoded and
/// prepared pixels (`pixels`, summed by the caller) and the largest tower
/// pass's workspace and staging. The tower encodes images in passes of equal
/// geometry (one 280-token image a pass on the source arithmetic) and frees
/// each pass before the next, so the request needs its largest pass, not a
/// workspace per image.
pub fn imagesWorkspace(source: *projector.ProjectorStore, geometries: []const projector.Geometry, backend: ProjectionBackend) !projector.ImageCohortPlan {
    std.debug.assert(backend != .cuda);
    return projector.imageCohortPlan(source, geometries, backend == .metal_mps);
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

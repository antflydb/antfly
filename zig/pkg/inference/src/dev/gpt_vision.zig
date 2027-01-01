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

//! `gpt vision --model <dir> --image PATH [--mmproj PATH] [--max-tokens N]
//! [--evidence] [--repeat N] [--backend native|metal|cuda]`: the Qwen3-VL
//! vision tower (LightOnOCR-3) on one image. Without `--mmproj` the tower
//! reads the checkpoint's resident weights; with it, the GGUF projector.
//! `--max-tokens` caps the image's merged tokens (default: the model's
//! preprocessor limit); `--evidence` runs the qualification encode;
//! `--dump PATH` writes the first pass's projected and DeepStack rows (F32).
//! Prints each pass's time and the SHA-256 of the projected and DeepStack
//! rows, then the process's peak RSS.

const std = @import("std");
const direct = @import("direct.zig");
const session_factory = @import("../architectures/session_factory.zig");
const projector = @import("../architectures/qwen3vl_projector.zig");

pub fn vision(allocator: std.mem.Allocator, io: std.Io, args: direct.Args) anyerror!void {
    var image_path: ?[]const u8 = null;
    var mmproj: ?[]const u8 = null;
    var evidence = false;
    var max_tokens: ?usize = null;
    var dump: ?[]const u8 = null;
    var rest: std.ArrayListUnmanaged([]const u8) = .empty;
    defer rest.deinit(allocator);
    var i: usize = 0;
    while (i < args.rest.len) : (i += 1) {
        const arg = args.rest[i];
        if (std.mem.eql(u8, arg, "--evidence")) {
            evidence = true;
        } else if (std.mem.eql(u8, arg, "--image") or std.mem.eql(u8, arg, "--mmproj") or std.mem.eql(u8, arg, "--max-tokens") or std.mem.eql(u8, arg, "--dump")) {
            i += 1;
            if (i >= args.rest.len) return error.MissingArgument;
            const value = args.rest[i];
            if (std.mem.eql(u8, arg, "--image")) image_path = value else if (std.mem.eql(u8, arg, "--mmproj")) mmproj = value else if (std.mem.eql(u8, arg, "--dump")) dump = value else max_tokens = try std.fmt.parseInt(usize, value, 10);
        } else try rest.append(allocator, arg);
    }
    const common = try direct.Common.parse(rest.items);
    const path = image_path orelse {
        std.debug.print("gpt vision needs --image PATH\n", .{});
        return error.InvalidArguments;
    };
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, path, allocator, .limited(64 * 1024 * 1024));
    defer allocator.free(bytes);
    const model = try direct.Model.open(allocator, io, args.model, common.backend);
    defer model.deinit();
    const config = session_factory.getGptConfig(model.session) orelse return error.MissingDecoderConfig;
    var cb = try session_factory.getComputeBackend(model.session, allocator);
    defer cb.deinit();
    cb.execution_control = .{ .native_call_policy = .in_process, .io = io };
    var limits = try projector.loadPreprocessorLimits(allocator, args.model, config, .forCompute(&cb));
    if (max_tokens) |cap| limits.max_merged_tokens = @min(limits.max_merged_tokens, cap);
    const images: []const []const u8 = &.{bytes};
    std.debug.print("gpt vision: backend={s} load_ms={d:.1} source={s} evidence={}\n", .{ @tagName(model.session.backend()), @as(f64, @floatFromInt(model.load_ns)) / std.time.ns_per_ms, if (mmproj != null) "gguf" else "resident", evidence });
    for (0..common.repeat) |pass| {
        const started = std.Io.Clock.awake.now(io);
        var projected = if (mmproj) |gguf|
            try projector.encodeProjectedImagesQualified(&cb, allocator, gguf, images, limits, evidence, if (config.isQwen35()) &config else null)
        else if (evidence)
            try projector.encodeProjectedImagesResidentForQualification(&cb, allocator, config, images, limits)
        else
            try projector.encodeProjectedImagesResident(&cb, allocator, config, images, limits);
        defer projected.deinit();
        const ms = direct.elapsedMs(io, started);
        const embeddings = if (projected.embeddings.len != 0) projected.embeddings else device: {
            const tensor = projected.device_embeddings orelse return error.MissingProjectedRows;
            break :device try cb.toFloat32(tensor, allocator);
        };
        defer if (projected.embeddings.len == 0) allocator.free(embeddings);
        const digest = projector.sha256F32LeHex(embeddings);
        const deepstack = projector.sha256F32LeHex(projected.deepstack_embeddings);
        // `--dump PATH`: the first pass's projected rows, then its DeepStack
        // rows, as little-endian F32, for comparing two runs numerically.
        if (pass == 0) if (dump) |out| {
            const file = try std.Io.Dir.cwd().createFile(io, out, .{});
            defer file.close(io);
            try file.writeStreamingAll(io, std.mem.sliceAsBytes(embeddings));
            try file.writeStreamingAll(io, std.mem.sliceAsBytes(projected.deepstack_embeddings));
        };
        std.debug.print("gpt vision: pass={d} encode_ms={d:.3} tokens={d} rows_sha256={s} deepstack_layers={d} deepstack_sha256={s}\n", .{ pass, ms, projected.tokens_per_image[0], &digest, projected.deepstack_layer_count, &deepstack });
        if (evidence) for (projected.preprocess_evidence) |item| {
            std.debug.print("gpt vision: evidence positioned_sha256={s} trace_layer={?d} trace_sha256={s}\n", .{ &item.positioned_embedding_f32le_sha256, item.vision_trace_layer, if (item.vision_trace_f32le_sha256) |*d| d[0..] else "none" });
        };
    }
    const usage = std.posix.getrusage(std.posix.rusage.SELF);
    const rss: u64 = @intCast(if (@import("builtin").os.tag == .macos) usage.maxrss else usage.maxrss * 1024);
    std.debug.print("gpt vision: peak_rss_mib={d}\n", .{rss / (1024 * 1024)});
}

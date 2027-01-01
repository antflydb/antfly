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

//! `gpt gemma4-vision --model <dir> --mmproj PATH --image PATH [--batch N]
//! [--max-tokens N] [--tower source|sandwich] [--repeat N]
//! [--backend native|metal|cuda]`: the Gemma 4 vision tower on `--batch`
//! copies of one image, timed, with the SHA-256 of the projected rows.
//! `--video PATH` projects a clip's selected frames instead of `--image`;
//! `--audio PATH` runs the audio encoder on one clip (`--tower planned` for
//! its planned layers, `source` for today's).
//! `--tower source` is the qualification arm of the tower being replaced.
//! `--dump PATH` writes the last pass's audio rows there as little-endian
//! F32, for comparing routes and backends row by row.
//! `--request-reset` starts every pass with the backend's request reset, as
//! the generation receiver starts every served request (`beginRequest`).

const std = @import("std");
const direct = @import("direct.zig");
const session_factory = @import("../architectures/session_factory.zig");
const projector = @import("../architectures/gemma4_projector.zig");
const qwen3vl = @import("../architectures/qwen3vl_projector.zig");

pub fn vision(allocator: std.mem.Allocator, io: std.Io, args: direct.Args) anyerror!void {
    var image_path: ?[]const u8 = null;
    var video_path: ?[]const u8 = null;
    var audio_path: ?[]const u8 = null;
    var mmproj: ?[]const u8 = null;
    var dump_path: ?[]const u8 = null;
    var batch: usize = 1;
    var max_tokens: ?usize = null;
    var sandwich = true;
    var request_reset = false;
    var rest: std.ArrayListUnmanaged([]const u8) = .empty;
    defer rest.deinit(allocator);
    var i: usize = 0;
    while (i < args.rest.len) : (i += 1) {
        const arg = args.rest[i];
        const valued = [_][]const u8{ "--image", "--video", "--audio", "--mmproj", "--batch", "--max-tokens", "--tower", "--dump" };
        var matched = false;
        for (valued) |flag| if (std.mem.eql(u8, arg, flag)) {
            matched = true;
        };
        if (std.mem.eql(u8, arg, "--request-reset")) {
            request_reset = true;
            continue;
        }
        if (!matched) {
            try rest.append(allocator, arg);
            continue;
        }
        i += 1;
        if (i >= args.rest.len) return error.MissingArgument;
        const value = args.rest[i];
        if (std.mem.eql(u8, arg, "--image")) image_path = value else if (std.mem.eql(u8, arg, "--video")) video_path = value else if (std.mem.eql(u8, arg, "--audio")) audio_path = value else if (std.mem.eql(u8, arg, "--mmproj")) mmproj = value else if (std.mem.eql(u8, arg, "--dump")) dump_path = value else if (std.mem.eql(u8, arg, "--batch")) {
            batch = try std.fmt.parseInt(usize, value, 10);
        } else if (std.mem.eql(u8, arg, "--max-tokens")) {
            max_tokens = try std.fmt.parseInt(usize, value, 10);
        } else if (std.mem.eql(u8, value, "source")) sandwich = false else if (!std.mem.eql(u8, value, "sandwich") and !std.mem.eql(u8, value, "planned")) return error.InvalidArguments;
    }
    const common = try direct.Common.parse(rest.items);
    if ((image_path == null and video_path == null and audio_path == null) or mmproj == null or batch == 0 or batch > 8) {
        std.debug.print("gpt gemma4-vision needs --image PATH --mmproj PATH [--batch 1..8]\n", .{});
        return error.InvalidArguments;
    }
    const bytes = try std.Io.Dir.cwd().readFileAlloc(io, audio_path orelse video_path orelse image_path.?, allocator, .limited(64 * 1024 * 1024));
    defer allocator.free(bytes);
    const model = try direct.Model.open(allocator, io, args.model, common.backend);
    defer model.deinit();
    var cb = try session_factory.getComputeBackend(model.session, allocator);
    defer cb.deinit();
    cb.execution_control = .{ .native_call_policy = .in_process, .io = io };
    const store = try projector.ProjectorStore.open(allocator, mmproj.?);
    defer store.close();
    store.sandwich_tower = sandwich;
    store.planned_audio = sandwich;
    // As a loaded model's projector does: the tower's BF16 matrices bind in
    // place and keep their prepared slots between passes.
    store.provider_slot_sources = model.session.backend() == .metal and
        @import("../execution/gemma4_native_plan.zig").metalProjectorProviderSlotsAllowed();
    if (max_tokens) |cap| store.max_image_tokens = cap;
    var images: [8][]const u8 = undefined;
    @memset(images[0..batch], bytes);
    std.debug.print("gpt gemma4-vision: backend={s} tower={s} batch={d} max_tokens={d}\n", .{ @tagName(model.session.backend()), if (sandwich) "sandwich" else "source", batch, store.max_image_tokens });
    if (audio_path != null) for (0..common.repeat) |pass| {
        if (request_reset) try cb.beginRequest();
        const started = std.Io.Clock.awake.now(io);
        var projected = try projector.encodeProjectedAudioForPrompt(&cb, allocator, store, &.{.{ .encoded = bytes }});
        defer projected.deinit();
        const rows = if (projected.resident) |r| try cb.toFloat32(r.rows, allocator) else try allocator.dupe(f32, projected.embeddings);
        defer allocator.free(rows);
        const ms = direct.elapsedMs(io, started);
        const digest = qwen3vl.sha256F32LeHex(rows);
        std.debug.print("gpt gemma4-vision: pass={d} audio_ms={d:.3} tokens={d} rows_sha256={s}\n", .{ pass, ms, projected.tokens_per_audio[0], &digest });
        if (dump_path) |path| if (pass + 1 == common.repeat) try std.Io.Dir.cwd().writeFile(io, .{ .sub_path = path, .data = std.mem.sliceAsBytes(rows) });
    };
    if (video_path != null and audio_path == null) for (0..common.repeat) |pass| {
        const started = std.Io.Clock.awake.now(io);
        var projected = try @import("../pipelines/gemma4_video.zig").encode(&cb, .{}, allocator, store, bytes);
        defer projected.deinit();
        const rows = try cb.toFloat32(projected.images.embeddings, allocator);
        defer allocator.free(rows);
        const ms = direct.elapsedMs(io, started);
        const digest = qwen3vl.sha256F32LeHex(rows);
        std.debug.print("gpt gemma4-vision: pass={d} video_ms={d:.3} frames={d} tokens_per_frame={d} rows_sha256={s} batches={d}\n", .{ pass, ms, projected.images.tokens_per_image.len, projected.images.tokens_per_image[0], &digest, projected.images.batches_executed });
    };
    if (video_path == null and audio_path == null) for (0..common.repeat) |pass| {
        if (request_reset) try cb.beginRequest();
        const started = std.Io.Clock.awake.now(io);
        var projected = try projector.encodeProjectedImages(&cb, allocator, store, images[0..batch]);
        defer projected.deinit();
        const rows = projected.embeddings;
        const ms = direct.elapsedMs(io, started);
        const digest = qwen3vl.sha256F32LeHex(rows);
        const first = qwen3vl.sha256F32LeHex(rows[0 .. rows.len / batch]);
        var abs_sum: f64 = 0;
        for (rows) |value| abs_sum += @abs(value);
        std.debug.print("gpt gemma4-vision: pass={d} abs_mean={d:.6} first={d:.6}\n", .{ pass, abs_sum / @as(f64, @floatFromInt(rows.len)), rows[0] });
        std.debug.print("gpt gemma4-vision: pass={d} encode_ms={d:.3} tokens={d} rows_sha256={s} first_image_sha256={s} batches={d}\n", .{ pass, ms, projected.tokens_per_image[0], &digest, &first, projected.batches_executed });
    };
    const usage = std.posix.getrusage(std.posix.rusage.SELF);
    const rss: u64 = @intCast(if (@import("builtin").os.tag == .macos) usage.maxrss else usage.maxrss * 1024);
    std.debug.print("gpt gemma4-vision: peak_rss_mib={d}\n", .{rss / (1024 * 1024)});
}

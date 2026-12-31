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
const options = @import("options");
pub const antfly_shared_audio = options.shared and options.id != 0;
const aacplus = @import("audio/src/aacplus/mod.zig");
const mp4 = @import("media/src/mp4_audio.zig");

fn capture(ctx: *anyopaque, pcm: []const f32, rate: u32, channels: u8) !void {
    const sum: *usize = @ptrCast(@alignCast(ctx));
    if (rate == 0 or channels == 0 or pcm.len == 0) return error.InvalidPcm;
    // Chain blocks in playback order so a permutation cannot pass the check.
    const format = (@as(u64, rate) << 8) | channels;
    sum.* = @truncate(std.hash.Wyhash.hash(sum.* ^ format, std.mem.sliceAsBytes(pcm)));
}

fn run(n: u32) callconv(.c) usize {
    // Exercise complete HE-AAC and parametric stereo streams, including
    // decoder setup and every PCM block from each independent unit.
    const bytes = if (options.id % 2 == 0)
        @embedFile("audio/testdata/codec-corpus/owned-he-aac-44100-stereo.m4a")
    else
        @embedFile("audio/testdata/codec-corpus/owned-he-aac-v2-44100-stereo.m4a");
    const a = std.heap.page_allocator;
    const stream = mp4.demux(a, bytes) catch unreachable;
    defer stream.deinit();
    var sum: usize = options.id;
    for (0..n / 1000) |_| aacplus.visit(a, stream.decoder_config, stream.access_units, 0, .{ .context = &sum, .write = capture }) catch unreachable;
    return sum;
}

comptime {
    if (options.shared and options.id == 0) aacplus.provideNativeDecoder();
    @export(&run, .{ .name = std.fmt.comptimePrint("run{d}", .{options.id}) });
}

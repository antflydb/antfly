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
const synthesis = @import("audio/src/mp3/synthesis.zig");
pub const antfly_shared_mp3 = options.shared and options.id != 0;

fn run(n: u32) callconv(.c) usize {
    var state: synthesis.QmfState = .{};
    var samples: [576]f32 = @splat(0);
    // Distinct channel histories expose swapped inputs and duplicated channels.
    var right: [576]f32 = @splat(0);
    var pcm: [1152]f32 = undefined;
    var sum: usize = 0;
    for (0..n / 10) |i| {
        samples[(i + options.id) % samples.len] = @floatFromInt(i + 1);
        if (options.id % 2 == 0) {
            synthesis.synthesizeFrameMono(&state, &samples, pcm[0..576]) catch unreachable;
        } else {
            right[(i + 137) % right.len] = -@as(f32, @floatFromInt(i + 1));
            synthesis.synthesizeFrameStereo(&state, &samples, &right, &pcm) catch unreachable;
        }
        const count = if (options.id % 2 == 0) 576 else 1152;
        sum +%= std.hash.Wyhash.hash(i, std.mem.sliceAsBytes(pcm[0..count]));
    }
    return sum +% std.hash.Wyhash.hash(0, std.mem.asBytes(&state));
}

comptime {
    if (options.shared and options.id == 0) synthesis.provideNativeSynthesis();
    @export(&run, .{ .name = std.fmt.comptimePrint("run{d}", .{options.id}) });
}

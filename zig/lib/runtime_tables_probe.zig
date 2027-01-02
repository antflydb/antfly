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
pub const antfly_tables = if (options.shared) @import("runtime_tables.zig").native else null;
const unicode = @import("regex/src/unicode.zig");
const norm = @import("tokenizer/src/unicode_normalizer.zig");
const aac = @import("audio/src/aac.zig");

fn run(n: u32) callconv(.c) usize {
    var sum: usize = 0;
    var mem: [65536]u8 = undefined;
    var profile = norm.Profile{};
    profile.steps[0] = .nfc;
    profile.steps[1] = .lowercase;
    profile.len = 2;
    const frame = aac.parseAdtsFrame(@embedFile("audio/testdata/codec-corpus/tone-stereo.aac")) catch unreachable;
    for (0..n) |i| {
        var arena = std.heap.FixedBufferAllocator.init(&mem);
        const text = if (i % 2 == 0) "Café Ω Å ẞ" else "Δέλτα 한글";
        if (options.id < 3) sum +%= std.hash.Wyhash.hash(0, profile.normalize(arena.allocator(), text) catch unreachable);
        var buf: [5]u32 = undefined;
        sum +%= std.hash.Wyhash.hash(0, std.mem.sliceAsBytes(unicode.equivalents(@intCast(i % 2048), &buf)));
        sum +%= unicode.property(if (i % 2 == 0) "Greek" else "Letter").?.len;
        sum +%= @intFromBool(unicode.pcreWord(@intCast(i % 2048)));
        if (i % 16 == 0) {
            var decoded = aac.decodeFirstChannelSpectralCoefficientsAlloc(arena.allocator(), 16000, frame.payload) catch unreachable;
            defer decoded.deinit();
            sum +%= std.hash.Wyhash.hash(0, std.mem.sliceAsBytes(decoded.coefficients));
        }
    }
    return sum;
}
comptime {
    @export(&run, .{ .name = std.fmt.comptimePrint("run{d}", .{options.id}) });
}

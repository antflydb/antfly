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
const scalar = @import("sql/scalar.zig");
const stable = @import("common/stable_sort.zig");
const tls = @import("tls_prefix");
pub const antfly_shared_functions = options.shared and options.id != 0;

fn run(n: u32) callconv(.c) usize {
    var sum: usize = 0;
    var buf: [4096]u8 = undefined;
    const random: [64]u8 = @splat(options.id);
    const names = [_][]const u8{ "is_missing", "abs", "lower", "length", "set_bit", "unknown", "concat", "bytea" };
    for (0..n) |i| {
        var words = names;
        var ids: [64]u32 = undefined;
        var pairs: [64]u64 = undefined;
        for (&ids, &pairs, 0..) |*id, *pair, j| {
            id.* = @intCast((i + j * 31) % 67);
            pair.* = @as(u64, id.*) << 32 | j;
        }
        std.mem.doNotOptimizeAway(&words);
        std.mem.doNotOptimizeAway(&ids);
        std.mem.doNotOptimizeAway(&pairs);
        const count = 1 + i % ids.len;
        stable.ids(u32, ids[0..count]);
        stable.ids(u64, pairs[0..count]);
        stable.strings(words[0 .. 1 + i % words.len]);
        const index = (i + options.id) % names.len;
        const function = scalar.exactFunction(words[index]);
        const hello = tls.helloPrefix(&buf, &random, @fromBackingInt(@intCast(i % 6)));
        sum +%= if (function) |f| @backingInt(f) else 999;
        sum +%= ids[i % ids.len] +% pairs[i % pairs.len];
        // Length placeholders are filled later in the handshake.
        sum +%= std.hash.Wyhash.hash(0, buf[hello.extensions + 2 .. hello.end]);
        sum +%= std.hash.Wyhash.hash(0, buf[hello.handshake + 3 .. hello.extensions]);
    }
    return sum;
}
comptime {
    if (options.shared and options.id == 0) {
        stable.provideNativeSorts();
        scalar.provideNativeLookup();
        tls.provideNativePrefix();
    }
    @export(&run, .{ .name = std.fmt.comptimePrint("run{d}", .{options.id}) });
}

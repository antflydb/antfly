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
pub fn main(init: std.process.Init) void {
    const clock = std.Io.Clock.awake;
    const t = clock.now(init.io);
    var sum: usize = 0;
    inline for (0..5) |i| {
        const run = @extern(*const fn (u32) callconv(.c) usize, .{ .name = std.fmt.comptimePrint("run{d}", .{i}) });
        sum +%= run(if (@import("builtin").mode == .debug) 1000 else 10000);
    }
    std.debug.print("{d} {d}\n", .{ sum, clock.now(init.io).nanoseconds - t.nanoseconds });
}

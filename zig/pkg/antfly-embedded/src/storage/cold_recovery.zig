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

//! Bounded parallelism for independent work during storage recovery. Shards
//! share the extra thread budget. The opening thread always participates.
const std = @import("std");
const builtin = @import("builtin");

pub const max_lanes = 4;
var helpers: std.atomic.Value(usize) = .init(0);

pub fn run(context: anytype) void {
    if (comptime builtin.single_threaded or builtin.os.tag == .freestanding or builtin.os.tag == .wasi) {
        context.runLane(0, 1);
        return;
    }
    const limit = @min(max_lanes, std.Thread.getCpuCount() catch 1);
    var lanes: usize = 1;
    while (lanes < limit) {
        const used = helpers.load(.monotonic);
        if (used >= limit - 1) break;
        if (helpers.cmpxchgWeak(used, used + 1, .monotonic, .monotonic) == null) lanes += 1;
    }
    defer _ = helpers.fetchSub(lanes - 1, .monotonic);
    var threads: [max_lanes - 1]std.Thread = undefined;
    var started: usize = 0;
    for (1..lanes) |lane| {
        threads[started] = std.Thread.spawn(.{}, @TypeOf(context.*).runLane, .{ context, lane, lanes }) catch break;
        started += 1;
    }
    context.runLane(0, lanes);
    for (started + 1..lanes) |lane| context.runLane(lane, lanes);
    for (threads[0..started]) |thread| thread.join();
}

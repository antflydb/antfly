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

//! Process fixture for -Dtest-ttl-handoff. The control file releases a
//! captured observation before planning starts, outside any DB or host lock.
const std = @import("std");
const env = @import("antfly_platform").env;

fn generation(work: anytype) u64 {
    return switch (work) {
        .standalone => 0,
        .raft => |local| local.term,
        .quepaxa => |token| token.generation,
    };
}

pub fn pause(io: std.Io, group: u64, work: anytype, shutdown: *const std.atomic.Value(bool)) !void {
    const dir = env.getenvSlice("ANTFLY_TEST_TTL_HANDOFF") orelse return;
    const captured = generation(work);
    if (captured == 0) return;
    var storage: [4096]u8 = undefined;
    const release = try std.fmt.bufPrint(&storage, "{s}/{d}-{d}", .{ dir, group, captured });
    std.log.info("ttl handoff paused group={d} generation={d}", .{ group, captured });
    const start = std.Io.Clock.now(.awake, io);
    while (!shutdown.load(.acquire)) {
        std.Io.Dir.cwd().access(io, release, .{}) catch |err| switch (err) {
            error.FileNotFound => {
                if (start.durationTo(std.Io.Clock.now(.awake, io)).toMilliseconds() >= 90_000) return error.Timeout;
                try io.sleep(.fromMilliseconds(20), .awake);
                continue;
            },
            else => return err,
        };
        return;
    }
    return error.Canceled;
}

pub fn failed(group: u64, work: anytype, err: anyerror) void {
    if (env.getenvSlice("ANTFLY_TEST_TTL_HANDOFF") == null) return;
    std.log.info("ttl handoff prepare failed group={d} generation={d} err={s}", .{ group, generation(work), @errorName(err) });
}

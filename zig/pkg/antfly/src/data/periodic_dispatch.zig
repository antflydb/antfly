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

/// Only periodic, retryable submissions belong here. Each scheduler owns
/// its dirty flag and unwinds admission on failure. A full durable lane
/// must neither shut down the listener nor skip the remaining schedulers.
pub fn run(context: anytype, comptime schedulers: anytype) !void {
    inline for (schedulers) |schedule| {
        schedule(context) catch |err| switch (err) {
            error.ConcurrencyUnavailable => {},
            else => return err,
        };
    }
}

test "retained read client search cohort worker pressure defers one periodic job without terminating control or dropping other work" {
    const Fixture = struct {
        pending: bool = true,
        busy: bool = true,
        rounds: usize = 0,

        fn first(self: *@This()) anyerror!void {
            if (self.busy) return error.ConcurrencyUnavailable;
            self.pending = false;
        }
        fn other(self: *@This()) anyerror!void {
            self.rounds += 1;
        }
        fn fatal(_: *@This()) anyerror!void {
            return error.StorageFailure;
        }
    };
    var f = Fixture{};
    const tasks = .{ Fixture.first, Fixture.other };
    try run(&f, tasks);
    try std.testing.expect(f.pending and f.rounds == 1);
    f.busy = false;
    try run(&f, tasks);
    try std.testing.expect(!f.pending and f.rounds == 2);
    try std.testing.expectError(error.StorageFailure, run(&f, .{Fixture.fatal}));
}

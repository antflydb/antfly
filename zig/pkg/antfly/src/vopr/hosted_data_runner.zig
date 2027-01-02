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

//! Companion test object for the VOPR CLI. The command also embeds physical
//! storage tests, so its DataServer consumer needs its own compilation unit.
//! Cross this boundary with a fixed schedule and a static error name only.
const std = @import("std");

pub fn exportHostedData(comptime Campaign: type) void {
    const Adapter = struct {
        fn run(request: *const Campaign.Request) callconv(.c) ?[*:0]const u8 {
            std.testing.allocator_instance = .init(std.heap.page_allocator, .{});
            var failure: ?anyerror = null;
            {
                std.testing.environ = .empty;
                std.testing.io_instance = .init(std.testing.allocator, .{});
                defer std.testing.io_instance.deinit();
                std.testing.log_level = .warn;
                Campaign.runHosted(request) catch |err| {
                    failure = err;
                };
            }
            const leaks = std.testing.allocator_instance.deinit();
            if (failure) |err| return @errorName(err).ptr;
            if (leaks != 0) return "HostedDataMemoryLeak";
            return null;
        }
    };
    @export(&Adapter.run, .{ .name = "antflyVoprPublicData" });
}

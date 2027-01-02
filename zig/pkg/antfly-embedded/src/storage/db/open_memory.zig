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

//! Fixed-tree benchmark observer. Only the thread opening this DB emits
//! markers. Requested bytes include work on every thread using this allocator.
const std = @import("std");
const builtin = @import("builtin");
const platform = @import("antfly_platform");
const Probe = @import("../linked_allocation_probe.zig").Probe;

threadlocal var active: ?*Probe = null;
pub threadlocal var used_counter: bool = false;

pub fn begin(probe: *Probe) void {
    std.debug.assert(active == null);
    active = probe;
    mark("before");
}

pub fn end() void {
    defer active = null;
    mark("closed");
}

pub inline fn mark(comptime stage: []const u8) void {
    if (comptime !builtin.is_test) return;
    if (active) |probe| sample(probe, stage);
}

fn sample(probe: *const Probe, stage: []const u8) void {
    const state = probe.snapshot();
    const rss = platform.process_memory.pressureSnapshot();
    std.debug.print("passage_ownership {f}\n", .{std.json.fmt(.{
        .stage = stage,
        .anon = rss.anonymous_bytes,
        .live = state.live,
        .by_size = state.by_size,
        .sampled = state.sampled,
        .idle = state.idle_resident,
    }, .{})});
}

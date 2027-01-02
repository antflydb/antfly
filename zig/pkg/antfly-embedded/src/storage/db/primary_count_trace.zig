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

//! Opt-in count decisions for linked-server qualification. Emit only fixed
//! labels and elapsed times. Never log document, range or index identifiers.
const std = @import("std");
const clock = @import("antfly_platform").time;
const experiments = @import("../dense_perf_experiments.zig");

pub const Source = enum { api, sparse_stats, diagnostics, stats, planner, range_audit, range_missing };
pub const Reason = enum { disabled, split, merge, legacy_merge, different_range, missing, empty_text, audit };
pub const Lookup = union(enum) { hit: u64, fallback: Reason };

fn enabled() bool {
    return experiments.enabled("ANTFLY_EXPERIMENT_PRIMARY_COUNT_TRACE");
}

pub fn opened() void {
    if (enabled()) std.debug.print("antfly_primary_count open counter={d}\n", .{
        @intFromBool(experiments.enabled("ANTFLY_EXPERIMENT_RANGE_PRIMARY_COUNT")),
    });
}

pub fn text(source: Source) void {
    if (enabled()) std.debug.print("antfly_primary_count source={s} path=text\n", .{@tagName(source)});
}

pub const Timer = struct {
    started: ?u64,
    source: Source,

    pub fn start(source: Source) Timer {
        return .{ .source = source, .started = if (enabled()) clock.monotonicNs() else null };
    }

    pub fn counter(self: Timer, ok: bool) void {
        const start_ns = self.started orelse return;
        std.debug.print("antfly_primary_count source={s} path=counter ok={d} ns={d}\n", .{
            @tagName(self.source), @intFromBool(ok), clock.monotonicNs() -| start_ns,
        });
    }

    pub fn scan(self: Timer, reason: Reason, ok: bool) void {
        const start_ns = self.started orelse return;
        std.debug.print("antfly_primary_count source={s} path=scan reason={s} ok={d} ns={d}\n", .{
            @tagName(self.source), @tagName(reason), @intFromBool(ok), clock.monotonicNs() -| start_ns,
        });
    }
};

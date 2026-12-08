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

//! `vopr tla --domain split|merge|topology`: replay a recorded history with
//! the production topology_trace sink installed and keep the events of one
//! domain (split.* or merge.*, plus scenario fault.* events; topology keeps
//! all of them, so one replay serves both Trace modules).
//! Validated by zig/specs/tla/metadata/TraceAntflyShardSplit.tla.

const std = @import("std");
const antfly = @import("antfly");
const vopr = @import("vopr");

pub const ReplayFn = *const fn (std.mem.Allocator, *const vopr.trace.Trace) anyerror!vopr.trace.Trace;

pub fn isDomain(domain: []const u8) bool {
    return std.mem.eql(u8, domain, "split") or std.mem.eql(u8, domain, "merge") or
        std.mem.eql(u8, domain, "topology");
}

/// Replays `recorded` (exactly, through the scenario's own replay) and writes
/// the domain's events to `out`. Returns the number of events written.
pub fn export_(
    alloc: std.mem.Allocator,
    recorded: *const vopr.trace.Trace,
    domain: []const u8,
    replay: ReplayFn,
    out: *std.Io.Writer,
) !usize {
    var raw: std.Io.Writer.Allocating = .init(alloc);
    defer raw.deinit();
    antfly.topology_trace.install(&raw.writer);
    defer antfly.topology_trace.install(null);
    var replayed = try replay(alloc, recorded);
    replayed.deinit();
    antfly.topology_trace.install(null);
    return filter(raw.written(), domain, out);
}

/// Keeps the events of one domain (plus faults); `topology` keeps all.
pub fn filter(raw: []const u8, domain: []const u8, out: *std.Io.Writer) !usize {
    var prefix_buf: [32]u8 = undefined;
    const prefix = try std.fmt.bufPrint(&prefix_buf, "\"name\":\"{s}.", .{domain});
    var count: usize = 0;
    var lines = std.mem.splitScalar(u8, raw, '\n');
    while (lines.next()) |line| {
        if (line.len == 0) continue;
        if (!std.mem.eql(u8, domain, "topology") and
            std.mem.indexOf(u8, line, prefix) == null and
            std.mem.indexOf(u8, line, "\"name\":\"fault.") == null) continue;
        try out.writeAll(line);
        try out.writeByte('\n');
        count += 1;
    }
    return count;
}

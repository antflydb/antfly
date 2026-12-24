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

//! Deployment admission precedes group admission. A primary requirement
//! cannot be satisfied by a group barrier on a deployment standby.
const std = @import("std");
const contract = @import("antfly_local_sources").storage_read_consistency;
const types = @import("antfly_local_sources").storage_db_types;
pub const ReadConsistency = contract.ReadConsistency;
pub const ReadSafetyBarrier = contract.ReadSafetyBarrier;
const hot_standby_public_gate_state = @import("../storage/hot_standby/public_gate_state.zig");
const hot_standby_read_gate_mod = @import("hot_standby/read_gate.zig");
const hot_standby_standby_mod = @import("hot_standby/standby.zig");

pub const HotStandbyReadGate = union(enum) {
    standby: *const hot_standby_standby_mod.Standby,
    shared: *const hot_standby_public_gate_state.State,

    pub fn check(self: HotStandbyReadGate, consistency: ReadConsistency) !void {
        const request = hot_standby_read_gate_mod.Request{
            .consistency = switch (consistency) {
                .stale => .stale_ok,
                .leader_lease, .read_index => .primary,
            },
        };
        switch (self) {
            .shared => |state| try state.checkRead(request),
            .standby => |standby| {
                const decision = try hot_standby_read_gate_mod.evaluateStandby(standby, request);
                try decision.requireLocalRead();
            },
        }
    }
};

pub fn earliestDeadline(a: ?u64, b: ?u64) ?u64 {
    if (a) |left| return if (b) |right| @min(left, right) else left;
    return b;
}

/// Use the caller's clock. Zero can disable a transport timeout, so round
/// positive fractions up and refuse an expired request before dispatch.
pub fn remainingTimeoutMs(deadline_ns: u64, now_ns: u64) error{Timeout}!u32 {
    if (now_ns >= deadline_ns) return error.Timeout;
    const ms = 1 + (deadline_ns - now_ns - 1) / std.time.ns_per_ms;
    return @intCast(@min(ms, std.math.maxInt(u32)));
}

test "read admission bounds forwarded timeouts without extending expired reads" {
    try std.testing.expectError(error.Timeout, remainingTimeoutMs(0, 0));
    try std.testing.expectError(error.Timeout, remainingTimeoutMs(5, 6));
    try std.testing.expectEqual(@as(u32, 1), try remainingTimeoutMs(6, 5));
    try std.testing.expectEqual(@as(u32, 1), try remainingTimeoutMs(std.time.ns_per_ms + 5, 5));
    try std.testing.expectEqual(@as(u32, 2), try remainingTimeoutMs(std.time.ns_per_ms + 6, 5));
    try std.testing.expectEqual(@as(u32, std.math.maxInt(u32)), try remainingTimeoutMs(std.math.maxInt(u64), 0));
}

pub const Request = union(enum) {
    search: types.SearchRequest,
    lookup: struct {
        key: []const u8,
        opts: types.LookupOptions,
    },
    scan: struct {
        from_key: []const u8,
        to_key: []const u8,
        opts: types.ScanOptions,
    },
};

fn prepare(reads: contract.FeatureReads, group: u64, request: Request, consistency: ReadConsistency) !void {
    return switch (request) {
        .search => |req| reads.prepareSearchWithConsistency(group, req, consistency),
        .lookup => |lookup| reads.prepareLookupWithConsistency(group, lookup.key, lookup.opts, consistency),
        .scan => |scan| reads.prepareScanWithConsistency(group, scan.from_key, scan.to_key, scan.opts, consistency),
    };
}

/// Preserve the original execution deadline and cancellation across fallback.
/// Only an explicit caller opt-in and a leadership refusal can weaken a read.
pub fn prepareGroup(barrier: ReadSafetyBarrier, group: u64, request: Request, consistency: ReadConsistency, allow_stale_on_not_leader: bool) !void {
    const reads = contract.FeatureReads.init(barrier);
    prepare(reads, group, request, consistency) catch |err| {
        if (err != error.NotLeader or !allow_stale_on_not_leader or consistency != .leader_lease) return err;
        if (request == .scan and request.scan.opts.isRelational()) return err;
        try prepare(reads, group, request, .stale);
    };
}

test "read admission preserves the tighter absolute deadline" {
    try std.testing.expectEqual(@as(?u64, 4), earliestDeadline(4, 8));
    try std.testing.expectEqual(@as(?u64, 4), earliestDeadline(null, 4));
    try std.testing.expectEqual(@as(?u64, 0), earliestDeadline(0, null));
    try std.testing.expectEqual(@as(?u64, null), earliestDeadline(null, null));
}

test "read admission never downgrades read-index or timeout to stale" {
    const Refusal = struct {
        fn wait(_: *anyopaque, group: u64, _: []const u8) anyerror!void {
            if (group == 1) return error.NotLeader;
            return error.ReadIndexTimeout;
        }
    };
    var context: u8 = 0;
    const barrier: ReadSafetyBarrier = .{ .ptr = &context, .vtable = &.{ .wait_read_safe = Refusal.wait } };
    const req: Request = .{ .lookup = .{ .key = "key", .opts = .{} } };
    try prepareGroup(barrier, 1, req, .leader_lease, true);
    try std.testing.expectError(error.NotLeader, prepareGroup(barrier, 1, req, .leader_lease, false));
    try std.testing.expectError(error.NotLeader, prepareGroup(barrier, 1, req, .read_index, true));
    try std.testing.expectError(error.ReadIndexTimeout, prepareGroup(barrier, 2, req, .leader_lease, true));
}

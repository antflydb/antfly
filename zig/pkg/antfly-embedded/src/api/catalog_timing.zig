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

//! Durations for a single public binding, including any repeated resolver
//! calls. Only elapsed times on the same clock cross the internal RPC.
//! The header is optional diagnostic data, never evidence of a read cut.
const std = @import("std");
const time = @import("antfly_platform").time;
const Self = @This();

attempts: u32 = 0,
rpc_ns: u64 = 0,
access_ns: u64 = 0,
decode_ns: u64 = 0,
observed: u32 = 0,
owner_ns: u64 = 0,
identity_ns: u64 = 0,
barrier_ns: u64 = 0,
projection_ns: u64 = 0,
apply_wait_ns: u64 = 0,
// A separately hosted store can measure projection time without exposing
// its internal lock clock. Distinguish that case from an uncontended lock.
wait_samples: u32 = 0,
encode_ns: u64 = 0,

pub const header = "x-antfly-catalog-timing-v1";
const fields = .{ "owner_ns", "identity_ns", "barrier_ns", "projection_ns", "apply_wait_ns", "encode_ns", "wait_samples" };
pub const Buffer = [fields.len * 21]u8;

pub const Span = struct {
    ns: ?*u64 = null,
    start: u64 = 0,

    pub fn stop(self: Span) void {
        if (self.ns) |dest| dest.* +|= time.monotonicNs() -| self.start;
    }
};

pub inline fn begin(optional: ?*Self, comptime field: []const u8) Span {
    const profile = optional orelse return .{};
    return .{ .ns = &@field(profile, field), .start = time.monotonicNs() };
}

pub fn encode(self: *const Self, buffer: *Buffer) []const u8 {
    var pos: usize = 0;
    inline for (fields, 0..) |field, i| {
        if (i != 0) {
            buffer[pos] = ',';
            pos += 1;
        }
        pos += (std.fmt.bufPrint(buffer[pos..], "{d}", .{@field(self, field)}) catch unreachable).len;
    }
    return buffer[0..pos];
}

/// Do not let missing, partial, or incompatible peer data change the
/// query result or masquerade as zero time. Wait is nested in projection.
pub fn observe(self: *Self, raw: []const u8) void {
    if (raw.len > @sizeOf(Buffer)) return;
    var parts = std.mem.splitScalar(u8, raw, ',');
    var received: Self = .{};
    inline for (fields) |field| {
        const part = parts.next() orelse return;
        if (part.len == 0 or part.len > 20) return;
        for (part) |byte| if (!std.ascii.isDigit(byte)) return;
        @field(received, field) = std.fmt.parseInt(@TypeOf(@field(received, field)), part, 10) catch return;
    }
    const phases = @as(u128, received.identity_ns) + received.barrier_ns + received.projection_ns + received.encode_ns;
    if (parts.next() != null or phases > received.owner_ns or received.apply_wait_ns > received.projection_ns) return;
    if (received.wait_samples > 1 or (received.wait_samples == 0 and received.apply_wait_ns != 0)) return;
    received.observed = 1;
    self.includeAttempt(&received, true);
}

/// Transport time includes every attempted peer. Attribute work on the
/// owner only after the router accepts the pinned metadata incarnation.
pub fn includeAttempt(self: *Self, attempt: *const Self, accepted: bool) void {
    self.attempts +|= attempt.attempts;
    self.rpc_ns +|= attempt.rpc_ns;
    if (!accepted) return;
    self.observed +|= attempt.observed;
    inline for (fields) |field| @field(self, field) +|= @field(attempt, field);
}

test "catalog timings admit only complete nested durations and combine multiple reads" {
    const source: Self = .{ .owner_ns = 20, .identity_ns = 3, .barrier_ns = 7, .projection_ns = 8, .apply_wait_ns = 5, .encode_ns = 2, .wait_samples = 1 };
    var result: Self = .{ .attempts = 3, .rpc_ns = 91 };
    var buf: Buffer = undefined;
    for (0..2) |_| result.observe(source.encode(&buf));
    const expected: Self = .{ .attempts = 3, .rpc_ns = 91, .observed = 2, .owner_ns = 40, .identity_ns = 6, .barrier_ns = 14, .projection_ns = 16, .apply_wait_ns = 10, .encode_ns = 4, .wait_samples = 2 };
    try std.testing.expectEqualDeep(expected, result);
    for ([_][]const u8{ "", "1,2,3", "20,0,0,0,0,0,0,0", "2,+1,0,0,0,0,1", "1,2,0,0,0,0,1", "2,0,0,1,2,0,1", "2,0,0,1,1,0,0", "2,0,0,1,1,0,2", "18446744073709551615,18446744073709551615,1,0,0,0,1" }) |raw| {
        result.observe(raw);
        try std.testing.expectEqualDeep(expected, result);
    }
    const hosted: Self = .{ .owner_ns = 4, .projection_ns = 3 };
    result.observe(hosted.encode(&buf));
    try std.testing.expectEqual(3, result.observed);
    try std.testing.expectEqual(2, result.wait_samples);
    const foreign: Self = .{ .attempts = 1, .rpc_ns = 42, .observed = 1, .owner_ns = 25, .projection_ns = 20 };
    result.includeAttempt(&foreign, false);
    try std.testing.expectEqual(4, result.attempts);
    try std.testing.expectEqual(133, result.rpc_ns);
    try std.testing.expectEqual(3, result.observed);
    try std.testing.expectEqual(44, result.owner_ns);
    begin(null, "rpc_ns").stop();
}

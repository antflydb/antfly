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

//! Throttle ledger rediscovery without granting authority to publish.
const std = @import("std");
const WorkToken = @import("quepaxa_work.zig").Token;

pub const WorkProbe = struct {
    pub const interval_ns = 250 * std.time.ns_per_ms;
    pub const grace_ns = 2 * std.time.ns_per_s;
    // Transaction recovery scans every five seconds. Allow for
    // scheduler jitter and a delayed scan between owner probes.
    pub const max_gap_ns = 15 * std.time.ns_per_s;

    owner: WorkToken,
    checked_ns: i128,
    unavailable_since_ns: ?i128,
};

pub const RemoteWorkProbe = struct {
    mutex: std.Io.Mutex = .init,
    sample: ?WorkProbe = null,
    last_control_ns: ?i128 = null,
    blocked_control_ns: ?i128 = null,
    // A scheduling hint only. The worker still needs a fresh quorum proof.
    local_owner: std.atomic.Value(bool) = .init(false),

    // A split or merge can fence ordinary artifact controls even while
    // this replica holds the assignment. Let the topology worker progress
    // before rediscovering the same durable work. A hint may be dropped.
    pub fn topologyBlocked(self: *RemoteWorkProbe, io: std.Io, now_ns: i128) void {
        if (!self.mutex.tryLock()) return;
        defer self.mutex.unlock(io);
        self.blocked_control_ns = now_ns;
        self.last_control_ns = now_ns;
    }

    pub fn controlApplied(self: *RemoteWorkProbe, io: std.Io) void {
        if (!self.mutex.tryLock()) return;
        defer self.mutex.unlock(io);
        self.blocked_control_ns = null;
    }

    // Called from a native storage callback. A remote holder or an in-flight
    // probe can only defer scheduling. Never wait for a peer, consult the
    // projection, or authorize a publication here.
    pub fn deferControl(self: *RemoteWorkProbe, io: std.Io, now_ns: i128) bool {
        return self.deferSweep(io, now_ns, false);
    }

    /// A document sweep can also carry the original producer's work token.
    /// Only topology backpressure applies. Keep normal admission and token
    /// validation intact even if the remote ownership hint is stale or busy.
    pub fn deferAuthoredControl(self: *RemoteWorkProbe, io: std.Io, now_ns: i128) bool {
        return self.deferSweep(io, now_ns, true);
    }

    fn deferSweep(self: *RemoteWorkProbe, io: std.Io, now_ns: i128, authored: bool) bool {
        if (!self.mutex.tryLock()) return !authored;
        defer self.mutex.unlock(io);
        // The first retry reserves one turn. Keep the other callbacks in
        // the same sweep out of the queue until a control actually applies.
        // If that job is dropped, the next interval permits another probe.
        if (authored or self.local_owner.load(.acquire)) {
            const blocked = self.blocked_control_ns orelse return false;
            if (now_ns -| blocked >= WorkProbe.grace_ns) {
                // No fresh rejection. An idle mount can resume normal work
                // even if the old ledger entry has since been retired.
                self.blocked_control_ns = null;
                return false;
            }
        } else if (self.sample) |last| {
            if (now_ns -| last.checked_ns < WorkProbe.interval_ns) return true;
        }
        // Reserve the discovery turn here. Waiting until the first worker
        // completes its read lets a cold follower fill the maintenance queue.
        if (self.last_control_ns) |last| {
            if (now_ns -| last < WorkProbe.interval_ns) return true;
        }
        self.last_control_ns = now_ns;
        return false;
    }
};

test "QuePaxa slot admission distinguishes remote probes from eligible artifact controls" {
    const io = std.testing.io;
    var probe: RemoteWorkProbe = .{};
    try std.testing.expect(!probe.deferControl(io, 0));
    try std.testing.expect(probe.deferControl(io, 1));
    try std.testing.expect(probe.deferControl(io, WorkProbe.interval_ns - 1));
    try std.testing.expect(!probe.deferControl(io, WorkProbe.interval_ns));
    probe.local_owner.store(true, .release);
    try std.testing.expect(!probe.deferControl(io, WorkProbe.interval_ns));
    try std.testing.expect(!probe.deferControl(io, WorkProbe.interval_ns));
    probe.topologyBlocked(io, WorkProbe.interval_ns);
    try std.testing.expect(probe.deferControl(io, WorkProbe.interval_ns));
    try std.testing.expect(probe.deferControl(io, 2 * WorkProbe.interval_ns - 1));
    try std.testing.expect(!probe.deferControl(io, 2 * WorkProbe.interval_ns));
    try std.testing.expect(probe.deferControl(io, 2 * WorkProbe.interval_ns));
    probe.controlApplied(io);
    try std.testing.expect(!probe.deferControl(io, 2 * WorkProbe.interval_ns));
    probe = .{};
    const owner: WorkToken = .{
        .group = 17,
        .application = 42,
        .incarnation = @splat(1),
        .configuration = 2,
        .node = 4,
        .generation = 7,
        .decision = 1,
    };
    probe.sample = .{ .owner = owner, .checked_ns = 10, .unavailable_since_ns = null };
    try std.testing.expect(probe.deferControl(io, 10 + WorkProbe.interval_ns - 1));
    try std.testing.expect(!probe.deferControl(io, 10 + WorkProbe.interval_ns));
    // A failed liveness probe still waits for the next attempt. The normal
    // worker remains responsible for the grace period and quorum takeover.
    try std.testing.expect(probe.deferControl(io, 10 + WorkProbe.interval_ns));
    probe.sample.?.unavailable_since_ns = 10;
    try std.testing.expect(probe.deferControl(io, 10));
    try std.testing.expect(!probe.deferControl(io, 10 + 2 * WorkProbe.interval_ns));
    {
        try probe.mutex.lock(io);
        defer probe.mutex.unlock(io);
        try std.testing.expect(probe.deferControl(io, 10 + WorkProbe.interval_ns));
    }
    var reopened: RemoteWorkProbe = .{};
    try std.testing.expect(!reopened.deferControl(io, 10));
}

test "QuePaxa slot admission distinguishes one topology retry from a burst of local controls" {
    const io = std.testing.io;
    const interval = WorkProbe.interval_ns;
    var probe: RemoteWorkProbe = .{};
    probe.local_owner.store(true, .release);
    probe.topologyBlocked(io, 0);
    try std.testing.expect(probe.deferControl(io, interval - 1));
    // Every callback in one ledger sweep may run before the first job.
    // Only one should reserve a worker on each retry.
    for (1..5) |attempt| {
        const now = @as(i128, @intCast(attempt)) * interval;
        var admitted: usize = 0;
        for (0..128) |_| {
            if (!probe.deferControl(io, now)) admitted += 1;
        }
        try std.testing.expectEqual(1, admitted);
        probe.topologyBlocked(io, now);
    }
    // A lost attempt can be retried without waiting for any callback.
    try std.testing.expect(!probe.deferControl(io, 5 * interval));
    try std.testing.expect(probe.deferControl(io, 6 * interval - 1));
    try std.testing.expect(!probe.deferControl(io, 6 * interval));
    probe.controlApplied(io);
    for (0..128) |_| try std.testing.expect(!probe.deferControl(io, 6 * interval));

    // A stale success may affect pacing, never remote ownership.
    probe.local_owner.store(false, .release);
    probe.controlApplied(io);
    try std.testing.expect(probe.deferControl(io, 6 * interval));

    probe.local_owner.store(true, .release);
    probe.topologyBlocked(io, 7 * interval);
    const expires = 7 * interval + WorkProbe.grace_ns;
    try std.testing.expect(!probe.deferControl(io, expires - 1));
    try std.testing.expect(probe.deferControl(io, expires - 1));
    try std.testing.expect(!probe.deferControl(io, expires));
    try std.testing.expect(!probe.deferControl(io, expires));
}

test "QuePaxa slot admission distinguishes authored document sweeps from new ownership probes" {
    const io = std.testing.io;
    const interval = WorkProbe.interval_ns;
    var probe: RemoteWorkProbe = .{};
    // A normal control with its own fence never claims the follower probe.
    try std.testing.expect(!probe.deferControl(io, 0));
    for (0..128) |_| try std.testing.expect(!probe.deferAuthoredControl(io, 0));
    probe.topologyBlocked(io, 0);
    try std.testing.expect(probe.deferAuthoredControl(io, interval - 1));
    probe.local_owner.store(true, .release);
    for (1..5) |i| {
        const now = @as(i128, @intCast(i)) * interval;
        if (i % 2 == 0) {
            try std.testing.expect(!probe.deferAuthoredControl(io, now));
        } else {
            try std.testing.expect(!probe.deferControl(io, now));
        }
        for (0..128) |_| {
            try std.testing.expect(probe.deferAuthoredControl(io, now));
            try std.testing.expect(probe.deferControl(io, now));
        }
        probe.topologyBlocked(io, now);
    }
    probe.controlApplied(io);
    try std.testing.expect(!probe.deferAuthoredControl(io, 4 * interval));
    try probe.mutex.lock(io);
    defer probe.mutex.unlock(io);
    try std.testing.expect(!probe.deferAuthoredControl(io, 4 * interval));
}

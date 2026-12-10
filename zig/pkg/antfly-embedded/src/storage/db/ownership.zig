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
const Allocator = std.mem.Allocator;
const lsm_backend = @import("../lsm_backend.zig");
const platform_time = @import("antfly_platform").time;
const docstore_mod = @import("../docstore.zig");
const mem_backend = @import("../mem_backend.zig");
const lease_mod = @import("lease.zig");

pub const Config = struct {
    lease_owned: bool = false,
    owner_id: []const u8 = "local",
    lease_ttl_ms: u64 = 30_000,
};

pub const Stats = struct {
    lease_owned: bool = false,
    has_lease: bool = false,
    acquisition_count: u64 = 0,
    takeover_count: u64 = 0,
    lease_acquire_failures: u64 = 0,
    lost_leases: u64 = 0,
    last_acquired_ms: u64 = 0,
    lease_expires_at_ms: u64 = 0,
    lease_renew_after_ms: u64 = 0,
    renewal_count: u64 = 0,
    lease_epoch: u64 = 0,
};

pub const State = struct {
    lease: lease_mod.Lease,
    owner_id: []u8,
    lease_owned: bool,
    lease_ttl_ms: u64,
    has_lease: bool,
    acquisition_count: u64,
    takeover_count: u64,
    lease_acquire_failures: u64,
    lost_leases: u64,
    last_acquired_ms: u64,
    lease_expires_at_ms: u64,
    lease_renew_after_ms: u64,
    renewal_count: u64,
    lease_epoch: u64,

    pub fn init(alloc: Allocator, store: anytype, key: []const u8, config: Config) !State {
        var lease = try lease_mod.Lease.init(alloc, store, key);
        errdefer lease.deinit();
        const owner_id = try alloc.dupe(u8, config.owner_id);
        return .{
            .lease = lease,
            .owner_id = owner_id,
            .lease_owned = config.lease_owned,
            .lease_ttl_ms = config.lease_ttl_ms,
            .has_lease = !config.lease_owned,
            .acquisition_count = 0,
            .takeover_count = 0,
            .lease_acquire_failures = 0,
            .lost_leases = 0,
            .last_acquired_ms = 0,
            .lease_expires_at_ms = 0,
            .lease_renew_after_ms = 0,
            .renewal_count = 0,
            .lease_epoch = 0,
        };
    }

    pub fn deinit(self: *State, alloc: Allocator) void {
        self.release();
        self.lease.deinit();
        alloc.free(self.owner_id);
        self.* = undefined;
    }

    pub fn deinitPreserveLease(self: *State, alloc: Allocator) void {
        self.lease.deinit();
        alloc.free(self.owner_id);
        self.* = undefined;
    }

    pub fn needsLeaseRefresh(self: *const State, now_ms: u64) bool {
        return self.lease_owned and (!self.has_lease or now_ms >= self.lease_renew_after_ms);
    }

    pub fn ensureLease(self: *State, now_ms: u64) !bool {
        if (!self.lease_owned) {
            self.has_lease = true;
            return true;
        }

        const had_lease = self.has_lease;
        // A lease cannot be taken by a conforming peer before its durable
        // expiry. Keep the overwhelmingly common runtime tick on this
        // in-memory path and renew early enough to tolerate scheduler stalls.
        if (!self.needsLeaseRefresh(now_ms)) {
            @import("../../tracing/antfly_trace_writer.zig").protocolEvent("lease.cached", &.{ .text("key", self.lease.key), .text("owner", self.owner_id), .int("epoch", self.lease_epoch) });
            return true;
        }
        const acquired = try self.lease.tryAcquireFenced(self.owner_id, now_ms, self.lease_ttl_ms);
        @import("../../tracing/antfly_trace_writer.zig").protocolEvent("lease.acquire", &.{ .text("key", self.lease.key), .text("owner", self.owner_id), .flag("acquired", acquired.acquired), .text("kind", @tagName(acquired.kind)), .int("epoch", acquired.epoch) });
        if (acquired.acquired) {
            self.has_lease = true;
            self.lease_epoch = acquired.epoch;
            self.lease_expires_at_ms = acquired.expires_at_ms;
            if (!had_lease) {
                self.acquisition_count += 1;
                self.last_acquired_ms = now_ms;
            }
            if (had_lease and acquired.kind == .renewed) self.renewal_count += 1;
            if (acquired.kind == .takeover) self.takeover_count += 1;
            self.updateRenewalDeadline();
            return true;
        }

        self.noteAcquireFailure();
        return false;
    }

    fn updateRenewalDeadline(self: *State) void {
        // Renew with one third of the TTL remaining. A deterministic
        // per-owner jitter spreads writers sharing the same TTL without
        // making tests or restart behavior nondeterministic.
        const renewal_slack = @max(@as(u64, 1), self.lease_ttl_ms / 3);
        const jitter_window = self.lease_ttl_ms / 10;
        const jitter = if (jitter_window == 0)
            0
        else
            std.hash.Wyhash.hash(0, self.owner_id) % (jitter_window + 1);
        const base_renew_after = self.lease_expires_at_ms -| renewal_slack;
        self.lease_renew_after_ms = base_renew_after -| jitter;
    }

    pub fn heartbeat(self: *State, now_ms: u64) !bool {
        if (!self.lease_owned) return true;
        if (!self.has_lease or self.lease_epoch == 0) return false;
        const renewed = try self.lease.renewFenced(
            self.owner_id,
            self.lease_epoch,
            now_ms,
            self.lease_ttl_ms,
        );
        if (!renewed) {
            self.noteAcquireFailure();
            return false;
        }
        _ = self.noteFencedRenewal(self.lease_epoch, now_ms);
        return true;
    }

    /// Record a renewal committed by an independent heartbeat task. The
    /// caller serializes State access; a superseded tenure cannot update it.
    pub fn noteFencedRenewal(self: *State, epoch: u64, now_ms: u64) bool {
        if (!self.has_lease or epoch == 0 or self.lease_epoch != epoch) return false;
        self.lease_expires_at_ms = @max(self.lease_expires_at_ms, std.math.add(u64, now_ms, self.lease_ttl_ms) catch std.math.maxInt(u64));
        self.renewal_count += 1;
        self.updateRenewalDeadline();
        return true;
    }

    pub fn heartbeatIfDue(self: *State, now_ms: u64) !bool {
        if (!self.lease_owned) return true;
        if (!self.has_lease or self.lease_epoch == 0) return false;
        const renew_margin = @max(@as(u64, 1), self.lease_ttl_ms / 2);
        if (self.lease_expires_at_ms > now_ms and self.lease_expires_at_ms - now_ms > renew_margin)
            return true;
        return try self.heartbeat(now_ms);
    }

    pub fn noteAcquireFailure(self: *State) void {
        self.lease_acquire_failures += 1;
        if (self.has_lease and self.lease_owned) {
            self.has_lease = false;
            self.lease_epoch = 0;
            self.lease_expires_at_ms = 0;
            self.lost_leases += 1;
        }
        self.lease_expires_at_ms = 0;
        self.lease_renew_after_ms = 0;
    }

    pub fn release(self: *State) void {
        if (self.lease_owned and self.has_lease) {
            const released = self.lease.releaseFenced(self.owner_id, self.lease_epoch) catch false;
            @import("../../tracing/antfly_trace_writer.zig").protocolEvent("lease.release", &.{ .text("key", self.lease.key), .text("owner", self.owner_id), .int("epoch", self.lease_epoch), .flag("released", released) });
        }
        self.has_lease = !self.lease_owned;
        self.lease_epoch = 0;
        self.lease_expires_at_ms = 0;
        self.lease_renew_after_ms = 0;
    }

    pub fn releaseHeldLease(self: *State) !bool {
        const released = if (self.lease_owned and self.has_lease)
            try self.lease.releaseFenced(self.owner_id, self.lease_epoch)
        else
            false;
        self.has_lease = !self.lease_owned;
        self.lease_epoch = 0;
        self.lease_expires_at_ms = 0;
        self.lease_renew_after_ms = 0;
        return released;
    }

    pub fn loadLease(self: *State, alloc: Allocator) !?lease_mod.LeaseRecord {
        return try self.lease.load(alloc);
    }

    pub fn stats(self: *const State) Stats {
        return .{
            .lease_owned = self.lease_owned,
            .has_lease = self.has_lease,
            .acquisition_count = self.acquisition_count,
            .takeover_count = self.takeover_count,
            .lease_acquire_failures = self.lease_acquire_failures,
            .lost_leases = self.lost_leases,
            .last_acquired_ms = self.last_acquired_ms,
            .lease_expires_at_ms = self.lease_expires_at_ms,
            .lease_renew_after_ms = self.lease_renew_after_ms,
            .renewal_count = self.renewal_count,
            .lease_epoch = self.lease_epoch,
        };
    }
};

var temp_path_nonce: u64 = 0;

fn tempPath(buf: []u8) [*:0]const u8 {
    const base = "/tmp/antfly-db-ownership-test-";
    const ts = platform_time.monotonicNs();
    const nonce = @atomicRmw(u64, &temp_path_nonce, .Add, 1, .monotonic);
    const path = std.fmt.bufPrint(buf, "{s}{d}-{d}\x00", .{ base, ts, nonce }) catch unreachable;
    return @ptrCast(path.ptr);
}

fn cleanupTempDir(path: [*:0]const u8) void {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), std.mem.span(path)) catch {};
}

test "ownership state tracks lease takeover and loss" {
    const alloc = std.testing.allocator;

    var path_buf: [256]u8 = undefined;
    const path = tempPath(&path_buf);
    defer cleanupTempDir(path);

    var store = try docstore_mod.DocStore.open(alloc, path, .{});
    defer store.close();

    var owner_a = try State.init(alloc, &store, "\x00\x00__metadata__:ownership_test", .{
        .lease_owned = true,
        .owner_id = "worker-a",
        .lease_ttl_ms = 250,
    });
    defer owner_a.deinit(alloc);
    var owner_b = try State.init(alloc, &store, "\x00\x00__metadata__:ownership_test", .{
        .lease_owned = true,
        .owner_id = "worker-b",
        .lease_ttl_ms = 250,
    });
    defer owner_b.deinit(alloc);

    try std.testing.expect(try owner_a.ensureLease(1_000));
    try std.testing.expectEqual(@as(u64, 1), owner_a.acquisition_count);
    try std.testing.expect(!(try owner_b.ensureLease(1_100)));
    try std.testing.expectEqual(@as(u64, 1), owner_b.lease_acquire_failures);
    try std.testing.expect(try owner_b.ensureLease(1_300));
    try std.testing.expectEqual(@as(u64, 1), owner_b.acquisition_count);
    try std.testing.expect(!(try owner_a.ensureLease(1_320)));
    try std.testing.expectEqual(@as(u64, 1), owner_a.lost_leases);
    try std.testing.expect(!owner_a.has_lease);
    try std.testing.expect(owner_b.has_lease);
}

test "ownership state renews only at the cached renewal deadline" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var runtime = try backend.runtimeStore(alloc, .{ .name = "lease-renewal" });
    defer runtime.deinit();
    var owner = try State.init(alloc, runtime, "\x00\x00__metadata__:ownership_renewal_test", .{
        .lease_owned = true,
        .owner_id = "worker-renewal",
        .lease_ttl_ms = 30_000,
    });
    defer owner.deinit(alloc);

    try std.testing.expect(try owner.ensureLease(1_000));
    const first_deadline = owner.lease_renew_after_ms;
    try std.testing.expect(first_deadline > 1_000);
    var first = (try owner.loadLease(alloc)) orelse return error.TestExpectedLease;
    defer lease_mod.deinitRecord(alloc, &first);
    try std.testing.expectEqual(@as(u64, 31_000), first.expires_at_ms);

    try std.testing.expect(try owner.ensureLease(first_deadline - 1));
    try std.testing.expectEqual(@as(u64, 0), owner.renewal_count);
    var unchanged = (try owner.loadLease(alloc)) orelse return error.TestExpectedLease;
    defer lease_mod.deinitRecord(alloc, &unchanged);
    try std.testing.expectEqual(first.expires_at_ms, unchanged.expires_at_ms);

    try std.testing.expect(try owner.ensureLease(first_deadline));
    try std.testing.expectEqual(@as(u64, 1), owner.renewal_count);
    var renewed = (try owner.loadLease(alloc)) orelse return error.TestExpectedLease;
    defer lease_mod.deinitRecord(alloc, &renewed);
    try std.testing.expectEqual(first_deadline + 30_000, renewed.expires_at_ms);
    const epoch = owner.lease_epoch;
    try std.testing.expect(!owner.noteFencedRenewal(epoch + 1, first_deadline + 1));
    try std.testing.expect(!owner.noteFencedRenewal(0, first_deadline + 1));
    try std.testing.expectEqual(renewed.expires_at_ms, owner.lease_expires_at_ms);
    try std.testing.expect(try owner.lease.renewFenced(owner.owner_id, epoch, first_deadline + 1000, owner.lease_ttl_ms));
    try std.testing.expect(owner.noteFencedRenewal(epoch, first_deadline + 1000));
    try std.testing.expectEqual(first_deadline + 31_000, owner.lease_expires_at_ms);
    try std.testing.expect(owner.lease_renew_after_ms > first_deadline);
    try std.testing.expectEqual(@as(u64, 2), owner.renewal_count);
}

test "ownership state works with memory backend store" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();

    var runtime = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer runtime.deinit();

    var owner_a = try State.init(alloc, runtime, "\x00\x00__metadata__:ownership_test", .{
        .lease_owned = true,
        .owner_id = "worker-a",
        .lease_ttl_ms = 250,
    });
    defer owner_a.deinit(alloc);
    var owner_b = try State.init(alloc, runtime, "\x00\x00__metadata__:ownership_test", .{
        .lease_owned = true,
        .owner_id = "worker-b",
        .lease_ttl_ms = 250,
    });
    defer owner_b.deinit(alloc);

    try std.testing.expect(try owner_a.ensureLease(1_000));
    try std.testing.expect(!(try owner_b.ensureLease(1_100)));
    try std.testing.expect(try owner_b.ensureLease(1_300));
    try std.testing.expect(!(try owner_a.ensureLease(1_320)));
    try std.testing.expectEqual(@as(u64, 1), owner_a.lost_leases);
}

test "ownership state works with lsm backend store" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 2 });
    defer backend.close();

    var runtime = try backend.runtimeStore(alloc, .{ .name = "docs" });
    defer runtime.deinit();

    var owner_a = try State.init(alloc, runtime, "\x00\x00__metadata__:ownership_test", .{
        .lease_owned = true,
        .owner_id = "worker-a",
        .lease_ttl_ms = 250,
    });
    defer owner_a.deinit(alloc);
    var owner_b = try State.init(alloc, runtime, "\x00\x00__metadata__:ownership_test", .{
        .lease_owned = true,
        .owner_id = "worker-b",
        .lease_ttl_ms = 250,
    });
    defer owner_b.deinit(alloc);

    try std.testing.expect(try owner_a.ensureLease(1_000));
    try std.testing.expect(!(try owner_b.ensureLease(1_100)));
    try std.testing.expect(try owner_b.ensureLease(1_300));
    try std.testing.expect(!(try owner_a.ensureLease(1_320)));
    try std.testing.expectEqual(@as(u64, 1), owner_a.lost_leases);
}

test "ownership init releases its lease adapter on every allocation failure" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    const runtime = try backend.runtimeStore(alloc, .{ .name = "ownership-init" });
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime);
    defer store.close();
    const Check = struct {
        fn run(failing: Allocator, target: *docstore_mod.DocStore) !void {
            var state = try State.init(failing, target, "ownership-init", .{ .lease_owned = true, .owner_id = "worker" });
            defer state.deinitPreserveLease(failing);
        }
    };
    try std.testing.checkAllAllocationFailures(alloc, Check.run, .{&store});
}

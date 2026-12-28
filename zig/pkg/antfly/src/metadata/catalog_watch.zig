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

//! Advisory wakeups for local projection and routing waits. A wake cannot
//! replace a durable cursor, application predicate, or read barrier.
const std = @import("std");
const platform_time = @import("antfly_platform").time;
const metadata_api = @import("api.zig");
const metadata_storage = @import("storage/mod.zig");

/// Every committed catalog change can affect placement or readiness even
/// when it names a different table. Keep one 64-bit observation per group.
/// The 32-bit word only parks waiters and can wrap independently of the
/// observation. No table names or allocations survive in the apply hook.
pub const Signal = struct {
    epoch: std.atomic.Value(u64) = .init(0),
    wake: std.atomic.Value(u32) = .init(0),

    pub fn snapshot(self: *const Signal) u64 {
        return self.epoch.load(.acquire);
    }

    pub fn notify(self: *Signal) void {
        _ = self.epoch.fetchAdd(1, .release);
        _ = self.wake.fetchAdd(1, .release);
        std.Io.futexWake(std.Options.debug_io, u32, &self.wake.raw, std.math.maxInt(u32));
    }

    pub fn wait(self: *Signal, observed: u64, timeout_ns: u64) void {
        const start_ns = platform_time.monotonicNs();
        while (true) {
            // Read the parking word first. A racing notification either
            // changes the observation or invalidates this futex wait.
            const expected = self.wake.load(.acquire);
            if (self.snapshot() != observed) return;
            const elapsed = platform_time.monotonicNs() -| start_ns;
            if (elapsed >= timeout_ns) return;
            std.Io.futexWaitTimeout(std.Options.debug_io, u32, &self.wake.raw, expected, .{
                .duration = .{ .clock = .awake, .raw = .fromNanoseconds(@intCast(timeout_ns - elapsed)) },
            }) catch return;
        }
    }
};

pub fn changesCatalog(kind: metadata_storage.apply_store.ProjectionSignalKind) bool {
    return switch (kind) {
        .metadata_incarnation, .table, .range => true,
        else => false,
    };
}

/// Progress on a restore or placement can satisfy visibility without
/// changing routing. Leave long-polling routing clients parked for those
/// commits. Callbacks receive one group's committed events only.
pub const Notifications = struct {
    routing: Signal = .{},
    visibility: Signal = .{},

    pub fn observe(self: *Notifications, event: metadata_storage.apply_store.ProjectionSignal) void {
        if (changesCatalog(event.kind)) self.routing.notify();
        switch (event.kind) {
            .metadata_incarnation, .table, .range, .placement_intent, .split_transition, .merge_transition, .schema_progress, .restore_progress => self.visibility.notify(),
            .store => if (event.store_reports_changed) self.visibility.notify(),
            .shuffle_join_lease, .reconcile_lease, .restore_job, .replication_source_status => {},
        }
    }
};

/// Extension installation, packages and members produce committed keys
/// without a table projection. Match only the three inputs to the shared
/// extension predicate. Keys are borrowed for the synchronous callback.
pub fn extensionKey(group: u64, event: metadata_storage.apply_store.CommittedKeySignal) bool {
    if (group != event.metadata_group_id) return false;
    // Avoid formatting prefixes on the ordinary mutation path.
    if (std.mem.indexOf(u8, event.key, "extension") == null) return false;
    const store = metadata_storage.apply_store;
    var buf: [128]u8 = undefined;
    inline for (.{ store.installedExtensionPrefixForGroup, store.extensionMemberPrefixForGroup, store.extensionPackagePrefixForGroup }) |prefix| {
        if (std.mem.startsWith(u8, event.key, prefix(&buf, group) catch unreachable)) return true;
    }
    return false;
}

pub fn routingToken(
    metadata_group_id: u64,
    store: ?*metadata_storage.ApplyStore,
) !metadata_api.CatalogRoutingChangeToken {
    const projected_store = store orelse return .{ .metadata_group_id = metadata_group_id };
    const cursor = try projected_store.captureCatalogCursor(metadata_group_id);
    return .{
        .metadata_group_id = metadata_group_id,
        .metadata_incarnation = cursor.metadata_incarnation,
        .revision = cursor.revision,
    };
}

fn catalogRoutingDisposition(
    observed: metadata_api.CatalogRoutingChangeToken,
    current: metadata_api.CatalogRoutingChangeToken,
) ?metadata_api.CatalogRoutingChangeResult.Disposition {
    // A zero group is the rolling-upgrade representation emitted by older
    // clients; revision comparison remains safe on the server they selected.
    if (observed.metadata_group_id != 0 and !observed.authorityEql(current)) {
        return .authority_changed;
    }
    if (current.revision > observed.revision) return .advanced;
    if (current.revision < observed.revision) return .replica_behind;
    return null;
}

fn catalogRoutingChangeResult(
    token: metadata_api.CatalogRoutingChangeToken,
    disposition: metadata_api.CatalogRoutingChangeResult.Disposition,
) metadata_api.CatalogRoutingChangeResult {
    return .{
        .token = token,
        .disposition = disposition,
        .changed = disposition != .unchanged,
    };
}

const catalog_routing_confirmation_reserve_ns: u64 = 25 * std.time.ns_per_ms;

/// A hosted catalog without its own projection callback installs this
/// listener. Notifications are advisory. The cursor
/// and, when requested, the backend's read barrier establish the result.
pub const RoutingWatch = struct {
    notifications: Notifications = .{},
    group: u64,
    registration: metadata_storage.apply_store.LifecycleListenerRegistration,

    pub fn attach(self: *@This(), group: u64, store: *metadata_storage.ApplyStore) !void {
        self.* = .{ .group = group, .registration = undefined };
        self.registration = try store.addLifecycleListeners(
            .{ .ptr = self, .vtable = &.{ .on_projection_signal = observe } },
            .{ .ptr = self, .vtable = &.{ .matches_key = matchesKey, .on_committed_key = onKey } },
        );
    }

    pub fn detach(self: *@This(), store: *metadata_storage.ApplyStore) void {
        if (!store.removeLifecycleListeners(self.registration)) unreachable;
    }

    fn observe(ptr: *anyopaque, event: metadata_storage.apply_store.ProjectionSignal) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        if (self.group == event.metadata_group_id) self.notifications.observe(event);
    }

    fn matchesKey(ptr: *anyopaque, event: metadata_storage.apply_store.CommittedKeySignal) bool {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return extensionKey(self.group, event);
    }

    fn onKey(ptr: *anyopaque, _: metadata_storage.apply_store.CommittedKeySignal) void {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.notifications.visibility.notify();
    }

    pub fn wait(self: *@This(), session: anytype, observed: metadata_api.CatalogRoutingChangeToken, deadline_ns: u64, confirm_absence: bool) !metadata_api.CatalogRoutingChangeResult {
        return waitForRoutingChange(session, &self.notifications.routing, observed, deadline_ns, confirm_absence);
    }
};

pub fn waitForRoutingChange(
    svc: anytype,
    lifecycle_signal: *Signal,
    observed_token: metadata_api.CatalogRoutingChangeToken,
    deadline_ns: u64,
    confirm_absence: bool,
) !metadata_api.CatalogRoutingChangeResult {
    const started_ns = platform_time.monotonicNs();
    if (started_ns >= deadline_ns) return error.CatalogRoutingSnapshotTimeout;
    const watch_deadline_ns = if (confirm_absence) blk: {
        const remaining_ns = deadline_ns - started_ns;
        const reserve_ns = @min(catalog_routing_confirmation_reserve_ns, @max(@as(u64, 1), remaining_ns / 2));
        break :blk deadline_ns - reserve_ns;
    } else deadline_ns;

    while (true) {
        const current = try svc.catalogRoutingChangeToken();
        if (catalogRoutingDisposition(observed_token, current)) |disposition| {
            return catalogRoutingChangeResult(current, disposition);
        }
        const now_ns = platform_time.monotonicNs();
        if (now_ns >= watch_deadline_ns) break;
        const signal = lifecycle_signal.snapshot();
        const after_capture = try svc.catalogRoutingChangeToken();
        if (catalogRoutingDisposition(observed_token, after_capture)) |disposition| {
            return catalogRoutingChangeResult(after_capture, disposition);
        }
        const wait_started_ns = platform_time.monotonicNs();
        if (wait_started_ns >= watch_deadline_ns) break;
        lifecycle_signal.wait(signal, watch_deadline_ns - wait_started_ns);
    }

    if (confirm_absence) {
        svc.ensureLinearizableReadWithContext(.{ .deadline_ns = deadline_ns }) catch |err| switch (err) {
            error.DeadlineExceeded,
            error.MetadataLinearizableReadTimeout,
            => return error.CatalogRoutingSnapshotTimeout,
            else => return err,
        };
    }
    // A publication may race the final timed wait. Classify the actual
    // token returned to the caller, even on an observational probe.
    const final = try svc.catalogRoutingChangeToken();
    return catalogRoutingChangeResult(final, catalogRoutingDisposition(observed_token, final) orelse .unchanged);
}

test "catalog routing disposition is authority scoped and restart stable" {
    const first_incarnation: metadata_api.MetadataClusterIncarnation = "11111111111111111111111111111111".*;
    const second_incarnation: metadata_api.MetadataClusterIncarnation = "22222222222222222222222222222222".*;
    const observed: metadata_api.CatalogRoutingChangeToken = .{
        .metadata_group_id = 7,
        .metadata_incarnation = first_incarnation,
        .revision = 41,
    };

    try std.testing.expectEqual(
        @as(?metadata_api.CatalogRoutingChangeResult.Disposition, null),
        catalogRoutingDisposition(observed, observed),
    );
    var advanced = observed;
    advanced.revision += 1;
    try std.testing.expectEqual(
        metadata_api.CatalogRoutingChangeResult.Disposition.advanced,
        catalogRoutingDisposition(observed, advanced).?,
    );
    var restarted = observed;
    restarted.metadata_incarnation = second_incarnation;
    restarted.revision = 1;
    try std.testing.expectEqual(
        metadata_api.CatalogRoutingChangeResult.Disposition.authority_changed,
        catalogRoutingDisposition(observed, restarted).?,
    );
}

test "catalog watch preserves the full cursor when the parking word wraps" {
    var signal: Signal = .{};
    const before = std.math.maxInt(u32);
    signal.epoch.store(before, .release);
    signal.wake.store(before, .release);
    const observed = signal.snapshot();
    signal.notify();
    try std.testing.expectEqual(0, signal.wake.load(.acquire));
    try std.testing.expectEqual(@as(u64, 1) << 32, signal.snapshot());
    signal.wait(observed, std.time.ns_per_s);
}

test "catalog watch separates readiness from routing and ignores unrelated projection traffic" {
    var signals: Notifications = .{};
    for ([_]metadata_storage.apply_store.ProjectionSignalKind{
        .reconcile_lease, .shuffle_join_lease, .restore_job, .replication_source_status,
    }) |kind| signals.observe(.{ .kind = kind, .metadata_group_id = 1 });
    signals.observe(.{ .kind = .store, .metadata_group_id = 1, .store_reports_changed = false });
    try std.testing.expectEqual(0, signals.visibility.snapshot());
    for ([_]metadata_storage.apply_store.ProjectionSignalKind{
        .placement_intent, .store, .split_transition, .merge_transition, .schema_progress, .restore_progress,
    }) |kind| signals.observe(.{ .kind = kind, .metadata_group_id = 1 });
    try std.testing.expectEqual(6, signals.visibility.snapshot());
    try std.testing.expectEqual(0, signals.routing.snapshot());
    for ([_]metadata_storage.apply_store.ProjectionSignalKind{
        .metadata_incarnation, .table, .range,
    }) |kind| signals.observe(.{ .kind = kind, .metadata_group_id = 1 });
    try std.testing.expectEqual(9, signals.visibility.snapshot());
    try std.testing.expectEqual(3, signals.routing.snapshot());
}

test "catalog watch recognizes the three extension projections within one group" {
    const store = metadata_storage.apply_store;
    var buf: [128]u8 = undefined;
    inline for (.{ store.installedExtensionPrefixForGroup, store.extensionMemberPrefixForGroup, store.extensionPackagePrefixForGroup }) |prefix| {
        const event = store.CommittedKeySignal{ .metadata_group_id = 12, .key = try prefix(&buf, 12) };
        try std.testing.expect(extensionKey(12, event));
        try std.testing.expect(!extensionKey(1, event));
        try std.testing.expect(!extensionKey(1, .{ .metadata_group_id = 1, .key = event.key }));
    }
    try std.testing.expect(!extensionKey(12, .{ .metadata_group_id = 12, .key = try store.tablePrefixForGroup(&buf, 12) }));
}

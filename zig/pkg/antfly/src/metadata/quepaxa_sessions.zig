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

//! Metadata session transactions over the QuePaxa catalog projection.
//! Use the elected work generation for ownership and the configuration
//! epoch plus committed slot for the exact compare-and-set result.
const std = @import("std");
const local = @import("antfly_local_sources");
const Context = local.api_operation.RequestContext;
const Host = @import("transaction_session_store.zig").Host;
const catalog_http = @import("quepaxa_catalog_http.zig");
const runCatalogRequest = catalog_http.runCatalogRequest;
const WorkToken = @import("job_state.zig").WorkToken;
const records = @import("transaction_session_record.zig");

// A busy read slot or a transient quorum repair can interrupt BEGIN before
// it has acquired a snapshot. Retry just that observation, within the same
// deadline. A changed owner, or any failure during publication, escapes.
fn sessionOwner(group: anytype, context: Context) !WorkToken {
    const pauses_ms = [_]u32{ 5, 15 };
    var attempt: usize = 0;
    while (true) : (attempt += 1) {
        try context.ensureActive();
        return catalog_http.readWorkOwner(group, context) catch |err| {
            if (err != error.MetadataSnapshotUnavailable or attempt == pauses_ms.len) return err;
            const pause = pauses_ms[attempt];
            if (try context.remainingTimeoutMs()) |remaining| {
                if (remaining <= pause) return err;
            }
            try group.peer.io.sleep(.fromMilliseconds(pause), .awake);
            continue;
        };
    }
}

pub fn host(group: anytype) Host {
    const Group = @TypeOf(group.*);
    const Adapter = struct {
        fn cast(raw: *anyopaque) *Group {
            return @ptrCast(@alignCast(raw));
        }

        fn open(raw: *anyopaque, a: std.mem.Allocator, context: Context) !Host.OwnedSnapshot {
            const catalog = cast(raw);
            try context.ensureActive();
            // Only the token crosses the cancellation boundary. A read
            // transaction must always have an owner to release its snapshot.
            const owner = try sessionOwner(catalog, context);
            var txn = try catalog.store.openSessionRead(a, owner.group);
            errdefer txn.abort();
            // A new assignment may have applied between the quorum read and
            // opening the projection. Do not expose a successor's snapshot.
            if (!std.meta.eql(owner, catalog.localWork() orelse return error.NotLeader)) return error.NotLeader;
            try context.ensureActive();
            return .{ .txn = txn, .owner = owner };
        }

        fn current(raw: *anyopaque, expected: WorkToken, context: Context) !bool {
            return std.meta.eql(expected, try sessionOwner(cast(raw), context));
        }

        fn compare(raw: *anyopaque, bytes: []const u8, owner: WorkToken, submitted: *bool, context: Context) !bool {
            const catalog = cast(raw);
            // Join the task before the caller inspects submitted or releases
            // bytes. A timeout after dispatch must retain its unknown outcome.
            return runCatalogRequest(bool, catalog, context, publishAndObserve, .{ catalog, bytes, owner, submitted, context });
        }

        fn publishAndObserve(catalog: *Group, bytes: []const u8, owner: WorkToken, submitted: *bool, context: Context) !bool {
            const a = catalog.peer.alloc;
            const entropy: std.Random.IoSource = .{ .io = catalog.peer.io };
            const id = entropy.interface().int(u128) | 1;
            for (0..4) |_| {
                const receipt = catalog.publishSession(owner, id, bytes, submitted, context) catch |err| switch (err) {
                    error.PrefixChanged => if (!submitted.*) continue else return err,
                    else => return err,
                };
                try context.ensureActive();
                _ = try catalog.waitForApplied(receipt);
                try context.ensureActive();
                var txn = try catalog.store.openSessionRead(a, receipt.group);
                defer txn.abort();
                // Only the exact decision in the retained window proves the
                // result. Eviction leaves the submission outcome unknown.
                return records.readApplyResult(&txn, a, receipt.group, catalog.peer.log.config.epoch, receipt.index);
            }
            return error.PrefixChanged;
        }
    };
    return .{ .ptr = group, .owned = .{ .open = Adapter.open, .current = Adapter.current, .compare = Adapter.compare } };
}

test "QuePaxa session authority reports a transient quorum repair before submission" {
    const Group = struct {
        peer: struct { io: std.Io } = .{ .io = std.testing.io },
        failure: anyerror,
        reads: u32 = 0,
        recover_after: ?u32 = null,

        pub fn acquireWork(self: *@This()) !WorkToken {
            self.reads += 1;
            if (self.recover_after) |limit| if (self.reads > limit)
                return .{ .engine = .quepaxa, .node = 2, .generation = 1, .group = 7, .incarnation = @splat(9) };
            return self.failure;
        }

        pub fn locallyHoldsWork(_: *@This(), generation: u64) bool {
            return generation == 1;
        }
    };
    var group: Group = .{ .failure = error.ReadSlotUnavailable };
    const restore = @import("quepaxa_restore_jobs.zig").Store(Group).executionGuard(&group);
    try std.testing.expectError(error.DeadlineExceeded, sessionOwner(&group, .{ .deadline_ns = 0 }));
    try std.testing.expectError(error.DeadlineExceeded, restore.acquireControlled(1, .{ .deadline_ns = 0 }));
    try std.testing.expectEqual(@as(u32, 0), group.reads);
    for ([_]anyerror{ error.ReadSlotUnavailable, error.QuorumUnavailable, error.PayloadUnavailable, error.ReadApplyBudgetExhausted, error.ProposalBudgetExhausted }) |err| {
        group.failure = err;
        try std.testing.expectError(error.MetadataSnapshotUnavailable, sessionOwner(&group, .{}));
        try std.testing.expectError(error.MetadataSnapshotUnavailable, restore.acquire(1));
    }
    for ([_]anyerror{ error.NotLeader, error.DeadlineExceeded, error.Canceled, error.MetadataMutationOutcomeUnknown, error.InvalidData }) |err| {
        group.failure = err;
        const before = group.reads;
        try std.testing.expectError(err, sessionOwner(&group, .{}));
        try std.testing.expectEqual(before + 1, group.reads);
        try std.testing.expectError(err, restore.acquire(1));
    }
    group.reads = 0;
    group.failure = error.ReadSlotUnavailable;
    group.recover_after = 2;
    try std.testing.expectEqual(@as(u64, 2), (try sessionOwner(&group, .{})).node);
    try std.testing.expectEqual(@as(u32, 3), group.reads);
    group.reads = 0;
    group.recover_after = 3;
    try std.testing.expectError(error.MetadataSnapshotUnavailable, sessionOwner(&group, .{}));
    try std.testing.expectEqual(@as(u32, 3), group.reads);
}

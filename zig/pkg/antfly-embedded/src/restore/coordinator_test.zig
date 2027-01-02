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
const runtime = @import("antfly_restore");
const expect = std.testing.expect;
const equal = std.testing.expectEqual;

// Only durable fields survive between run() calls. A lost publish reply changes
// durable state without handing the caller a new plan or a usable cursor.
const Store = struct {
    phase: runtime.Phase = .importing,
    revision: u64 = 1,
    progress: ?runtime.Cursor = null,
    lease: runtime.Attempt = .active,
    attempts: usize = 0,
    fence_at: ?usize = null,
    actions: [128]runtime.Action = undefined,
    count: usize = 0,
    time: u64 = 0,
    cost: u64 = 0,
    fail_at: ?runtime.Action = null,
    lost_publish: bool = false,
    no_progress: bool = false,
    rewrite: bool = false,
    pending_pass: bool = false,
    failed: bool = false,
    population: bool = false,
    import_window: bool = false,
    owners: usize = 1,
    published: usize = 0,
    fail_window_at: ?usize = null,
    window_error: runtime.Reply = .failed,
    checkpoints: usize = 0,
    first_owner: ?usize = null,

    fn run(self: *@This()) runtime.Outcome {
        self.count = 0;
        self.first_owner = null;
        const owner = if (self.progress) |saved| if (saved.phase == self.phase) saved.owner else 0 else 0;
        return runtime.run(&.{
            .ptr = self,
            .now = now,
            .attempt = attempt,
            .execute = execute,
            .initial = .{ .phase = self.phase, .revision = self.revision, .owner = owner },
            .failed = self.failed,
            .rewrite = self.rewrite,
            .population = self.population,
            .import_window = self.import_window,
        });
    }

    fn now(ptr: *anyopaque) callconv(.c) u64 {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        return self.time;
    }

    fn attempt(ptr: *anyopaque) callconv(.c) runtime.Attempt {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.attempts += 1;
        if (self.fence_at == self.attempts) return .fenced;
        return self.lease;
    }

    fn change(self: *@This(), phase: runtime.Phase) void {
        self.phase = phase;
        self.revision += 1;
    }

    fn execute(ptr: *anyopaque, action: runtime.Action, cursor: *runtime.Cursor) callconv(.c) runtime.Reply {
        const self: *@This() = @ptrCast(@alignCast(ptr));
        self.actions[self.count] = action;
        self.count += 1;
        self.time += self.cost;
        if (action == self.fail_at) return .failed;
        var response: runtime.Reply = .ok;
        switch (action) {
            .begin_cancel => self.change(.canceling),
            .finish_cancel => self.change(.canceled),
            .checkpoint => {
                self.checkpoints += 1;
                self.progress = cursor.*;
            },
            .owner => {
                if (self.first_owner == null) self.first_owner = cursor.owner;
                if (cursor.owner == self.owners) return .drained;
                if (self.phase == .importing and cursor.owner + 1 == self.owners) self.change(.validating);
                response = .advanced;
            },
            .advance_catalog => {
                if (!self.no_progress) self.change(.published);
                if (self.lost_publish) return .unknown;
                response = .published_request;
            },
            .publish_window => {
                if (self.fail_window_at == cursor.owner) return self.window_error;
                if (cursor.owner == self.owners) return .unavailable;
                self.published += 1;
                cursor.owner += 1;
                response = .advanced;
            },
            .rewrite => {
                if (self.pending_pass) return .pending_pass;
                self.change(.validating);
            },
            .import_window => self.change(.validating),
            .resolve_published, .resolve_canceled, .acknowledge_parents => {},
        }
        cursor.phase = self.phase;
        cursor.revision = self.revision;
        return response;
    }

    fn trace(self: *@This(), actions: []const runtime.Action) !void {
        try std.testing.expectEqualSlices(runtime.Action, actions, self.actions[0..self.count]);
    }
};

test "restore owner batches precede publication and parent acknowledgement precedes resolution" {
    var db: Store = .{ .import_window = true };
    try equal(runtime.Outcome.published, db.run());
    try db.trace(&.{ .import_window, .owner, .owner, .advance_catalog, .publish_window, .publish_window, .owner, .acknowledge_parents, .resolve_published });
    try equal(0, db.checkpoints);
}

test "unknown publication is reconciled from durable state even after cancellation" {
    var db: Store = .{ .lost_publish = true };
    try equal(runtime.Outcome.unknown, db.run());
    try db.trace(&.{ .owner, .owner, .owner, .advance_catalog });
    db.lease = .cancelled;
    db.fail_at = .acknowledge_parents;
    try equal(runtime.Outcome.failed, db.run());
    try db.trace(&.{ .publish_window, .publish_window, .owner, .acknowledge_parents });
    db.fail_at = null;
    try equal(runtime.Outcome.published, db.run());
    try db.trace(&.{ .publish_window, .publish_window, .owner, .acknowledge_parents, .resolve_published });
}

test "restore defers cleanup until a durable cancellation and distinguishes rejected input" {
    var db: Store = .{ .lease = .cancelled, .fail_at = .finish_cancel };
    try equal(runtime.Outcome.failed, db.run());
    try db.trace(&.{ .begin_cancel, .owner, .owner, .finish_cancel });
    db.fail_at = null;
    try equal(runtime.Outcome.canceled, db.run());
    try db.trace(&.{ .owner, .owner, .finish_cancel, .resolve_canceled });
    db.failed = true;
    try equal(runtime.Outcome.rejected, db.run());
    try db.trace(&.{.resolve_canceled});
}

test "a retired worker cannot perform another operation or save a cursor" {
    var db: Store = .{ .fence_at = 2 };
    try equal(runtime.Outcome.fenced, db.run());
    try db.trace(&.{.owner});
    db.lease = .failed;
    try equal(runtime.Outcome.failed, db.run());
    try db.trace(&.{});
}

test "bounded resume keeps the verified prefix and resets a stale phase" {
    var db: Store = .{ .owners = 65 };
    try equal(runtime.Outcome.yield, db.run());
    try equal(64, db.progress.?.owner);
    db.cost = 250 * std.time.ns_per_ms;
    try equal(runtime.Outcome.yield, db.run());
    try equal(64, db.first_owner.?);
    try equal(runtime.Phase.validating, db.phase);
    try equal(runtime.Phase.importing, db.progress.?.phase);
    try equal(runtime.Outcome.yield, db.run());
    try equal(0, db.first_owner.?);
    try equal(1, db.progress.?.owner);
}

test "a failed publication window checkpoints only earlier receipts" {
    var db: Store = .{ .phase = .published, .owners = 3, .fail_window_at = 2 };
    try equal(runtime.Outcome.failed, db.run());
    try equal(2, db.progress.?.owner);
    db.fail_window_at = null;
    try equal(runtime.Outcome.published, db.run());
    try equal(3, db.published);
}

test "an unknown delivery after publication retries only the unconfirmed window" {
    var db: Store = .{ .phase = .published, .owners = 3, .fail_window_at = 2, .window_error = .unknown };
    try equal(runtime.Outcome.unknown, db.run());
    try db.trace(&.{ .publish_window, .publish_window, .publish_window, .checkpoint });
    try equal(2, db.progress.?.owner);
    db.fail_window_at = null;
    db.lease = .cancelled;
    try equal(runtime.Outcome.published, db.run());
    try db.trace(&.{ .publish_window, .publish_window, .owner, .acknowledge_parents, .resolve_published });
    try equal(3, db.published);
}

test "restore scheduler parks unchanged proposals and pending rewrite passes" {
    var db: Store = .{ .rewrite = true, .pending_pass = true, .no_progress = true };
    try equal(runtime.Outcome.yield, db.run());
    try db.trace(&.{.rewrite});
    db.pending_pass = false;
    try equal(runtime.Outcome.wait, db.run());
    try db.trace(&.{ .rewrite, .owner, .owner, .advance_catalog });
    db.population = true;
    try equal(runtime.Outcome.generation_changed, db.run());
}

test "a canceled lease cannot abandon activation or erase the published decision" {
    var db: Store = .{ .phase = .activating, .lease = .cancelled };
    try equal(runtime.Outcome.published, db.run());
    try db.trace(&.{ .owner, .owner, .advance_catalog, .publish_window, .publish_window, .owner, .acknowledge_parents, .resolve_published });
}

test "a failed attempt cancels target owners and records the terminal rejection" {
    var db: Store = .{ .phase = .validating, .failed = true };
    try equal(runtime.Outcome.rejected, db.run());
    try db.trace(&.{ .begin_cancel, .owner, .owner, .finish_cancel, .resolve_canceled });
}

test "denied checkpoints do not manufacture progress" {
    var db: Store = .{ .cost = 250 * std.time.ns_per_ms, .owners = 2, .fail_at = .checkpoint };
    try equal(runtime.Outcome.failed, db.run());
    try expect(db.progress == null);
    db.fail_at = null;
    try equal(runtime.Outcome.yield, db.run());
    try equal(0, db.first_owner.?);
}

test "unknown worker and phase values fail before issuing an owner command" {
    var db: Store = .{ .lease = @fromBackingInt(200) };
    try equal(runtime.Outcome.invalid, db.run());
    try db.trace(&.{});
    db.lease = .active;
    db.phase = @fromBackingInt(200);
    try equal(runtime.Outcome.invalid, db.run());
    try db.trace(&.{});
}

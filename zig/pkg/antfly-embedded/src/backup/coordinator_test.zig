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
const api = @import("antfly_backup");
const equal = std.testing.expectEqual;

const Backup = struct {
    preparation: []const api.Preparation = &.{.ready},
    steps: usize = 0,
    delays: [10]u32 = @splat(0),
    waits: usize = 0,
    canceled: bool = false,
    tables: []const api.Receipt = &.{ .durable, .durable },
    visited: usize = 0,
    publication: api.Publication = .committed,
    commits: usize = 0,

    fn self(ptr: *anyopaque) *@This() {
        return @ptrCast(@alignCast(ptr));
    }
    fn prepare(ptr: *anyopaque) callconv(.c) api.Preparation {
        const db = self(ptr);
        defer db.steps += 1;
        return db.preparation[db.steps];
    }
    fn wait(ptr: *anyopaque, delay: u32) callconv(.c) bool {
        const db = self(ptr);
        db.delays[db.waits] = delay;
        db.waits += 1;
        return !db.canceled;
    }
    fn snapshot(ptr: *anyopaque, i: usize) callconv(.c) api.Receipt {
        const db = self(ptr);
        std.debug.assert(i == db.visited);
        db.visited += 1;
        return db.tables[i];
    }
    fn publish(ptr: *anyopaque) callconv(.c) api.Publication {
        const db = self(ptr);
        std.debug.assert(db.visited == db.tables.len);
        db.commits += 1;
        return db.publication;
    }
    fn run(db: *@This()) api.Outcome {
        return api.run(&.{ .ptr = db, .tables = db.tables.len, .prepare = if (db.preparation.len > 0) prepare else null, .wait = wait, .snapshot = snapshot, .publish = publish });
    }
};

test "backup bounds freeze retries and resets backoff only after progress" {
    var db: Backup = .{ .preparation = &.{ .retry_freeze, .retry_freeze, .waiting, .retry_freeze, .retry_freeze, .retry_freeze, .retry_freeze, .advanced, .retry_freeze, .ready } };
    try equal(api.Outcome.committed, db.run());
    try std.testing.expectEqualSlices(u32, &.{ 25, 50, 10, 100, 200, 250, 250, 25 }, db.delays[0..db.waits]);
    try equal(1, db.commits);
}

test "cancellation and lease loss stop before any export" {
    var db: Backup = .{ .preparation = &.{.waiting}, .canceled = true };
    try equal(api.Outcome.failed, db.run());
    try equal(0, db.visited);
    db = .{ .preparation = &.{ .advanced, .failed } };
    try equal(api.Outcome.failed, db.run());
    try equal(0, db.visited);
}

test "incomplete and uncertain exports cannot publish" {
    var db: Backup = .{ .tables = &.{ .missing, .durable } };
    try equal(api.Outcome.partial, db.run());
    try equal(2, db.visited);
    try equal(0, db.commits);
    db = .{ .tables = &.{ .uncertain, .missing, .durable } };
    try equal(api.Outcome.retained, db.run());
    try equal(3, db.visited);
    try equal(0, db.commits);
    db = .{ .tables = &.{ .uncertain, .failed, .durable } };
    try equal(api.Outcome.unknown, db.run());
    try equal(2, db.visited);
    try equal(0, db.commits);
    db = .{ .tables = &.{} };
    try equal(api.Outcome.failed, db.run());
    try equal(0, db.steps);
}

test "uncertain publication remains fenced even without a cohort" {
    var db: Backup = .{ .preparation = &.{}, .publication = .unknown };
    try equal(api.Outcome.unknown, db.run());
    try equal(1, db.commits);
    db = .{ .publication = .refused };
    try equal(api.Outcome.failed, db.run());
    db = .{ .publication = @fromBackingInt(199) };
    try equal(api.Outcome.unknown, db.run());
}

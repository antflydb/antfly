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
const api = @import("antfly_query_coordinator");
const equal = std.testing.expectEqual;

const Source = struct {
    route: api.Reply = .topology,
    failures: usize = 1,
    final: api.Reply = .buffered,
    attempts: usize = 0,
    checks: [3]usize = @splat(0),
    revoke: ?api.Gate = null,
    joined: bool = false,
    graph: bool = false,
    hosted: bool = false,
    retained: bool = false,

    fn source(ptr: *anyopaque) *@This() {
        return @ptrCast(@alignCast(ptr));
    }
    fn check(ptr: *anyopaque, gate: api.Gate) callconv(.c) bool {
        const self = source(ptr);
        self.checks[@backingInt(gate)] += 1;
        return gate != self.revoke;
    }
    fn pinned(ptr: *anyopaque) callconv(.c) bool {
        return source(ptr).joined;
    }
    fn execute(ptr: *anyopaque, attempt: u8) callconv(.c) api.Reply {
        const self = source(ptr);
        std.debug.assert(attempt == self.attempts);
        self.attempts += 1;
        return if (attempt < self.failures) self.route else self.final;
    }
    fn run(self: *@This()) api.Outcome {
        return api.run(&.{ .ptr = self, .hosted = self.hosted, .graph = self.graph, .retained = self.retained, .execute = execute, .pinned = pinned, .check = check });
    }
};

test "graph table queries have one fresh-topology retry" {
    for ([_]bool{ false, true }) |graph| {
        var db: Source = .{ .graph = graph, .failures = 4 };
        try equal(api.Outcome.failed, db.run());
        try equal(@as(usize, if (graph) 2 else 4), db.attempts);
    }
}

test "hosted and local exhaustion translate only their own retryable failures" {
    for ([_]bool{ false, true }) |hosted| {
        var db: Source = .{ .hosted = hosted, .route = .endpoint, .failures = 4 };
        try equal(if (hosted) api.Outcome.unavailable else api.Outcome.failed, db.run());
        try equal(@as(usize, if (hosted) 4 else 1), db.attempts);
        db = .{ .hosted = hosted, .route = .resident, .failures = 4 };
        try equal(if (hosted) api.Outcome.failed else api.Outcome.storage_unavailable, db.run());
        try equal(@as(usize, if (hosted) 1 else 4), db.attempts);
    }
}

test "partial failure cannot switch a pinned snapshot or retry through revocation" {
    var db: Source = .{ .joined = true };
    try equal(api.Outcome.failed, db.run());
    try equal(1, db.attempts);
    db = .{ .revoke = .grant };
    try equal(api.Outcome.failed, db.run());
    try equal(1, db.attempts);
    db = .{ .revoke = .deadline };
    try equal(api.Outcome.failed, db.run());
    try equal(0, db.attempts);
    db = .{ .route = .denied };
    try equal(api.Outcome.failed, db.run());
    try equal(0, db.checks[1]);
    db = .{ .route = .failed };
    try equal(api.Outcome.failed, db.run());
    try equal(1, db.attempts);
}

test "empty pages require a grant and retained pages require current policy" {
    var db: Source = .{ .failures = 0, .final = .empty, .revoke = .grant };
    try equal(api.Outcome.failed, db.run());
    db = .{ .retained = true, .revoke = .retained_policy };
    try equal(api.Outcome.failed, db.run());
    try equal(2, db.attempts);
    db = .{ .retained = true };
    try equal(api.Outcome.ready, db.run());
    try equal([3]usize{ 1, 3, 1 }, db.checks);
}

test "a delivered page never consumes a second grant" {
    var db: Source = .{ .failures = 0, .final = .delivered, .revoke = .grant };
    try equal(api.Outcome.ready, db.run());
    try equal(0, db.checks[1]);
    db = .{ .failures = 0, .final = .invalid_delivery };
    try equal(api.Outcome.invalid_delivery, db.run());
    try equal(1, db.attempts);
}

const Page = struct {
    rows: u32,
    lane: api.Lane = .rows,
    failed: bool = false,

    fn read(ptr: *anyopaque, i: usize, budget: *api.ShardBudget) callconv(.c) bool {
        const pages: [*]const Page = @ptrCast(@alignCast(ptr));
        const p = pages[i];
        if (p.failed or p.rows > budget.remaining) return false;
        budget.remaining -= p.rows;
        budget.lane = p.lane;
        return true;
    }
};

test "shard paging spends one budget and publishes only a complete plan" {
    var pages = [_]Page{ .{ .rows = 3 }, .{ .rows = 4 }, .{ .rows = 1 } };
    var request: api.Reduction = .{ .ptr = &pages, .count = 3, .budget = 8, .offset = 4, .limit = 2, .aggregate = false, .fuse = false, .counts = false, .count_only = false, .read = Page.read };
    var plan: api.Plan = undefined;
    try equal(api.Merge.page, api.reduce(&request, &plan));
    try equal(api.Plan{ .merge = .{ .offset = 4, .limit = 2 }, .page = .{ .offset = 4, .limit = 2 }, .total = 8, .fold = .none }, plan);
    request.aggregate = true;
    try equal(api.Merge.page, api.reduce(&request, &plan));
    try equal(api.Plan{ .merge = .{ .offset = 0, .limit = 8 }, .page = .{ .offset = 4, .limit = 2 }, .total = 8, .fold = .local_rows }, plan);
    const previous = plan;
    pages[1].failed = true;
    try equal(api.Merge.failed, api.reduce(&request, &plan));
    pages[1].failed = false;
    request.budget = 7;
    try equal(api.Merge.failed, api.reduce(&request, &plan));
    request.budget = 8;
    pages[2].lane = .numeric;
    try equal(api.Merge.invalid, api.reduce(&request, &plan));
    try equal(previous, plan);
    request.count = 0;
    try equal(api.Merge.invalid, api.reduce(&request, &plan));
}

test "empty domains and numeric counts keep their distinct merge contracts" {
    var page: Page = .{ .rows = 0 };
    var request: api.Reduction = .{ .ptr = &page, .count = 1, .budget = 0, .offset = 4, .limit = 0, .aggregate = true, .fuse = false, .counts = false, .count_only = true, .read = Page.read };
    var plan: api.Plan = undefined;
    try equal(api.Merge.page, api.reduce(&request, &plan));
    try equal(1, plan.merge.limit);
    page.lane = .numeric;
    try equal(api.Merge.numeric_count, api.reduce(&request, &plan));
    request.counts = true;
    try equal(api.Merge.counts, api.reduce(&request, &plan));
    request.fuse = true;
    try equal(api.Merge.fusion, api.reduce(&request, &plan));
}

test "ranked pages fold the complete domain before the final visible window" {
    var pages = [_]Page{ .{ .rows = 4 }, .{ .rows = 3 } };
    var request: api.Reduction = .{ .ptr = &pages, .count = 2, .budget = 7, .offset = 3, .limit = 2, .aggregate = true, .fuse = false, .counts = false, .count_only = false, .read = Page.read };
    var plan: api.Plan = undefined;
    for ([_]bool{ false, true }) |routed| {
        request.routed = routed;
        for ([_]bool{ false, true }) |relation| {
            request.relation = relation;
            for ([_]bool{ false, true }) |units| {
                request.units = units;
                for ([_]bool{ false, true }) |fusion| {
                    request.fuse = fusion;
                    for ([_]bool{ false, true }) |count| {
                        request.count_only = count;
                        try equal(if (fusion) api.Merge.fusion else api.Merge.page, api.reduce(&request, &plan));
                        const expected: api.Fold = if (fusion) .fused else if (relation or routed) .captured else if (units) .local_units else .local_rows;
                        try equal(expected, plan.fold);
                        try equal(api.Window{ .offset = 0, .limit = 7 }, plan.merge);
                        try equal(api.Window{ .offset = 3, .limit = if (count) 0 else 2 }, plan.page);
                    }
                }
            }
        }
    }
}

test "numeric folds keep the requested window and reject incompatible owners without publishing" {
    var page = Page{ .rows = 6, .lane = .numeric };
    var request: api.Reduction = .{ .ptr = &page, .count = 1, .budget = 6, .offset = 4, .limit = 1, .aggregate = true, .fuse = false, .counts = false, .count_only = false, .read = Page.read };
    var plan: api.Plan = undefined;
    try equal(api.Merge.page, api.reduce(&request, &plan));
    try equal(api.Fold.numeric, plan.fold);
    try equal(api.Window{ .offset = 4, .limit = 1 }, plan.merge);
    const initial = plan;
    request.routed = true;
    try equal(api.Merge.invalid, api.reduce(&request, &plan));
    request.routed = false;
    request.units = true;
    try equal(api.Merge.invalid, api.reduce(&request, &plan));
    try equal(initial, plan);

    // A captured relation needs the entire domain. A numeric shard lane
    // alone cannot select the keys-only page or count shortcut.
    request.units = false;
    request.relation = true;
    try equal(api.Merge.page, api.reduce(&request, &plan));
    try equal(api.Fold.captured, plan.fold);
    try equal(api.Window{ .offset = 0, .limit = 6 }, plan.merge);
    request.count_only = true;
    try equal(api.Merge.page, api.reduce(&request, &plan));
    try equal(0, plan.page.limit);
    request.relation = false;
    request.fuse = true;
    try equal(api.Merge.fusion, api.reduce(&request, &plan));
    try equal(api.Fold.fused, plan.fold);
}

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

//! Each attempt covers one complete page, including owner fanout, merge
//! and release. No second delivery or repinning of a joined snapshot.
const contract = @import("contract.zig");

comptime {
    @export(&run, .{ .name = contract.symbol, .visibility = .hidden });
}

fn run(req: *const contract.Request) callconv(.c) contract.Outcome {
    // A graph retry reruns the base scan as well as the shard fanout.
    const limit: u8 = if (req.graph) 2 else contract.topology_read_attempt_limit;
    var attempt: u8 = 0;
    while (true) : (attempt +%= 1) {
        if (!req.check(req.ptr, if (attempt == 0) .deadline else .grant)) return .failed;
        const reply = req.execute(req.ptr, attempt);
        switch (reply) {
            .denied => return .failed,
            // A synchronous sink already consumed the grant.
            .delivered => return .ready,
            .invalid_delivery => return .invalid_delivery,
            .empty, .buffered => {
                if (req.retained and reply == .buffered and !req.check(req.ptr, .retained_policy)) return .failed;
                return if (req.check(req.ptr, .grant)) .ready else .failed;
            },
            .topology, .endpoint, .resident, .failed => {},
            else => return .failed,
        }
        // Preserve revocation and cancellation before translating a route
        // failure. A pinned join cannot silently switch its snapshot.
        if (!req.check(req.ptr, .grant) or req.pinned(req.ptr)) return .failed;
        const exhausted: contract.Outcome = switch (reply) {
            .topology => .failed,
            .endpoint => if (req.hosted) .unavailable else return .failed,
            .resident => if (!req.hosted) .storage_unavailable else return .failed,
            else => return .failed,
        };
        if (attempt +% 1 == limit) return exhausted;
    }
}

comptime {
    @export(&reduce, .{ .name = contract.reduce_symbol, .visibility = .hidden });
}

fn reduce(req: *const contract.Reduction, plan: *contract.Plan) callconv(.c) contract.Merge {
    if (req.count == 0) return .invalid;
    const allow_numeric = req.aggregate and !req.routed and !req.units;
    var budget: contract.ShardBudget = .{ .remaining = req.budget, .lane = .initial };
    var index: usize = 0;
    while (index < req.count) : (index +%= 1) {
        const previous = budget;
        if (!req.read(req.ptr, index, &budget)) return .failed;
        if (budget.remaining > previous.remaining or
            (budget.lane != .rows and budget.lane != .numeric) or
            (budget.lane == .numeric and !allow_numeric) or
            (previous.lane != .initial and previous.lane != budget.lane)) return .invalid;
    }
    const total = req.budget -% budget.remaining;
    const numeric = budget.lane == .numeric;
    // Full row aggregation precedes pagination. The generic merger treats
    // a zero limit as unbounded, even on an empty domain.
    const fold: contract.Fold = if (!req.aggregate)
        .none
    else if (req.fuse)
        .fused
    else if (req.routed or req.relation)
        .captured
    else if (numeric)
        .numeric
    else if (req.units)
        .local_units
    else
        .local_rows;
    // A relation or fusion can own the domain even when shard readers
    // report a numeric lane. Only a numeric fold can skip full aggregation.
    const full = fold != .none and fold != .numeric;
    plan.* = .{
        .merge = if (full) .{ .offset = 0, .limit = @max(1, total) } else .{ .offset = req.offset, .limit = req.limit },
        .page = .{ .offset = req.offset, .limit = if (req.count_only) 0 else req.limit },
        .fold = fold,
        .total = total,
    };
    if (req.fuse) return .fusion;
    if (req.count_only or req.limit == 0) {
        if (req.counts) return .counts;
        if (fold == .numeric) return .numeric_count;
    }
    return .page;
}

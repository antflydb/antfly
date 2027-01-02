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

//! One synchronous query. Borrowed capabilities cannot escape the call.
//! The adapter retains the original typed failure and any owned page.
pub const topology_read_attempt_limit = 4;

pub const Gate = enum(u8) { deadline, grant, retained_policy };
pub const Reply = enum(u8) {
    empty,
    buffered,
    delivered,
    invalid_delivery,
    denied,
    topology,
    endpoint,
    resident,
    failed,
    _,
};
pub const Outcome = enum(u8) { ready, failed, unavailable, storage_unavailable, invalid_delivery };
pub const Request = extern struct {
    ptr: *anyopaque,
    hosted: bool,
    graph: bool,
    retained: bool,
    check: *const fn (*anyopaque, Gate) callconv(.c) bool,
    execute: *const fn (*anyopaque, u8) callconv(.c) Reply,
    pinned: *const fn (*anyopaque) callconv(.c) bool,
};

pub const Run = *const fn (*const Request) callconv(.c) Outcome;
pub const symbol = "antfly_query_page_v1";
pub const run = @extern(Run, .{ .name = symbol, .visibility = .hidden });

/// Each call reads a complete page from an already pinned shard. The owner
/// validates revision, projection, lane and identity before accepting the page.
pub const Lane = enum(u8) { initial, rows, numeric, _ };
pub const ShardBudget = extern struct {
    remaining: u32,
    lane: Lane,
};
pub const Reduction = extern struct {
    ptr: *anyopaque,
    count: usize,
    budget: u32,
    offset: u32,
    limit: u32,
    aggregate: bool,
    fuse: bool,
    counts: bool,
    count_only: bool,
    routed: bool = false,
    relation: bool = false,
    units: bool = false,
    read: *const fn (*anyopaque, usize, *ShardBudget) callconv(.c) bool,
};
pub const Merge = enum(u8) { page, fusion, counts, numeric_count, failed, invalid };
/// Which domain to fold, and which stage owns the visible window. Numeric
/// folds score the original page, while fusion already produces a page and
/// a separate complete domain. All other folds page after aggregation.
pub const Fold = enum(u8) { none, numeric, local_rows, local_units, captured, fused };
pub const Window = extern struct { offset: u32, limit: u32 };
pub const Plan = extern struct {
    merge: Window,
    page: Window,
    total: u32,
    fold: Fold,
};
pub const Reduce = *const fn (*const Reduction, *Plan) callconv(.c) Merge;
pub const reduce_symbol = "antfly_query_reduce_v2";
pub const reduce = @extern(Reduce, .{ .name = reduce_symbol, .visibility = .hidden });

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

//! Durable receiver-side range-merge state shared by the direct coordinator
//! and data-Raft apply. Keeping one codec is required for leader failover: a
//! follower that applies a replicated checkpoint must be observable by the
//! ordinary MergeCoordinator after promotion.

const std = @import("std");
const db_types = @import("types.zig");
const doc_identity = @import("doc_identity.zig");
const docstore = @import("../docstore.zig");

// Group-owned metadata must sort before document keys so a physical LSM
// split retains it on the parent. Split destinations clear this prefix.
pub const key = "\x00\x00__metadata__:raftmerge";
pub const legacy_key = "raftmerge:state";

pub fn loadRawAlloc(alloc: std.mem.Allocator, store: *docstore.DocStore) !?[]u8 {
    return store.get(alloc, key) catch |err| switch (err) {
        error.NotFound => store.get(alloc, legacy_key) catch |legacy_err| switch (legacy_err) {
            error.NotFound => null,
            else => return legacy_err,
        },
        else => return err,
    };
}

/// Upgrade existing production receipts before a physical split can move or
/// discard the old key. The protected copy and old-key deletion commit in one
/// batch and are synced before the destructive rewrite, not restored after it.
pub fn protectForSplit(alloc: std.mem.Allocator, store: *docstore.DocStore) !void {
    const old = store.get(alloc, legacy_key) catch |err| switch (err) {
        error.NotFound => return,
        else => return err,
    };
    defer alloc.free(old);
    const current = store.get(alloc, key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    defer if (current) |value| alloc.free(value);
    const raw = current orelse old;
    var state = try decodeAlloc(alloc, raw);
    defer state.deinit(alloc);
    try store.putBatch(&.{.{ .key = key, .value = raw }}, &.{legacy_key});
    try store.sync(true);
}

pub const Phase = @import("merge_contract.zig").Phase;
pub const State = @import("merge_contract.zig").State;
pub const encode = @import("merge_contract.zig").encode;
pub const decodeAlloc = @import("merge_contract.zig").decodeAlloc;
pub const ApplyPlan = @import("merge_contract.zig").ApplyPlan;
pub const isRetired = @import("merge_contract.zig").isRetired;
pub const retireCurrentAlloc = @import("merge_contract.zig").retireCurrentAlloc;
pub const copyAllowed = @import("merge_contract.zig").copyAllowed;
pub const planCheckpointApply = @import("merge_contract.zig").planCheckpointApply;

/// A cancelled copy may leave physical rows and immutable proof inputs on
/// the receiver. They cannot be enrolled by a later baseline or worker.
/// Only the exact retired donor interval is excluded, never a live base row.
pub fn retainedAfterRollback(alloc: std.mem.Allocator, txn: anytype, document: []const u8) !bool {
    return excludeWork(alloc, txn, document, false);
}

/// A statement receiver writes a hidden image before it owns the rows.
/// Its copy fence disappears on rollback, but the abandoned rows remain
/// out of bounds until scrubbed. Baseline and repair must also skip them.
/// Legacy withdrawal authority still requires the exact rollback record.
pub fn deferProducerWork(alloc: std.mem.Allocator, txn: anytype, document: []const u8) !bool {
    return excludeWork(alloc, txn, document, true);
}

fn excludeWork(alloc: std.mem.Allocator, txn: anytype, document: []const u8, comptime scheduling: bool) !bool {
    const ranges = @import("range_state.zig");
    const recorded = txn.get(ranges.range_key) catch |err| if (err == error.NotFound) return false else return err;
    if ((try ranges.decodeRangeBorrowed(recorded)).contains(document)) return false;
    if (scheduling and !@import("group_source_identity.zig").isAnchor(document) and
        try @import("../statement_range.zig").hasInstalledTimeline(txn)) return true;
    const raw = txn.get(key) catch |err| if (err == error.NotFound) return false else return err;
    var state = try decodeAlloc(alloc, raw);
    defer state.deinit(alloc);
    if (state.phase != .rolling_back and state.phase != .rolled_back) return false;
    const merged = state.merged_range orelse return false;
    return merged.contains(document) and !state.receiver_base_range.contains(document);
}

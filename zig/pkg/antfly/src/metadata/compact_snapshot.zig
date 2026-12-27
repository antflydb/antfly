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

//! The peer and planning routes share the same placement and store evidence.
//! Capture that evidence under the catalog's read fence, then merge the
//! reports after releasing it. Neither view is a complete catalog.
const std = @import("std");
const api = @import("api.zig");
const manager = @import("table_manager.zig");
const reconciler = @import("../raft/reconciler.zig");
const Store = @import("storage/mod.zig").ApplyStore;

pub const View = enum { peers, planning };

pub fn init(view: View, status: api.MetadataStatus) api.AdminSnapshot {
    return .{
        .peer_view = view == .peers,
        .planning_view = view == .planning,
        .status = status,
        .tables = &.{},
        .ranges = &.{},
        .stores = &.{},
        .placement_intents = &.{},
        .split_transitions = &.{},
        .merge_transitions = &.{},
    };
}

pub const Inputs = struct {
    stores: []manager.StoreRecord,
    placement_intents: []reconciler.PlacementIntent,

    /// Takes ownership of the intents on success. Select only the reports
    /// needed for those groups, retaining the complete candidate inventory.
    pub fn capture(a: std.mem.Allocator, store: *Store, group: u64, intents: []reconciler.PlacementIntent) !Inputs {
        const ids = try a.alloc(u64, intents.len);
        defer a.free(ids);
        for (intents, ids) |intent, *id| id.* = intent.record.group_id;
        return .{ .stores = try store.readControlStores(a, group, ids), .placement_intents = intents };
    }

    pub fn deinit(self: *Inputs, a: std.mem.Allocator) void {
        for (self.stores) |record| manager.freeStore(a, record);
        a.free(self.stores);
        for (self.placement_intents) |intent| reconciler.freeIntentOwned(a, intent);
        a.free(self.placement_intents);
        self.* = undefined;
    }

    /// Peer views take ownership of the source rows. Planning views contain
    /// only the compact table and range projection and the merged statuses.
    pub fn finish(self: *Inputs, a: std.mem.Allocator, snapshot: *api.AdminSnapshot) !void {
        std.debug.assert(snapshot.peer_view != snapshot.planning_view);
        snapshot.merged_group_statuses = try @import("state.zig").mergeHealthyGroupStatuses(
            a,
            snapshot.tables,
            snapshot.ranges,
            self.placement_intents,
            &.{},
            self.stores,
            &.{},
            &.{},
            &.{},
            &.{},
        );
        if (snapshot.peer_view) {
            snapshot.stores = self.stores;
            snapshot.placement_intents = self.placement_intents;
            self.stores = &.{};
            self.placement_intents = &.{};
            snapshot.peer_view_revision = try @import("peer_view.zig").revision(a, snapshot.*);
        }
    }
};

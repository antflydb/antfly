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

//! Resolve a signed QuePaxa work assignment from a current placement cut.
const std = @import("std");
const Allocator = std.mem.Allocator;
const api = @import("api.zig");
const operation = @import("antfly_local_sources").api_operation;
const work_routing = @import("../replication/shard_work_routing.zig");

pub const Route = struct {
    uri: []const u8,
    work: work_routing.Assignment,
};

pub const Candidate = struct {
    placement: @import("../raft/reconciler.zig").PlacementIntent,
    endpoint: []const u8,
};

pub fn candidates(alloc: Allocator, snapshot: *const api.AdminSnapshot, group: u64) ![]Candidate {
    var result: std.ArrayList(Candidate) = .empty;
    defer result.deinit(alloc);
    for (snapshot.placement_intents) |intent| {
        if (intent.record.group_id != group or intent.record.bootstrap_mode != .quepaxa_genesis or
            intent.serving_state != .serving or intent.record.metadata_version == 0 or intent.store_id == 0)
            continue;
        for (snapshot.stores) |store| {
            if (store.store_id != intent.store_id) continue;
            if (store.node_id == intent.record.local_node_id and store.live and store.api_url.len != 0)
                try result.append(alloc, .{ .placement = intent, .endpoint = store.api_url });
            break;
        }
    }
    return result.toOwnedSlice(alloc);
}

pub fn findOwner(snapshot: *const api.AdminSnapshot, table_id: u64, group: u64, retained_merge: ?u64, five_voter_decoder: ?u16, peers: []const Candidate, client: anytype, context: operation.RequestContext) !Route {
    const incarnation = snapshot.status.metadata_incarnation orelse return error.MetadataSnapshotUnavailable;
    for (peers) |peer| {
        try context.ensureActive();
        var placement: work_routing.Request = .{
            .metadata_group = snapshot.status.metadata_group_id,
            .metadata_incarnation = incarnation,
            .table_id = table_id,
            .node = peer.placement.record.local_node_id,
            .placement_version = peer.placement.record.metadata_version,
            .retained_merge = retained_merge,
            .minimum_decoder_version = if (peer.placement.peer_node_ids.len == 5) five_voter_decoder else null,
        };
        const token = client.fetchShardWorkOwner(peer.endpoint, group, placement, context) catch |err| switch (@as(anyerror, err)) {
            error.Canceled, error.Cancelled, error.OutOfMemory, error.Forbidden, error.OnlineSourceScopeChanged => return err,
            else => continue,
        };
        if (token.node != peer.placement.record.local_node_id or token.group != group) return error.OnlineSourceScopeChanged;
        // The capability constrains discovery. Fenced operations use the
        // returned placement and token without extending their wire format.
        placement.minimum_decoder_version = null;
        return .{ .uri = peer.endpoint, .work = .{ .placement = placement, .token = token.encode() } };
    }
    return error.GroupLeaderUnavailable;
}

/// Returns an owned URI, or null for a group without QuePaxa placement.
pub fn resolvePublicOwner(alloc: Allocator, snapshot: *const api.AdminSnapshot, table_id: u64, group: u64, client: anytype, context: operation.RequestContext) !?Route {
    if (snapshot.peer_view or snapshot.planning_view) return error.MetadataSnapshotUnavailable;
    for (snapshot.placement_intents) |intent| {
        if (intent.record.group_id == group and intent.record.bootstrap_mode == .quepaxa_genesis) break;
    } else return null;
    const peers = try candidates(alloc, snapshot, group);
    defer alloc.free(peers);
    var route = try findOwner(snapshot, table_id, group, null, null, peers, client, context);
    route.uri = try alloc.dupe(u8, route.uri);
    return route;
}

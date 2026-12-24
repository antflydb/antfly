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
const roots = @import("history_roots.zig");
const catalog_api = @import("table_catalog.zig");
const grant_api = @import("history_grant_operations.zig");
const control = @import("../metadata/changefeed_control.zig");
const operation = @import("antfly_local_sources").api_operation;

pub const Observation = struct {
    root_index: usize,
    physical_range_id: u64,
    fence: @import("../metadata/api.zig").CatalogRouteFence,

    pub fn validate(self: Observation, catalog: catalog_api.CatalogSource, a: std.mem.Allocator, state: control.State, request: operation.RequestContext) !void {
        var captured = try roots.Source.capturePhysicalRoutes(catalog, a, state.definition.?, request);
        defer captured.deinit();
        const route = try captured.findInstalled(state.roots[self.root_index]);
        if (route.physical_range_id != self.physical_range_id or
            route.fence.metadata_group_id != self.fence.metadata_group_id or
            !std.meta.eql(route.fence.metadata_incarnation, self.fence.metadata_incarnation) or
            route.fence.table_id != self.fence.table_id or
            route.fence.topology_epoch != self.fence.topology_epoch or
            !std.meta.eql(route.fence.route, self.fence.route))
            return error.TopologyChanged;
    }
};

pub fn probe(
    catalog: catalog_api.CatalogSource,
    grants: grant_api.Port,
    selection: anytype,
    a: std.mem.Allocator,
    state: control.State,
    now: u64,
    request: operation.RequestContext,
) !?Observation {
    if (!state.needsPressureProbe(now) or state.roots.len == 0) return null;
    const definition = state.definition.?;
    var captured = try roots.Source.capturePhysicalRoutes(catalog, a, definition, request);
    defer captured.deinit();
    const first = (now / 5) % state.roots.len;
    var probes: usize = 0;
    for (0..state.roots.len) |index| {
        const root_index = (first + index) % state.roots.len;
        const item = state.roots[root_index];
        if (item.released or item.consumer_epoch == 0 or item.pending_control != null) continue;
        const route = captured.findInstalled(item) catch continue;
        if (!selection.probeGroup(route.fence.route.group_id)) continue;
        if (probes == 4) break;
        probes += 1;
        const selected = for (definition.tables) |table| {
            if (table.table_id == route.fence.table_id) break table;
        } else return error.ChangefeedResynchronizationRequired;
        const observed = grants.read(a, route.fence, route.table_name, .{
            .version = 1,
            .identity = .{
                .namespace = item.storageNamespace(),
                .authority = state.authority,
                .consumer = state.consumerId(),
                .definition = definition.identity(),
                .sequence = item.grant_sequence,
                .policy_revision = selected.policy_revision,
                .include_pressure = true,
            },
        }, request) catch |err| switch (err) {
            error.NoPressureReadTarget => continue,
            else => return err,
        };
        if (observed == .active and observed.active.holds_pressure_floor and
            observed.active.consumer.epoch == item.consumer_epoch and
            observed.active.consumer.acknowledged >= item.acknowledged.sequence)
            return .{ .root_index = root_index, .physical_range_id = route.physical_range_id, .fence = route.fence };
    }
    return null;
}

/// Read pressure from the serving data voters. The grant operation requires
/// a current leader read and checks the supplied catalog route fence.
pub const PeerSource = struct {
    const api = @import("../metadata/api.zig");
    const grant = @import("history_grant_operations.zig");
    const GrantObservation = @import("antfly_local_sources").api_local_table_writes.table_write_source.history_consumer.GrantObservation;

    snapshot: *const api.AdminSnapshot,
    credentials: @import("internal_service_auth.zig").Config,
    transport: @import("../common/http/mod.zig").RequestExecutor,

    pub fn probeGroup(self: *const @This(), group_id: u64) bool {
        for (self.snapshot.placement_intents) |placement| {
            if (servingPlacement(placement, group_id)) return true;
        }
        return false;
    }

    fn servingPlacement(intent: @import("../raft/reconciler.zig").PlacementIntent, group: u64) bool {
        if (intent.record.group_id != group or intent.serving_state != .serving) return false;
        if (intent.record.bootstrap_mode == .quepaxa_genesis) return intent.record.metadata_version != 0;
        return true;
    }

    pub fn read(raw: *anyopaque, a: std.mem.Allocator, fence: api.CatalogRouteFence, name: []const u8, input: grant.Request, request: operation.RequestContext) !GrantObservation {
        const self: *@This() = @ptrCast(@alignCast(raw));
        var client = @import("http_client.zig").ApiHttpClient.init(a, self.transport);
        _ = client.withInternalServiceAuth(self.credentials.secret, self.credentials.issuer);
        const group = fence.route.group_id;
        for (self.snapshot.placement_intents) |placement| {
            if (!servingPlacement(placement, group)) continue;
            for (self.snapshot.stores) |store| {
                if (store.store_id != placement.store_id or store.node_id != placement.record.local_node_id) continue;
                if (!store.live or store.api_url.len == 0) break;
                try request.ensureActive();
                const attempt = try request.platformDeadline();
                var bounded = attempt;
                const now = @import("antfly_platform").time.monotonicNs();
                // Leave room for the other voters and the fenced reset when
                // one data server is busy appending or compacting history.
                bounded.deadline_ns = @min(attempt.deadline_ns orelse std.math.maxInt(u64), now +| std.time.ns_per_s);
                return client.fetchGroupHistoryGrant(store.api_url, group, name, input, fence, bounded) catch |err| switch (err) {
                    error.ReadUnavailable, error.DeadlineExceeded => break,
                    else => return err,
                };
            }
        }
        return error.NoPressureReadTarget;
    }
};

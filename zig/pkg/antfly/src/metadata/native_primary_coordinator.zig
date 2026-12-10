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

//! Collect preparation receipts from the exact native replica placement.
const std = @import("std");
const metadata = @import("api.zig");
const placement = @import("managed_primary_placement.zig");
const transport_mod = @import("managed_cohort_coordinator.zig");
const wire = @import("native_primary_readiness.zig");
const Context = @import("antfly_local_sources").api_operation.RequestContext;

pub fn collectRange(
    a: std.mem.Allocator,
    context: Context,
    transport: transport_mod.ReplicaTransport,
    authority: placement.Authority,
    cut: *const metadata.AdminSnapshot,
    table_id: u64,
    group: u64,
) !wire.Admission {
    const range = for (cut.ranges) |range| {
        if (range.group_id == group) break range;
    } else return error.InvalidNativePrimaryReadiness;
    if (range.table_id != table_id) return error.InvalidNativePrimaryReadiness;
    var plan = try wire.Plan.fromCatalog(a, authority, cut, group);
    defer plan.deinit(a);
    if (plan.members.len > wire.max_receipts) return error.InvalidNativePrimaryReadiness;
    const receipts = try a.alloc(wire.Receipt, plan.members.len);
    errdefer a.free(receipts);
    for (plan.members, receipts) |member, *receipt| {
        try context.ensureActive();
        const url = for (cut.stores) |store| {
            if (store.store_id == member.store_id) break store.api_url;
        } else return error.StoreRootEnrollmentChanged;
        receipt.* = try transport.prepareNativePrimary(a, context, url, .{
            .data_group = group,
            .node_id = member.node_id,
            .store_id = member.store_id,
            .plan = plan.digest,
        });
        if (receipt.node_id != member.node_id) return error.StoreRootEnrollmentChanged;
    }
    return .{ .data_group = group, .plan = plan.digest, .receipts = receipts };
}

/// Ask the exact admitted voters for an observation in the same challenge
/// round. Election churn and a lagging voter leave the range unpublished.
pub fn collectMountedRange(a: std.mem.Allocator, context: Context, transport: transport_mod.ReplicaTransport, authority: placement.Authority, cut: *@import("native_primary_birth.zig").PreparationCut, group: u64, nonce: [32]u8) !wire.MountedRange {
    var plan = try cut.admittedPlan(a, authority, group);
    defer plan.deinit(a);
    if (plan.members.len == 0 or plan.members.len > wire.max_receipts) return error.InvalidNativePrimaryReadiness;
    const receipts = try a.alloc(wire.Receipt, plan.members.len);
    errdefer a.free(receipts);
    var position: ?wire.MountPosition = null;
    for (plan.members, receipts) |member, *receipt| {
        try context.ensureActive();
        const url = for (cut.stores) |store| {
            if (store.store_id == member.store_id) break store.api_url;
        } else return error.StoreRootEnrollmentChanged;
        const observed = try transport.attestNativePrimaryMount(a, context, url, .{
            .placement = .{ .data_group = group, .node_id = member.node_id, .store_id = member.store_id, .plan = plan.digest },
            .nonce = nonce,
        });
        if (observed.proof.node_id != member.node_id) return error.StoreRootEnrollmentChanged;
        if (position) |current| {
            if (!std.meta.eql(current, observed.position)) return error.StorageOwnerAdmissionPending;
        } else position = observed.position;
        receipt.* = observed.proof;
    }
    return .{ .data_group = group, .plan = plan.digest, .binding = .{ .nonce = nonce, .position = position.? }, .receipts = receipts };
}

/// Challenge every endpoint in the retirement cut. Metadata must verify the
/// returned envelope against the current enrollment before it is used.
pub fn collectRetirementSupport(a: std.mem.Allocator, context: Context, transport: transport_mod.ReplicaTransport, scope: @import("native_primary_birth.zig").Retirement.Route, nonce: [32]u8) !wire.RetirementSupport {
    const route = scope.point;
    if (route.endpoints.len == 0 or route.endpoints.len > wire.max_receipts)
        return error.InvalidNativePrimaryReadiness;
    const receipts = try a.alloc(wire.Receipt, route.endpoints.len);
    errdefer a.free(receipts);
    var position: ?wire.MountPosition = null;
    for (route.endpoints, receipts) |endpoint, *receipt| {
        try context.ensureActive();
        const observed = try transport.attestNativeRetirementSupport(a, context, endpoint.api_url orelse return error.StoreRootEnrollmentChanged, .{
            .placement = .{
                .data_group = route.group_id,
                .node_id = endpoint.target.node_id,
                .store_id = endpoint.target.store_id,
                .plan = route.plan,
            },
            .intent = scope.intent,
            .nonce = nonce,
        });
        if (observed.proof.node_id != endpoint.target.node_id) return error.StoreRootEnrollmentChanged;
        if (position) |current| {
            if (!std.meta.eql(current, observed.position)) return error.StorageOwnerAdmissionPending;
        } else position = observed.position;
        receipt.* = observed.proof;
    }
    return .{
        .data_group = route.group_id,
        .plan = route.plan,
        .binding = .{ .intent = scope.intent, .mount = .{ .nonce = nonce, .position = position.? } },
        .receipts = receipts,
    };
}

/// A fence qualifies only when every current voter confirms that exact log
/// entry and its local durable projection. The proof survives leader changes.
pub fn collectRetirementApplied(a: std.mem.Allocator, context: Context, transport: transport_mod.ReplicaTransport, scope: @import("native_primary_birth.zig").Retirement.Route, binding: wire.RetirementAppliedBinding) !wire.RetirementApplied {
    const route = scope.point;
    if (route.endpoints.len == 0 or route.endpoints.len > wire.max_receipts)
        return error.InvalidNativePrimaryReadiness;
    if (!std.crypto.timing_safe.eql([32]u8, scope.intent, binding.fence.intent))
        return error.CatalogGenerationChanged;
    const receipts = try a.alloc(wire.Receipt, route.endpoints.len);
    errdefer a.free(receipts);
    for (route.endpoints, receipts) |endpoint, *receipt| {
        try context.ensureActive();
        receipt.* = try transport.attestNativeRetirementApplied(a, context, endpoint.api_url orelse return error.StoreRootEnrollmentChanged, .{
            .placement = .{
                .data_group = route.group_id,
                .node_id = endpoint.target.node_id,
                .store_id = endpoint.target.store_id,
                .plan = route.plan,
            },
            .binding = binding,
        });
        if (receipt.node_id != endpoint.target.node_id) return error.StoreRootEnrollmentChanged;
    }
    return .{ .data_group = route.group_id, .plan = route.plan, .binding = binding, .receipts = receipts };
}

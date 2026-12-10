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

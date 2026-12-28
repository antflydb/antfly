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

//! Resume enrollment from the committed range claims and installation seal.
const std = @import("std");
const birth = @import("managed_table_birth.zig");
const cohort = @import("managed_replica_cohort.zig");
const Context = @import("antfly_local_sources").api_operation.RequestContext;

pub const Port = struct {
    ptr: *anyopaque,
    setup_page: *const fn (*anyopaque, Context, birth.AdvanceRequest) anyerror!?birth.SetupPage,
    setup_range: *const fn (*anyopaque, Context, cohort.AssemblyRequest) anyerror!void,
    readiness: *const fn (*anyopaque, Context, birth.ReadyRequest) anyerror!?birth.Ready,
    seal: *const fn (*anyopaque, Context, birth.Ready) anyerror!void,
    publish: *const fn (*anyopaque, Context, birth.Publish) anyerror!void,

    pub fn advance(self: Port, context: Context, request: birth.AdvanceRequest) !birth.AdvanceProgress {
        try context.ensureActive();
        const page = (try self.setup_page(self.ptr, context, request)) orelse return error.CatalogNotFound;
        const status = page.status;
        if (status.state == .published) return .{ .enrollment = status };
        if (status.state == .sealed) return self.publishSealed(context, request.enrollment, status);

        // Installation verification spans every shard. Check at the ends of a
        // pass instead of repeating the full proof scan for each work page.
        const readiness_sample = if (request.from_shard == 0 or page.next_shard == null)
            try self.readiness(self.ptr, context, .{ .table_id = status.table_id, .policy_id = status.policy_id })
        else
            null;
        if (readiness_sample) |ready| {
            try ready.validate();
            if (ready.table_id != status.table_id or ready.catalog_epoch != status.catalog_epoch or
                !std.mem.eql(u8, &ready.policy_id, &status.policy_id)) return error.CatalogGenerationChanged;
            var seal_error: ?anyerror = null;
            self.seal(self.ptr, context, ready) catch |err| switch (err) {
                error.CatalogGenerationChanged, error.MetadataMutationOutcomeUnknown => seal_error = err,
                else => return err,
            };
            const observed = self.observe(context, request.enrollment, status) catch |err| return seal_error orelse err;
            if (observed.state == .reserved) {
                if (seal_error) |err| if (err == error.CatalogGenerationChanged) return .{ .enrollment = observed };
                return error.MetadataMutationOutcomeUnknown;
            }
            if (!std.mem.eql(u8, &(observed.installation orelse return error.InvalidCatalogRecord), &ready.installation))
                return error.CatalogGenerationChanged;
            if (observed.state == .published) return .{ .enrollment = observed };
            return self.publishSealed(context, request.enrollment, observed);
        }

        for (page.range_groups) |group| {
            if (group == 0) break;
            try context.ensureActive();
            self.setup_range(self.ptr, context, .{ .range_group = group, .policy_id = status.policy_id }) catch |err| switch (err) {
                error.CatalogPublicationProofPending, error.StoreRootEnrollmentChanged => continue,
                else => return err,
            };
        }
        return .{ .enrollment = status, .next_shard = page.next_shard };
    }

    fn publishSealed(self: Port, context: Context, target: birth.EnrollmentStatusRequest, status: birth.EnrollmentStatus) !birth.AdvanceProgress {
        const install = status.installation orelse return error.InvalidCatalogRecord;
        const publish: birth.Publish = .{ .table_id = status.table_id, .policy_id = status.policy_id, .installation = install };
        var publish_error: ?anyerror = null;
        self.publish(self.ptr, context, publish) catch |err| switch (err) {
            error.CatalogGenerationChanged, error.MetadataMutationOutcomeUnknown => publish_error = err,
            else => return err,
        };
        const observed = self.observe(context, target, status) catch |err| return publish_error orelse err;
        if (observed.state != .published) return publish_error orelse error.MetadataMutationOutcomeUnknown;
        if (!std.mem.eql(u8, &(observed.installation orelse return error.InvalidCatalogRecord), &install)) return error.CatalogGenerationChanged;
        return .{ .enrollment = observed };
    }

    fn observe(self: Port, context: Context, target: birth.EnrollmentStatusRequest, expected: birth.EnrollmentStatus) !birth.EnrollmentStatus {
        const page = (try self.setup_page(self.ptr, context, .{ .enrollment = target })) orelse return error.CatalogGenerationChanged;
        const observed = page.status;
        if (observed.table_id != expected.table_id or observed.catalog_id != expected.catalog_id or observed.catalog_epoch != expected.catalog_epoch or
            !std.mem.eql(u8, &observed.policy_id, &expected.policy_id)) return error.CatalogGenerationChanged;
        return observed;
    }
};

/// A leader-local position over durable work. Visit every pending table at
/// this shard offset before advancing the offset. Cold restart or takeover
/// can start from shard zero without creating new cohorts or reservations.
pub const Sweep = struct {
    const Owner = @import("antfly_local_sources").api_operation.GroupWorkToken;
    owner: ?Owner = null,
    after_table: ?u64 = null,
    from_shard: u32 = 0,
    has_later_shards: bool = false,

    // Only a new dispatch can replace the assignment. The cursor belongs
    // to that assignment, including the incarnation across a restore.
    pub fn assign(self: *Sweep, owner: Owner) void {
        if (self.owner == null or !std.meta.eql(self.owner.?, owner))
            self.* = .{ .owner = owner };
    }

    pub fn workContext(self: *const Sweep, stop: *std.atomic.Value(bool)) !Context {
        return .{
            .metadata_work = self.owner orelse return error.NotLeader,
            .setting_admin = true,
            .deadline_ns = @import("antfly_platform").time.monotonicNs() +| 15 * std.time.ns_per_s,
            .cancellation = .fromAtomic(stop),
        };
    }

    pub fn begin(self: *Sweep, work: ?birth.EnrollmentWork) !?birth.AdvanceRequest {
        const record = work orelse {
            self.after_table = null;
            self.from_shard = if (self.has_later_shards) self.from_shard + birth.SetupPage.page_size else 0;
            self.has_later_shards = false;
            return null;
        };
        if (record.table_id <= (self.after_table orelse 0) or record.ranges == 0 or
            record.ranges > @import("topology_protocol.zig").max_initial_ranges) return error.InvalidCatalogRecord;

        self.after_table = record.table_id;
        if (self.from_shard >= record.ranges) return null;
        if (self.from_shard + birth.SetupPage.page_size < record.ranges) self.has_later_shards = true;
        return .{ .enrollment = record.enrollment, .from_shard = self.from_shard };
    }
};

test "managed enrollment sweep gives each pending table a turn before the next shard page" {
    var sweep: Sweep = .{};
    const large: birth.EnrollmentWork = .{
        .table_id = 1,
        .ranges = 9,
        .enrollment = .{ .target = .{ .table = "large" }, .policy_id = @splat(1) },
    };
    const small: birth.EnrollmentWork = .{
        .table_id = 2,
        .ranges = 1,
        .enrollment = .{ .target = .{ .table = "small" }, .policy_id = @splat(2) },
    };
    try std.testing.expectEqual(@as(u32, 0), (try sweep.begin(large)).?.from_shard);
    try std.testing.expectEqual(@as(u32, 0), (try sweep.begin(small)).?.from_shard);
    try std.testing.expect((try sweep.begin(null)) == null);
    try std.testing.expectEqual(@as(u32, 4), (try sweep.begin(large)).?.from_shard);
    try std.testing.expect((try sweep.begin(small)) == null);
    try std.testing.expect((try sweep.begin(null)) == null);
    try std.testing.expectEqual(@as(u32, 8), (try sweep.begin(large)).?.from_shard);
    try std.testing.expect((try sweep.begin(small)) == null);
    try std.testing.expect((try sweep.begin(null)) == null);
    try std.testing.expectEqual(@as(u32, 0), (try sweep.begin(small)).?.from_shard);
}

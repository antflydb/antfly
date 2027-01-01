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

//! A single version-predicated transaction arbitrates a tenant's leases.
//! No API process is the quota owner. An ambiguous commit never admits a
//! query and abandoned reservations expire after a bounded interval.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const time = @import("antfly_platform").time;
const grants = @import("tenant_grant.zig");
const http = @import("antfly_source_root").antfly_sources.http_server;
const A = std.mem.Allocator;
const Context = local.api_operation.RequestContext;
const Quota = local.common_config.TenantProfile.Quota;
const Nonce = Quota.Nonce;
const Ledger = Quota.Ledger;

pub const Lease = struct {
    server: *http.ApiHttpServer,
    table_id: u64,
    key: []const u8,
    nonce: Nonce,
    quota: Quota,
    deadline: u64,

    pub fn acquire(a: A, server: *http.ApiHttpServer, identity: http.AuthenticatedIdentity, context: Context) !?Lease {
        const profile = server.tenantProfile() orelse return null;
        if (profile.cluster_quota == null) return null;
        const tenant = try @import("../../../usermgr/mod.zig").row_policy_authority.tenantFromMetadata(a, identity.metadata_json) orelse return error.Forbidden;
        const quota = profile.clusterQuota(tenant).?;
        return try reserve(a, server, profile.grants_table_id orelse return error.Forbidden, quota, tenant, context);
    }

    pub fn reserve(a: A, server: *http.ApiHttpServer, table_id: u64, quota: Quota, tenant: []const u8, context: Context) !Lease {
        const encoder = std.base64.url_safe_no_pad.Encoder;
        const key = try a.alloc(u8, 3 + encoder.calcSize(tenant.len));
        @memcpy(key[0..3], "q1/");
        _ = encoder.encode(key[3..], tenant);
        var token: Nonce = undefined;
        const io = server.sharedApiIo() orelse return error.TenantQuotaUnavailable;
        try io.randomSecure(&token);
        const lease: Lease = .{ .key = key, .nonce = token, .quota = quota, .server = server, .table_id = table_id, .deadline = time.monotonicNs() +| (@as(u64, quota.lease_ms) * std.time.ns_per_ms) };
        try lease.change(true, try context.platformDeadline());
        return lease;
    }

    pub fn release(self: Lease) !void {
        // A disconnect must not cancel cleanup. Missing/expired ownership
        // also blocks a successful result from outliving the lease.
        if (@import("builtin").is_test) {
            const gate = &self.server.tenant_release_test;
            if (gate.cmpxchgStrong(1, 2, .acq_rel, .acquire) == null) {
                const io = self.server.sharedApiIo() orelse return error.MissingTestIo;
                const start = time.monotonicNs();
                while (gate.load(.acquire) == 2) {
                    if (time.monotonicNs() - start > 15 * std.time.ns_per_s) return error.TestReleaseTimeout;
                    try io.sleep(.fromMilliseconds(2), .awake);
                }
            }
        }
        try self.change(false, .{});
        if (time.monotonicNs() >= self.deadline) return error.TenantQuotaUnavailable;
    }

    fn change(self: Lease, acquiring: bool, context: Context) !void {
        const reader = self.server.table_reads orelse return error.TenantQuotaUnavailable;
        const writer = self.server.table_writes orelse return error.TenantQuotaUnavailable;
        var active = context;
        active.deadline_ns = @min(context.deadline_ns orelse self.deadline, self.deadline);
        var confirm_after: ?u64 = null;
        for (0..8) |attempt| {
            try active.ensureActive();
            var arena = std.heap.ArenaAllocator.init(self.server.alloc);
            defer arena.deinit();
            const a = arena.allocator();
            const name = try grants.controlTable(a, self.server, active, self.table_id);
            // A quorum can elect a leader before the route to it is usable.
            // Retrying a ReadIndex is safe. Never infer a failed write from
            // a transport error, or replay a commit with an unknown outcome.
            const current = reader.lookup(a, name, self.key, .{ .include_primary_digest = true, .retry_remote_read_index = true, .execution_deadline_ns = active.deadline_ns, .cancellation = active.cancellation }, .read_index) catch |err| switch (err) {
                error.NotLeader, error.LeaderUnavailable, error.GroupLeaderUnavailable, error.StorageReadTemporarilyUnavailable, error.StorageKernelOwnerUnavailable, error.ReadIndexTimeout, error.CatalogRoutingSnapshotTimeout => {
                    if (attempt == 7) {
                        if (@import("builtin").is_test) std.debug.print("quota read failed {s}\n", .{@errorName(err)});
                        return err;
                    }
                    try active.ensureActive();
                    const io = self.server.sharedApiIo() orelse return error.TenantQuotaUnavailable;
                    const backoff = @as(u64, 10) << @intCast(attempt);
                    const remaining = (active.deadline_ns.? -| time.monotonicNs()) / std.time.ns_per_ms;
                    try io.sleep(.fromMilliseconds(@intCast(@min(backoff, remaining))), .awake);
                    continue;
                },
                else => return err,
            };
            var version: u64 = 0;
            var digest: ?[32]u8 = null;
            var ledger: Ledger = .empty;
            if (current) |row| {
                if (row.version == 0 or row.json.len > 65536) return error.TenantQuotaUnavailable;
                version = row.version;
                digest = row.expected_content_digest orelse return error.TenantQuotaUnavailable;
                ledger = try record_reader.parseFromSliceLeaky(Ledger, a, row.json, .{});
            }
            const now: u64 = @intCast(@divFloor(self.server.internalAuthRealtimeNs(), std.time.ns_per_ms));
            if (confirm_after) |prior_version| {
                try active.ensureActive();
                return ledger.confirm(prior_version, version, self.nonce, now, acquiring);
            }
            const next = try self.quota.advance(a, ledger, self.nonce, now, acquiring);
            const bytes = try std.json.Stringify.valueAlloc(a, next, .{});
            try active.ensureActive();
            const result = (writer.commitTransactionWithCancellation(a, &.{.{
                .source_producer = .ordinary,
                .table_name = name,
                .writes = &.{.{ .key = self.key, .value = bytes }},
                .predicates = &.{.{ .key = self.key, .expected_version = version, .expected_content_digest = digest }},
            }}, .write, context.cancellation) catch |err| switch (err) {
                // The coordinator has completed abort handling for these
                // pre-decision failures. Re-read the ledger before trying
                // again. Decision-unknown and propagation failures stay fatal.
                error.VersionConflict, error.IntentConflict, error.TransactionBeginFailed, error.TransactionPrepareAbortedUnavailable => continue,
                else => {
                    if (@import("builtin").is_test) std.debug.print("quota transaction failed {s}\n", .{@errorName(err)});
                    return err;
                },
            }) orelse return error.TenantQuotaUnavailable;
            switch (result) {
                .conflict => continue,
                .committed => |commit| {
                    if (commit.propagation_pending or commit.visibility_repair_required) return error.TenantQuotaUnavailable;
                    if (commit.visibility_pending) {
                        // A recovered decision can be durable even though
                        // the original leader never acknowledged apply.
                        // Verify our one primary row via ReadIndex. Never
                        // retry the write or infer success from a missing row.
                        if (commit.participant_count != 1 or !commit.visibility_retry_pending) return error.TenantQuotaUnavailable;
                        confirm_after = version;
                        continue;
                    }
                    return;
                },
            }
        }
        return error.TenantQuotaUnavailable;
    }
};

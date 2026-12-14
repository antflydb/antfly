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

//! Assemble an initial managed range cohort from enrolled data-node attestations.
const std = @import("std");
const auth = @import("../api/internal_service_auth.zig");
const routes = @import("../internal/routes.zig");
const http = @import("../raft/transport/http_common.zig");
const clock = @import("antfly_platform").time;
const cohort = @import("managed_replica_cohort.zig");
const files = @import("managed_table_file.zig");
const Context = @import("antfly_local_sources").api_operation.RequestContext;
const A = std.mem.Allocator;

pub const Catalog = struct {
    ptr: *anyopaque,
    read_page: *const fn (*anyopaque, A, Context, cohort.CandidateQuery) anyerror![]u8,
    prepare: *const fn (*anyopaque, Context, u16) anyerror!void,
    admit: *const fn (*anyopaque, A, Context, cohort.Cohort) anyerror![]u8,
};

pub const Coordinator = struct {
    catalog: Catalog,
    transport: ReplicaTransport,

    pub fn run(self: Coordinator, a: A, input: Context, request: cohort.AssemblyRequest) ![]u8 {
        const context = try setupDeadline(input);
        var selected: std.ArrayList(cohort.Replica) = .empty;
        defer selected.deinit(a);
        var expected: ?cohort.Scope = null;
        var replicas: u16 = 0;
        var query: cohort.CandidateQuery = .{ .request = request };
        while (true) {
            var page = try self.readPage(a, context, query);
            defer page.deinit();
            switch (page.value) {
                .admitted => |found| return serializeAdmitted(a, request, expected, replicas, found),
                .candidates => |plan| {
                    if (plan.replicas == 0 or plan.replicas > 255 or plan.stores.len > cohort.AssemblyPage.store_page_size)
                        return error.InvalidCatalogRecord;
                    try requireScope(request, plan.scope);
                    if (expected) |pin| {
                        if (!std.meta.eql(pin, plan.scope) or replicas != plan.replicas) return error.CatalogGenerationChanged;
                    } else {
                        expected = plan.scope;
                        replicas = plan.replicas;
                        try self.catalog.prepare(self.catalog.ptr, context, plan.scope.requiredVersion());
                        try selected.ensureTotalCapacityPrecise(a, replicas);
                    }
                    var batch: [cohort.AssemblyPage.store_page_size]cohort.Candidate = undefined;
                    @memcpy(batch[0..plan.stores.len], plan.stores);
                    std.mem.sort(cohort.Candidate, batch[0..plan.stores.len], request.range_group, preferCandidate);
                    for (batch[0..plan.stores.len]) |candidate| {
                        if (alreadySelected(selected.items, candidate)) continue;
                        const replica = self.attest(a, context, plan.scope, candidate) catch |err| switch (err) {
                            error.StoreRootEnrollmentChanged, error.ReadUnavailable => continue,
                            else => return err,
                        };
                        selected.appendAssumeCapacity(replica);
                        if (selected.items.len == replicas)
                            return self.commit(a, context, request, plan.scope, selected.items);
                    }
                    const next = plan.after_store orelse return error.CatalogPublicationProofPending;
                    if (next == 0 or next == query.after_store) return error.InvalidCatalogRecord;
                    query.after_store = next;
                },
            }
        }
    }

    fn readPage(self: Coordinator, a: A, context: Context, query: cohort.CandidateQuery) !std.json.Parsed(cohort.AssemblyPage) {
        try context.ensureActive();
        const bytes = try self.catalog.read_page(self.catalog.ptr, a, context, query);
        defer a.free(bytes);
        if (bytes.len > cohort.AssemblyPage.max_encoded_bytes) return error.InvalidCatalogRecord;
        return std.json.parseFromSlice(cohort.AssemblyPage, a, bytes, .{ .allocate = .alloc_always });
    }

    fn commit(self: Coordinator, a: A, context: Context, request: cohort.AssemblyRequest, scope: cohort.Scope, replicas: []cohort.Replica) ![]u8 {
        std.mem.sort(cohort.Replica, replicas, {}, sortReplica);
        const candidate: cohort.Cohort = .{ .scope = scope, .replicas = replicas };
        try candidate.validate(a);
        return self.catalog.admit(self.catalog.ptr, a, context, candidate) catch |err| switch (err) {
            error.StoreRootEnrollmentChanged, error.MetadataMutationOutcomeUnknown => {
                var observed = self.readPage(a, context, .{ .request = request }) catch return err;
                defer observed.deinit();
                if (observed.value != .admitted) return err;
                return serializeAdmitted(a, request, scope, @intCast(replicas.len), observed.value.admitted);
            },
            else => return err,
        };
    }

    fn attest(self: Coordinator, a: A, context: Context, scope: cohort.Scope, candidate: cohort.Candidate) !cohort.Replica {
        const reply = try self.transport.post(a, context, candidate.api_url, routes.managed_cohort_attest, scope, cohort.Replica, cohort.max_attestation_bytes, 1100);
        try reply.requireCandidate(scope, candidate);
        return reply;
    }

    fn requireScope(request: cohort.AssemblyRequest, scope: cohort.Scope) !void {
        if (scope.range.group_id != request.range_group or !std.mem.eql(u8, &scope.field_policy, &request.policy_id))
            return error.CatalogGenerationChanged;
    }

    fn serializeAdmitted(a: A, request: cohort.AssemblyRequest, expected: ?cohort.Scope, replicas: u16, found: cohort.Cohort) ![]u8 {
        try requireScope(request, found.scope);
        if (expected) |scope| try found.requireScope(scope, replicas);
        try found.validate(a);
        return std.json.Stringify.valueAlloc(a, found, .{});
    }

    fn alreadySelected(selected: []const cohort.Replica, next: cohort.Candidate) bool {
        for (selected) |replica| {
            const id = replica.identity;
            if (id.node_id == next.identity.node_id or id.store_id == next.identity.store_id or
                id.root_incarnation == next.identity.root_incarnation or
                std.mem.eql(u8, &id.public_key, &next.identity.public_key)) return true;
        }
        return false;
    }

    fn rank(group: u64, store: u64) u64 {
        var key: [8]u8 = undefined;
        std.mem.writeInt(u64, &key, store, .little);
        return std.hash.Wyhash.hash(group, &key);
    }

    fn preferCandidate(group: u64, left: cohort.Candidate, right: cohort.Candidate) bool {
        const l = rank(group, left.identity.store_id);
        const r = rank(group, right.identity.store_id);
        return if (l == r) left.identity.store_id < right.identity.store_id else l < r;
    }

    fn sortReplica(_: void, left: cohort.Replica, right: cohort.Replica) bool {
        return left.identity.node_id < right.identity.node_id;
    }
};

pub const ReplicaTransport = struct {
    executor: http.RequestExecutor,
    secret: ?[]const u8,
    issuer: ?[]const u8,

    pub fn prepareNativePrimary(self: ReplicaTransport, a: A, context: Context, api_url: []const u8, request: @import("native_primary_readiness.zig").PrepareRequest) !@import("native_primary_readiness.zig").Receipt {
        const wire = @import("native_primary_readiness.zig");
        try request.validate();
        return self.post(a, context, api_url, routes.native_primary_prepare, request, wire.Receipt, wire.max_receipt_bytes, wire.prepare_timeout_ms);
    }

    pub fn attestNativePrimaryMount(self: ReplicaTransport, a: A, context: Context, api_url: []const u8, request: @import("native_primary_readiness.zig").MountRequest) !@import("native_primary_readiness.zig").MountReceipt {
        const wire = @import("native_primary_readiness.zig");
        try request.validate();
        return self.post(a, context, api_url, routes.native_primary_mount, request, wire.MountReceipt, wire.max_receipt_bytes, wire.prepare_timeout_ms);
    }

    pub fn attestNativeRetirementSupport(self: ReplicaTransport, a: A, context: Context, api_url: []const u8, request: @import("native_primary_readiness.zig").RetirementSupportRequest) !@import("native_primary_readiness.zig").MountReceipt {
        const wire = @import("native_primary_readiness.zig");
        try request.validate();
        return self.post(a, context, api_url, routes.native_primary_retirement_support, request, wire.MountReceipt, wire.max_receipt_bytes, wire.prepare_timeout_ms);
    }

    pub fn attestNativeRetirementApplied(self: ReplicaTransport, a: A, context: Context, api_url: []const u8, request: @import("native_primary_readiness.zig").RetirementAppliedRequest) !@import("native_primary_readiness.zig").Receipt {
        const wire = @import("native_primary_readiness.zig");
        try request.validate();
        return self.post(a, context, api_url, routes.native_primary_retirement_applied, request, wire.Receipt, wire.max_receipt_bytes, wire.prepare_timeout_ms);
    }

    pub fn submitNativeRetirementFence(self: ReplicaTransport, a: A, context: Context, api_url: []const u8, proof: @import("native_primary_readiness.zig").RetirementSupport) !?@import("native_primary_readiness.zig").RetirementFenceReceipt {
        const wire = @import("native_primary_readiness.zig");
        return self.post(a, context, api_url, routes.native_primary_retirement_fence, proof, ?wire.RetirementFenceReceipt, 1024, wire.prepare_timeout_ms);
    }

    pub fn drainNativePrimary(self: ReplicaTransport, a: A, context: Context, api_url: []const u8, request: @import("native_primary_birth.zig").Retirement.DrainRequest) !@import("native_primary_readiness.zig").Receipt {
        const wire = @import("native_primary_readiness.zig");
        try request.validate();
        return self.post(a, context, api_url, routes.native_primary_retirement_drain, request, wire.Receipt, wire.max_receipt_bytes, wire.prepare_timeout_ms);
    }

    pub fn drainNativeCanceledRestore(self: ReplicaTransport, a: A, context: Context, api_url: []const u8, request: @import("native_primary_birth.zig").CanceledRestoreRange.DrainRequest) !@import("native_primary_readiness.zig").Receipt {
        const wire = @import("native_primary_readiness.zig");
        try request.validate();
        return self.post(a, context, api_url, routes.native_primary_canceled_restore_drain, request, wire.Receipt, wire.max_receipt_bytes, wire.prepare_timeout_ms);
    }

    fn post(self: ReplicaTransport, a: A, context: Context, api_url: []const u8, path: []const u8, payload: anytype, comptime Response: type, limit: usize, timeout_ms: u32) !Response {
        const secret = self.secret orelse return error.SettingAuthorityUnavailable;
        const issuer = self.issuer orelse return error.SettingAuthorityUnavailable;
        if (!cohort.Candidate.validUrl(api_url)) return error.StoreRootEnrollmentChanged;
        const body = try std.json.Stringify.valueAlloc(a, payload, .{});
        defer a.free(body);
        const base = std.mem.trimEnd(u8, api_url, "/");
        const uri = try std.fmt.allocPrint(a, "{s}{s}", .{ base, path });
        defer a.free(uri);
        const wall = self.executor.realtimeNs() orelse clock.realtimeNs();
        const credential = try auth.tokenAlloc(a, .{ .secret = secret, .issuer = issuer }, @intCast(@divFloor(wall, std.time.ns_per_s)));
        defer {
            std.crypto.secureZero(u8, credential);
            a.free(credential);
        }
        try context.ensureActive();
        const cancellation = http.RequestCancellation.fromToken(context.cancellation);
        var response = self.executor.execute(a, .{
            .method = .POST,
            .uri = uri,
            .content_type = "application/json",
            .headers = &.{.{ .name = auth.header_name, .value = credential }},
            .body = body,
            .timeout_ms = @min((try context.remainingTimeoutMs()) orelse timeout_ms, timeout_ms),
            .max_response_bytes = limit,
            .cancellation = &cancellation,
        }) catch |err| switch (err) {
            error.OutOfMemory, error.Canceled, error.Cancelled => return err,
            else => return error.ReadUnavailable,
        };
        defer response.deinit(a);
        if (response.status != 200 or response.body.len > limit) return error.ReadUnavailable;
        const parsed = std.json.parseFromSlice(Response, a, response.body, .{}) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.StoreRootEnrollmentChanged,
        };
        defer parsed.deinit();
        return parsed.value;
    }
};

pub fn setupDeadline(input: Context) !Context {
    var context = try input.platformDeadline();
    context.deadline_ns = @min(context.deadline_ns orelse std.math.maxInt(u64), clock.monotonicNs() +| 15 * std.time.ns_per_s);
    context.deadline_io = null;
    return context;
}

pub const ReservationWriter = struct {
    ptr: *anyopaque,
    reserve: *const fn (*anyopaque, A, Context, files.ReservationOffer) anyerror!void,
};

pub fn reserveFiles(a: A, context: Context, transport: ReplicaTransport, work: files.ReservationWork, writer: ReservationWriter) !files.ReservationProgress {
    var progress: files.ReservationProgress = .{ .reserved = 0, .pending = work.missing.len };
    for (work.missing) |destination| {
        try context.ensureActive();
        const url = destination.api_url orelse continue;
        const verifier = if (destination.verifier) |*key| key else null;
        const request: files.OfferRequest = .{
            .scope = work.scope,
            .cohort_digest = work.cohort_digest,
            .slot = destination.slot,
            .pq_key_id = if (verifier) |key| @import("antfly_local_sources").storage_db_root_signing_identity.pqKeyId(key) else null,
        };
        const offer = transport.post(a, context, url, routes.managed_file_offer, request, files.ReservationOffer, files.max_offer_bytes, 1100) catch |err| switch (err) {
            error.ReadUnavailable, error.StoreRootEnrollmentChanged => continue,
            else => return err,
        };
        offer.verify(a, request, verifier) catch |err| switch (err) {
            error.Forbidden, error.StoreRootEnrollmentChanged, error.InvalidStoreRootEnrollment, error.InvalidPrimaryKeyPolicyBinding => continue,
            else => return err,
        };
        writer.reserve(writer.ptr, a, context, offer) catch |err| switch (err) {
            error.StoreRootEnrollmentChanged => continue,
            else => return err,
        };
        progress.pending -= 1;
        progress.reserved += 1;
    }
    return progress;
}

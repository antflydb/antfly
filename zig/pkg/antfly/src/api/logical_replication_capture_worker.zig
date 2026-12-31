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
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const installation = @import("../system_catalog/replication/installation.zig");
const Context = local.api_operation.RequestContext;
pub const Capture = local.system_catalog_logical_replication_capture;
pub const Proofs = @import("logical_replication_publisher_attestation.zig");
pub const Receipt = union(enum) { observation: Proofs.ObservationReceipt, guard: Proofs.GuardReceipt };

pub const suffix = "/publication-capture";
pub const budget_header = "x-antfly-publication-capture-budget-ms";
pub const max_budget_ms = 5_000;
pub const max_request_bytes = 32 * 1024;
pub const max_response_bytes = 32 * 1024 +
    @sizeOf(@import("../metadata/detached_proof.zig").EncodedSignature) +
    ",\"logical_collection_mldsa87\":\"\"".len;

pub fn ownerGroup(request: Capture.Request) !u64 {
    return switch (request) {
        .observe => |value| blk: {
            try value.validate();
            break :blk value.owner_group_id;
        },
        .apply => |value| blk: {
            try value.validate();
            break :blk value.binding.owner_group_id;
        },
    };
}

pub const Capacity = local.system_catalog_logical_replication_capacity;
pub const outbox_suffix = "/publication-outbox";
pub const terminal_suffix = "/publication-terminal";
pub const collection_suffix = "/publication-collection";
pub const outbox_page_suffix = "/publication-outbox-page";
pub const OutboxPage = local.storage_db_logical_replication_outbox_contract;
pub const OutboxPageRequest = struct {
    access: Publisher.OutboxRead,
    after: u64,
    limit: u16,
    max_bytes: usize,

    pub fn page(self: @This()) OutboxPage.PageRequest {
        return .{ .reference = self.access.reference, .after = self.after, .limit = self.limit, .max_bytes = self.max_bytes };
    }
};
pub const max_collection_request_bytes = 32 * 1024;
pub const Publisher = local.system_catalog_logical_replication_publisher;
const journal = @import("../system_catalog/replication/decision_journal.zig");
pub const CollectionCursor = journal.CollectionCursor;
pub const max_outbox_request_bytes = local.system_catalog_logical_replication_publisher.max_roster_bytes + 32 * 1024;
pub const capacity_suffix = "/publication-capacity";
pub const max_capacity_request_bytes = 16 * 1024 * 1024;

pub const ReceiptKind = enum {
    capacity,
    outbox,
    terminal,

    pub fn Result(comptime self: @This()) type {
        return switch (self) {
            .capacity => Proofs.CapacityReceipt,
            .outbox => ?Proofs.OutboxReceipt,
            .terminal => ?Proofs.TerminalResult,
        };
    }

    pub fn requireLiveEncoding(comptime self: @This(), result: self.Result()) !void {
        switch (self) {
            .capacity => try result.requireLiveEncoding(),
            .outbox => if (result) |receipt| try receipt.requireLiveEncoding(),
            .terminal => if (result) |terminal| switch (terminal) {
                inline else => |receipt| try receipt.requireLiveEncoding(),
            },
        }
    }

    pub fn suffix(self: @This()) []const u8 {
        return switch (self) {
            .capacity => capacity_suffix,
            .outbox => outbox_suffix,
            .terminal => terminal_suffix,
        };
    }
};

/// Give a local receipt the same bound as an RPC receipt. A SQL caller
/// need not have a statement timeout. The store report wait still needs
/// a deadline and a forwarded request must never extend the caller's.
pub fn receiptContext(request: Context) !Context {
    var result = try request.platformDeadline();
    const limit = @import("antfly_platform").time.monotonicNs() +| max_budget_ms * std.time.ns_per_ms;
    result.deadline_ns = @min(result.deadline_ns orelse limit, limit);
    return result;
}

/// Owner callbacks run in the distributed kernel while the caller can be
/// in the API kernel. Cross that boundary with named runtime statuses.
pub const Driver = struct {
    ptr: *anyopaque,
    methods: Methods,
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    const Boundary = local.runtime_callback_abi.Boundary(Methods);
    pub const Methods = struct {
        read_page: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, OutboxPageRequest, Context) anyerror![]u8 = null,
        collect: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, Publisher.GcPermission, Context) anyerror!Proofs.CollectionReceipt = null,
        observe_outbox: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, Capacity.Observation, Context) anyerror!?Proofs.OutboxReceipt = null,
        observe_terminal: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, Capacity.Observation, Context) anyerror!?Proofs.TerminalResult = null,
        observe_capacity: ?*const fn (*anyopaque, std.mem.Allocator, []const u8, Capacity.Request, Context) anyerror!Proofs.CapacityReceipt = null,
        execute: *const fn (*anyopaque, std.mem.Allocator, []const u8, Capture.Request, Context) anyerror!Receipt,
    };

    pub fn control(self: Driver, comptime kind: OwnerOperation, a: std.mem.Allocator, table: []const u8, request: kind.Input(), context: Context) !kind.Result() {
        const name = comptime switch (kind) {
            .capture => "execute",
            .collection => "collect",
            .outbox_page => "read_page",
        };
        const callback = if (kind == .capture) self.methods.execute else @field(self.methods, name) orelse return error.UnsupportedOperation;
        const result = try Boundary.call(name, self.boundary_dispatch, callback, .{ self.ptr, a, table, request, context });
        switch (kind) {
            .capture => switch (result) {
                inline else => |receipt| try receipt.requireLiveEncoding(),
            },
            .collection => try result.requireLiveEncoding(),
            .outbox_page => {},
        }
        return result;
    }

    pub fn observe(self: Driver, comptime kind: ReceiptKind, a: std.mem.Allocator, table: []const u8, request: anytype, context: Context) !kind.Result() {
        const name = "observe_" ++ @tagName(kind);
        const callback = @field(self.methods, name) orelse return error.UnsupportedOperation;
        const result = try Boundary.call(name, self.boundary_dispatch, callback, .{ self.ptr, a, table, request, context });
        try kind.requireLiveEncoding(result);
        return result;
    }
};

pub const OwnerOperation = enum {
    capture,
    collection,
    outbox_page,

    pub fn Input(comptime self: @This()) type {
        return switch (self) {
            .capture => Capture.Request,
            .collection => Publisher.GcPermission,
            .outbox_page => OutboxPageRequest,
        };
    }

    pub fn Result(comptime self: @This()) type {
        return switch (self) {
            .capture => Receipt,
            .collection => Proofs.CollectionReceipt,
            .outbox_page => []u8,
        };
    }
};

pub const RemoteOwner = struct {
    const http = @import("../raft/transport/http_common.zig");

    executor: http.RequestExecutor,
    secret: ?[]const u8,
    issuer: ?[]const u8,

    pub fn call(self: @This(), a: std.mem.Allocator, uri: []const u8, group: u64, table: []const u8, comptime operation: OwnerOperation, request: anytype, context: Context) !operation.Result() {
        var client = @import("http_client.zig").ApiHttpClient.init(a, self.executor);
        _ = client.withInternalServiceAuth(self.secret, self.issuer);
        var cancellation = http.RequestCancellation.fromToken(context.cancellation);
        const remaining = (try context.remainingTimeoutMs()) orelse max_budget_ms;
        const timeout = @min(remaining, max_budget_ms);
        return switch (operation) {
            .capture => client.fetchGroupPublicationCapture(uri, group, table, request, timeout, &cancellation),
            .collection => client.fetchGroupControlReceipt(operation.Result(), uri, group, table, collection_suffix, max_collection_request_bytes, request, timeout, &cancellation),
            .outbox_page => client.fetchGroupControlReceipt(operation.Result(), uri, group, table, outbox_page_suffix, max_collection_request_bytes, request, timeout, &cancellation),
        };
    }
};

/// Each tick advances at most one journal phase or physical control. Cursor
/// movement before execution lets unavailable operations share the lane.
pub fn step(backing: std.mem.Allocator, source: anytype, driver: Driver, after: *?installation.Address, context: Context) !void {
    var arena = std.heap.ArenaAllocator.init(backing);
    defer arena.deinit();
    const a = arena.allocator();
    try context.ensureActive();
    const bytes = try source.systemCatalog(a, context, .{ .sql_publication_capture_work = .{ .after = after.* } });
    if (bytes.len > installation.max_work_bytes) return error.CatalogCommandTooLarge;
    const found = try record_reader.parseFromSliceLeaky(?installation.Work, a, bytes, .{ .allocate = .alloc_always });
    after.* = if (found) |work| work.address else null;
    const work = found orelse return;
    var incarnation: [16]u8 = undefined;
    _ = try std.fmt.hexToBytes(&incarnation, &work.incarnation);
    const action: installation.Advance = switch (work.action) {
        .observe => |tasks| observed: {
            const receipts = try a.alloc(Proofs.ObservationReceipt, tasks.len);
            for (tasks, receipts) |task, *receipt| {
                try context.ensureActive();
                const signed = try driver.control(.capture, a, task.table, .{ .observe = task.request }, context);
                if (signed != .observation) return error.InvalidLogicalCaptureControl;
                try signed.observation.validate(task.request, a);
                receipt.* = signed.observation;
            }
            break :observed .{ .bind = receipts };
        },
        .apply => |task| applied: {
            const signed = try driver.control(.capture, a, task.table, .{ .apply = task.request }, context);
            if (signed != .guard) return error.InvalidLogicalCaptureControl;
            try signed.guard.validate(task.request, a);
            break :applied .{ .receipt = signed.guard };
        },
        .publish => .publish,
    };
    try context.ensureActive();
    _ = try source.systemCatalog(a, context, .{ .sql_publication_advance = .{
        .address = work.address,
        .incarnation = incarnation,
        .expected_revision = work.revision,
        .action = action,
    } });
}

/// Advance one durable cleanup action. Move the cursor before doing I/O so a
/// blocked owner cannot starve the rest of the directory.
pub fn stepCollection(backing: std.mem.Allocator, source: anytype, driver: Driver, after: *?CollectionCursor, context: Context) !bool {
    if (driver.methods.collect == null) return false;
    var arena: std.heap.ArenaAllocator = .init(backing);
    defer arena.deinit();
    const a = arena.allocator();
    try context.ensureActive();
    const bytes = try source.systemCatalog(a, context, .{ .sql_publication_capture_work = .{ .collection = .{ .next = after.* } } });
    const decoded = try record_reader.parseFromSliceLeaky(?journal.CollectionWork, a, bytes, .{});
    const work = decoded orelse {
        after.* = null;
        return false;
    };
    after.* = work.cursor;
    const receipt = try driver.control(.collection, a, work.permission.debt.table_name, work.permission, context);
    try receipt.validate(a);
    if (!std.mem.eql(u8, &try work.permission.digest(a), &try receipt.permission.digest(a))) return error.LogicalCaptureControlChanged;
    try context.ensureActive();
    _ = try source.systemCatalog(a, context, .{ .sql_publication_collection_ack = receipt });
    return true;
}

test "publication receipt admission supplies a bounded deadline without extending a shorter one" {
    const now = @import("antfly_platform").time.monotonicNs();
    const clock = @import("antfly_platform").time;
    const bounded = try receiptContext(.{});
    try std.testing.expect(bounded.deadline_ns.? >= now + max_budget_ms * std.time.ns_per_ms);
    try std.testing.expect(bounded.deadline_ns.? <= clock.monotonicNs() + max_budget_ms * std.time.ns_per_ms);
    const earlier = now + std.time.ns_per_s;
    try std.testing.expectEqual(earlier, (try receiptContext(.{ .deadline_ns = earlier })).deadline_ns.?);
    try std.testing.expectError(error.DeadlineExceeded, receiptContext(.{ .deadline_ns = now }));
}

test "publication receipt admission preserves the callback error across a kernel call" {
    const Fixture = struct {
        fn reject(_: *anyopaque, _: std.mem.Allocator, _: []const u8, _: OutboxPageRequest, _: Context) ![]u8 {
            return error.ReadUnavailable;
        }
    };
    var state: u8 = 0;
    const callback: @typeInfo(@FieldType(Driver.Methods, "read_page")).optional.child = Fixture.reject;
    try std.testing.expectError(error.ReadUnavailable, Driver.Boundary.callRemote(
        "read_page",
        Driver.Boundary.local_dispatch,
        callback,
        .{ &state, std.testing.allocator, "table", @as(OutboxPageRequest, undefined), Context{} },
    ));
}

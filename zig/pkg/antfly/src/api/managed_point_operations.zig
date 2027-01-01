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

//! Authenticated internal data-node transport for managed point operations.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const birth = @import("../metadata/managed_table_birth.zig");
const Context = local.api_operation.RequestContext;
const Binding = local.common_config.primary_key_policy.SnapshotBinding;
const maximum_token_bytes = local.storage_lite_protected_documents.principal_authority.maximum_token_bytes;

const row_log = @import("../data/managed_row_log.zig");

pub const write_path = @import("../internal/routes.zig").managed_point_write;
pub const max_write_request_bytes = 2 * 1024 * 1024;
pub const read_path = @import("../internal/routes.zig").managed_point_read;
pub const max_request_bytes = 32 * 1024;
pub const max_response_bytes = 512 * 1024;

/// A write may already have entered the log when its caller times out.
/// Leave time to deliver the exact receipt instead of imposing an independent
/// read timeout on quorum replication. A voter also honors tighter ingress
/// deadlines. Only a definitely unsubmitted write can probe another voter.
pub const write_remaining_ms_header = "X-Antfly-Managed-Write-Remaining-Ms";
pub const write_observation_ms_header = "X-Antfly-Managed-Write-Observe-Ms";
pub const exchange_timeout_ms: u32 = 3000;
pub const max_observation_ms: u32 = exchange_timeout_ms * 2;
pub const max_reply_reserve_ms: u32 = 100;
pub const read_timeout_ms: u32 = 1000;

/// A ticket lookup validates the catalog cut and crosses the cohort read
/// barrier. A fast follower refusal spends very little of this budget.
/// Reserve one ordinary read for failover within the original exchange.
pub const read_remaining_ms_header = "X-Antfly-Managed-Read-Remaining-Ms";
pub const max_receipt_read_ms: u32 = exchange_timeout_ms - read_timeout_ms;

pub const ReadBudget = struct {
    voter_ms: u32,
    response_ms: u32,

    pub fn init(remaining: u32, receipt: bool) !ReadBudget {
        const ordinary = read_timeout_ms + max_reply_reserve_ms;
        const limit = if (receipt)
            std.math.clamp(remaining -| read_timeout_ms, ordinary, max_receipt_read_ms)
        else
            ordinary;
        const response = @min(remaining, limit);
        const work = try voterBudget(response);
        return .{ .voter_ms = if (limit > ordinary) work else @min(read_timeout_ms, work), .response_ms = response };
    }
};

pub fn readIngressBudget(header: ?[]const u8) !u32 {
    return parseBudget(header orelse return read_timeout_ms, max_receipt_read_ms) catch return error.InvalidReadBudget;
}

fn voterBudget(client_ms: u32) !u32 {
    if (client_ms <= 1) return error.DeadlineExceeded;
    const reserve = std.math.clamp(client_ms / 20, 1, max_reply_reserve_ms);
    return @min(exchange_timeout_ms, client_ms - reserve);
}

/// A voter can already have accepted the command when a response stalls.
/// Keep the admission cutoff for all attempts. Only an outstanding HTTP
/// exchange may consume the extra time, and never beyond caller cancellation
/// or the original caller deadline.
pub const WriteBudget = struct {
    voter_ms: u32,
    response_ms: u32,

    pub fn observationMs(self: WriteBudget) u32 {
        const reserve = std.math.clamp(self.response_ms / 20, 1, max_reply_reserve_ms);
        return self.response_ms - reserve;
    }

    pub fn init(admission_ms: u32, caller_ms: ?u32) !WriteBudget {
        const limit = caller_ms orelse std.math.maxInt(u32);
        const available = @min(admission_ms, limit, exchange_timeout_ms);
        return .{
            .voter_ms = try voterBudget(available),
            .response_ms = @min(available + exchange_timeout_ms, limit),
        };
    }
};

pub fn writeIngressBudget(header: ?[]const u8) !u32 {
    return parseBudget(header orelse return exchange_timeout_ms, exchange_timeout_ms);
}

fn parseBudget(raw: []const u8, maximum: u32) !u32 {
    if (raw.len == 0 or raw.len > 10) return error.InvalidWriteBudget;
    for (raw) |ch| if (!std.ascii.isDigit(ch)) return error.InvalidWriteBudget;
    const budget = std.fmt.parseUnsigned(u32, raw, 10) catch return error.InvalidWriteBudget;
    if (budget == 0 or budget > maximum) return error.InvalidWriteBudget;
    return budget;
}

/// Only the original admission budget can authorize submission. Once the
/// proposal has an index, a voter may observe it up to the second cutoff.
pub const IngressBudget = struct {
    admission_ms: u32,
    observation_ms: u32,

    pub fn parse(admission: ?[]const u8, observation: ?[]const u8) !IngressBudget {
        const limit = try writeIngressBudget(admission);
        const wait = if (observation) |raw| try parseBudget(raw, limit + exchange_timeout_ms) else limit;
        if (wait < limit) return error.InvalidWriteBudget;
        return .{ .admission_ms = limit, .observation_ms = wait };
    }
};

pub const WriteControl = struct {
    admission: Context,
    observation: Context,

    pub fn shared(context: Context) WriteControl {
        return .{ .admission = context, .observation = context };
    }

    pub fn fromIngress(context: Context, start_ns: u64, budget: IngressBudget) !WriteControl {
        var observation = try context.platformDeadline();
        observation.deadline_ns = @min(observation.deadline_ns orelse std.math.maxInt(u64), start_ns +| @as(u64, budget.observation_ms) * std.time.ns_per_ms);
        var admission = observation;
        admission.deadline_ns = @min(observation.deadline_ns.?, start_ns +| @as(u64, budget.admission_ms) * std.time.ns_per_ms);
        try admission.ensureActive();
        return .{ .admission = admission, .observation = observation };
    }
};

test "managed point write budget is shared from gateway through admission and quorum observation" {
    try std.testing.expectEqual(WriteBudget{ .voter_ms = 2900, .response_ms = 6000 }, try WriteBudget.init(3000, null));
    try std.testing.expectEqual(WriteBudget{ .voter_ms = 2900, .response_ms = 3456 }, try WriteBudget.init(3000, 3456));
    try std.testing.expectEqual(WriteBudget{ .voter_ms = 713, .response_ms = 750 }, try WriteBudget.init(3000, 750));
    try std.testing.expectEqual(WriteBudget{ .voter_ms = 475, .response_ms = 3500 }, try WriteBudget.init(500, 5900));
    try std.testing.expectError(error.DeadlineExceeded, WriteBudget.init(3000, 1));
    const extended = try WriteBudget.init(3000, null);
    try std.testing.expectEqual(5900, extended.observationMs());
    const bounded = try WriteBudget.init(3000, 750);
    try std.testing.expectEqual(bounded.voter_ms, bounded.observationMs());
    try std.testing.expectEqual(IngressBudget{ .admission_ms = 2900, .observation_ms = 2900 }, try IngressBudget.parse("2900", null));
    const budget = try IngressBudget.parse("2900", "5900");
    try std.testing.expectError(error.InvalidWriteBudget, IngressBudget.parse("2900", "5901"));
    try std.testing.expectError(error.InvalidWriteBudget, IngressBudget.parse("2900", "2899"));
    const now = @import("antfly_platform").time.monotonicNs();
    const earlier = now + 1000 * std.time.ns_per_ms;
    const tight = try WriteControl.fromIngress(.{ .deadline_ns = earlier }, now, budget);
    try std.testing.expectEqual(earlier, tight.admission.deadline_ns.?);
    try std.testing.expectEqual(earlier, tight.observation.deadline_ns.?);
    const later = now + 5000 * std.time.ns_per_ms;
    const split = try WriteControl.fromIngress(.{ .deadline_ns = later }, now, budget);
    try std.testing.expectEqual(now + 2900 * std.time.ns_per_ms, split.admission.deadline_ns.?);
    try std.testing.expectEqual(later, split.observation.deadline_ns.?);
    try std.testing.expectEqual(exchange_timeout_ms, try writeIngressBudget(null));
    try std.testing.expectEqual(ReadBudget{ .voter_ms = 1900, .response_ms = 2000 }, try ReadBudget.init(3000, true));
    try std.testing.expectEqual(ReadBudget{ .voter_ms = 1805, .response_ms = 1900 }, try ReadBudget.init(2900, true));
    try std.testing.expectEqual(ReadBudget{ .voter_ms = 1000, .response_ms = 1100 }, try ReadBudget.init(2000, true));
    try std.testing.expectEqual(ReadBudget{ .voter_ms = 950, .response_ms = 1000 }, try ReadBudget.init(1000, true));
    try std.testing.expectEqual(ReadBudget{ .voter_ms = 1000, .response_ms = 1100 }, try ReadBudget.init(3000, false));
    try std.testing.expectEqual(ReadBudget{ .voter_ms = 713, .response_ms = 750 }, try ReadBudget.init(750, true));
    try std.testing.expectError(error.DeadlineExceeded, ReadBudget.init(1, true));
    try std.testing.expectEqual(read_timeout_ms, try readIngressBudget(null));
    try std.testing.expectEqual(@as(u32, 1900), try readIngressBudget("1900"));
    for ([_][]const u8{ "", "-1", "1_00", "0", "2001", "4294967296" }) |bad|
        try std.testing.expectError(error.InvalidReadBudget, readIngressBudget(bad));
    try std.testing.expectEqual(@as(u32, 2900), try voterBudget(3000));
    try std.testing.expectEqual(@as(u32, 713), try voterBudget(750));
    try std.testing.expectEqual(@as(u32, 1), try voterBudget(2));
    try std.testing.expectError(error.DeadlineExceeded, voterBudget(1));
    try std.testing.expectEqual(@as(u32, 2900), try writeIngressBudget("2900"));
    for ([_][]const u8{ "", "-1", "1_00", "0", "3001", "4294967296" }) |bad|
        try std.testing.expectError(error.InvalidWriteBudget, writeIngressBudget(bad));
}

pub const confirm_path = @import("../internal/routes.zig").managed_grant_confirm;
pub const Coordinator = struct { node_id: u64, store_id: u64 };
pub const Confirmation = struct { coordinator: Coordinator, id: [32]u8 };
pub fn grantDigest(grant: []const u8) [32]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(grant, &digest, .{});
    return digest;
}

pub const Challenge = struct {
    confirmation: Confirmation,
    digest: [32]u8,
    nonce: [32]u8,

    pub fn receipt(self: Challenge, secret: []const u8) [64]u8 {
        var mac = std.crypto.auth.hmac.sha2.HmacSha256.init(secret);
        mac.update("antfly/managed/document-grant/confirmation/v1");
        var ids: [16]u8 = undefined;
        std.mem.writeInt(u64, ids[0..8], self.confirmation.coordinator.node_id, .little);
        std.mem.writeInt(u64, ids[8..16], self.confirmation.coordinator.store_id, .little);
        mac.update(&ids);
        mac.update(&self.confirmation.id);
        mac.update(&self.digest);
        mac.update(&self.nonce);
        var result: [32]u8 = undefined;
        mac.final(&result);
        return std.fmt.bytesToHex(result, .lower);
    }
};

pub const Request = struct {
    lookup: birth.PointRouteRequest,
    expected: Binding,
    grant: []u8,
    confirmation: ?Confirmation = null,
    minimum_index: u64 = 0,
    decrypt: bool = false,
    operation: ?row_log.Operation = null,

    pub fn jsonStringify(self: Request, writer: anytype) !void {
        try writer.beginObject();
        try writer.objectField("lookup");
        try writer.write(self.lookup);
        try writer.objectField("expected");
        try writer.write(self.expected);
        try writer.objectField("grant");
        try writer.write(self.grant);
        if (self.confirmation) |confirmation| {
            try writer.objectField("confirmation");
            try writer.write(confirmation);
        }
        try writer.objectField("minimum_index");
        try writer.write(self.minimum_index);
        try writer.objectField("decrypt");
        try writer.write(self.decrypt);
        if (self.operation) |operation| {
            try writer.objectField("operation");
            try writer.write(operation);
        }
        try writer.endObject();
    }

    fn validate(self: Request) !void {
        try validateBinding(self.lookup, self.expected, self.grant);
        if (self.operation) |operation| {
            if (self.decrypt or !self.lookup.require_serving) return error.InvalidCatalogMutation;
            operation.validate() catch return error.InvalidCatalogMutation;
        }
    }
};

pub const Port = struct {
    ptr: *anyopaque,
    read_fn: *const fn (*anyopaque, std.mem.Allocator, Request, Context) anyerror!?[]u8,
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,
    const VTable = struct { read: @FieldType(Port, "read_fn") };
    const Boundary = local.runtime_callback_abi.Boundary(VTable);

    fn read(self: Port, a: std.mem.Allocator, request: Request, context: Context) !?[]u8 {
        return Boundary.call("read", self.boundary_dispatch, self.read_fn, .{ self.ptr, a, request, context });
    }
};

/// Keep request quotas on the backing allocator. Wipe entire parser arena
/// blocks and superseded serialization buffers, including on parse errors.
/// Only use for temporaries that cannot outlive the operation.
pub fn sensitiveScratch(backing: std.mem.Allocator) local.sql_memory_budget {
    return .{ .backing = backing, .limit = std.math.maxInt(usize), .erase_on_free = true };
}

test "managed point scratch wipes escaped values and incomplete grants" {
    var bytes: [16384]u8 = @splat(0);
    var pool = std.heap.FixedBufferAllocator.init(&bytes);
    var scratch = sensitiveScratch(pool.allocator());
    {
        var parsed = try std.json.parseFromSlice(std.json.Value, scratch.allocator(), "\"private\\u002dmarker\"", .{});
        defer parsed.deinit();
        try std.testing.expectEqualStrings("private-marker", parsed.value.string);
        try std.testing.expect(std.mem.indexOf(u8, &bytes, "private-marker") != null);
    }
    try std.testing.expect(std.mem.allEqual(u8, &bytes, 0));
    const truncated = "{\"grant\":\"private\\u002dmarker\",";
    try std.testing.expectError(error.InvalidCatalogMutation, executeWrite(null, pool.allocator(), truncated, .shared(.{})));
    try std.testing.expect(std.mem.allEqual(u8, &bytes, 0));
    try std.testing.expectError(error.InvalidCatalogMutation, execute(null, pool.allocator(), truncated, .{}));
    try std.testing.expect(std.mem.allEqual(u8, &bytes, 0));
}

pub fn execute(port: ?Port, a: std.mem.Allocator, body: []const u8, context: Context) !?[]u8 {
    if (body.len == 0 or body.len > max_request_bytes) return error.InvalidCatalogMutation;
    var scratch = sensitiveScratch(a);
    var request = record_reader.parseFromSlice(Request, scratch.allocator(), body, .{ .allocate = .alloc_always }) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidCatalogMutation,
    };
    defer request.deinit();
    try request.value.validate();
    try context.ensureActive();
    const read = port orelse return error.ReadUnavailable;
    return read.read(a, request.value, context);
}

pub const DocumentMutation = struct {
    key_hex: []const u8,
    json: ?[]u8,
};

pub const WriteRequest = struct {
    lookup: birth.PointRouteRequest,
    expected: Binding,
    grant: []u8,
    confirmation: ?Confirmation = null,
    /// A null value deletes the exact row key.
    row: ?struct {
        json: []u8,
        private_base64: []u8 = &.{},
    },
    /// Published document mutations committed in one range and one Raft entry.
    rows: ?[]const DocumentMutation = null,
    condition: ?row_log.Condition = null,
    operation: ?row_log.Operation = null,

    pub fn jsonStringify(self: WriteRequest, writer: anytype) !void {
        try writer.beginObject();
        try writer.objectField("lookup");
        try writer.write(self.lookup);
        try writer.objectField("expected");
        try writer.write(self.expected);
        try writer.objectField("grant");
        try writer.write(self.grant);
        if (self.confirmation) |confirmation| {
            try writer.objectField("confirmation");
            try writer.write(confirmation);
        }
        try writer.objectField("row");
        try writer.write(self.row);
        if (self.rows) |rows| {
            try writer.objectField("rows");
            try writer.write(rows);
        }
        if (self.condition) |condition| {
            try writer.objectField("condition");
            try writer.write(condition);
        }
        if (self.operation) |operation| {
            try writer.objectField("operation");
            try writer.write(operation);
        }
        try writer.endObject();
    }
};

pub const WriteReceipt = struct {
    term: u64,
    index: u64,
    rows_affected: ?u8 = null,

    /// An observation can replace a lost reply only for a durable decision.
    /// Expiry, conflicting intent and absence cannot tell us what happened
    /// to the submitted command.
    pub fn fromObservation(observation: local.storage_managed_operation.Observation) !WriteReceipt {
        const committed = switch (observation) {
            .committed => |value| value,
            else => return error.ManagedWriteOutcomeUnknown,
        };
        // An operation id can expire or collide without revealing the
        // outcome of the original submission. Only the live command's own
        // applied position can report those two errors as its result.
        return switch (committed.outcome) {
            .operation_id_conflict, .operation_id_expired => error.ManagedWriteOutcomeUnknown,
            else => fromApplied(committed.term, committed.index, committed.outcome, .identified),
        };
    }

    pub fn fromApplied(term: u64, index: u64, outcome: row_log.Outcome, kind: enum { batch, identified }) !WriteReceipt {
        if (term == 0 or index == 0) return error.ManagedWriteOutcomeUnknown;
        return .{
            .term = term,
            .index = index,
            .rows_affected = switch (outcome) {
                .applied => if (kind == .identified) 1 else null,
                .no_match => 0,
                .duplicate_key => return error.UniqueConstraintViolation,
                .version_conflict => return error.VersionConflict,
                .value_too_large => return error.ManagedPrivateValueTooLarge,
                .operation_id_conflict => return error.ManagedOperationIdConflict,
                .operation_id_expired => return error.ManagedOperationIdExpired,
            },
        };
    }

    pub fn jsonStringify(self: WriteReceipt, writer: anytype) !void {
        if (self.rows_affected) |count| return writer.write(.{ .term = self.term, .index = self.index, .rows_affected = count });
        try writer.write(.{ .term = self.term, .index = self.index });
    }
};

pub const WritePort = struct {
    ptr: *anyopaque,
    write_fn: *const fn (*anyopaque, std.mem.Allocator, WriteRequest, []const row_log.Row, WriteControl) anyerror!WriteReceipt,
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,
    const VTable = struct { write: @FieldType(WritePort, "write_fn") };
    const Boundary = local.runtime_callback_abi.Boundary(VTable);

    fn write(self: WritePort, a: std.mem.Allocator, request: WriteRequest, rows: []const row_log.Row, context: WriteControl) !WriteReceipt {
        return Boundary.call("write", self.boundary_dispatch, self.write_fn, .{ self.ptr, a, request, rows, context });
    }
};

fn validateBinding(lookup: birth.PointRouteRequest, expected: Binding, grant: []const u8) !void {
    try lookup.target.validate();
    if (lookup.sql_principal != null) return error.InvalidCatalogMutation;
    if (grant.len == 0 or grant.len > maximum_token_bytes) return error.Forbidden;
    expected.validate() catch return error.InvalidCatalogMutation;
    if (!local.common_group_ids.isDataGroupId(expected.group_id)) return error.InvalidCatalogMutation;
    var key: [birth.PointRouteRequest.max_key_bytes]u8 = undefined;
    _ = try lookup.key(&key);
}

pub fn executeWrite(port: ?WritePort, a: std.mem.Allocator, body: []const u8, context: WriteControl) !WriteReceipt {
    if (body.len == 0 or body.len > max_write_request_bytes) return error.InvalidCatalogMutation;
    var scratch = sensitiveScratch(a);
    var request = record_reader.parseFromSlice(WriteRequest, scratch.allocator(), body, .{ .allocate = .alloc_always }) catch |err| switch (err) {
        error.OutOfMemory => return error.OutOfMemory,
        else => return error.InvalidCatalogMutation,
    };
    defer request.deinit();
    const input = request.value;
    try validateBinding(input.lookup, input.expected, input.grant);
    if (input.operation) |operation| {
        if (input.condition == null or input.rows != null or !input.lookup.require_serving) return error.InvalidCatalogMutation;
        operation.validate() catch return error.InvalidCatalogMutation;
    }
    const write = port orelse return error.ReadUnavailable;
    var key_buf: [birth.PointRouteRequest.max_key_bytes]u8 = undefined;
    const anchor = try input.lookup.key(&key_buf);
    if (input.rows) |mutations| {
        if (input.row != null or input.condition != null or !input.lookup.require_serving or mutations.len == 0 or mutations.len > row_log.max_rows)
            return error.InvalidCatalogMutation;
        var key_bytes: usize = 0;
        for (mutations) |mutation| {
            if (mutation.key_hex.len == 0 or mutation.key_hex.len > 2 * key_buf.len or mutation.key_hex.len % 2 != 0)
                return error.InvalidCatalogMutation;
            if (mutation.json) |json| if (json.len == 0 or json.len > row_log.max_document)
                return error.InvalidCatalogMutation;
            key_bytes += mutation.key_hex.len / 2;
        }
        const keys = try a.alloc(u8, key_bytes);
        defer a.free(keys);
        const rows = try a.alloc(row_log.Row, mutations.len);
        defer a.free(rows);
        var cursor = keys;
        for (mutations, rows) |mutation, *out| {
            const key = std.fmt.hexToBytes(cursor[0 .. mutation.key_hex.len / 2], mutation.key_hex) catch return error.InvalidCatalogMutation;
            if (key[0] == 0) return error.InvalidCatalogMutation;
            cursor = cursor[key.len..];
            out.* = .{ .key = key, .json = mutation.json };
        }
        if (!std.mem.eql(u8, rows[0].key, anchor)) return error.InvalidCatalogMutation;
        try context.admission.ensureActive();
        return write.write(a, input, rows, context);
    }
    var row: row_log.Row = .{ .key = anchor, .json = null, .condition = input.condition };
    var private: ?[]u8 = null;
    defer if (private) |owned| {
        std.crypto.secureZero(u8, owned);
        a.free(owned);
    };
    if (input.row) |put| {
        if (put.json.len == 0 or put.json.len > row_log.max_document) return error.InvalidCatalogMutation;
        const decoder = std.base64.standard.Decoder;
        const size = decoder.calcSizeForSlice(put.private_base64) catch return error.InvalidCatalogMutation;
        if (size > row_log.max_private_value) return error.InvalidCatalogMutation;
        row.json = put.json;
        if (size != 0) {
            const decoded = try a.alloc(u8, size);
            private = decoded;
            decoder.decode(decoded, put.private_base64) catch return error.InvalidCatalogMutation;
            row.private = decoded;
        } else if (put.private_base64.len != 0) return error.InvalidCatalogMutation;
    }
    if (row.condition) |condition| switch (condition) {
        .absent => if (row.json == null) return error.InvalidCatalogMutation,
        .version => |version| if (version == 0) return error.InvalidCatalogMutation,
        .preserve_private => |version| if (version == 0 or row.json == null or row.private.len != 0) return error.InvalidCatalogMutation,
        .replace_private_columns => |version| if (version == 0 or row.json == null or row.private.len == 0) return error.InvalidCatalogMutation,
        .no_match_update, .no_match_delete => if (input.operation == null or row.json != null) return error.InvalidCatalogMutation,
    };
    try context.admission.ensureActive();
    return write.write(a, input, &.{row}, context);
}

const magic = "AFMREAD1";
const versioned_magic = "AFMREAD2";
const header_len = magic.len + 8;
const missing = std.math.maxInt(u32);

pub const Row = struct {
    json: []const u8,
    private_value: ?[]const u8,
    version: ?u64 = null,

    pub fn encode(self: Row, a: std.mem.Allocator) ![]u8 {
        const private = self.private_value orelse "";
        const prefix_len = header_len + @as(usize, if (self.version != null) 8 else 0);
        if (self.json.len == 0 or self.json.len > max_response_bytes - prefix_len or
            private.len > max_response_bytes - prefix_len - self.json.len) return error.InvalidManagedReadResult;
        const output = try a.alloc(u8, prefix_len + self.json.len + private.len);
        @memcpy(output[0..magic.len], if (self.version != null) versioned_magic else magic);
        std.mem.writeInt(u32, output[magic.len..][0..4], @intCast(self.json.len), .big);
        std.mem.writeInt(u32, output[magic.len..][4..8], if (self.private_value != null) @intCast(private.len) else missing, .big);
        if (self.version) |version| std.mem.writeInt(u64, output[header_len..][0..8], version, .big);
        @memcpy(output[prefix_len..][0..self.json.len], self.json);
        @memcpy(output[prefix_len + self.json.len ..], private);
        return output;
    }

    pub fn decode(bytes: []const u8) !Row {
        if (bytes.len < header_len or bytes.len > max_response_bytes) return error.InvalidManagedReadResult;
        const versioned = std.mem.startsWith(u8, bytes, versioned_magic);
        const prefix_len = header_len + @as(usize, if (versioned) 8 else 0);
        if (bytes.len < prefix_len or (!versioned and !std.mem.startsWith(u8, bytes, magic)))
            return error.InvalidManagedReadResult;
        const version: ?u64 = if (versioned) std.mem.readInt(u64, bytes[header_len..][0..8], .big) else null;
        const json_len = std.mem.readInt(u32, bytes[magic.len..][0..4], .big);
        const private_len = std.mem.readInt(u32, bytes[magic.len..][4..8], .big);
        const body = bytes[prefix_len..];
        if (json_len == 0 or json_len > body.len or body.len - json_len != (if (private_len == missing) @as(u32, 0) else private_len))
            return error.InvalidManagedReadResult;
        return .{
            .json = body[0..json_len],
            .private_value = if (private_len == missing) null else body[json_len..],
            .version = version,
        };
    }
};

test "managed write recovery requires the original committed decision" {
    const Observation = local.storage_managed_operation.Observation;
    for ([_]Observation{ .unknown, .expired, .intent_conflict }) |unresolved|
        try std.testing.expectError(error.ManagedWriteOutcomeUnknown, WriteReceipt.fromObservation(unresolved));
    var observed: Observation = .{ .committed = .{ .term = 3, .index = 15, .outcome = .applied } };
    try std.testing.expectEqualDeep(WriteReceipt{ .term = 3, .index = 15, .rows_affected = 1 }, try WriteReceipt.fromObservation(observed));
    observed.committed.outcome = .no_match;
    try std.testing.expectEqual(@as(?u8, 0), (try WriteReceipt.fromObservation(observed)).rows_affected);
    observed.committed.outcome = .duplicate_key;
    try std.testing.expectError(error.UniqueConstraintViolation, WriteReceipt.fromObservation(observed));
    observed.committed.outcome = .version_conflict;
    try std.testing.expectError(error.VersionConflict, WriteReceipt.fromObservation(observed));
    observed.committed.outcome = .value_too_large;
    try std.testing.expectError(error.ManagedPrivateValueTooLarge, WriteReceipt.fromObservation(observed));
    try std.testing.expect((try WriteReceipt.fromApplied(3, 15, .applied, .batch)).rows_affected == null);
    try std.testing.expectError(error.ManagedWriteOutcomeUnknown, WriteReceipt.fromApplied(0, 15, .applied, .identified));
    for ([_]row_log.Outcome{ .operation_id_conflict, .operation_id_expired }) |outcome| {
        observed.committed.outcome = outcome;
        try std.testing.expectError(error.ManagedWriteOutcomeUnknown, WriteReceipt.fromObservation(observed));
        const live = if (outcome == .operation_id_conflict) error.ManagedOperationIdConflict else error.ManagedOperationIdExpired;
        try std.testing.expectError(live, WriteReceipt.fromApplied(3, 15, outcome, .identified));
    }
    observed.committed.outcome = .applied;
    observed.committed.index = 0;
    try std.testing.expectError(error.ManagedWriteOutcomeUnknown, WriteReceipt.fromObservation(observed));
}

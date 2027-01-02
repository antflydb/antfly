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

//! Authenticated, binary-safe streaming over one protected shard cursor.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const local = @import("antfly_local_sources");
const birth = @import("../metadata/managed_table_birth.zig");
const Binding = local.common_config.primary_key_policy.SnapshotBinding;
const Context = local.api_operation.RequestContext;
const ColumnTable = local.storage_lite_protected_documents.ColumnTable;
pub const Sink = local.api_table_read_source.ScanStreamSink;

pub const path = @import("../internal/routes.zig").managed_range_read;
pub const content_type = "application/vnd.antfly.managed-range-v1";
pub const max_request_bytes = ColumnTable.RangeOptions.max_request_bytes;
pub const max_conditions = ColumnTable.RangeOptions.max_conditions;
pub const public_request_hint_bytes = max_request_bytes / 12;
pub const timeout_ms = 25 * 1000;
const magic = "AFRNGE05";
pub const PageWork = ColumnTable.RangeCursor.Work;
pub const Token = @import("../storage/retained_read_registry.zig").Token;
pub const page_rows = 128;
pub const max_page_bytes = 2 * 1024 * 1024;
const point_ops = @import("managed_point_operations.zig");
const field_limit = point_ops.max_response_bytes;
const key_limit = birth.PointRouteRequest.max_key_bytes;
const absent = std.math.maxInt(u32);
const row_header_bytes = 2 + 4 + 4 + 8;
const max_record_size = row_header_bytes + key_limit + 2 * field_limit;

pub const Request = struct {
    lookup: birth.PointRouteRequest,
    expected: Binding,
    publication: birth.Publication,
    cohort_digest: [32]u8,
    grant: []u8,
    minimum_index: u64 = 0,
    snapshot_only: bool = false,
    retained: ?Retained = null,
    lower: ?birth.RangePlanRequest.Bound = null,
    upper: ?birth.RangePlanRequest.Bound = null,
    private_columns: []const []const u8 = &.{},
    conditions: []const Condition = &.{},
    /// Only the retained open can choose public keys. Pages use the
    /// immutable selection copied by the owner at that snapshot.
    public_primary_keys: []const []const u8 = &.{},
    /// Only the retained open can narrow the public row. The snapshot
    /// resolves the names once and binds the mask for its full lifetime.
    public_columns: ?[]const []const u8 = null,
    public_candidates: ?Candidates = null,

    pub const Candidates = ColumnTable.RangeOptions.Candidates;
    pub const Retained = union(enum) {
        open,
        page: struct { token: Token, sequence: u64, rows: u32, records: u32 },
        close: Token,
    };

    pub const Condition = struct {
        column: []const u8,
        op: @FieldType(ColumnTable.RangeOptions.Condition, "op"),
        value: std.json.Value = .null,
        collation: ?[]const u8 = null,
    };

    pub fn validate(self: Request) !void {
        try self.lookup.target.validate();
        if (!self.lookup.require_serving or self.lookup.sql_principal != null or self.lookup.include_data_urls or self.lookup.include_grant_authority)
            return error.InvalidCatalogMutation;
        if (self.grant.len == 0 or self.grant.len > local.storage_lite_protected_documents.principal_authority.maximum_token_bytes)
            return error.Forbidden;
        self.expected.validate() catch return error.InvalidCatalogMutation;
        if (!local.common_group_ids.isDataGroupId(self.expected.group_id) or self.publication.table_id != self.expected.namespace.table_id or
            self.publication.grant_revision == 0 or std.mem.allEqual(u8, &self.cohort_digest, 0) or
            self.private_columns.len > local.storage_lite_protected_documents.definition.max_protected_fields or self.conditions.len > max_conditions)
            return error.InvalidCatalogMutation;
        var key: [key_limit]u8 = undefined;
        _ = try self.lookup.key(&key);
        if (self.lower) |bound| _ = try bound.key(&key);
        if (self.upper) |bound| _ = try bound.key(&key);
        if (self.public_primary_keys.len != 0 and (self.retained == null or self.retained.? != .open or
            !ColumnTable.RangeOptions.validPublicKeys(self.public_primary_keys))) return error.InvalidCatalogMutation;
        if (self.public_columns) |columns| {
            if (self.retained == null or self.retained.? != .open or columns.len > ColumnTable.RangeOptions.max_public_columns)
                return error.InvalidCatalogMutation;
            for (columns) |name| if (name.len == 0 or name.len > 1024) return error.InvalidCatalogMutation;
        }
        if (self.public_candidates) |order| {
            if (self.retained == null or self.retained.? != .open or !order.valid() or !order.validProjection(self.public_columns) or
                self.private_columns.len == 0 or self.public_primary_keys.len != 0)
                return error.InvalidCatalogMutation;
        }
        if (self.snapshot_only and (self.conditions.len != 0 or self.retained != null)) return error.InvalidCatalogMutation;
        if (self.retained) |operation| switch (operation) {
            .open => {},
            .page => |page| {
                if (page.rows == 0 or page.rows > page_rows or page.records == 0 or page.records > PageWork.max_records or page.sequence == std.math.maxInt(u64) or self.conditions.len != 0)
                    return error.InvalidCatalogMutation;
            },
            .close => if (self.conditions.len != 0) return error.InvalidCatalogMutation,
        };
        for (self.conditions) |condition| switch (condition.value) {
            .null, .integer, .bool, .string => {},
            else => return error.InvalidCatalogMutation,
        };
    }

    /// Dynamic inputs copied into an owner cursor. The lease owns the
    /// reservation even while a revoked reader still has a live borrow.
    pub fn retainedInputBytes(self: Request) usize {
        var bytes = ColumnTable.RangeOptions.selectionBytes(self.public_primary_keys, self.public_candidates);
        for (self.conditions) |condition| {
            bytes +|= @sizeOf(ColumnTable.RangeOptions.Condition) +| condition.column.len;
            if (condition.collation) |name| bytes +|= name.len;
            if (condition.value == .string) bytes +|= condition.value.string.len;
        }
        return bytes;
    }

    // Predicates may fit by themselves but overflow once the owner grant,
    // projection and route are present. Measure large opens before reserving
    // their exact wire storage. Pages and small lookups stay single-pass.
    fn encodeAlloc(self: Request, a: std.mem.Allocator) ![]u8 {
        if (self.retainedInputBytes() > public_request_hint_bytes) {
            var count = std.Io.Writer.Discarding.init(&.{});
            try std.json.Stringify.value(self, .{}, &count.writer);
            if (count.fullCount() > max_request_bytes) return error.SqlProgramLimitExceeded;
            const bytes = try a.alloc(u8, @intCast(count.fullCount()));
            errdefer {
                std.crypto.secureZero(u8, bytes);
                a.free(bytes);
            }
            var writer = std.Io.Writer.fixed(bytes);
            try std.json.Stringify.value(self, .{}, &writer);
            if (writer.end != bytes.len) return error.InvalidManagedReadResult;
            return bytes;
        }
        const bytes = try std.json.Stringify.valueAlloc(a, self, .{});
        if (bytes.len <= max_request_bytes) return bytes;
        std.crypto.secureZero(u8, bytes);
        a.free(bytes);
        return error.SqlProgramLimitExceeded;
    }

    pub fn matches(self: Request, route: birth.PointRoute) bool {
        return std.meta.eql(self.expected, route.range) and std.meta.eql(self.publication, route.publication) and
            std.mem.eql(u8, &self.cohort_digest, &route.cohort_digest);
    }

    pub fn options(self: Request, a: std.mem.Allocator, lower: *[key_limit]u8, upper: *[key_limit]u8) !ColumnTable.RangeOptions {
        const conditions = try a.alloc(ColumnTable.RangeOptions.Condition, self.conditions.len);
        errdefer a.free(conditions);
        for (conditions, self.conditions) |*out, condition| out.* = .{
            .column = condition.column,
            .op = condition.op,
            .collation = condition.collation,
            .value = switch (condition.value) {
                .null => .null,
                .integer => |v| .{ .integer = v },
                .bool => |v| .{ .boolean = v },
                .string => |v| .{ .string = v },
                else => return error.InvalidCatalogMutation,
            },
        };
        return .{
            .lower = if (self.lower) |bound| .{ .key = try bound.key(lower), .inclusive = bound.inclusive } else null,
            .upper = if (self.upper) |bound| .{ .key = try bound.key(upper), .inclusive = bound.inclusive } else null,
            .conditions = conditions,
            .private_columns = self.private_columns,
            .public_columns = self.public_columns,
            .public_primary_keys = self.public_primary_keys,
            .public_candidates = self.public_candidates,
        };
    }
};

pub const Port = struct {
    ptr: *anyopaque,
    read_fn: *const fn (*anyopaque, std.mem.Allocator, Request, Context, Sink) anyerror!void,
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    const Boundary = local.runtime_callback_abi.Boundary(struct { read: @FieldType(Port, "read_fn") });

    fn read(self: Port, a: std.mem.Allocator, request: Request, context: Context, sink: Sink) !void {
        return Boundary.call("read", self.boundary_dispatch, self.read_fn, .{ self.ptr, a, request, context, sink });
    }
};

pub fn execute(port: ?Port, a: std.mem.Allocator, body: []const u8, context: Context, sink: Sink) !void {
    if (body.len == 0 or body.len > max_request_bytes) return error.InvalidCatalogMutation;
    var parsed = record_reader.parseFromSlice(Request, a, body, .{ .allocate = .alloc_always }) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidCatalogMutation,
    };
    defer parsed.deinit();
    defer std.crypto.secureZero(u8, parsed.value.grant);
    try parsed.value.validate();
    try context.ensureActive();
    const owner = port orelse return error.ReadUnavailable;
    try owner.read(a, parsed.value, context, sink);
}

pub const Prefix = struct {
    group: u64,
    incarnation: u128,
    mount_epoch: u64,
    term: u64,
    applied_index: u64,
    /// Durable row-apply receipt in the exact retained primary snapshot.
    /// An empty primary may have no ordered row apply yet.
    primary_position: ?local.storage_db_types.OrderedApplyReceipt,
    token: ?Token = null,
    more: bool = false,
    work: PageWork = .{},
    const wire_len = magic.len + 7 * @sizeOf(u64) + 2 * @sizeOf(u128) + 5 * @sizeOf(u32) + 1;
    pub const complete_wire_len = wire_len + @sizeOf(u32);

    pub fn write(self: Prefix, writer: *std.Io.Writer) !void {
        try self.validate();
        try writer.writeAll(magic);
        try writer.writeInt(u64, self.group, .little);
        try writer.writeInt(u128, self.incarnation, .little);
        try writer.writeInt(u64, self.mount_epoch, .little);
        try writer.writeInt(u64, self.term, .little);
        try writer.writeInt(u64, self.applied_index, .little);
        try writer.writeInt(u64, if (self.primary_position) |position| position.term else 0, .little);
        try writer.writeInt(u64, if (self.primary_position) |position| position.index else 0, .little);
        const token = self.token orelse Token{ .incarnation = 0, .sequence = 0, .slot = 0 };
        try writer.writeInt(u128, token.incarnation, .little);
        try writer.writeInt(u64, token.sequence, .little);
        try writer.writeInt(u32, token.slot, .little);
        try writer.writeByte(@intFromBool(self.more));
        try writer.writeInt(u32, self.work.records_examined, .little);
        try writer.writeInt(u32, self.work.primary_lookups, .little);
        try writer.writeInt(u32, self.work.public_scores, .little);
        try writer.writeInt(u32, self.work.projected_bytes, .little);
    }

    fn decode(bytes: *const [wire_len]u8) !Prefix {
        if (!std.mem.startsWith(u8, bytes, magic)) return error.InvalidManagedReadResult;
        const primary_term = std.mem.readInt(u64, bytes[56..64], .little);
        const primary_index = std.mem.readInt(u64, bytes[64..72], .little);
        const token: Token = .{
            .incarnation = std.mem.readInt(u128, bytes[72..88], .little),
            .sequence = std.mem.readInt(u64, bytes[88..96], .little),
            .slot = std.mem.readInt(u32, bytes[96..100], .little),
        };
        if (bytes[100] > 1 or (token.incarnation == 0 and (token.sequence != 0 or token.slot != 0)))
            return error.InvalidManagedReadResult;
        const proof: Prefix = .{
            .group = std.mem.readInt(u64, bytes[8..16], .little),
            .incarnation = std.mem.readInt(u128, bytes[16..32], .little),
            .mount_epoch = std.mem.readInt(u64, bytes[32..40], .little),
            .term = std.mem.readInt(u64, bytes[40..48], .little),
            .applied_index = std.mem.readInt(u64, bytes[48..56], .little),
            .primary_position = if (primary_term == 0 and primary_index == 0) null else .{ .term = primary_term, .index = primary_index },
            .token = if (token.incarnation != 0) token else null,
            .more = bytes[100] != 0,
            .work = .{
                .records_examined = std.mem.readInt(u32, bytes[101..105], .little),
                .primary_lookups = std.mem.readInt(u32, bytes[105..109], .little),
                .public_scores = std.mem.readInt(u32, bytes[109..113], .little),
                .projected_bytes = std.mem.readInt(u32, bytes[113..117], .little),
            },
        };
        try proof.validate();
        return proof;
    }

    pub fn sameSnapshot(self: Prefix, later: Prefix) bool {
        return self.group == later.group and self.incarnation == later.incarnation and
            self.mount_epoch == later.mount_epoch and self.term == later.term and
            std.meta.eql(self.primary_position, later.primary_position);
    }

    fn validate(self: Prefix) !void {
        if (self.group == 0 or self.incarnation == 0 or self.mount_epoch == 0 or self.term == 0 or self.applied_index == 0)
            return error.InvalidManagedReadResult;
        if (!self.work.valid(PageWork.max_records, PageWork.max_projected_bytes, 0))
            return error.InvalidManagedReadResult;
        if (self.token) |token| {
            if (token.incarnation != self.incarnation or token.sequence == 0 or self.more or !std.meta.eql(self.work, PageWork{}))
                return error.InvalidManagedReadResult;
        }
        if (self.primary_position) |position| {
            if (position.term == 0 or position.index == 0 or position.term > self.term or position.index > self.applied_index)
                return error.InvalidManagedReadResult;
        }
    }
};

pub const Row = struct {
    key: []const u8,
    version: u64,
    json: []const u8,
    private_value: ?[]const u8,

    pub fn write(self: Row, writer: *std.Io.Writer) !void {
        if (self.key.len == 0 or self.key.len > key_limit or self.version == 0 or self.json.len == 0 or self.json.len > field_limit)
            return error.InvalidManagedReadResult;
        const private = self.private_value orelse "";
        if (private.len > field_limit) return error.InvalidManagedReadResult;
        try writer.writeInt(u32, @intCast(row_header_bytes + self.key.len + self.json.len + private.len), .little);
        try writer.writeInt(u16, @intCast(self.key.len), .little);
        try writer.writeInt(u32, @intCast(self.json.len), .little);
        try writer.writeInt(u32, if (self.private_value != null) @intCast(private.len) else absent, .little);
        try writer.writeInt(u64, self.version, .little);
        try writer.writeAll(self.key);
        try writer.writeAll(self.json);
        try writer.writeAll(private);
    }

    fn decode(bytes: []const u8) !Row {
        if (bytes.len < row_header_bytes) return error.InvalidManagedReadResult;
        const key = std.mem.readInt(u16, bytes[0..2], .little);
        const json = std.mem.readInt(u32, bytes[2..6], .little);
        const private = std.mem.readInt(u32, bytes[6..10], .little);
        const version = std.mem.readInt(u64, bytes[10..18], .little);
        if (key == 0 or key > key_limit or version == 0 or json == 0 or json > field_limit or (private != absent and private > field_limit))
            return error.InvalidManagedReadResult;
        const values = bytes[row_header_bytes..];
        if (values.len != @as(usize, key) + json + (if (private == absent) @as(usize, 0) else private))
            return error.InvalidManagedReadResult;
        return .{
            .key = values[0..key],
            .version = version,
            .json = values[key..][0..json],
            .private_value = if (private == absent) null else values[key..][json..],
        };
    }
};

pub fn finish(writer: *std.Io.Writer) !void {
    try writer.writeInt(u32, 0, .little);
}

/// Rows may be retained only by copying them to statement-owned storage.
/// A statement accepts the rows only after the stream's terminal frame.
pub const Consumer = struct {
    ptr: *anyopaque,
    row: *const fn (*anyopaque, Row) anyerror!void,
};

fn outside(key: []const u8, lower: []const u8, lower_inclusive: bool, upper: ?[]const u8, upper_inclusive: bool) bool {
    const lo = std.mem.order(u8, key, lower);
    if (lo == .lt or (lo == .eq and !lower_inclusive)) return true;
    if (upper) |end| {
        const hi = std.mem.order(u8, key, end);
        if (hi == .gt or (hi == .eq and !upper_inclusive)) return true;
    }
    return false;
}

pub const Decoder = struct {
    alloc: std.mem.Allocator,
    consumer: ?Consumer,
    group: u64,
    minimum_index: u64,
    wants_private: bool,
    expects_token: bool = false,
    expected_snapshot: ?Prefix = null,
    row_limit: usize = std.math.maxInt(usize),
    allows_more: bool = false,
    lower: []const u8 = "",
    lower_inclusive: bool = true,
    upper: ?[]const u8 = null,
    upper_inclusive: bool = false,
    shard_start: []const u8 = "",
    shard_end: ?[]const u8 = null,
    prefix: ?Prefix = null,
    complete: bool = false,
    failed: bool = false,
    fixed: [Prefix.wire_len]u8 = undefined,
    fixed_used: usize = 0,
    record_size: usize = 0,
    record: std.ArrayList(u8) = .empty,
    last_key: [key_limit]u8 = undefined,
    last_len: usize = 0,

    pub fn deinit(self: *Decoder) void {
        std.crypto.secureZero(u8, self.record.items);
        self.record.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn write(self: *Decoder, input: []const u8) !void {
        if (self.failed) return error.InvalidManagedReadResult;
        errdefer self.failed = true;
        var bytes = input;
        while (bytes.len > 0) {
            if (self.complete) return error.InvalidManagedReadResult;
            if (self.record_size != 0) {
                const step = @min(bytes.len, self.record_size - self.record.items.len);
                if (self.record.items.len == 0 and step == self.record_size) {
                    try self.emit(bytes[0..step]);
                    self.record_size = 0;
                } else {
                    // Grow only before copying plaintext into this record.
                    if (self.record.items.len == 0) try self.record.ensureTotalCapacityPrecise(self.alloc, self.record_size);
                    self.record.appendSliceAssumeCapacity(bytes[0..step]);
                    if (self.record.items.len == self.record_size) {
                        try self.emit(self.record.items);
                        std.crypto.secureZero(u8, self.record.items);
                        self.record.clearRetainingCapacity();
                        self.record_size = 0;
                    }
                }
                bytes = bytes[step..];
                continue;
            }
            const len = if (self.prefix == null) Prefix.wire_len else 4;
            const n = @min(bytes.len, len - self.fixed_used);
            @memcpy(self.fixed[self.fixed_used..][0..n], bytes[0..n]);
            bytes = bytes[n..];
            self.fixed_used += n;
            if (self.fixed_used != len) continue;
            self.fixed_used = 0;
            if (self.prefix == null) {
                const prefix = try Prefix.decode(&self.fixed);
                if (prefix.group != self.group or prefix.applied_index < self.minimum_index or
                    (prefix.token != null) != self.expects_token or (prefix.more and !self.allows_more) or
                    (self.expected_snapshot != null and !self.expected_snapshot.?.sameSnapshot(prefix)))
                    return error.InvalidManagedReadResult;
                self.prefix = prefix;
            } else {
                const size = std.mem.readInt(u32, self.fixed[0..4], .little);
                if (size == 0) {
                    self.complete = true;
                } else {
                    if (self.consumer == null or size < row_header_bytes or size > max_record_size) return error.InvalidManagedReadResult;
                    self.record_size = size;
                }
            }
        }
    }

    fn emit(self: *Decoder, bytes: []const u8) !void {
        const row = try Row.decode(bytes);
        if (row.key[0] == 0 or (row.private_value != null) != self.wants_private or
            (self.last_len != 0 and std.mem.order(u8, row.key, self.last_key[0..self.last_len]) != .gt) or
            outside(row.key, self.lower, self.lower_inclusive, self.upper, self.upper_inclusive) or
            outside(row.key, self.shard_start, true, self.shard_end, false)) return error.InvalidManagedReadResult;
        const consumer = self.consumer orelse return error.InvalidManagedReadResult;
        if (self.row_limit == 0) return error.InvalidManagedReadResult;
        self.row_limit -= 1;
        try consumer.row(consumer.ptr, row);
        self.last_len = row.key.len;
        @memcpy(self.last_key[0..self.last_len], row.key);
    }

    pub fn result(self: *const Decoder) !Prefix {
        if (self.failed) return error.InvalidManagedReadResult;
        if (!self.complete) return error.UpstreamResponseTruncated;
        return self.prefix orelse error.InvalidManagedReadResult;
    }
};

const http = @import("../raft/transport/http_common.zig");
const auth = @import("internal_service_auth.zig");
const time = @import("antfly_platform").time;

const VoterHints = @import("managed_voter_hints.zig").VoterHints;

pub const Client = struct {
    voters: ?*VoterHints = null,
    executor: http.RequestExecutor,
    secret: []const u8,
    issuer: []const u8,

    /// Use a fresh quorum read. Raft progress can include non-row entries,
    /// so only the mount identity and the pinned primary receipt must match.
    pub fn confirm(self: Client, a: std.mem.Allocator, plan: birth.RangePlan, shard_index: usize, request: Request, captured: Prefix, context: Context) !void {
        try captured.validate();
        if (captured.group != request.expected.group_id) return error.InvalidManagedReadResult;
        var observation = request;
        observation.snapshot_only = true;
        observation.conditions = &.{};
        observation.minimum_index = @max(request.minimum_index, captured.applied_index);
        const later = try self.fetch(a, plan, shard_index, observation, Prefix.complete_wire_len, null, context);
        if (!captured.sameSnapshot(later)) return error.SqlStatementSnapshotRequired;
    }

    /// The consumer owns provisional rows until fetch returns a complete proof.
    pub fn fetch(self: Client, a: std.mem.Allocator, plan: birth.RangePlan, shard_index: usize, request: Request, max_bytes: usize, consumer: ?Consumer, context: Context) !Prefix {
        if (request.retained != null) return error.InvalidCatalogMutation;
        return (try self.exchange(a, plan, shard_index, request, max_bytes, consumer, null, context)).proof;
    }

    pub const Capture = struct { endpoint: u32, proof: Prefix };

    pub fn exchange(self: Client, a: std.mem.Allocator, plan: birth.RangePlan, shard_index: usize, request: Request, max_bytes: usize, consumer: ?Consumer, captured: ?Capture, context: Context) !Capture {
        try request.validate();
        const mode: enum { scan, proof, open, page, close } = if (request.retained) |op| switch (op) {
            .open => .open,
            .page => .page,
            .close => .close,
        } else if (request.snapshot_only) .proof else .scan;
        if (shard_index >= plan.shards.len or max_bytes < Prefix.complete_wire_len or
            (consumer != null) != (mode == .scan or mode == .page) or
            (captured != null) != (mode == .page or mode == .close)) return error.InvalidCatalogMutation;
        const shard = plan.shards[shard_index];
        if (!std.meta.eql(request.expected, shard.range) or
            !std.meta.eql(request.publication, plan.publication) or
            !std.mem.eql(u8, &request.cohort_digest, &shard.cohort_digest)) return error.CatalogGenerationChanged;
        for (shard.replicas) |index| {
            if (index >= plan.endpoints.len) return error.InvalidCatalogMutation;
        }
        var lower: [key_limit]u8 = undefined;
        var upper: [key_limit]u8 = undefined;
        const body = try request.encodeAlloc(a);
        defer {
            std.crypto.secureZero(u8, body);
            a.free(body);
        }
        // Hints only order fresh probes. A retained token belongs to one
        // physical owner, including while a new leader takes over.
        var probes = Probes.init(shard, self.voters, captured);
        while (probes.next()) |probe| {
            const index = probe.endpoint;
            try context.ensureActive();
            const endpoint = plan.endpoints[index].data_url orelse continue;
            if (!@import("../metadata/managed_replica_cohort.zig").Candidate.validUrl(endpoint)) return error.InvalidCatalogMutation;
            const uri = try std.fmt.allocPrint(a, "{s}{s}", .{ std.mem.trimEnd(u8, endpoint, "/"), path });
            defer a.free(uri);
            const now = self.executor.realtimeNs() orelse time.realtimeNs();
            const token = try auth.tokenAlloc(a, .{ .secret = self.secret, .issuer = self.issuer }, @intCast(@divFloor(now, std.time.ns_per_s)));
            defer {
                std.crypto.secureZero(u8, token);
                a.free(token);
            }
            var receiver: Receiver = .{
                .context = context,
                .remaining = max_bytes,
                .decoder = .{
                    .alloc = a,
                    .consumer = consumer,
                    .group = shard.range.group_id,
                    .minimum_index = request.minimum_index,
                    .wants_private = request.private_columns.len != 0,
                    .expects_token = mode == .open,
                    .expected_snapshot = if (captured) |pinned| pinned.proof else null,
                    .allows_more = mode == .page,
                    .row_limit = if (mode == .page) request.retained.?.page.rows else std.math.maxInt(usize),
                    .lower = if (request.lower) |bound| try bound.key(&lower) else "",
                    .lower_inclusive = if (request.lower) |bound| bound.inclusive else true,
                    .upper = if (request.upper) |bound| try bound.key(&upper) else null,
                    .upper_inclusive = if (request.upper) |bound| bound.inclusive else false,
                    .shard_start = shard.start,
                    .shard_end = shard.end,
                },
            };
            defer receiver.decoder.deinit();
            const remaining_ms = @min(timeout_ms, (try context.remainingTimeoutMs()) orelse timeout_ms);
            const attempt_ms = try probes.attemptTimeoutMs(plan.endpoints, remaining_ms);
            var cancellation = http.RequestCancellation.fromToken(context.cancellation);
            if (attempt_ms < remaining_ms) {
                receiver.window = .{ .deadline_ns = time.monotonicNs() +| @as(u64, attempt_ms) * std.time.ns_per_ms };
                cancellation.borrowed_context = &receiver.window.?;
                cancellation.borrowed_is_cancelled = AdmissionWindow.poll;
            }
            const streamed = self.executor.executeStream(a, .{
                .method = .POST,
                .uri = uri,
                .content_type = "application/json",
                .headers = &.{.{ .name = auth.header_name, .value = token }},
                .body = body,
                .timeout_ms = remaining_ms,
                .max_response_bytes = max_bytes,
                .cancellation = &cancellation,
            }, .{ .ptr = &receiver, .vtable = &.{ .start = Receiver.start, .write_all = Receiver.write, .flush = Receiver.flush } });
            // A transport error or simultaneous cancellation cannot turn
            // a received denial into an invitation to try another voter.
            if (receiver.failure) |err| if (local.api_query_response.permissionFailure(err)) return err;
            if (streamed) |_| {} else |err| {
                if (local.api_query_response.permissionFailure(err)) return err;
                if (err == error.QueryCanceled) return err;
                if (err == error.Canceled or err == error.Cancelled) {
                    // Never reinterpret a caller cancellation as an expired
                    // probe, even when both signals arrive in the same tick.
                    try context.ensureActive();
                    if (receiver.status == null and receiver.window != null and receiver.window.?.state.load(.acquire) == .expired) continue;
                    return err;
                }
            }
            try context.ensureActive();
            if (receiver.failure) |err| {
                if (receiver.status == 503 and err == error.ReadUnavailable) continue;
                return err;
            }
            const consumed = streamed catch |err| switch (err) {
                error.Timeout, error.DeadlineExceeded => {
                    // Only a shorter local probe can expire before the caller.
                    // Once headers arrive even a partial stream is terminal.
                    if (attempt_ms < remaining_ms and receiver.status == null) continue;
                    return err;
                },
                error.ConnectionRefused, error.ConnectionResetByPeer, error.ConnectionTimedOut, error.UpstreamResponseTruncated => {
                    if (receiver.status == null) continue;
                    return err;
                },
                else => return err,
            };
            if (consumed != true) return error.UnsupportedOperation;
            const proof = try receiver.decoder.result();
            if (mode == .page) {
                const requested = request.retained.?.page;
                const delivered = requested.rows - receiver.decoder.row_limit;
                if (!proof.work.valid(requested.records, PageWork.max_projected_bytes, delivered))
                    return error.InvalidManagedReadResult;
            } else if (!std.meta.eql(proof.work, PageWork{})) return error.InvalidManagedReadResult;
            if (captured == null) {
                if (self.voters) |voters| voters.remember(shard, probe.ordinal);
            }
            return .{ .endpoint = index, .proof = proof };
        }
        return error.ReadUnavailable;
    }
};

const Probes = struct {
    replicas: []const u32,
    ordinal: usize,
    remaining: usize,

    const Probe = struct { endpoint: u32, ordinal: usize };

    fn init(shard: birth.RangePlan.Shard, voters: ?*VoterHints, captured: ?Client.Capture) Probes {
        if (captured) |pinned| {
            const ordinal = std.mem.indexOfScalar(u32, shard.replicas, pinned.endpoint);
            return .{ .replicas = shard.replicas, .ordinal = ordinal orelse 0, .remaining = @intFromBool(ordinal != null) };
        }
        return .{
            .replicas = shard.replicas,
            .ordinal = if (voters) |cache| cache.first(shard) else 0,
            .remaining = shard.replicas.len,
        };
    }

    fn next(self: *Probes) ?Probe {
        if (self.remaining == 0) return null;
        self.remaining -= 1;
        const i = self.ordinal;
        self.ordinal = if (i + 1 == self.replicas.len) 0 else i + 1;
        return .{ .endpoint = self.replicas[i], .ordinal = i };
    }

    fn attemptTimeoutMs(self: Probes, endpoints: []const birth.RangePlan.Endpoint, remaining_ms: u32) !u32 {
        // Look ahead without moving the probe order. A pinned cursor has
        // no successors, and an unaddressable replica offers no fallback.
        if (remaining_ms <= 1) return remaining_ms;
        var pending = self;
        while (pending.next()) |probe| {
            if (endpoints[probe.endpoint].data_url == null) continue;
            const budget = try point_ops.ReadBudget.init(remaining_ms, false);
            return @min(remaining_ms / 2, budget.response_ms);
        }
        return remaining_ms;
    }
};

test "managed relational range stream hints never move an owned read" {
    const t = std.testing;
    var voters: VoterHints = .{};
    var shard: birth.RangePlan.Shard = undefined;
    shard.range.metadata_incarnation = @splat(1);
    shard.range.group_id = 31;
    shard.cohort_digest = @splat(2);
    shard.replicas = &.{ 5, 0, 3 };
    var start = Probes.init(shard, &voters, null);
    try t.expectEqual(5, start.next().?.endpoint);
    voters.remember(shard, 2);
    var shifted = Probes.init(shard, &voters, null);
    for ([_]u32{ 3, 5, 0 }) |idx| try t.expectEqual(idx, shifted.next().?.endpoint);
    try t.expect(shifted.next() == null);
    var owner = Probes.init(shard, &voters, .{ .endpoint = 0, .proof = undefined });
    try t.expectEqual(0, owner.next().?.endpoint);
    try t.expect(owner.next() == null);
    shard.cohort_digest[0] ^= 1;
    var rejoined = Probes.init(shard, &voters, null);
    try t.expectEqual(5, rejoined.next().?.endpoint);
    shard.replicas = &.{ 5, 3 };
    var missing = Probes.init(shard, &voters, .{ .endpoint = 0, .proof = undefined });
    try t.expect(missing.next() == null);
}

test "managed relational range stream reserves time only for addressable alternates" {
    const t = std.testing;
    const endpoints = [_]birth.RangePlan.Endpoint{
        .{ .identity = undefined, .data_url = "https://first.invalid" },
        .{ .identity = undefined, .data_url = null },
        .{ .identity = undefined, .data_url = "https://last.invalid" },
        .{ .identity = undefined, .data_url = null },
    };
    var probes: Probes = .{ .replicas = &.{ 0, 1, 2, 3 }, .ordinal = 0, .remaining = 4 };
    try t.expectEqual(0, probes.next().?.endpoint);
    try t.expectEqual(1, try probes.attemptTimeoutMs(&endpoints, 1));
    try t.expectEqual(375, try probes.attemptTimeoutMs(&endpoints, 750));
    try t.expectEqual(1, probes.next().?.endpoint);
    try t.expectEqual(2, probes.next().?.endpoint);
    try t.expectEqual(750, try probes.attemptTimeoutMs(&endpoints, 750));
}

fn rangeTestRequest(group: u64) Request {
    return .{
        .lookup = .{ .target = .{ .table = "managed" }, .key_hex = "01", .require_serving = true },
        .expected = .{ .metadata_incarnation = "01010101010101010101010101010101".*, .metadata_group_id = 1, .group_id = group, .namespace = .{ .table_id = 9, .shard_id = group, .range_id = group } },
        .publication = .{ .table_id = 9, .policy_id = @splat(1), .catalog_epoch = 2, .ranges = 1, .copies = 2, .installation = @splat(2) },
        .cohort_digest = @splat(7),
        .grant = @constCast("grant"),
        .retained = .open,
    };
}

test "managed relational range stream budgets predicate bytes and the complete encoded open" {
    const t = std.testing;
    const a = t.allocator;
    const raw = try a.alloc(u8, max_request_bytes);
    defer a.free(raw);
    @memset(raw, 'x');

    // The compiled owner must accept a value wider than 256 KiB without
    // granting an independent 2 MiB allocation to each public predicate.
    var budget: ColumnTable.RangeOptions.PredicateBudget = .{};
    const width = 384 * 1024;
    try t.expect(budget.charge(10, 1, width));
    const remainder = budget.remaining;
    try t.expect(!budget.charge(1, 0, remainder));
    try t.expect(!budget.charge(std.math.maxInt(u64), 1, 0));
    try t.expect(budget.charge(1, 0, remainder - 1));
    try t.expectEqual(0, budget.remaining);

    var request = rangeTestRequest(33);
    var conditions = [_]Request.Condition{.{ .column = "public_ref", .op = .eq, .value = .{ .string = raw[0..width] } }};
    request.conditions = &conditions;
    const base = request.retainedInputBytes();
    conditions[0].collation = "C";
    try t.expectEqual(base + 1, request.retainedInputBytes());
    const wide = try request.encodeAlloc(a);
    defer a.free(wide);
    const framing = wide.len - width;
    try t.expect(framing > 0 and framing < public_request_hint_bytes);
    conditions[0].value = .{ .string = raw[0 .. max_request_bytes - framing] };
    const exact = try request.encodeAlloc(a);
    defer a.free(exact);
    try t.expectEqual(max_request_bytes, exact.len);

    // Even one extra byte of the grant must fail before allocation.
    request.grant = @constCast("grant!");
    try t.expectError(error.SqlProgramLimitExceeded, request.encodeAlloc(t.failing_allocator));
    @memset(raw[0..width], 1);
    conditions[0].value = .{ .string = raw[0..width] };
    try t.expectError(error.SqlProgramLimitExceeded, request.encodeAlloc(t.failing_allocator));
}

test "managed relational range stream retries only fresh unstarted probes under caller control" {
    const t = std.testing;
    const a = t.allocator;
    const group: u64 = 33;
    const proof: Prefix = .{
        .group = group,
        .incarnation = 2,
        .mount_epoch = 4,
        .term = 1,
        .applied_index = 3,
        .primary_position = null,
        .token = .{ .incarnation = 2, .sequence = 1, .slot = 0 },
    };
    const Fixture = struct {
        failure: anyerror = error.Timeout,
        status: ?u16 = null,
        cancel: bool = false,
        expire_before_headers: bool = false,
        check_after_headers: bool = false,
        bounded: [2]bool = @splat(false),
        stopped: std.atomic.Value(bool) = .init(false),
        calls: usize = 0,
        budgets: [2]u32 = @splat(0),
        last_owner: bool = false,

        fn stream(ptr: *anyopaque, alloc: std.mem.Allocator, req: http.HttpRequest, sink: http.StreamWriter) !bool {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.calls == self.budgets.len) return error.TestUnexpectedResult;
            self.budgets[self.calls] = req.timeout_ms orelse return error.TestUnexpectedResult;
            const cancellation = req.cancellation orelse return error.TestUnexpectedResult;
            self.bounded[self.calls] = cancellation.borrowed_is_cancelled != null;
            self.calls += 1;
            self.last_owner = std.mem.startsWith(u8, req.uri, "https://last.invalid/");
            if (self.calls == 1) {
                if (self.expire_before_headers) {
                    const window: *AdmissionWindow = @ptrCast(@alignCast(@constCast(cancellation.borrowed_context.?)));
                    window.deadline_ns = 0;
                    try t.expect(cancellation.isCancelled());
                }
                if (self.cancel) self.stopped.store(true, .release);
                if (self.status) |status| {
                    try sink.start(alloc, .{ .status = status, .content_type = content_type });
                    if (self.check_after_headers) {
                        const window: *AdmissionWindow = @ptrCast(@alignCast(@constCast(cancellation.borrowed_context.?)));
                        window.deadline_ns = 0;
                        // Backpressure or decryption can outlive the voter
                        // probe. The caller still owns cancellation.
                        try t.expect(!cancellation.isCancelled());
                        self.stopped.store(true, .release);
                        try t.expect(cancellation.isCancelled());
                        return error.Canceled;
                    }
                    try sink.writeAll(magic);
                }
                return self.failure;
            }
            try sink.start(alloc, .{ .status = 200, .content_type = content_type });
            var bytes: [Prefix.complete_wire_len]u8 = undefined;
            var output = std.Io.Writer.fixed(&bytes);
            try proof.write(&output);
            try finish(&output);
            try sink.writeAll(&bytes);
            return true;
        }

        fn unexpectedRow(_: *anyopaque, _: Row) !void {
            return error.TestUnexpectedResult;
        }
    };
    const request = rangeTestRequest(group);
    var plan: birth.RangePlan = undefined;
    plan.publication = request.publication;
    plan.shards = &.{.{ .ordinal = 0, .range = request.expected, .cohort_digest = request.cohort_digest, .start = "", .end = null, .replicas = &.{ 0, 1 } }};
    plan.endpoints = &.{
        .{ .identity = undefined, .data_url = "https://first.invalid" },
        .{ .identity = undefined, .data_url = "https://last.invalid" },
    };
    var fixture: Fixture = .{};
    const client: Client = .{
        .executor = .{ .ptr = &fixture, .vtable = &.{ .execute = undefined, .execute_stream = Fixture.stream } },
        .secret = "0123456789abcdef0123456789abcdef",
        .issuer = "managed-tests",
    };
    const context: Context = .{ .cancellation = local.api_operation.CancellationToken.fromAtomic(&fixture.stopped) };
    const limit = Prefix.complete_wire_len;
    try t.expectError(error.DeadlineExceeded, client.exchange(a, plan, 0, request, limit, null, null, .{ .deadline_ns = 0 }));
    try t.expectEqual(0, fixture.calls);
    for ([_]Fixture{ .{}, .{ .failure = error.DeadlineExceeded }, .{ .status = 503 }, .{ .failure = error.Cancelled, .expire_before_headers = true } }) |initial| {
        fixture = initial;
        const capture = try client.exchange(a, plan, 0, request, limit, null, null, context);
        try t.expectEqual(1, capture.endpoint);
        try t.expectEqual(proof, capture.proof);
        try t.expectEqual(2, fixture.calls);
        try t.expect(fixture.last_owner);
        try t.expectEqual([2]bool{ true, false }, fixture.bounded);
        try t.expectEqual(timeout_ms, fixture.budgets[0]);
        try t.expectEqual(timeout_ms, fixture.budgets[1]);
    }
    for ([_]struct { initial: Fixture, expected: anyerror }{
        .{ .initial = .{ .status = 200 }, .expected = error.Timeout },
        .{ .initial = .{ .status = 200, .check_after_headers = true }, .expected = error.Canceled },
        .{ .initial = .{ .cancel = true, .expire_before_headers = true, .failure = error.Cancelled }, .expected = error.Canceled },
        .{ .initial = .{ .status = 403, .expire_before_headers = true }, .expected = error.Forbidden },
        .{ .initial = .{ .status = 504 }, .expected = error.Timeout },
        .{ .initial = .{ .cancel = true }, .expected = error.Canceled },
        .{ .initial = .{ .status = 403, .cancel = true }, .expected = error.Forbidden },
        .{ .initial = .{ .status = 401 }, .expected = error.Forbidden },
        .{ .initial = .{ .status = 413 }, .expected = error.SqlProgramLimitExceeded },
        .{ .initial = .{ .failure = error.Unauthorized, .cancel = true }, .expected = error.Unauthorized },
        .{ .initial = .{ .failure = error.QueryCanceled }, .expected = error.QueryCanceled },
        .{ .initial = .{ .failure = error.Cancelled }, .expected = error.Cancelled },
    }) |case| {
        fixture = case.initial;
        try t.expectError(case.expected, client.exchange(a, plan, 0, request, limit, null, null, context));
        try t.expectEqual(1, fixture.calls);
    }
    for ([_]Request.Retained{
        .{ .page = .{ .token = proof.token.?, .sequence = 0, .rows = 1, .records = 1 } },
        .{ .close = proof.token.? },
    }) |operation| {
        fixture = .{};
        var pinned = request;
        pinned.retained = operation;
        const consumer: ?Consumer = if (operation == .page) .{ .ptr = &fixture, .row = Fixture.unexpectedRow } else null;
        try t.expectError(error.Timeout, client.exchange(a, plan, 0, pinned, limit, consumer, .{ .endpoint = 1, .proof = proof }, context));
        try t.expectEqual(1, fixture.calls);
        try t.expect(fixture.last_owner);
        try t.expectEqual(timeout_ms, fixture.budgets[0]);
        try t.expect(!fixture.bounded[0]);
    }
}

/// Only waiting for a fresh voter has a short budget. The HTTP transport
/// also owns the response body and downstream backpressure. Keep its full
/// request timeout and disarm this probe as soon as headers arrive. The
/// watchdog may race with start(), but executeStream joins it on return.
const AdmissionWindow = struct {
    const State = enum(u8) { waiting, streaming, expired };
    deadline_ns: u64,
    state: std.atomic.Value(State) = .init(.waiting),

    fn poll(raw: *const anyopaque) bool {
        const self: *@This() = @ptrCast(@alignCast(@constCast(raw)));
        switch (self.state.load(.acquire)) {
            .streaming => return false,
            .expired => return true,
            .waiting => {},
        }
        if (time.monotonicNs() < self.deadline_ns) return false;
        const previous = self.state.cmpxchgStrong(.waiting, .expired, .acq_rel, .acquire);
        return previous != .streaming;
    }

    fn start(self: *@This()) bool {
        return self.state.cmpxchgStrong(.waiting, .streaming, .acq_rel, .acquire) == null;
    }
};

const Receiver = struct {
    context: Context,
    window: ?AdmissionWindow = null,
    remaining: usize,
    decoder: Decoder,
    status: ?u16 = null,
    failure: ?anyerror = null,

    fn start(ptr: *anyopaque, _: std.mem.Allocator, response: http.StreamingResponse) !void {
        const self: *Receiver = @ptrCast(@alignCast(ptr));
        if (self.status != null) return self.fail(error.InvalidManagedReadResult);
        self.status = response.status;
        const admitted = if (self.window) |*window| window.start() else true;
        switch (response.status) {
            200 => {
                if (!admitted) return self.fail(error.Timeout);
                if (!std.mem.eql(u8, response.content_type orelse "", content_type))
                    return self.fail(error.InvalidManagedReadResult);
            },
            401, 403 => return self.fail(error.Forbidden),
            413 => return self.fail(error.SqlProgramLimitExceeded),
            409 => return self.fail(if (self.decoder.expected_snapshot != null) error.RetainedReadRestartRequired else error.CatalogGenerationChanged),
            503 => return self.fail(error.ReadUnavailable),
            504 => return self.fail(error.Timeout),
            else => return self.fail(error.InvalidManagedReadResult),
        }
    }

    fn write(ptr: *anyopaque, bytes: []const u8) !void {
        const self: *Receiver = @ptrCast(@alignCast(ptr));
        if (self.failure) |err| return err;
        if (self.status != 200) return self.fail(error.InvalidManagedReadResult);
        self.context.ensureActive() catch |err| return self.fail(err);
        if (bytes.len > self.remaining) return self.fail(error.InvalidManagedReadResult);
        self.remaining -= bytes.len;
        self.decoder.write(bytes) catch |err| return self.fail(err);
    }

    fn flush(_: *anyopaque) !void {}

    fn fail(self: *Receiver, err: anyerror) anyerror {
        self.failure = err;
        return err;
    }
};

test "managed relational range stream charges ranked keys until a revoked borrow is released" {
    const t = std.testing;
    const accounting = local.storage_resource_manager;
    const owner = @import("../storage/retained_read_registry.zig");
    const Held = struct {
        reservation: accounting.Reservation,
        fn release(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.reservation.release();
        }
    };
    const ranking: Request.Candidates = .{ .column = "visits", .count = 64, .descending = true };
    const bytes = ColumnTable.RangeOptions.selectionBytes(&.{}, ranking);
    try t.expect(bytes > 64 * 1024);
    try t.expectEqual(@as(usize, 2 * @sizeOf([]const u8) + 5), ColumnTable.RangeOptions.selectionBytes(&.{ "aa", "bbb" }, null));
    var budgets = accounting.Options.defaultBudgets();
    const slice = accounting.Slice.sql_execution_working_set;
    budgets[@backingInt(slice)] = .{ .soft_limit_bytes = bytes, .hard_limit_bytes = bytes };
    var manager = accounting.ResourceManager.init(.{ .budgets = budgets });
    defer manager.deinit(t.allocator);
    var registry = try owner.Registry.init(t.allocator, t.io, 5, 2, 2, 100);
    defer registry.deinit();
    var held = Held{ .reservation = try manager.reserve(slice, bytes) };
    defer held.reservation.release();
    const scope = owner.Scope{ .principal = @splat(7), .authorization_revision = 1, .table_id = 2, .group_id = 3, .topology_revision = 4, .schema_version = 5 };
    const token = try registry.insert(scope, 0, 1, 100, .{ .ptr = &held, .kind = .cursor, .close = Held.release });
    var borrow = try registry.borrow(token, scope, .cursor, 2);
    defer borrow.deinit();
    try registry.close(token, scope);
    try t.expectError(error.RetainedReadExpired, borrow.validate(3));
    try t.expectError(error.ResourceBudgetExceeded, manager.reserve(slice, 1));
    borrow.deinit();
    var next = try manager.reserve(slice, bytes);
    defer next.release();
}

test "managed relational range stream requires an ordered complete binary response" {
    const a = std.testing.allocator;
    const Observe = struct {
        count: usize = 0,

        fn row(ptr: *anyopaque, value: Row) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            try std.testing.expectEqualStrings(if (self.count == 0) "k" else "y", value.key);
            try std.testing.expectEqual(@as(u64, if (self.count == 0) 0x8000_0000_0000_000a else 0x8000_0000_0000_0008), value.version);
            try std.testing.expectEqualStrings("{}", value.json);
            try std.testing.expectEqualSlices(u8, if (self.count == 0) "\x00\xff" else "", value.private_value.?);
            self.count += 1;
        }
    };
    var output: std.Io.Writer.Allocating = .init(a);
    defer output.deinit();
    const proof: Prefix = .{
        .group = 10,
        .incarnation = 0x1234_5678_9abc_def0_0000_0000_0000_0001,
        .mount_epoch = 4,
        .term = 2,
        .applied_index = 12,
        .primary_position = .{ .term = 1, .index = 10 },
    };
    var invalid = proof;
    invalid.primary_position.?.index = 13;
    try std.testing.expectError(error.InvalidManagedReadResult, invalid.write(&output.writer));
    var scored = proof;
    scored.work = .{ .records_examined = 1024, .public_scores = 300, .projected_bytes = 3800 };
    scored.more = true;
    try scored.write(&output.writer);
    try std.testing.expectEqual(scored, try Prefix.decode(output.written()[0..Prefix.wire_len]));
    try std.testing.expect(proof.sameSnapshot(scored));
    scored.work.primary_lookups = 1025;
    try std.testing.expectError(error.InvalidManagedReadResult, scored.write(&output.writer));
    output.writer.end = 0;
    try proof.write(&output.writer);
    try (Row{ .key = "k", .version = 0x8000_0000_0000_000a, .json = "{}", .private_value = "\x00\xff" }).write(&output.writer);
    try (Row{ .key = "y", .version = 0x8000_0000_0000_0008, .json = "{}", .private_value = "" }).write(&output.writer);
    const before_terminal = output.written().len;
    try finish(&output.writer);
    var observed: Observe = .{};
    var decoder: Decoder = .{
        .alloc = a,
        .consumer = .{ .ptr = &observed, .row = Observe.row },
        .group = proof.group,
        .minimum_index = proof.applied_index,
        .wants_private = true,
        .shard_start = "j",
        .shard_end = "z",
        .lower = "k",
        .upper = "y",
        .upper_inclusive = true,
    };
    defer decoder.deinit();
    for (output.written()[0..before_terminal]) |byte| try decoder.write(&.{byte});
    try std.testing.expectEqual(@as(usize, 2), observed.count);
    try std.testing.expectError(error.UpstreamResponseTruncated, decoder.result());
    try decoder.write(output.written()[before_terminal..]);
    try std.testing.expectEqual(proof, try decoder.result());
    try std.testing.expectError(error.InvalidManagedReadResult, decoder.write("unexpected trailing bytes"));
    try std.testing.expectError(error.InvalidManagedReadResult, decoder.result());

    var proof_only: Decoder = .{
        .alloc = a,
        .consumer = null,
        .group = proof.group,
        .minimum_index = proof.applied_index,
        .wants_private = true,
    };
    defer proof_only.deinit();
    try std.testing.expectError(error.InvalidManagedReadResult, proof_only.write(output.written()[0 .. Prefix.wire_len + 4]));
    try std.testing.expectEqual(@as(usize, 0), proof_only.record.capacity);
}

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

//! Synchronous query output delivery into the shared unpublished owner lane.
//! The coordinator holds the unique request-owned capture until this returns.
//! Recovery may inspect/seal recorded output, but must never reopen its query.
const std = @import("std");
const local = @import("antfly_local_sources");
const contract = local.storage_db_relational_population_contract;
const staging = local.storage_db_restore_staging_contract;
const catalog = local.sql_catalog;
const owners = @import("../../restore_owner.zig");
const operation = local.api_operation;

pub const Destination = struct {
    port: owners.Port,
    table: []const u8,
    group: u64,
    native_execution: ?local.common_topology_records.RelationPersistence.Descriptor = null,
    scope: staging.Scope,
    range: local.storage_byte_range.ByteRange = .{ .start = "", .end = "" },
    fn execute(self: @This(), a: std.mem.Allocator, request: owners.Request, context: operation.RequestContext) !owners.Response {
        var captured = request;
        captured.native_execution = self.native_execution;
        return self.port.execute(a, self.table, self.group, captured, context);
    }
};
/// A synchronous producer owns its read completion before any destination seal.
/// This decorator retains only request-owned callbacks; workers never receive it.
/// Deferred TEMP and refresh producers use the same finish barrier as eager ones.
pub const SourceCompletion = struct {
    owner: *anyopaque,
    complete: *const fn (*anyopaque) anyerror!void,
    source: ?catalog.PopulationSource = null,
    preparation: ?catalog.PopulationPreparation = null,
    completed: bool = false,

    pub fn bind(self: *@This(), input: @FieldType(catalog.Ddl, "populate")) !@FieldType(catalog.Ddl, "populate") {
        var out = input;
        if (input.source) |source| {
            if (input.preparation != null) return error.InvalidSqlBackendResponse;
            out.source = self.wrap(source);
        } else {
            self.preparation = input.preparation orelse return error.InvalidSqlBackendResponse;
            out.preparation = .{ .ptr = self, .prepare = prepare, .release = release };
        }
        return out;
    }
    fn wrap(self: *@This(), source: catalog.PopulationSource) catalog.PopulationSource {
        self.source = source;
        var out = source;
        out.ptr = self;
        out.next = next;
        out.finish = finish;
        return out;
    }
    fn prepare(raw: *anyopaque, a: std.mem.Allocator, intent: local.sql_ast.RelationPopulation) !catalog.PopulationSource {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (self.source != null or self.completed) return error.InvalidSqlBackendResponse;
        const factory = self.preparation orelse return error.InvalidSqlBackendResponse;
        return self.wrap(try factory.prepare(factory.ptr, a, intent));
    }
    fn release(raw: *anyopaque) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (self.preparation) |factory| factory.release(factory.ptr);
        self.preparation = null;
        self.source = null;
    }
    fn next(raw: *anyopaque, count: u32) !?[]const contract.Row {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (self.completed) return error.SourceSnapshotIncomplete;
        const source = self.source orelse return error.InvalidSqlBackendResponse;
        return source.next(source.ptr, count);
    }
    fn finish(raw: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (self.completed) return;
        const source = self.source orelse return error.InvalidSqlBackendResponse;
        // Original finish must close iterator/read leases before COMMIT. An
        // unknown completion keeps its exact existing reconciliation custody;
        // it never authorizes target seal or another producer evaluation.
        try source.finish(source.ptr);
        try self.complete(self.owner);
        self.completed = true;
    }
};

pub const Stats = struct { source_rows: u64 = 0, page_requests: u64 = 0, buffer_peak_bytes: usize = 0, seals_started: bool = false };
pub const Options = struct {
    buffer_bytes: usize = 8 * 1024 * 1024,
    stats: ?*Stats = null,
    readiness_io: ?std.Io = null,
};

/// Only the live producer holds the immutable request, including the exact
/// borrowed page. Keep it alive while resolving a lost owner reply. A new
/// worker cannot reconstruct that page by evaluating the source again.
const Delivery = struct {
    alloc: std.mem.Allocator,
    context: operation.RequestContext,
    io: ?std.Io,

    fn waitReady(self: Delivery, destination: Destination, failure: anyerror, attempts: *u8) !void {
        const io = self.io orelse return failure;
        switch (failure) {
            error.GroupLeaderUnavailable, error.RestoreValidationPending, error.StorageBusy, error.NotFound => {},
            error.SqlRelationRecoveryIncomplete => if (destination.native_execution == null) return failure,
            else => return failure,
        }
        // Private placements can still be electing their initial leader.
        // The original producer and its borrowed page stay live until the
        // request expires. Only callers without a deadline need a count cap.
        const remaining = try self.context.remainingTimeoutMs();
        if (remaining == null and attempts.* >= 24) return failure;
        const delay_ms = @as(u32, 10) << @intCast(@min(attempts.*, 4));
        attempts.* +|= 1;
        try io.sleep(.fromMilliseconds(@min(delay_ms, remaining orelse delay_ms)), .awake);
    }

    fn observe(self: Delivery, destination: Destination, attempts: *u8) !owners.Response {
        while (true) {
            try self.context.ensureActive();
            return destination.execute(self.alloc, .{ .scope = destination.scope, .action = .status }, self.context) catch |err| {
                try self.waitReady(destination, err, attempts);
                continue;
            };
        }
    }

    fn acknowledge(self: Delivery, destination: Destination, request: owners.Request, prior: ?contract.Cursor, expected: contract.Cursor) !void {
        var attempts: u8 = 0;
        while (true) {
            try self.context.ensureActive();
            const response = destination.execute(self.alloc, request, self.context) catch |send_error| blk: {
                const observed = try self.observe(destination, &attempts);
                if (std.meta.eql(observed.population, @as(?contract.Cursor, expected))) break :blk observed;
                // Only an exact, read-indexed predecessor permits another
                // attempt. The receiver fences BEGIN by capture and each
                // page/seal by its cursor, including a late first delivery.
                const unchanged = if (prior) |cursor|
                    observed.phase == .importing and observed.rows == cursor.rows and std.meta.eql(observed.population, prior)
                else
                    observed.phase == .reserved and observed.rows == 0 and observed.population == null;
                if (!unchanged) return error.RelationPopulationChanged;
                try self.waitReady(destination, send_error, &attempts);
                continue;
            };
            const phase_matches = if (expected.sealed)
                response.phase == .imported or response.phase == .validated or response.phase == .published
            else
                response.phase == .importing;
            if (!phase_matches or response.rows != expected.rows or
                !std.meta.eql(response.population orelse return error.InvalidSqlBackendResponse, expected))
                return error.RelationPopulationChanged;
            return;
        }
    }
};

pub fn deliver(a: std.mem.Allocator, destination: Destination, source: catalog.PopulationSource, context: operation.RequestContext) !contract.Cursor {
    const receipts = try deliverCohort(a, &.{destination}, source, context, .{});
    defer a.free(receipts);
    return receipts[0];
}

const BufferedRow = struct {
    storage: []align(@alignOf([]const u8)) u8,
    row: contract.Row,
    fn size(row: contract.Row) !usize {
        var count = std.math.add(usize, row.document.len, std.math.mul(usize, row.json_null_fields.len, @sizeOf([]const u8)) catch return error.RelationPopulationPageTooLarge) catch return error.RelationPopulationPageTooLarge;
        if (row.key) |key| count = std.math.add(usize, count, key.len) catch return error.RelationPopulationPageTooLarge;
        for (row.json_null_fields) |field| count = std.math.add(usize, count, field.len) catch return error.RelationPopulationPageTooLarge;
        return count;
    }
    fn clone(a: std.mem.Allocator, row: contract.Row) !BufferedRow {
        const storage = try a.alignedAlloc(u8, .of([]const u8), try size(row));
        const names_bytes = row.json_null_fields.len * @sizeOf([]const u8);
        const names = std.mem.bytesAsSlice([]const u8, storage[0..names_bytes]);
        var offset = names_bytes;
        const document = storage[offset..][0..row.document.len];
        @memcpy(document, row.document);
        offset += document.len;
        for (row.json_null_fields, names) |field, *name| {
            name.* = storage[offset..][0..field.len];
            @memcpy(storage[offset..][0..field.len], field);
            offset += field.len;
        }
        const key = if (row.key) |source_key| key: {
            const owned = storage[offset..][0..source_key.len];
            @memcpy(owned, source_key);
            break :key owned;
        } else null;
        return .{ .storage = storage, .row = .{ .ordinal = row.ordinal, .document = document, .json_null_fields = names, .key = key } };
    }
};
const Pending = struct {
    rows: std.ArrayList(BufferedRow) = .empty,
    bytes: usize = 0,
    fn deinit(self: *Pending, a: std.mem.Allocator) void {
        for (self.rows.items) |row| a.free(row.storage);
        self.rows.deinit(a);
        self.* = .{};
    }
    fn append(self: *Pending, a: std.mem.Allocator, row: contract.Row) !void {
        try self.rows.ensureUnusedCapacity(a, 1);
        const copy = try BufferedRow.clone(a, row);
        self.rows.appendAssumeCapacity(copy);
        self.bytes += copy.storage.len;
    }
};

const ResumePrefix = struct {
    begin: bool = false,
    through: ?u64 = null,
    expected_rows: u64 = 0,
    expected_content: contract.Digest = contract.contentStart(),
    rows: u64 = 0,
    content: contract.Digest = contract.contentStart(),

    fn from(cursor: contract.Cursor) ResumePrefix {
        return .{
            .through = cursor.last_source_ordinal,
            .expected_rows = cursor.rows,
            .expected_content = cursor.content orelse contract.contentStart(),
        };
    }

    fn skip(self: *ResumePrefix, row: contract.Row) !bool {
        const through = self.through orelse return false;
        if (row.ordinal > through) {
            try self.verify();
            self.through = null;
            return false;
        }
        if (self.rows == self.expected_rows) return error.RelationPopulationChanged;
        self.content = try contract.contentNext(self.content, row);
        self.rows += 1;
        return true;
    }

    fn verify(self: ResumePrefix) !void {
        if (self.rows != self.expected_rows or !std.mem.eql(u8, &self.expected_content, &self.content))
            return error.RelationPopulationChanged;
    }
};

/// One captured query, complete sorted range coverage, bounded owned buffering.
/// a must reclaim individual allocations (the DDL scratch allocator). The
/// returned cursors belong to a. No request-owned callbacks escape this call.
pub fn deliverCohort(a: std.mem.Allocator, destinations: []const Destination, source: catalog.PopulationSource, context: operation.RequestContext, options: Options) ![]contract.Cursor {
    if (destinations.len == 0 or destinations.len > 4096 or options.buffer_bytes < 16 * 1024 or options.buffer_bytes > 64 * 1024 * 1024) return error.InvalidRelationPopulation;
    if (options.stats) |stats| stats.* = .{};
    const first = destinations[0];
    const binding = first.scope.population orelse return error.InvalidRelationPopulation;
    var groups: std.AutoHashMapUnmanaged(u64, void) = .empty;
    defer groups.deinit(a);
    for (destinations, 0..) |destination, index| {
        try destination.scope.validate();
        var common = destination.scope.population orelse return error.InvalidRelationPopulation;
        common.partition = binding.partition;
        if (binding.transaction_rows) |expected| if (common.transaction_rows) |*part| {
            part.rows = expected.rows;
            part.content = expected.content;
        };
        if (!std.meta.eql(common, binding) or destination.group != destination.scope.target_namespace.shard_id or
            !std.meta.eql(destination.scope.catalog_intent_digest, first.scope.catalog_intent_digest) or
            destination.scope.target_namespace.table_id != first.scope.target_namespace.table_id or
            !std.mem.eql(u8, destination.table, first.table) or !std.mem.eql(u8, &destination.scope.plan_id, &first.scope.plan_id) or
            !std.mem.eql(u8, &destination.scope.plan_digest, &first.scope.plan_digest) or
            !std.mem.eql(u8, &binding.definition, &source.definition) or !std.mem.eql(u8, &binding.source_definition, &source.source_definition)) return error.RelationPopulationChanged;
        if ((try groups.getOrPut(a, destination.group)).found_existing) return error.InvalidRelationPopulation;
        if (index == 0) {
            if (destination.range.start.len != 0) return error.InvalidRelationPopulation;
        } else if (destination.range.start.len == 0 or !std.mem.eql(u8, destinations[index - 1].range.end, destination.range.start)) return error.InvalidRelationPopulation;
        if ((index + 1 != destinations.len and destination.range.end.len == 0) or
            (index + 1 == destinations.len and destination.range.end.len != 0) or
            (destination.range.end.len != 0 and std.mem.order(u8, destination.range.start, destination.range.end) != .lt)) return error.InvalidRelationPopulation;
    }
    const cursors = try a.alloc(contract.Cursor, destinations.len);
    errdefer a.free(cursors);
    const prefixes = try a.alloc(ResumePrefix, destinations.len);
    defer a.free(prefixes);
    @memset(prefixes, .{});
    var sealed: usize = 0;
    var fresh: usize = 0;
    const resumable = binding.transaction_rows != null;
    const delivery: Delivery = .{ .alloc = a, .context = context, .io = options.readiness_io };
    // Inspect the whole cohort before consuming any fresh producer lane.
    for (destinations, cursors, prefixes) |destination, *cursor, *prefix| {
        var attempts: u8 = 0;
        const status = try delivery.observe(destination, &attempts);
        const expected = destination.scope.population.?;
        cursor.* = try contract.Cursor.init(expected);
        if (status.population) |observed| {
            try observed.validate();
            if (!std.mem.eql(u8, &observed.binding, &cursor.binding) or
                !std.meta.eql(observed.transaction_rows, expected.transaction_rows) or status.rows != observed.rows)
                return error.RelationPopulationChanged;
            if (observed.sealed and (status.phase == .imported or status.phase == .validated or status.phase == .published)) {
                sealed += 1;
                cursor.* = observed;
                prefix.* = .from(observed);
                continue;
            }
            if (resumable and !observed.sealed and status.phase == .importing) {
                cursor.* = observed;
                prefix.* = .from(observed);
                continue;
            }
        }
        if (status.phase != .reserved) return error.SourceSnapshotIncomplete;
        prefix.begin = true;
        fresh += 1;
    }
    if (sealed == destinations.len) {
        try verifyCompletion(cursors);
        return cursors;
    }
    if (!resumable and fresh != destinations.len) return error.SourceSnapshotIncomplete;
    for (destinations, cursors, prefixes) |destination, cursor, prefix| {
        if (!prefix.begin) continue;
        try delivery.acknowledge(destination, .{ .scope = destination.scope, .action = .begin }, null, cursor);
    }
    var memory: local.sql_memory_budget = .{ .backing = a, .limit = options.buffer_bytes };
    const buffered_alloc = memory.allocator();
    const pending = try a.alloc(Pending, destinations.len);
    @memset(pending, .{});
    defer {
        for (pending) |*buffer| buffer.deinit(buffered_alloc);
        a.free(pending);
        std.debug.assert(memory.live == 0);
        if (options.stats) |stats| {
            stats.buffer_peak_bytes = memory.peak;
            for (cursors) |cursor| stats.page_requests +|= cursor.pages;
        }
    }
    var source_rows: u64 = 0;
    while (try source.next(source.ptr, contract.max_page_rows)) |rows| {
        if (rows.len == 0 or rows.len > contract.max_page_rows) return error.InvalidRelationPopulation;
        for (rows) |row| {
            if (row.ordinal != source_rows or source_rows == std.math.maxInt(u64)) return error.InvalidRelationPopulation;
            source_rows += 1;
            if (options.stats) |stats| stats.source_rows = source_rows;
            if ((row.key != null) != (binding.transaction_rows != null)) return error.InvalidRelationPopulation;
            const owner = if (row.key) |logical| route(destinations, logical) else route(destinations, &contract.rowKey(binding.capture_id, row.ordinal));
            if (resumable and try prefixes[owner].skip(row)) continue;
            if (cursors[owner].sealed) return error.RelationPopulationChanged;
            const destination = destinations[owner];
            if (row.document.len == 0 or row.json_null_fields.len > contract.max_null_fields) return error.InvalidRelationPopulation;
            const bytes = try BufferedRow.size(row);
            if (bytes >= options.buffer_bytes / 2) {
                try flush(delivery, buffered_alloc, destination, &cursors[owner], &pending[owner]);
                try send(delivery, destination, &cursors[owner], &.{row});
                continue;
            }
            if (pending[owner].bytes + bytes > 256 * 1024) try flush(delivery, buffered_alloc, destination, &cursors[owner], &pending[owner]);
            pending[owner].append(buffered_alloc, row) catch |err| {
                if (err != error.OutOfMemory) return err;
                // Allocation failure leaves previous rows intact. Drain their
                // acknowledged prefix, then copy the SAME still-borrowed row.
                for (destinations, cursors, pending) |target, *cursor, *buffer| try flush(delivery, buffered_alloc, target, cursor, buffer);
                try pending[owner].append(buffered_alloc, row);
            };
            if (pending[owner].rows.items.len == contract.max_page_rows) try flush(delivery, buffered_alloc, destination, &cursors[owner], &pending[owner]);
        }
    }
    if (resumable) for (prefixes) |prefix| try prefix.verify();
    try source.finish(source.ptr);
    for (destinations, cursors, pending) |destination, *cursor, *buffer| try flush(delivery, buffered_alloc, destination, cursor, buffer);
    if (options.stats) |stats| stats.seals_started = true;
    for (destinations, cursors) |destination, *cursor| {
        if (cursor.sealed) continue;
        const completion = cursor.completionForSource(source_rows);
        const expected = try cursor.seal(completion);
        try delivery.acknowledge(destination, .{ .scope = destination.scope, .action = .import_page, .population_complete = completion }, cursor.*, expected);
        cursor.* = expected;
    }
    try verifyCompletion(cursors);
    return cursors;
}

fn route(destinations: []const Destination, key: []const u8) usize {
    var low: usize = 0;
    var high = destinations.len;
    while (low < high) {
        const mid = low + (high - low) / 2;
        const upper = destinations[mid].range.end;
        if (upper.len != 0 and std.mem.order(u8, key, upper) != .lt) low = mid + 1 else high = mid;
    }
    return low;
}
fn verifyCompletion(cursors: []const contract.Cursor) !void {
    var rows: u64 = 0;
    const total = cursors[0].source_rows orelse return error.SourceSnapshotIncomplete;
    for (cursors) |cursor| {
        try cursor.validate();
        if (!cursor.sealed or cursor.source_rows.? != total) return error.SourceSnapshotIncomplete;
        rows = std.math.add(u64, rows, cursor.rows) catch return error.InvalidRelationPopulation;
    }
    if (rows != total) return error.SourceSnapshotIncomplete;
}
fn flush(delivery: Delivery, buffered_alloc: std.mem.Allocator, destination: Destination, cursor: *contract.Cursor, buffer: *Pending) !void {
    if (buffer.rows.items.len != 0) {
        var rows: [contract.max_page_rows]contract.Row = undefined;
        for (buffer.rows.items, rows[0..buffer.rows.items.len]) |owned, *row| row.* = owned.row;
        try send(delivery, destination, cursor, rows[0..buffer.rows.items.len]);
    }
    buffer.deinit(buffered_alloc);
}
fn send(delivery: Delivery, destination: Destination, cursor: *contract.Cursor, rows: []const contract.Row) !void {
    const page: contract.Page = .{ .binding = cursor.binding, .sequence = cursor.pages, .first_row = cursor.rows, .previous = cursor.chain, .rows = rows };
    const next = switch (try cursor.admit(page)) {
        .apply => |value| value,
        .replay => return error.RelationPopulationChanged,
    };
    try delivery.acknowledge(destination, .{ .scope = destination.scope, .action = .import_page, .population_page = page }, cursor.*, next);
    cursor.* = next;
}

const CohortFixture = struct {
    const count = 16;
    states: [count]struct { cursor: ?contract.Cursor = null, phase: local.storage_db_restore_staging_contract.Phase = .reserved, lose_reply: bool = true } = @splat(.{}),
    destinations: [count]Destination = undefined,
    completion_required: bool = false,
    source_completed: bool = false,
    calls: usize = 0,
    readiness_failures: usize = 0,
    readiness_error: anyerror = error.StorageBusy,
    reject_begin: ?anyerror = null,
    reject_page: bool = false,
    reject_seal: bool = false,
    change_before_retry: bool = false,
    lose_seal_reply: bool = false,
    begin_calls: usize = 0,
    page_calls: usize = 0,
    seal_calls: usize = 0,
    ready_groups: usize = 0,
    producer_calls: usize = 0,
    source_limit: u64 = 4097,
    ordinal: u64 = 0,
    fail_after: ?u64 = null,
    catalog_keys: bool = false,
    changed_prefix: bool = false,
    key_buffer: [32]u8 = undefined,
    scratch: [256]u8 = undefined,
    nulls: [1][]const u8 = undefined,
    null_name: [1]u8 = .{'j'},
    row: [1]contract.Row = undefined,
    fn init(self: *@This()) void {
        const alphabet = "0123456789abcdef";
        const capture: contract.Capture = .{ .expires_at_ms = 9000000000000, .capture_id = @splat(1), .definition = @splat(2), .source_definition = @splat(3), .target_schema = @splat(4), .principal_instance = @splat(5), .catalog_revision = 6, .write_version = 7 };
        for (&self.destinations, 0..) |*destination, i| {
            const binding = capture.forPartition(i + 1);
            destination.* = .{ .port = .{ .ptr = self, .execute_fn = execute }, .table = "dst", .group = i + 1, .range = .{ .start = if (i == 0) "" else alphabet[i..][0..1], .end = if (i + 1 == count) "" else alphabet[i + 1 ..][0..1] }, .scope = .{ .plan_id = @splat(8), .plan_digest = @splat(9), .source_artifact_digest = binding.fingerprint(), .source_namespace = .{ .table_id = 0, .shard_id = 0, .range_id = 0 }, .target_namespace = .{ .table_id = 31, .shard_id = i + 1, .range_id = i + 1 }, .target_schema_digest = capture.target_schema, .population = binding } };
        }
    }
    fn source(self: *@This()) catalog.PopulationSource {
        return .{ .ptr = self, .schema_json = "{}", .definition = @splat(2), .source_definition = @splat(3), .next = next, .finish = finish };
    }
    fn next(raw: *anyopaque, _: u32) !?[]const contract.Row {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.producer_calls += 1;
        if (self.fail_after) |cut| if (self.ordinal >= cut) return error.QueryCanceled;
        if (self.ordinal == self.source_limit) return null;
        self.null_name[0] = 'j';
        self.nulls[0] = &self.null_name;
        const value = if (self.changed_prefix and self.ordinal == 10) self.ordinal + 1 else self.ordinal;
        const document = try std.fmt.bufPrint(&self.scratch, "{{\"n\":{d},\"j\":null}}", .{value});
        const key = if (self.catalog_keys) try std.fmt.bufPrint(&self.key_buffer, "1:{d:0>8}", .{self.ordinal}) else null;
        self.row[0] = .{ .ordinal = self.ordinal, .document = document, .json_null_fields = &self.nulls, .key = key };
        self.ordinal += 1;
        return &self.row;
    }
    fn finish(raw: *anyopaque) !void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (self.ordinal != self.source_limit) return error.SourceSnapshotIncomplete;
        @memset(&self.scratch, 'X');
        self.null_name[0] = 'Q';
    }
    fn execute(raw: *anyopaque, a: std.mem.Allocator, _: []const u8, group: u64, request: owners.Request, _: operation.RequestContext) !owners.Response {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.calls += 1;
        try request.validate(group);
        const index: usize = @intCast(group - 1);
        const state = &self.states[index];
        switch (request.action) {
            .status => {
                if (state.phase == .reserved and self.readiness_failures != 0) {
                    self.readiness_failures -= 1;
                    try std.testing.expectEqual(@as(usize, 0), self.producer_calls);
                    return self.readiness_error;
                }
                if (state.phase == .reserved) self.ready_groups += 1;
            },
            .begin => {
                self.begin_calls += 1;
                if (state.phase != .reserved) return error.SourceSnapshotIncomplete;
                if (self.reject_begin) |failure| {
                    self.reject_begin = null;
                    self.readiness_failures = 1;
                    return failure;
                }
                state.cursor = try contract.Cursor.init(request.scope.population.?);
                state.phase = .importing;
            },
            .import_page => {
                if (request.population_page) |page| {
                    self.page_calls += 1;
                    if (self.reject_page) {
                        self.reject_page = false;
                        if (self.change_before_retry) state.cursor = try contract.Cursor.init(self.destinations[(index + 1) % count].scope.population.?);
                        return error.RestoreValidationPending;
                    }
                    for (page.rows) |row| {
                        const key = contract.rowKey(request.scope.population.?.capture_id, row.ordinal);
                        try std.testing.expect(self.destinations[index].range.contains(row.key orelse &key));
                        var document = try std.json.parseFromSlice(std.json.Value, a, row.document, .{});
                        defer document.deinit();
                        try std.testing.expectEqual(@as(i64, @intCast(row.ordinal)), document.value.object.get("n").?.integer);
                        try std.testing.expectEqual(@as(usize, 1), row.json_null_fields.len);
                        try std.testing.expectEqualStrings("j", row.json_null_fields[0]);
                    }
                    state.cursor = (try state.cursor.?.admit(page)).apply;
                    if (state.lose_reply) {
                        state.lose_reply = false;
                        return error.InjectedPopulationReplyLoss;
                    }
                } else {
                    self.seal_calls += 1;
                    if (self.reject_seal) {
                        self.reject_seal = false;
                        return error.GroupLeaderUnavailable;
                    }
                    if (self.completion_required) try std.testing.expect(self.source_completed);
                    state.cursor = try state.cursor.?.seal(request.population_complete.?);
                    state.phase = .imported;
                    if (self.lose_seal_reply) {
                        self.lose_seal_reply = false;
                        state.phase = .validated;
                        return error.InjectedPopulationReplyLoss;
                    }
                }
            },
            else => return error.UnexpectedMutation,
        }
        return .{ .phase = state.phase, .rows = if (state.cursor) |cursor| cursor.rows else 0, .receipt = @splat(1), .population = state.cursor };
    }
};

test "restore owner SQL population reconciles admission page and seal without reevaluating the source" {
    const a = std.testing.allocator;
    var fixture: CohortFixture = .{
        .source_limit = 1,
        .reject_begin = error.RestoreValidationPending,
        .reject_page = true,
        .reject_seal = true,
        .lose_seal_reply = true,
    };
    fixture.init();
    const receipts = try deliverCohort(a, &fixture.destinations, fixture.source(), .{}, .{ .readiness_io = std.testing.io });
    defer a.free(receipts);
    try std.testing.expectEqual(fixture.destinations.len + 1, fixture.begin_calls);
    // The first page was rejected before apply, the second reply was lost
    // after apply. The exact durable cursor resolves that second attempt.
    try std.testing.expectEqual(@as(usize, 2), fixture.page_calls);
    try std.testing.expectEqual(fixture.destinations.len + 1, fixture.seal_calls);
    try std.testing.expectEqual(@as(usize, 2), fixture.producer_calls);
    for (receipts) |receipt| try std.testing.expect(receipt.sealed);
}

test "restore owner SQL population never retries changed progress or a rejected scope" {
    const a = std.testing.allocator;
    var changed: CohortFixture = .{ .source_limit = 1, .reject_page = true, .change_before_retry = true };
    changed.init();
    try std.testing.expectError(error.RelationPopulationChanged, deliverCohort(a, &changed.destinations, changed.source(), .{}, .{ .readiness_io = std.testing.io }));
    try std.testing.expectEqual(@as(usize, 1), changed.page_calls);
    try std.testing.expectEqual(@as(usize, 0), changed.seal_calls);

    var rejected: CohortFixture = .{ .reject_begin = error.RestoreStagingScopeChanged };
    rejected.init();
    try std.testing.expectError(error.RestoreStagingScopeChanged, deliverCohort(a, &rejected.destinations, rejected.source(), .{}, .{ .readiness_io = std.testing.io }));
    try std.testing.expectEqual(@as(usize, 1), rejected.begin_calls);
    try std.testing.expectEqual(@as(usize, 0), rejected.producer_calls);
}

test "restore owner SQL population waits for placement within the original request budget" {
    var fixture: CohortFixture = .{ .readiness_failures = 1, .readiness_error = error.GroupLeaderUnavailable };
    fixture.init();
    var delivery: Delivery = .{ .alloc = std.testing.allocator, .io = std.testing.io, .context = .{} };
    // Start at the old retry boundary. A local producer without a deadline
    // must still terminate if the target never becomes available.
    var attempts: u8 = 24;
    try std.testing.expectError(error.GroupLeaderUnavailable, delivery.observe(fixture.destinations[0], &attempts));
    delivery.context.deadline_ns = 1;
    try std.testing.expectError(error.DeadlineExceeded, delivery.observe(fixture.destinations[0], &attempts));
    try std.testing.expectEqual(1, fixture.calls);
    // Even a long-running request saturates its backoff counter. The next
    // status read may succeed without touching the source or issuing BEGIN.
    fixture.readiness_failures = 1;
    attempts = std.math.maxInt(u8);
    delivery.context.deadline_ns = @import("antfly_platform").time.monotonicNs() +| 5 * std.time.ns_per_s;
    const ready = try delivery.observe(fixture.destinations[0], &attempts);
    try std.testing.expectEqual(.reserved, ready.phase);
    try std.testing.expectEqual(std.math.maxInt(u8), attempts);
    try std.testing.expectEqual(3, fixture.calls);
    try std.testing.expectEqual(0, fixture.producer_calls);
    try std.testing.expectEqual(0, fixture.begin_calls);
}

test "restore owner SQL population waits for each target once before consuming the producer" {
    const a = std.testing.allocator;
    var fixture: CohortFixture = .{ .source_limit = 1, .readiness_failures = 3 };
    fixture.init();
    const receipts = try deliverCohort(a, &fixture.destinations, fixture.source(), .{}, .{ .readiness_io = std.testing.io });
    defer a.free(receipts);
    try std.testing.expectEqual(fixture.destinations.len, fixture.ready_groups);
    try std.testing.expectEqual(@as(usize, 0), fixture.readiness_failures);
    try std.testing.expectEqual(@as(u64, 1), fixture.ordinal);
}

test "restore owner SQL population cohort coalesces tiny source pages across sixteen ranges with bounded owned buffers" {
    const a = std.testing.allocator;
    for ([_]usize{ 16 * 1024, 8 * 1024 * 1024 }) |buffer_bytes| {
        var fixture: CohortFixture = .{};
        fixture.init();
        var stats: Stats = .{};
        const receipts = try deliverCohort(a, &fixture.destinations, fixture.source(), .{}, .{ .buffer_bytes = buffer_bytes, .stats = &stats });
        defer a.free(receipts);
        var total: u64 = 0;
        for (receipts) |receipt| {
            try std.testing.expect(receipt.sealed and receipt.rows > 100);
            try std.testing.expectEqual(@as(?u64, fixture.source_limit), receipt.source_rows);
            total += receipt.rows;
        }
        try std.testing.expectEqual(fixture.source_limit, total);
        try std.testing.expectEqual(total, stats.source_rows);
        try std.testing.expect(stats.buffer_peak_bytes <= buffer_bytes);
        if (buffer_bytes > 16 * 1024) try std.testing.expect(stats.page_requests <= fixture.source_limit / contract.max_page_rows + CohortFixture.count);
        try std.testing.expect(stats.page_requests < fixture.source_limit / 2);
        const calls = fixture.producer_calls;
        const replay = try deliverCohort(a, &fixture.destinations, fixture.source(), .{}, .{});
        defer a.free(replay);
        try std.testing.expectEqualDeep(receipts, replay);
        try std.testing.expectEqual(calls, fixture.producer_calls);
        fixture.states[0].cursor.?.source_rows.? += 1;
        try std.testing.expectError(error.SourceSnapshotIncomplete, deliverCohort(a, &fixture.destinations, fixture.source(), .{}, .{}));
        try std.testing.expectEqual(calls, fixture.producer_calls);
    }
}

test "restore owner SQL population cohort rejects partial recovery and incomplete range coverage before producer evaluation" {
    const a = std.testing.allocator;
    var fixture: CohortFixture = .{};
    fixture.init();
    fixture.destinations[1].range.start = "!";
    try std.testing.expectError(error.InvalidRelationPopulation, deliverCohort(a, &fixture.destinations, fixture.source(), .{}, .{}));
    try std.testing.expectEqual(@as(usize, 0), fixture.calls);
    try std.testing.expectEqual(@as(usize, 0), fixture.producer_calls);
    fixture.init();
    fixture.fail_after = 3000;
    try std.testing.expectError(error.QueryCanceled, deliverCohort(a, &fixture.destinations, fixture.source(), .{}, .{}));
    const calls = fixture.producer_calls;
    fixture.fail_after = null;
    fixture.ordinal = 0;
    try std.testing.expectError(error.SourceSnapshotIncomplete, deliverCohort(a, &fixture.destinations, fixture.source(), .{}, .{}));
    try std.testing.expectEqual(calls, fixture.producer_calls);
}

test "restore owner SQL population source completion precedes seals for eager deferred and refresh producers" {
    const a = std.testing.allocator;
    const Completion = struct {
        fixture: *CohortFixture,
        calls: usize = 0,
        fail: bool = false,
        fn finish(raw: *anyopaque) !void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            try std.testing.expectEqual(self.fixture.source_limit, self.fixture.ordinal);
            // Original finish has invalidated the source's borrowed row bytes.
            try std.testing.expectEqual(@as(u8, 'X'), self.fixture.scratch[0]);
            for (self.fixture.states) |state| try std.testing.expectEqual(.importing, state.phase);
            if (self.fail) return error.MetadataMutationOutcomeUnknown;
            self.fixture.source_completed = true;
        }
    };
    const Factory = struct {
        fixture: *CohortFixture,
        calls: usize = 0,
        releases: usize = 0,
        fn prepare(raw: *anyopaque, _: std.mem.Allocator, _: local.sql_ast.RelationPopulation) !catalog.PopulationSource {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.calls += 1;
            return self.fixture.source();
        }
        fn release(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.releases += 1;
        }
    };
    for (0..3) |mode| for ([_]bool{ false, true }) |fail| {
        var fixture: CohortFixture = .{ .source_limit = 33, .completion_required = true };
        fixture.init();
        var completion: Completion = .{ .fixture = &fixture, .fail = fail };
        var factory: Factory = .{ .fixture = &fixture };
        var wrapper: SourceCompletion = .{ .owner = &completion, .complete = Completion.finish };
        // Both delayed TEMP and refresh pass their actual selected intent to
        // the same retained factory; no query is bound/evaluated twice.
        const intent: local.sql_ast.RelationPopulation = .{ .operation = if (mode == 2) .refresh_materialized_view else .select_into, .name = .{ .table = "dst" }, .persistence = if (mode == 1) .temporary else .permanent };
        const bound = try wrapper.bind(.{ .intent = intent, .source = if (mode == 0) fixture.source() else null, .preparation = if (mode != 0) .{ .ptr = &factory, .prepare = Factory.prepare, .release = Factory.release } else null });
        const source = bound.source orelse try bound.preparation.?.prepare(bound.preparation.?.ptr, a, intent);
        var stats: Stats = .{};
        if (fail) {
            try std.testing.expectError(error.MetadataMutationOutcomeUnknown, deliverCohort(a, &fixture.destinations, source, .{}, .{ .stats = &stats }));
            try std.testing.expect(!wrapper.completed and !stats.seals_started);
            for (fixture.states) |state| try std.testing.expectEqual(.importing, state.phase);
        } else {
            const receipts = try deliverCohort(a, &fixture.destinations, source, .{}, .{});
            a.free(receipts);
            try std.testing.expect(wrapper.completed);
            try source.finish(source.ptr);
            try std.testing.expectEqual(@as(usize, 1), completion.calls);
        }
        if (bound.preparation) |prepared| {
            prepared.release(prepared.ptr);
            prepared.release(prepared.ptr);
            try std.testing.expectEqual(@as(usize, 1), factory.calls);
            try std.testing.expectEqual(@as(usize, 1), factory.releases);
        }
    };
}

test "restore owner SQL population resumes exact transaction-keyed prefixes after interruption" {
    const a = std.testing.allocator;
    var fixture: CohortFixture = .{ .catalog_keys = true, .source_limit = 300 };
    fixture.init();
    var manifest = contract.contentStart();
    const source = fixture.source();
    while (try source.next(source.ptr, 1)) |rows| manifest = try contract.contentNext(manifest, rows[0]);
    fixture.ordinal = 0;
    fixture.producer_calls = 0;
    for (&fixture.destinations, 0..) |*destination, index| {
        destination.scope.catalog_intent_digest = @splat(10);
        destination.scope.population.?.transaction_rows = .{
            .transaction = @splat(11),
            .generation_nonce = @splat(12),
            .source_rows = fixture.source_limit,
            .rows = if (index == 1) fixture.source_limit else 0,
            .content = if (index == 1) manifest else contract.contentStart(),
        };
        destination.scope.source_artifact_digest = try destination.scope.population.?.digest();
    }

    fixture.fail_after = 160;
    try std.testing.expectError(error.QueryCanceled, deliverCohort(a, &fixture.destinations, source, .{}, .{}));
    try std.testing.expectEqual(@as(u64, 128), fixture.states[1].cursor.?.rows);
    fixture.ordinal = 0;
    fixture.fail_after = null;
    fixture.changed_prefix = true;
    try std.testing.expectError(error.RelationPopulationChanged, deliverCohort(a, &fixture.destinations, source, .{}, .{}));
    try std.testing.expectEqual(@as(u64, 128), fixture.states[1].cursor.?.rows);
    fixture.ordinal = 0;
    fixture.changed_prefix = false;
    const completed = try deliverCohort(a, &fixture.destinations, source, .{}, .{});
    defer a.free(completed);
    try std.testing.expectEqual(@as(u64, 300), completed[1].rows);
    try std.testing.expectEqual(@as(u64, 3), completed[1].pages);
    try std.testing.expectEqualDeep(manifest, completed[1].content.?);
    for (completed) |cursor| try std.testing.expect(cursor.sealed);
}

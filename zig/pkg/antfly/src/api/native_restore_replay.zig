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
const birth = @import("../metadata/native_primary_birth.zig");
const local = @import("antfly_local_sources");
const operation = local.api_operation;
const point = @import("native_point_operations.zig");
const transcript = @import("native_restore_transcript.zig");

pub const path = @import("../internal/routes.zig").native_primary_restore_replay;
pub const completion_path = @import("../internal/routes.zig").native_primary_restore_completion;
pub const progress_path = @import("../internal/routes.zig").native_primary_restore_progress;
pub const max_completion_request_bytes = 8 * 1024;
pub const max_request_bytes = point.max_write_request_bytes + 16 * 1024;
pub const max_rows = 256;
pub const timeout_ms: u32 = 10_000;
pub const Position = local.storage_portable_backup.DocumentReplayPosition;
const staging = local.storage_db_restore_staging_contract;

pub const Put = transcript.Row;

pub const ArchivePage = struct {
    source_group_id: u64,
    source_range_id: u64,
    ciphertext_sha256: [32]u8,
    row_count: u64,
    version_floor: u64,
    logical_digest: transcript.Digest,
    start: Position,
    next: Position,
    complete: bool = false,

    pub fn shard(self: ArchivePage) birth.RestoreArchiveShard {
        return .{
            .source_group_id = self.source_group_id,
            .source_range_id = self.source_range_id,
            .ciphertext_sha256 = self.ciphertext_sha256,
            .row_count = self.row_count,
            .version_floor = self.version_floor,
            .logical_digest = self.logical_digest,
        };
    }

    pub fn scope(self: ArchivePage, binding: birth.RestoreRoute.Binding, schema_digest: [32]u8) staging.Scope {
        return self.shard().scope(binding, schema_digest);
    }
};

fn cursor(position: Position) [16]u8 {
    var encoded: [8]u8 = undefined;
    std.mem.writeInt(u32, encoded[0..4], position.object, .big);
    std.mem.writeInt(u32, encoded[4..8], position.row, .big);
    return std.fmt.bytesToHex(encoded, .lower);
}

fn cursorReceipt(position: [16]u8, receipt: point.WriteReceipt, digest: [32]u8) [112]u8 {
    var encoded: [16]u8 = undefined;
    std.mem.writeInt(u64, encoded[0..8], receipt.term, .big);
    std.mem.writeInt(u64, encoded[8..16], receipt.index, .big);
    return position ++ std.fmt.bytesToHex(encoded, .lower) ++ std.fmt.bytesToHex(digest, .lower);
}

pub fn checkedCursorReceipt(checkpoint: []const u8) !point.WriteReceipt {
    if (checkpoint.len != 112) return error.CatalogGenerationChanged;
    const term = std.fmt.parseInt(u64, checkpoint[16..32], 16) catch return error.CatalogGenerationChanged;
    const index = std.fmt.parseInt(u64, checkpoint[32..48], 16) catch return error.CatalogGenerationChanged;
    if (term == 0 or index == 0) return error.CatalogGenerationChanged;
    return .{ .term = term, .index = index };
}

pub fn completionCursorReceipt(checkpoint: []const u8, position: Position) !point.WriteReceipt {
    const receipt = try checkedCursorReceipt(checkpoint);
    if (!std.mem.eql(u8, checkpoint[0..16], &cursor(position))) return error.CatalogGenerationChanged;
    return receipt;
}

pub const Progress = struct {
    rows: u64 = 0,
    last: ?point.WriteReceipt = null,
    completion: ?point.WriteReceipt = null,
    next: Position = .{},

    pub fn validateCheckpoint(self: Progress, archive: birth.RestoreArchiveShard) !void {
        if (self.rows > archive.row_count or
            (self.completion != null and (self.rows != archive.row_count or self.last != null)))
            return error.InvalidResponse;
        for ([_]?point.WriteReceipt{ self.completion, self.last }) |maybe_receipt| {
            if (maybe_receipt) |receipt| {
                if (receipt.term == 0 or receipt.index == 0) return error.InvalidResponse;
            }
        }
        if (self.completion == null and self.last == null and (self.rows != 0 or !std.meta.eql(self.next, Position{})))
            return error.InvalidResponse;
        if (self.last != null and (self.rows == 0 or std.meta.eql(self.next, Position{}))) return error.InvalidResponse;
    }

    pub fn fromCheckpoint(checkpoint: staging.Progress, archive: birth.RestoreArchiveShard) !Progress {
        switch (checkpoint.phase) {
            .importing, .imported => {},
            else => return error.CatalogGenerationChanged,
        }
        if (checkpoint.rows == archive.row_count and !std.mem.eql(u8, &checkpoint.logical_digest, &archive.logical_digest))
            return error.CatalogGenerationChanged;
        if (checkpoint.cursor.len == 0) {
            if (checkpoint.phase != .importing or checkpoint.rows != 0 or !std.mem.eql(u8, &checkpoint.logical_digest, &transcript.empty))
                return error.CatalogGenerationChanged;
            return .{};
        }
        const receipt = try checkedCursorReceipt(checkpoint.cursor);
        const position: Position = .{
            .object = std.fmt.parseInt(u32, checkpoint.cursor[0..8], 16) catch return error.CatalogGenerationChanged,
            .row = std.fmt.parseInt(u32, checkpoint.cursor[8..16], 16) catch return error.CatalogGenerationChanged,
        };
        if (!std.mem.eql(u8, checkpoint.cursor[0..16], &cursor(position))) return error.CatalogGenerationChanged;
        const result: Progress = .{
            .rows = checkpoint.rows,
            .next = position,
            .last = if (checkpoint.phase == .importing) receipt else null,
            .completion = if (checkpoint.phase == .imported) receipt else null,
        };
        result.validateCheckpoint(archive) catch return error.CatalogGenerationChanged;
        return result;
    }
};

pub const Request = struct {
    expected: birth.RestoreRoute.Binding,
    rows: []const Put,
    archive: ?ArchivePage = null,

    pub fn validate(self: Request) !void {
        try self.expected.request.validate();
        if (self.rows.len > max_rows) return error.InvalidBatchRequest;
        if (self.archive) |page| {
            if (page.source_group_id == 0 or page.source_range_id == 0 or
                std.mem.allEqual(u8, &page.ciphertext_sha256, 0) or page.row_count < self.rows.len)
                return error.InvalidBatchRequest;
            if (page.complete) {
                if (self.rows.len != 0 or !std.meta.eql(page.start, page.next)) return error.InvalidBatchRequest;
            } else if (self.rows.len == 0 or !std.mem.lessThan(u8, &cursor(page.start), &cursor(page.next))) {
                return error.InvalidBatchRequest;
            }
            var previous: ?[]const u8 = null;
            for (self.rows) |row| {
                if (row.version > page.version_floor) return error.InvalidBatchRequest;
                if (previous) |key| if (!std.mem.lessThan(u8, key, row.key)) return error.InvalidBatchRequest;
                previous = row.key;
            }
        } else if (self.rows.len == 0) return error.InvalidBatchRequest;
    }

    /// The caller serializes proposals and supplies the exact record returned
    /// by the scoped owner read. Storage applies its digest as the CAS.
    pub const Admission = union(enum) { batch: local.storage_db_types.BatchRequest, repeated: point.WriteReceipt };

    pub fn admitPage(self: Request, a: std.mem.Allocator, current: []const u8, scope: staging.Scope, writes: []const local.storage_db_types.BatchWrite, receipt: point.WriteReceipt) !Admission {
        const page = self.archive orelse return error.InvalidBatchRequest;
        var parsed = try staging.Progress.decode(a, current);
        defer parsed.deinit();
        var next = parsed.value;
        if (!std.mem.eql(u8, &next.scope.digest(), &scope.digest())) return error.CatalogGenerationChanged;
        if (next.phase != .importing and !(page.complete and next.phase == .imported)) return error.CatalogGenerationChanged;
        const expected = cursor(page.start);
        const position = cursor(page.next);
        var page_hash = std.crypto.hash.Blake3.init(.{});
        page_hash.update(if (page.complete) "antfly/native-restore-range-complete/v1" else "antfly/native-restore-document-page/v1");
        page_hash.update(&expected);
        page_hash.update(&position);
        var range_digest = next.logical_digest;
        for (self.rows) |row| {
            const leaf = row.digest();
            page_hash.update(&leaf);
            range_digest = transcript.append(range_digest, leaf);
        }
        var digest: transcript.Digest = undefined;
        page_hash.final(&digest);
        if (next.cursor.len == 0) {
            if (next.rows != 0 or !std.meta.eql(page.start, Position{})) return error.CatalogGenerationChanged;
        } else {
            if (next.cursor.len != 112) return error.CatalogGenerationChanged;
            if ((!page.complete or next.phase == .imported) and std.mem.eql(u8, next.cursor[0..16], &position)) {
                if (!std.mem.eql(u8, next.cursor[48..112], &std.fmt.bytesToHex(digest, .lower)))
                    return error.CatalogGenerationChanged;
                return .{ .repeated = try checkedCursorReceipt(next.cursor) };
            }
            if (!std.mem.eql(u8, next.cursor[0..16], &expected)) return error.CatalogGenerationChanged;
        }
        if (next.phase != .importing) return error.CatalogGenerationChanged;
        next.rows = std.math.add(u64, next.rows, self.rows.len) catch return error.InvalidBatchRequest;
        if (next.rows > page.row_count) return error.InvalidBatchRequest;
        if (page.complete and next.rows != page.row_count) return error.CatalogGenerationChanged;
        if (next.rows == page.row_count) {
            if (!std.crypto.timing_safe.eql(transcript.Digest, range_digest, page.logical_digest)) return error.CatalogGenerationChanged;
            if (page.complete) next.phase = .imported;
        }
        const checkpoint = cursorReceipt(position, receipt, digest);
        next.cursor = &checkpoint;
        next.logical_digest = range_digest;
        const timestamps = try a.alloc(staging.Timestamp, self.rows.len);
        for (self.rows, timestamps) |row, *timestamp| {
            timestamp.* = .{ .key = row.key, .timestamp = row.version, .ttl_source_ns = row.ttl_source_ns orelse if (row.version != 0) @as(i128, row.version) else null };
        }
        return .{ .batch = .{
            .writes = writes,
            .document_version_scheme = .revision_v1,
            .restore_staging = .{ .import_page = .{
                .expected = staging.digest(current),
                .next = try next.encode(a),
                .scope = scope.digest(),
                .timestamps = timestamps,
                .document_timestamps = .{ .version_floor = page.version_floor },
            } },
        } };
    }
};

test "native restore progress returns a completion command for an empty archived range" {
    const a = std.testing.allocator;
    const request: Request = .{
        .expected = .{
            .request = .{ .source = .{ .table_id = 4, .manifest_sha256 = @splat(5) }, .table_id = 7, .ordinal = 0 },
            .authority = .{ .metadata_group_id = 1, .metadata_incarnation = @splat('a') },
            .reservation = @splat(6),
            .transition_generation = 1,
            .group_id = 20,
            .range_id = 11,
            .plan = @splat(7),
        },
        .rows = &.{},
        .archive = .{
            .source_group_id = 10,
            .source_range_id = 12,
            .ciphertext_sha256 = @splat(3),
            .row_count = 0,
            .version_floor = 17,
            .logical_digest = transcript.empty,
            .start = .{},
            .next = .{},
            .complete = true,
        },
    };
    try request.validate();
    const scope = request.archive.?.scope(request.expected, @splat(1));
    const before = try (staging.Progress{ .scope = scope }).encode(a);
    defer a.free(before);
    var scratch = std.heap.ArenaAllocator.init(a);
    defer scratch.deinit();
    const admitted = try request.admitPage(scratch.allocator(), before, scope, &.{}, .{ .term = 1, .index = 2 });
    try std.testing.expect(admitted == .batch);
    const page = admitted.batch.restore_staging.?.import_page;
    try std.testing.expectEqual(@as(u64, 17), page.document_timestamps.?.version_floor);
    var final = try staging.Progress.decode(a, page.next);
    defer final.deinit();
    try std.testing.expectEqual(staging.Phase.imported, final.value.phase);
    try std.testing.expectEqual(@as(u64, 0), final.value.rows);
    try std.testing.expectEqual(transcript.empty, final.value.logical_digest);
    const completed_progress = try Progress.fromCheckpoint(final.value, request.archive.?.shard());
    try std.testing.expectEqual(point.WriteReceipt{ .term = 1, .index = 2 }, completed_progress.completion.?);
    try std.testing.expectEqual(Position{}, completed_progress.next);
    try std.testing.expectEqual(@as(u64, 0), completed_progress.rows);

    var partial = final.value;
    partial.phase = .importing;
    partial.rows = 1;
    partial.logical_digest = @splat(4);
    const encoded_cursor = cursorReceipt(cursor(.{ .object = 2, .row = 5 }), .{ .term = 4, .index = 12 }, @splat(7));
    partial.cursor = &encoded_cursor;
    var shard = request.archive.?.shard();
    shard.row_count = 2;
    shard.logical_digest = @splat(6);
    const partial_progress = try Progress.fromCheckpoint(partial, shard);
    try std.testing.expectEqual(point.WriteReceipt{ .term = 4, .index = 12 }, partial_progress.last.?);
    try std.testing.expectEqual(Position{ .object = 2, .row = 5 }, partial_progress.next);
    try std.testing.expectEqual(@as(u64, 1), partial_progress.rows);
    partial.phase = .imported;
    try std.testing.expectError(error.CatalogGenerationChanged, Progress.fromCheckpoint(partial, shard));
}

pub const Port = struct {
    ptr: *anyopaque,
    apply_fn: *const fn (*anyopaque, std.mem.Allocator, Request, operation.RequestContext) anyerror!point.WriteReceipt,
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    const VTable = struct { apply: @FieldType(Port, "apply_fn") };
    const Boundary = local.runtime_callback_abi.Boundary(VTable);

    pub fn apply(self: Port, alloc: std.mem.Allocator, request: Request, context: operation.RequestContext) !point.WriteReceipt {
        return Boundary.call("apply", self.boundary_dispatch, self.apply_fn, .{ self.ptr, alloc, request, context });
    }
};

const readiness = @import("../metadata/native_primary_readiness.zig");

pub const CompletionRequest = struct {
    expected: birth.RestoreRoute.Binding,
    archive: ArchivePage,
    node_id: u64,
    store_id: u64,

    pub fn validate(self: CompletionRequest) !void {
        if (self.node_id == 0 or self.store_id == 0) return error.InvalidBatchRequest;
        try (Request{ .expected = self.expected, .rows = &.{}, .archive = self.archive }).validate();
    }
};

pub const CompletionPort = struct {
    ptr: *anyopaque,
    attest_fn: *const fn (*anyopaque, std.mem.Allocator, CompletionRequest, operation.RequestContext) anyerror!readiness.RestoreCompletionReceipt,
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    const VTable = struct { attest: @FieldType(CompletionPort, "attest_fn") };
    const Boundary = local.runtime_callback_abi.Boundary(VTable);

    pub fn attest(self: CompletionPort, alloc: std.mem.Allocator, request: CompletionRequest, context: operation.RequestContext) !readiness.RestoreCompletionReceipt {
        return Boundary.call("attest", self.boundary_dispatch, self.attest_fn, .{ self.ptr, alloc, request, context });
    }
};

pub const ProgressRequest = struct {
    expected: birth.RestoreRoute.Binding,
    archive: birth.RestoreArchiveShard,

    pub fn validate(self: ProgressRequest) !void {
        try self.expected.request.validate();
        if (self.archive.source_range_id == 0 or !local.common_group_ids.isDataGroupId(self.archive.source_group_id) or
            std.mem.allEqual(u8, &self.archive.ciphertext_sha256, 0) or
            ((self.archive.row_count == 0) != std.mem.allEqual(u8, &self.archive.logical_digest, 0)))
            return error.InvalidBatchRequest;
    }
};

pub const ProgressPort = struct {
    ptr: *anyopaque,
    read_fn: *const fn (*anyopaque, std.mem.Allocator, ProgressRequest, operation.RequestContext) anyerror!Progress,
    boundary_dispatch: Boundary.Dispatch = Boundary.local_dispatch,

    const VTable = struct { read: @FieldType(ProgressPort, "read_fn") };
    const Boundary = local.runtime_callback_abi.Boundary(VTable);

    pub fn read(self: ProgressPort, alloc: std.mem.Allocator, request: ProgressRequest, context: operation.RequestContext) !Progress {
        return Boundary.call("read", self.boundary_dispatch, self.read_fn, .{ self.ptr, alloc, request, context });
    }
};

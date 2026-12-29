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

//! A merge is a successor with two existing parents. The donor must have
//! signed a frozen primary image before the receiver can begin copying. The
//! only durable work cursor is in the receiver's ordered storage transaction.
const std = @import("std");
const local = @import("antfly_local_sources");
const types = local.storage_db_types;
const visibility = local.storage_db_apply_receipts.visibility;
const contract = local.storage_db_merge_contract;
const TimelineDocument = contract.TimelineDocument;
const Page = contract.TimelinePage;
const Copy = contract.TimelineCopy;
const entries = @import("statement_entry.zig");
const activation = @import("../metadata/storage/statement_activation.zig");
const Split = activation.Split;
const rpc = @import("../api/distributed_txn.zig");
const Request = local.api_operation.RequestContext;
const Namespace = local.storage_db_doc_identity_namespace.Namespace;
const digest = local.storage_statement_read_fence.RankedRead.rangeDigest;

// Only a deterministic copy failure can cancel the current freeze. Storage,
// leadership and delivery failures retain the durable cursor for retry.
pub fn incompatible(err: anyerror) bool {
    return switch (err) {
        error.UnsupportedTimelineEffect, error.InvalidMergeCheckpoint, error.InvalidMergePage, error.InvalidTimestamp, error.InvalidInternalUserKey, error.InvalidReplicatedBatch, error.InvalidBatchRequest => true,
        else => false,
    };
}

pub const Step = struct {
    // An empty payload means this parent is ready for the ordinary seal or
    // release. No proposal or network state outlives the operation.
    stage: ?[]const u8 = null,
    sequence: u64 = 0,
    copy: ?[32]u8 = null,
};

fn interval(cut: Split, donor: bool) types.ByteRange {
    return if (donor == cut.donor_left)
        .{ .start = cut.start, .end = cut.boundary }
    else
        .{ .start = cut.boundary, .end = cut.end };
}

fn namespace(table: u64, route: activation.Range) Namespace {
    return .{ .table_id = table, .shard_id = route.shard, .range_id = route.range };
}

fn checkPage(rows: []const TimelineDocument, range: types.ByteRange, after: ?[]const u8) !void {
    if (rows.len > TimelineDocument.max_rows) return error.InvalidMergeCheckpoint;
    var total: usize = 0;
    var last = after;
    for (rows) |row| {
        if (row.key.len == 0 or row.key.len > TimelineDocument.max_cursor_bytes or
            !range.contains(row.key) or (last != null and !std.mem.lessThan(u8, last.?, row.key)))
            return error.InvalidMergeCheckpoint;
        total +|= TimelineDocument.size(row.key, row.value);
        last = row.key;
    }
    if (total > TimelineDocument.max_row_bytes or (rows.len > 1 and total > TimelineDocument.max_bytes))
        return error.InvalidMergeCheckpoint;
}

/// Preserve logical bytes, including binary keys and the donor's source
/// timestamp. The wire frame is private to the bounded installation RPC.
pub fn encodePage(a: std.mem.Allocator, page: Page, range: types.ByteRange, after: ?[]const u8) ![]u8 {
    try checkPage(page.rows, range, after);
    var buf: std.Io.Writer.Allocating = .init(a);
    errdefer buf.deinit();
    const w = &buf.writer;
    try w.writeAll("AMP1");
    try w.writeInt(u64, page.version_floor, .big);
    try w.writeInt(u16, @intCast(page.rows.len), .big);
    for (page.rows) |row| {
        try w.writeInt(u32, @intCast(row.key.len), .big);
        try w.writeInt(u32, @intCast(row.value.len), .big);
        try w.writeAll(row.key);
        try w.writeAll(row.value);
        try w.writeByte(@intFromBool(row.timestamp != null));
        if (row.timestamp) |ts| {
            try w.writeInt(u64, ts.version, .big);
            try w.writeAll(&ts.source);
        }
    }
    return buf.toOwnedSlice();
}

fn decodePage(a: std.mem.Allocator, bytes: []const u8, range: types.ByteRange, after: ?[]const u8) !Page {
    var in = std.Io.Reader.fixed(bytes);
    if (!std.mem.eql(u8, try in.take(4), "AMP1")) return error.InvalidMergeCheckpoint;
    const floor = try in.takeInt(u64, .big);
    const count = try in.takeInt(u16, .big);
    if (count > TimelineDocument.max_rows) return error.InvalidMergeCheckpoint;
    const rows = try a.alloc(TimelineDocument, count);
    errdefer a.free(rows);
    for (rows) |*row| {
        const k = try in.takeInt(u32, .big);
        const v = try in.takeInt(u32, .big);
        if (k > TimelineDocument.max_cursor_bytes or k +| v > TimelineDocument.max_row_bytes) return error.InvalidMergeCheckpoint;
        row.* = .{
            .key = try in.take(k),
            .value = try in.take(v),
            .timestamp = switch (try in.takeByte()) {
                0 => null,
                1 => .{ .version = try in.takeInt(u64, .big), .source = (try in.take(16))[0..16].* },
                else => return error.InvalidMergeCheckpoint,
            },
        };
    }
    if (in.seek != bytes.len) return error.InvalidMergeCheckpoint;
    try checkPage(rows, range, after);
    return .{ .rows = rows, .version_floor = floor };
}

/// Position and incarnation must still be the exact sealed parent. Check
/// again after reading so retirement or owner replacement cannot splice
/// a new page into an older image.
pub fn serve(a: std.mem.Allocator, verifier: anytype, freeze: Split.Freeze, group: u64, read: rpc.MergePageRead, request: Request) ![]u8 {
    const cut = freeze.split;
    if (cut.kind != .merge or cut.source != group or freeze.sequence != 0) return error.InvalidTableTransitionFence;
    const plan = try cut.prepare(a, activation.Receipt.from(freeze.prior), freeze.prior);
    const donor = plan.prior.ranges[plan.parent_start + 1 - plan.receiver_slot];
    const lineage = (try plan.prior.timeline()).lineage;
    const after = try read.cursor(a);
    const expected = try Split.Frozen.mergeSeal(&plan, donor, 0, read.copy);
    const before = try verifier.drainedParent(lineage, donor.bounds);
    if (before.position.index != read.index or !std.meta.eql(before.owner.incarnation, try donor.domain(plan.prior.table)) or
        !std.meta.eql(before.seal orelse return error.InvalidTimelineOwner, expected)) return error.InvalidTimelineOwner;
    const range = interval(cut, true);
    if (after) |key| if (!range.contains(key)) return error.InvalidInstallRequest;
    const page = try verifier.mergePage(a, range, after);
    try request.ensureActive();
    if (!std.meta.eql(before, try verifier.drainedParent(lineage, donor.bounds))) return error.InvalidTimelinePosition;
    return encodePage(a, page, range, after);
}

const Transfer = struct {
    cut: Split,
    donor: activation.Range,
    receiver: activation.Range,
    table: u64,
    term: u64,
    sequence: u64,
    copy: [32]u8,
    floor: u64,

    fn batch(self: *const Transfer) types.BatchRequest {
        return .{
            .sync_level = .write,
            .timestamp_ns = 1,
            .document_version_scheme = .revision_v1,
            .merge_replication = .{
                .transition_id = self.cut.transition,
                .donor_group_id = self.donor.group,
                .receiver_group_id = self.receiver.group,
                .identity_namespace = namespace(self.table, self.receiver),
                .copy_attempt = .{ .donor_term = self.term, .sequence = self.cut.attempt },
            },
        };
    }

    fn checkpoint(self: *const Transfer, kind: types.MergeReplicationCheckpoint.Kind) types.BatchRequest {
        var req = self.batch();
        const range = interval(self.cut, false);
        req.merge_checkpoint = .{
            .kind = kind,
            .transition_id = self.cut.transition,
            .donor_group_id = self.donor.group,
            .receiver_group_id = self.receiver.group,
            .copy_attempt = req.merge_replication.?.copy_attempt,
            .receiver_base_start = range.start,
            .receiver_base_end = range.end,
            .merged_start = self.cut.start,
            .merged_end = self.cut.end,
            .bootstrap_applied_index = if (kind == .bootstrap_complete) self.sequence else 0,
            .page_receiver_namespace = namespace(self.table, self.receiver),
            .page_source = .{ .namespace = namespace(self.table, self.donor), .applied_index = self.sequence, .pin_digest = self.copy },
            .timeline_version_floor = self.floor,
        };
        return req;
    }

    fn fetch(self: *const Transfer, a: std.mem.Allocator, server: anytype, input: anytype, endpoint: Split.Donor, after: ?[]const u8, request: Request) !Page {
        const codec = std.base64.standard.Encoder;
        const cursor = if (after) |key| codec.encode(try a.alloc(u8, codec.calcSize(key.len)), key) else "";
        const read = rpc.MergePageRead{ .copy = self.copy, .index = self.sequence, .after_base64 = cursor };
        const raw = try server.readMergePage(a, input, self.donor, endpoint, read, request);
        return decodePage(a, raw, interval(self.cut, true), after);
    }
};

/// Called without holding a native owner, consensus driver or proposal
/// lock. Return at most one bounded, predecessor-checked ordered mutation.
/// The caller reacquires consensus and the metadata grant before the next
/// step. A lost acknowledgement cannot create an independent copy cursor.
pub fn prepare(a: std.mem.Allocator, server: anytype, input: anytype, grant: Split.ParentGrant, verifier: anytype, target: entries.Target, point: visibility.Progress, plan: *const Split.Prepared, route: activation.Range, request: Request) !Step {
    const freeze = grant.descriptor.frozen;
    if (plan.kind != .merge) return .{ .sequence = freeze.sequence };
    const cut = freeze.split;
    if (route.group == plan.source) {
        if (input.retire) return .{};
        const copy = if (point.seal) |seal| seal.copy else try verifier.mergeDigest(a, interval(cut, true), null);
        if (!std.meta.eql(point, try verifier.drainedParent(point.owner.lineage, route.bounds)))
            return error.InvalidTimelinePosition;
        return .{ .copy = copy };
    }
    if (route.group != plan.destination) return .{};
    const donor_ordinal = plan.parent_start + 1 - plan.receiver_slot;
    const donor = plan.prior.ranges[donor_ordinal];
    const held = try verifier.mergeProgress(a);
    if (held == null) {
        if (point.seal != null) return error.InvalidTimelineOwner;
        if (input.retire) return .{};
        const endpoint = grant.donor orelse return error.InvalidTimelineOwner;
        const certificate = try server.readMergeCertificate(a, input, donor, endpoint, request);
        try certificate.verify(plan, donor_ordinal, 0, endpoint.key);
        const old = certificate.progress;
        var transfer = Transfer{ .cut = cut, .table = plan.prior.table, .donor = donor, .receiver = route, .term = old.position.term, .sequence = old.position.index, .copy = (old.seal orelse return error.InvalidTimelineOwner).copy, .floor = 0 };
        // Even a completely deleted donor owns a version allocation floor.
        const first = try transfer.fetch(a, server, input, endpoint, null, request);
        transfer.floor = first.version_floor;
        return .{ .stage = try entries.MergeCopy.encode(a, target, point, route.bounds, transfer.checkpoint(.begin_copy)) };
    }
    const active = interval(cut, false);
    const source = interval(cut, true);
    const prior = held.?;
    const transfer = Transfer{ .cut = cut, .table = plan.prior.table, .donor = donor, .receiver = route, .term = prior.state.copy_attempt.donor_term, .sequence = prior.state.bootstrap_applied_index, .copy = prior.donor_copy, .floor = prior.version_floor };
    const begin = transfer.checkpoint(.begin_copy);
    try prior.requireSame(try Copy.fromCheckpoint(begin.merge_checkpoint.?, begin.merge_replication.?, active));

    if (input.retire) {
        // The release must be ordered before rollback, and the metadata
        // worker cannot retire the donor until both operations have applied.
        if (point.seal != null) return .{};
        return .{ .stage = try entries.MergeCopy.encode(a, target, point, route.bounds, transfer.checkpoint(.rollback)) };
    }
    if (prior.state.bootstrap_complete) {
        const expected = try Split.Frozen.mergeSeal(plan, route, transfer.sequence, transfer.copy);
        if (!std.meta.eql(expected.copy, try prior.sealCopy(active))) return error.InvalidTimelineOwner;
        return .{ .sequence = transfer.sequence, .copy = transfer.copy };
    }
    if (point.seal != null) return error.InvalidTimelineOwner;
    var batch = transfer.batch();
    if (prior.last_key == null) {
        // Stale rows from a previous range incarnation are invisible to
        // ordinary queries. Scrub them before writing the first new row.
        const stale = try verifier.mergePage(a, source, null);
        if (stale.rows.len != 0) {
            try checkPage(stale.rows, source, null);
            const deletes = try a.alloc([]const u8, stale.rows.len);
            for (stale.rows, deletes) |row, *key| key.* = row.key;
            batch.deletes = deletes;
            return .{ .stage = try entries.MergeCopy.encode(a, target, point, route.bounds, batch) };
        }
    }
    const page = try transfer.fetch(a, server, input, grant.donor orelse return error.InvalidTimelineOwner, prior.last_key, request);
    if (page.version_floor != transfer.floor) return error.InvalidTimelinePosition;
    if (page.rows.len != 0)
        return .{ .stage = try entries.MergeCopy.encodeDocuments(a, target, point, route.bounds, batch, page.rows) };
    // Detect an incomplete or corrupt image before submitting the final
    // checkpoint. Every replica also verifies it during ordered apply.
    const actual = try verifier.mergeDigest(a, source, transfer.floor);
    if (!std.meta.eql(actual, transfer.copy)) return error.InvalidMergeCheckpoint;
    return .{ .stage = try entries.MergeCopy.encode(a, target, point, route.bounds, transfer.checkpoint(.bootstrap_complete)) };
}

test "ordered merge pages bind bounds, ordering, versions and binary values" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const range: types.ByteRange = .{ .start = "a", .end = "p" };
    const rows = [_]TimelineDocument{
        .{ .key = "b\xff", .value = "{ \"n\": 1 }", .timestamp = .{ .version = 71, .source = @splat(255) } },
        .{ .key = "c", .value = "{}", .timestamp = null },
    };
    const page = Page{ .rows = &rows, .version_floor = 79 };
    const frame = try encodePage(a, page, range, "a");
    try std.testing.expectEqualDeep(page, try decodePage(a, frame, range, "a"));
    try std.testing.expectError(error.InvalidMergeCheckpoint, decodePage(a, frame, range, "c"));
    try std.testing.expectError(error.InvalidMergeCheckpoint, decodePage(a, frame, .{ .start = "", .end = "c" }, null));
    try std.testing.expectError(error.InvalidMergeCheckpoint, decodePage(a, try std.mem.concat(a, u8, &.{ frame, "!" }), range, null));
    const empty = Page{ .rows = &.{}, .version_floor = 108 };
    try std.testing.expectEqualDeep(empty, try decodePage(a, try encodePage(a, empty, range, "d"), range, "d"));
}

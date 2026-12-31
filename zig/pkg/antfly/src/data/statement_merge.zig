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
    start_drain: bool = false,

    pub fn sealCommand(step: Step, plan: *const Split.Prepared, group: u64, point: visibility.Progress, retire: bool, root: u128) !entries.SealCommand {
        var command = try entries.SealCommand.forParent(plan, group, step.sequence, step.copy, point, if (retire) .release else .freeze, if (retire) root else null);
        if (step.start_drain) {
            if (retire or group != plan.source or plan.kind != .merge or point.seal != null) return error.InvalidTimelineOwner;
            command.seal.drain = .{ .transition = plan.transition, .receiver = plan.destination };
        }
        return command;
    }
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

fn checkPage(a: std.mem.Allocator, rows: []const TimelineDocument, range: types.ByteRange, after: ?[]const u8) !usize {
    if (rows.len > TimelineDocument.max_rows) return error.InvalidMergeCheckpoint;
    var total: usize = 0;
    var vectors: usize = 0;
    var last = after;
    for (rows) |row| {
        if (!TimelineDocument.validKey(row.key) or !range.contains(row.key) or
            (last != null and !std.mem.lessThan(u8, last.?, row.key)))
            return error.InvalidMergeCheckpoint;
        vectors +|= row.vectors.len;
        if (vectors > TimelineDocument.max_vectors) return error.InvalidMergeCheckpoint;
        total +|= row.transferSize();
        try row.validateVectors(a);
        last = row.key;
    }
    if (total > TimelineDocument.max_row_bytes or (rows.len > 1 and total > TimelineDocument.max_bytes))
        return error.InvalidMergeCheckpoint;
    return vectors;
}

/// Preserve logical bytes, including binary keys and the donor's source
/// timestamp. The wire frame is private to the bounded installation RPC.
pub fn encodePage(a: std.mem.Allocator, page: Page, range: types.ByteRange, after: ?[]const u8) ![]u8 {
    const vectors = try checkPage(a, page.rows, range, after);
    var buf: std.Io.Writer.Allocating = .init(a);
    errdefer buf.deinit();
    const w = &buf.writer;
    // AMP2 carries a bounded, row-aligned sequence of binary index keys
    // and values. A document with no vectors has an explicit zero count.
    try w.writeAll("AMP2");
    try w.writeInt(u64, page.version_floor, .big);
    try w.writeInt(u16, @intCast(page.rows.len), .big);
    try w.writeInt(u16, @intCast(vectors), .big);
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
        try w.writeInt(u16, @intCast(row.vectors.len), .big);
        for (row.vectors) |vector| {
            try w.writeInt(u32, @intCast(vector.key.len), .big);
            try w.writeInt(u32, @intCast(vector.value.len), .big);
            try w.writeAll(vector.key);
            try w.writeAll(vector.value);
        }
    }
    return buf.toOwnedSlice();
}

fn decodePage(a: std.mem.Allocator, bytes: []const u8, range: types.ByteRange, after: ?[]const u8) !Page {
    var in = std.Io.Reader.fixed(bytes);
    if (!std.mem.eql(u8, try in.take(4), "AMP2")) return error.InvalidMergeCheckpoint;
    const floor = try in.takeInt(u64, .big);
    const count = try in.takeInt(u16, .big);
    if (count > TimelineDocument.max_rows) return error.InvalidMergeCheckpoint;
    const total = try in.takeInt(u16, .big);
    if (total > TimelineDocument.max_vectors) return error.InvalidMergeCheckpoint;
    const vectors = try a.alloc(contract.TimelineVector, total);
    errdefer a.free(vectors);
    var remaining = vectors;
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
        const n = try in.takeInt(u16, .big);
        if (n > remaining.len) return error.InvalidMergeCheckpoint;
        for (remaining[0..n]) |*vector| {
            const key = try in.takeInt(u32, .big);
            const value = try in.takeInt(u32, .big);
            if (key +| value > TimelineDocument.max_row_bytes) return error.InvalidMergeCheckpoint;
            vector.* = .{ .key = try in.take(key), .value = try in.take(value) };
        }
        row.vectors = remaining[0..n];
        remaining = remaining[n..];
    }
    if (in.seek != bytes.len or remaining.len != 0) return error.InvalidMergeCheckpoint;
    _ = try checkPage(a, rows, range, after);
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
    if (read.ledger_request) |pull| {
        const cohort = try verifier.mergeCohort(a, range, .{
            .scope = plan.mergeScope(),
            .incarnation = plan.prior.incarnation,
            .ledger = .{ .export_page = pull },
        });
        const frame = cohort.ledger_page orelse return error.InvalidMergeCheckpoint;
        errdefer a.free(frame);
        try request.ensureActive();
        if (!std.meta.eql(before, try verifier.drainedParent(lineage, donor.bounds))) return error.InvalidTimelinePosition;
        return frame;
    }
    const page = try verifier.mergePage(a, range, after);
    try request.ensureActive();
    if (!std.meta.eql(before, try verifier.drainedParent(lineage, donor.bounds))) return error.InvalidTimelinePosition;
    const encoded = try encodePage(a, page, range, after);
    errdefer a.free(encoded);
    try request.ensureActive();
    return encoded;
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

    fn fromCheckpoint(plan: *const Split.Prepared, cut: Split, route: activation.Range, prior: Copy) !Transfer {
        const donor = plan.prior.ranges[plan.parent_start + 1 - plan.receiver_slot];
        const transfer = Transfer{ .cut = cut, .table = plan.prior.table, .donor = donor, .receiver = route, .term = prior.state.copy_attempt.donor_term, .sequence = prior.state.bootstrap_applied_index, .copy = prior.donor_copy, .floor = prior.version_floor };
        const begin = try transfer.checkpoint(.begin_copy);
        try prior.requireSame(try Copy.fromCheckpoint(begin.merge_checkpoint.?, begin.merge_replication.?, interval(cut, false)));
        return transfer;
    }

    fn requireComplete(self: *const Transfer, plan: *const Split.Prepared, prior: Copy) !visibility.SourceSeal {
        const expected = try Split.Frozen.mergeSeal(plan, self.receiver, self.sequence, self.copy);
        if (!std.meta.eql(expected.copy, try prior.sealCopy(interval(self.cut, false)))) return error.InvalidTimelineOwner;
        return expected;
    }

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

    fn checkpoint(self: *const Transfer, kind: types.MergeReplicationCheckpoint.Kind) !types.BatchRequest {
        var req = self.batch();
        const range = interval(self.cut, false);
        const donor = namespace(self.table, self.donor);
        const receiver = namespace(self.table, self.receiver);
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
            .page_receiver_namespace = receiver,
            .page_source = .{ .namespace = donor, .applied_index = self.sequence, .pin_digest = self.copy },
            .timeline_sibling_domain = if (donor.eql(receiver)) try self.donor.domain(self.table) else null,
            .timeline_version_floor = self.floor,
        };
        return req;
    }

    fn fetch(self: *const Transfer, a: std.mem.Allocator, server: anytype, input: anytype, endpoint: Split.Donor, after: ?[]const u8, request: Request) !Page {
        const codec = std.base64.standard.Encoder;
        const cursor = if (after) |key| codec.encode(try a.alloc(u8, codec.calcSize(key.len)), key) else "";
        const read = rpc.MergePageRead{ .copy = self.copy, .index = self.sequence, .after_base64 = cursor };
        const raw = try server.readMergePage(a, input, self.donor, endpoint, read, request);
        try request.ensureActive();
        var page = try decodePage(a, raw, interval(self.cut, true), after);
        if (comptime @hasDecl(@import("root"), "statement_test_faults") and @import("root").statement_test_faults) {
            if (after != null) try server.injectStaleMergeVersion(a, self.table, self.donor.group, read, &page);
        }
        try request.ensureActive();
        return page;
    }
};

/// Called without holding a native owner, consensus driver or proposal
/// lock. Return at most one bounded, predecessor-checked ordered mutation.
/// The caller reacquires consensus and the metadata grant before the next
/// step. A lost acknowledgement cannot create an independent copy cursor.
const CopyAdmission = struct {
    term: u64,
    index: u64,
    publication: contract.VectorPublication,
};

pub fn prepare(a: std.mem.Allocator, store: anytype, admission: CopyAdmission, server: anytype, input: anytype, grant: Split.ParentGrant, verifier: anytype, target: entries.Target, point: visibility.Progress, plan: *const Split.Prepared, route: activation.Range, request: Request) !Step {
    try request.ensureActive();
    const step = prepareStep(a, admission.publication, server, input, grant, verifier, target, point, plan, route, request) catch |err| {
        if (input.retire or plan.kind != .merge) return err;
        return copyFailure(err, verifier, point, route.bounds, request);
    };
    errdefer if (step.stage) |bytes| a.free(bytes);
    try request.ensureActive();
    // Use the follower decoder before proposing a copy. Only a refusal at
    // this exact prefix can vote to roll back an unsealed handoff.
    if (step.stage) |bytes| {
        store.checkStatementHandoff(a, route.group, admission.term, admission.index, bytes) catch |err| {
            if (input.retire) return err;
            return copyFailure(err, verifier, point, route.bounds, request);
        };
        try request.ensureActive();
    }
    return step;
}

/// Lost receipts are reconstructed from the ordered seal. Never run page
/// preparation or nominate another donor when replaying a frozen receipt.
/// Frozen.sign checks the plan, bounds, placement and owner domain. The
/// receiver must additionally prove its complete original copy cursor.
pub fn sealedSequence(a: std.mem.Allocator, verifier: anytype, freeze: Split.Freeze, plan: *const Split.Prepared, route: activation.Range, point: visibility.Progress) !u64 {
    const seal = point.seal orelse return error.InvalidTimelineOwner;
    if (plan.kind != .merge) return freeze.sequence;
    if (route.group != plan.destination) return 0;
    const prior = try verifier.mergeProgress(a) orelse return error.InvalidTimelineOwner;
    const transfer = try Transfer.fromCheckpoint(plan, freeze.split, route, prior);
    if (!std.meta.eql(seal, try transfer.requireComplete(plan, prior))) return error.InvalidTimelineOwner;
    return transfer.sequence;
}

// A concurrent attempt can commit this exact page during a donor RPC.
// Only a failure observed at the original ordered prefix can authorize
// retirement. A new cursor or seal requires a fresh metadata grant.
fn copyFailure(cause: anyerror, verifier: anytype, point: visibility.Progress, bounds: [32]u8, request: Request) anyerror {
    if (!incompatible(cause)) return cause;
    request.ensureActive() catch |err| return err;
    const current = verifier.drainedParent(point.owner.lineage, bounds) catch |err|
        return if (incompatible(err)) error.InvalidTimelinePosition else err;
    request.ensureActive() catch |err| return err;
    if (!std.meta.eql(point, current)) return error.InvalidTimelinePosition;
    std.log.warn("ordered merge copy ineligible at index={d} err={s}", .{ point.position.index, @errorName(cause) });
    return cause;
}

fn prepareStep(a: std.mem.Allocator, publication_mode: contract.VectorPublication, server: anytype, input: anytype, grant: Split.ParentGrant, verifier: anytype, target: entries.Target, point: visibility.Progress, plan: *const Split.Prepared, route: activation.Range, request: Request) !Step {
    const freeze = grant.descriptor.frozen;
    if (plan.kind != .merge) return .{ .sequence = freeze.sequence };
    if (route.group != plan.source and route.group != plan.destination) return .{};
    const cut = freeze.split;
    const pair = plan.prior.ranges[plan.parent_start..][0..2];
    const donor_ordinal = plan.parent_start + 1 - plan.receiver_slot;
    const donor = pair[1 - plan.receiver_slot];
    const query = contract.TimelineMergeQuery{ .scope = plan.mergeScope(), .incarnation = plan.prior.incarnation };
    if (route.group == plan.source) {
        if (input.retire) return .{};
        if (point.seal) |seal| {
            if (seal.drain) |pending| {
                if (pending.transition != plan.transition or pending.receiver != plan.destination) return error.InvalidTimelineOwner;
                const cohort = try verifier.mergeCohort(a, interval(cut, true), query);
                if (cohort.history_pending) return error.ReadUnavailable;
            }
            if (!std.meta.eql(point, try verifier.drainedParent(point.owner.lineage, route.bounds)))
                return error.InvalidTimelinePosition;
            return .{ .copy = seal.copy };
        }
        const source = interval(cut, true);
        const cohort = try verifier.mergeCohort(a, source, query);
        const copy = try cohort.bind(try verifier.mergeDigest(a, source, null, publication_mode));
        if (!std.meta.eql(point, try verifier.drainedParent(point.owner.lineage, route.bounds)))
            return error.InvalidTimelinePosition;
        return .{ .copy = copy, .start_drain = cohort.history_pending };
    }
    const held = try verifier.mergeProgress(a);
    if (held == null) {
        if (point.seal != null) return error.InvalidTimelineOwner;
        if (input.retire) return .{};
        // The projection checks the command encoding, but only the mounted
        // primary can prove that it may actually install the checkpoint.
        _ = try verifier.mergeCohort(a, interval(cut, false), query);
        const endpoint = grant.donor orelse return error.InvalidTimelineOwner;
        const certificate = try server.readMergeCertificate(a, input, donor, endpoint, request);
        try certificate.verify(plan, donor_ordinal, 0, endpoint.key);
        const old = certificate.progress;
        var transfer = Transfer{ .cut = cut, .table = plan.prior.table, .donor = donor, .receiver = route, .term = old.position.term, .sequence = old.position.index, .copy = (old.seal orelse return error.InvalidTimelineOwner).copy, .floor = 0 };
        // Even a completely deleted donor owns a version allocation floor.
        const first = try transfer.fetch(a, server, input, endpoint, null, request);
        transfer.floor = first.version_floor;
        return .{ .stage = try entries.MergeCopy.encode(a, target, point, route.bounds, try transfer.checkpoint(.begin_copy)) };
    }
    const source = interval(cut, true);
    const prior = held.?;
    const transfer = try Transfer.fromCheckpoint(plan, cut, route, prior);

    if (input.retire) {
        // The release must be ordered before rollback, and the metadata
        // worker cannot retire the donor until both operations have applied.
        if (point.seal != null) return .{};
        return .{ .stage = try entries.MergeCopy.encode(a, target, point, route.bounds, try transfer.checkpoint(.rollback)) };
    }
    if (prior.state.bootstrap_complete) {
        _ = try transfer.requireComplete(plan, prior);
        return .{ .sequence = transfer.sequence, .copy = transfer.copy };
    }
    if (point.seal != null) return error.InvalidTimelineOwner;
    var batch = transfer.batch();
    if (prior.last_key == null) {
        // Stale rows from a previous range incarnation are invisible to
        // ordinary queries. Scrub them before writing the first new row.
        const stale = try verifier.mergePage(a, source, null);
        if (stale.rows.len != 0) {
            _ = try checkPage(a, stale.rows, source, null);
            const deletes = try a.alloc([]const u8, stale.rows.len);
            for (stale.rows, deletes) |row, *key| key.* = row.key;
            batch.deletes = deletes;
            return .{ .stage = try entries.MergeCopy.encode(a, target, point, route.bounds, batch) };
        }
    }
    const page = try transfer.fetch(a, server, input, grant.donor orelse return error.InvalidTimelineOwner, prior.last_key, request);
    if (page.version_floor != transfer.floor) return error.InvalidTimelinePosition;
    if (page.rows.len != 0) {
        const staged = try entries.MergeCopy.encodeDocuments(a, target, point, route.bounds, batch, page.rows);
        errdefer a.free(staged);
        if (publication_mode == .atomic_only) {
            for (page.rows) |row| for (row.vectors) |sidecar| {
                if (try sidecar.progressive()) return error.UnsupportedTimelineEffect;
            };
        }
        // An omitted artifact is just as significant as a mismatched one.
        try verifier.checkMergeVectors(a, page.rows);
        return .{ .stage = staged };
    }
    // Detect an incomplete or corrupt image before submitting the final
    // checkpoint. Every replica also verifies it during ordered apply.
    const cohort = try verifier.mergeCohort(a, interval(cut, false), query);
    if (cohort.ledger_request) |pull| {
        const endpoint = grant.donor orelse return error.InvalidTimelineOwner;
        const read = rpc.MergePageRead{ .copy = transfer.copy, .index = transfer.sequence, .ledger_request = pull };
        const frame = try server.readMergePage(a, input, donor, endpoint, read, request);
        try request.ensureActive();
        var check = query;
        check.ledger = .{ .validate_page = .{
            .predecessor = point.position.index,
            .pin = transfer.copy,
            .frame = frame,
        } };
        const checked = try verifier.mergeCohort(a, interval(cut, false), check);
        // Check the manifest against the signed donor seal before ordering
        // any ledger rows. Continuations only need the durable cursor.
        if (checked.ledger != null) {
            try checked.requireCopy(try verifier.mergeDigest(a, source, transfer.floor, publication_mode), transfer.copy);
        }
        try request.ensureActive();
        var next = try transfer.checkpoint(.begin_copy);
        next.merge_checkpoint.?.timeline_dag_page = frame;
        return .{ .stage = try entries.MergeCopy.encode(a, target, point, route.bounds, next) };
    }
    try cohort.requireCopy(try verifier.mergeDigest(a, source, transfer.floor, publication_mode), transfer.copy);
    return .{ .stage = try entries.MergeCopy.encode(a, target, point, route.bounds, try transfer.checkpoint(.bootstrap_complete)) };
}

test "ordered merge refusal must still belong to the observed parent prefix" {
    const Time = @FieldType(visibility.Progress, "last");
    const before = visibility.Progress{
        .owner = .{ .lineage = @splat(2), .incarnation = @splat(3) },
        .position = .{ .term = 4, .index = 5 },
        .last = Time.tick(7),
        .closed = Time.tick(10),
    };
    const Fixture = struct {
        point: visibility.Progress,
        reads: usize = 0,

        pub fn drainedParent(self: *@This(), lineage: [16]u8, bounds: [32]u8) !visibility.Progress {
            try std.testing.expectEqualDeep(self.point.owner.lineage, lineage);
            try std.testing.expectEqualDeep(@as([32]u8, @splat(1)), bounds);
            self.reads += 1;
            return self.point;
        }
    };
    var current = Fixture{ .point = before };
    try std.testing.expect(copyFailure(error.InvalidMergePage, &current, before, @splat(1), .{}) == error.InvalidMergePage);
    current.point.position.index += 1;
    try std.testing.expect(copyFailure(error.InvalidMergePage, &current, before, @splat(1), .{}) == error.InvalidTimelinePosition);
    try std.testing.expect(copyFailure(error.InvalidMergePage, &current, before, @splat(1), .{ .deadline_ns = 0 }) == error.DeadlineExceeded);
    try std.testing.expect(copyFailure(error.OutOfMemory, &current, before, @splat(1), .{}) == error.OutOfMemory);
    try std.testing.expectEqual(@as(usize, 2), current.reads);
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
    try std.testing.expectEqualStrings("AMP2", frame[0..4]);
    try std.testing.expectEqualDeep(page, try decodePage(a, frame, range, "a"));
    try std.testing.expectError(error.InvalidMergeCheckpoint, decodePage(a, frame, range, "c"));
    try std.testing.expectError(error.InvalidMergeCheckpoint, decodePage(a, frame, .{ .start = "", .end = "c" }, null));
    try std.testing.expectError(error.InvalidMergeCheckpoint, decodePage(a, try std.mem.concat(a, u8, &.{ frame, "!" }), range, null));
    const empty = Page{ .rows = &.{}, .version_floor = 108 };
    try std.testing.expectEqualDeep(empty, try decodePage(a, try encodePage(a, empty, range, "d"), range, "d"));

    var indexed = rows;
    const vectors = [_]contract.TimelineVector{.{
        .key = try local.storage_internal_keys.embeddingArtifactKeyForDocumentAlloc(a, "c", "dense"),
        .value = try local.storage_db_enrichment_artifact_codec.encodeAuthoredDenseEmbeddingAlloc(a, &.{ 1, 0 }),
    }};
    indexed[1].vectors = &vectors;
    const with_vectors = Page{ .rows = &indexed, .version_floor = 79 };
    const payload = try encodePage(a, with_vectors, range, "a");
    try std.testing.expectEqualDeep(with_vectors, try decodePage(a, payload, range, "a"));
    // An inconsistent total cannot move a vector to the preceding row,
    // leave unused entries or allocate beyond the bounded page.
    for ([_]u16{ 0, 2, TimelineDocument.max_vectors + 1 }) |invalid| {
        std.mem.writeInt(u16, payload[14..16], invalid, .big);
        try std.testing.expectError(error.InvalidMergeCheckpoint, decodePage(a, payload, range, "a"));
    }
    frame[3] = '1';
    try std.testing.expectError(error.InvalidMergeCheckpoint, decodePage(a, frame, range, "a"));
}

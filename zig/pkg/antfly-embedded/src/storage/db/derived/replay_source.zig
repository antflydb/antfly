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
const stable_sort = @import("../../../common/stable_sort.zig");
const Allocator = std.mem.Allocator;
const backend_erased = @import("../../backend_erased.zig");
const change_journal_mod = @import("change_journal.zig");
const docstore_mod = @import("../../docstore.zig");
const internal_keys = @import("../../internal_keys.zig");
const mem_backend_mod = @import("../../mem_backend.zig");
const platform_time = @import("antfly_platform").time;

pub const TargetHint = change_journal_mod.TargetHint;

/// Exact projection frontier for artifact-backed consumers. Missing markers
/// require the legacy kind-wide fallback, including stores predating the
/// primary watermark. Primary mutations fence deletes/replacements even when
/// no replacement artifact has been produced yet. Reads share one snapshot.
pub fn artifactTargetAtCut(alloc: Allocator, read: anytype, names: []const []const u8, applied: u64, budget: ?*@import("../artifact_scan_budget.zig").Budget) !?u64 {
    if (names.len == 0) return null;
    if (budget) |b| try b.consume(internal_keys.primary_source_revision_key.len + @sizeOf(u64));
    const primary = read.get(&internal_keys.primary_source_revision_key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    if (primary.len != @sizeOf(u64)) return error.InvalidArtifactSourceRevision;
    var target = @max(applied, std.mem.readInt(u64, primary[0..8], .big));
    for (names) |name| {
        const key = try internal_keys.artifactSourceRevisionKeyAlloc(alloc, name);
        defer alloc.free(key);
        if (budget) |b| try b.consume(key.len + @sizeOf(u64));
        const raw = read.get(key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        if (raw.len != @sizeOf(u64)) return error.InvalidArtifactSourceRevision;
        target = @max(target, std.mem.readInt(u64, raw[0..8], .big));
    }
    return target;
}

test "privacy scoped readiness requires primary and artifact replay markers" {
    const a = std.testing.allocator;
    const source_key = try internal_keys.artifactSourceRevisionKeyAlloc(a, "A");
    defer a.free(source_key);
    const Read = struct {
        key: []const u8,
        primary: ?[]const u8 = null,
        source: ?[]const u8 = null,
        fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
            if (std.mem.eql(u8, key, &internal_keys.primary_source_revision_key)) return self.primary orelse error.NotFound;
            if (std.mem.eql(u8, key, self.key)) return self.source orelse error.NotFound;
            return error.NotFound;
        }
    };
    var read: Read = .{ .key = source_key };
    try std.testing.expectEqual(@as(?u64, null), try artifactTargetAtCut(a, &read, &.{"A"}, 10, null));
    var primary: [8]u8 = undefined;
    var source: [8]u8 = undefined;
    std.mem.writeInt(u64, &primary, 20, .big);
    std.mem.writeInt(u64, &source, 40, .big);
    read.primary = &primary;
    try std.testing.expectEqual(@as(?u64, null), try artifactTargetAtCut(a, &read, &.{"A"}, 10, null));
    read.source = &source;
    try std.testing.expectEqual(@as(?u64, 40), try artifactTargetAtCut(a, &read, &.{"A"}, 10, null));
    std.mem.writeInt(u64, &primary, 70, .big);
    try std.testing.expectEqual(@as(?u64, 70), try artifactTargetAtCut(a, &read, &.{"A"}, 10, null));
    try std.testing.expectEqual(@as(?u64, 80), try artifactTargetAtCut(a, &read, &.{"A"}, 80, null));
    try std.testing.expectEqual(@as(?u64, null), try artifactTargetAtCut(a, &read, &.{ "A", "missing" }, 10, null));
    read.source = source[0..7];
    try std.testing.expectError(error.InvalidArtifactSourceRevision, artifactTargetAtCut(a, &read, &.{"A"}, 10, null));
}

pub const PendingDocumentGroup = struct {
    // A newer targeted retry cannot suppress an earlier source write.
    coalesced: bool = false,
    first_target_sequence: u64 = 0,

    sequence: u64,
    doc_key: []const u8,

    // Null means at least one ordinary source mutation needs the full plan.
    // Scoped wakes union producer paths when multiple consumers share a row.
    producers: ?std.StringHashMapUnmanaged(Selection) = null,
    // Map keys and consumers live exactly as long as the scope. A later
    // ordinary mutation releases them even within an unbounded read.
    strings: std.heap.ArenaAllocator.State = .init,

    // The resumable worker sees one owner or model per producer. Keep
    // that path inline. Only an unbounded reader merging distinct records
    // ever needs a combined selection.
    const ModelTarget = change_journal_mod.ModelTarget;
    const Selection = union(enum) {
        empty,
        one: []const u8,
        model: *const ModelTarget,
        many: *Combined,

        const Combined = struct {
            owners: std.ArrayListUnmanaged([]const u8) = .empty,
            target: ?ModelTarget = null,
        };

        fn consumers(self: *const @This()) []const []const u8 {
            return switch (self.*) {
                .empty, .model => &.{},
                .one => |*index| index[0..1],
                .many => |list| list.owners.items,
            };
        }

        fn merge(self: *@This(), alloc: Allocator, index: ?[]const u8, target: ?*const ModelTarget) !void {
            if (index == null and target == null) return;
            if (index) |owner| {
                for (self.consumers()) |seen| if (std.mem.eql(u8, seen, owner)) return;
                if (self.* == .empty) {
                    self.* = .{ .one = try alloc.dupe(u8, owner) };
                    return;
                }
            }
            if (self.* != .many) {
                const combined = try alloc.create(Combined);
                combined.* = .{};
                try combined.owners.appendSlice(alloc, self.consumers());
                if (self.* == .model) combined.target = self.model.*;
                self.* = .{ .many = combined };
            }
            if (index) |owner| try self.many.owners.append(alloc, try alloc.dupe(u8, owner));
            if (target) |digest| self.many.target = digest.*;
        }
    };

    pub fn includesProducer(self: *const PendingDocumentGroup, name: []const u8) bool {
        const names = self.producers orelse return true;
        return names.contains(name);
    }

    pub fn modelTarget(self: *const PendingDocumentGroup, name: []const u8) ?*const ModelTarget {
        const producers = self.producers orelse return null;
        return switch (producers.get(name) orelse return null) {
            .model => |target| target,
            .many => |list| if (list.target) |*target| target else null,
            else => null,
        };
    }

    pub fn receiptConsumers(self: *const PendingDocumentGroup, name: []const u8) ?[]const []const u8 {
        const producers = self.producers orelse return null;
        const consumers = producers.getPtr(name) orelse return null;
        const values = consumers.consumers();
        return if (values.len == 0) null else values;
    }

    fn addProducer(self: *@This(), alloc: Allocator, producer: change_journal_mod.ReplayProducer, model: ?*const ModelTarget) !void {
        const names = if (self.producers) |*owned| owned else return;
        var strings = self.strings.promote(alloc);
        defer self.strings = strings.state;
        const entry = try names.getOrPut(alloc, producer.name);
        if (!entry.found_existing) {
            errdefer _ = names.remove(producer.name);
            entry.key_ptr.* = try strings.allocator().dupe(u8, producer.name);
            entry.value_ptr.* = .empty;
        }
        try entry.value_ptr.merge(strings.allocator(), producer.index, model);
    }

    fn addOutputs(self: *@This(), alloc: Allocator, outputs: *change_journal_mod.ReplaySelections.Outputs) !void {
        if (self.producers) |*names| {
            if (names.count() == 0) {
                var strings = self.strings.promote(alloc);
                defer self.strings = strings.state;
                // Check framing before allocating for the list. A single
                // map allocation suffices even on high fan-out rows.
                try names.ensureTotalCapacity(alloc, try outputs.count());
                try outputs.retain(strings.allocator());
                while (try outputs.next()) |producer| {
                    const entry = names.getOrPutAssumeCapacity(producer.name);
                    entry.value_ptr.* = if (outputs.model) |target| .{ .model = target } else if (producer.index) |index| .{ .one = index } else .empty;
                }
                return;
            }
        }
        // Merged records retain only additional names and owners.
        while (try outputs.next()) |producer| try self.addProducer(alloc, producer, outputs.model);
    }

    fn clearProducers(self: *PendingDocumentGroup, alloc: Allocator) void {
        if (self.producers) |*names| {
            self.strings.promote(alloc).deinit();
            self.strings = .init;
            names.deinit(alloc);
            self.producers = null;
        }
    }

    fn merge(self: *PendingDocumentGroup, alloc: Allocator, sequence: u64, scoped: bool) void {
        self.coalesced = self.coalesced or self.sequence != sequence;
        self.sequence = sequence;
        if (!scoped) {
            // Only an ordinary source mutation broadens the plan. A targeted
            // reprocess and index discovery may arrive in either order.
            self.first_target_sequence = 0;
            self.clearProducers(alloc);
        } else if (self.first_target_sequence != 0 and self.producers == null) {
            self.producers = .empty;
        }
    }

    pub fn targets(self: PendingDocumentGroup, generation: u64) bool {
        if (generation == 0) return false;
        if (self.first_target_sequence == 0) return !self.coalesced and generation == self.sequence;
        return generation >= self.first_target_sequence and generation <= self.sequence;
    }
};

pub const StopReplayChunk = error{StopReplayChunk};

const primary_store_fallback_scan_budget_min: usize = 256;
const primary_store_fallback_scan_budget_max: usize = 4096;

pub const MatchingRecordStats = struct {
    matched_entries: usize = 0,
    scanned_entries: usize = 0,
    hint_filter_skips: usize = 0,
    scan_batches: usize = 0,
    last_sequence: u64 = 0,
    /// The batch stopped at its scanned-entry cap, not at the end of the
    /// journal: `last_sequence` is the last record scanned, and records
    /// after it are unexamined. An empty batch with this set proves nothing
    /// about the rest of the journal.
    scan_budget_exhausted: bool = false,

    pub fn add(self: *MatchingRecordStats, other: MatchingRecordStats) void {
        self.matched_entries += other.matched_entries;
        self.scanned_entries += other.scanned_entries;
        self.hint_filter_skips += other.hint_filter_skips;
        self.scan_batches += other.scan_batches;
        self.last_sequence = @max(self.last_sequence, other.last_sequence);
        self.scan_budget_exhausted = self.scan_budget_exhausted or other.scan_budget_exhausted;
    }
};

pub const MatchingCursor = struct {
    /// Statistics from the latest collection attempt, including accepted
    /// entries before a consumer error. Rejected lookahead is not counted.
    last_scan_stats: MatchingRecordStats = .{},
    state: union(enum) {
        journal: JournalMatchingCursor,
        primary_store: PrimaryStoreMatchingCursor,
    },

    pub fn canFollowTail(self: *const MatchingCursor) bool {
        return switch (self.state) {
            .journal => true,
            .primary_store => false,
        };
    }

    pub fn deinit(self: *MatchingCursor, alloc: Allocator) void {
        _ = alloc;
        switch (self.state) {
            .journal => {},
            .primary_store => |*cursor| cursor.deinit(),
        }
        self.* = undefined;
    }

    /// Stops traversal before any record past `sequence`, ahead of hint
    /// filtering, so a bounded probe never reads the unrelated suffix.
    pub fn setUpperSequence(self: *MatchingCursor, sequence: u64) void {
        switch (self.state) {
            .journal => |*cursor| cursor.upper_sequence = sequence,
            .primary_store => |*cursor| cursor.upper_sequence = sequence,
        }
    }

    pub fn forEachNext(
        self: *MatchingCursor,
        max_matched_entries: usize,
        ctx: *anyopaque,
        consume: *const fn (ctx: *anyopaque, sequence: u64, payload: []const u8) anyerror!void,
    ) !MatchingRecordStats {
        self.last_scan_stats = .{};
        return switch (self.state) {
            .journal => |*cursor| journalMatchingCursorForEachNext(
                cursor,
                &self.last_scan_stats,
                max_matched_entries,
                ctx,
                consume,
            ),
            .primary_store => |*cursor| primaryStoreMatchingCursorForEachNext(
                cursor,
                &self.last_scan_stats,
                max_matched_entries,
                ctx,
                consume,
            ),
        };
    }
};

pub const Source = struct {
    /// Optional primary read boundary to honor before replaying newer records.
    publication_boundary: ?*const fn (*anyopaque, []const u8) ?u64 = null,
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        open_matching_cursor: *const fn (
            ptr: *anyopaque,
            alloc: Allocator,
            from_sequence: u64,
            hint: TargetHint,
        ) anyerror!MatchingCursor,
        for_each_matching_record: *const fn (
            ptr: *anyopaque,
            alloc: Allocator,
            from_sequence: u64,
            hint: TargetHint,
            max_matched_entries: usize,
            ctx: *anyopaque,
            consume: *const fn (ctx: *anyopaque, sequence: u64, payload: []const u8) anyerror!void,
        ) anyerror!MatchingRecordStats,
        latest_matching_sequence: *const fn (
            ptr: *anyopaque,
            alloc: Allocator,
            from_sequence: u64,
            hint: TargetHint,
        ) anyerror!u64,
        collect_enrichment_document_groups: *const fn (ptr: *anyopaque, alloc: Allocator, from_sequence: u64) anyerror![]PendingDocumentGroup,
        is_sequence_visible: *const fn (ptr: *anyopaque, sequence: u64) anyerror!bool,
        /// Whether a record carrying `hint` lies in (from, through], or null
        /// when the source cannot say without scanning.
        hint_record_between: ?*const fn (ptr: *anyopaque, hint: TargetHint, from_sequence: u64, through: u64) anyerror!?bool = null,
    };

    pub fn fromJournal(journal: *change_journal_mod.Journal) Source {
        return .{
            .ptr = journal,
            .vtable = &journal_vtable,
        };
    }

    pub fn fromPrimaryStore(store: *docstore_mod.DocStore, fallback_journal: ?*change_journal_mod.Journal, resource_manager: anytype) Source {
        _ = resource_manager;
        _ = fallback_journal;
        return .{
            .ptr = store,
            .vtable = &primary_store_vtable,
        };
    }

    pub fn forEachMatchingRecord(
        self: Source,
        alloc: Allocator,
        from_sequence: u64,
        hint: TargetHint,
        max_matched_entries: usize,
        ctx: *anyopaque,
        consume: *const fn (ctx: *anyopaque, sequence: u64, payload: []const u8) anyerror!void,
    ) !MatchingRecordStats {
        return try self.vtable.for_each_matching_record(
            self.ptr,
            alloc,
            from_sequence,
            hint,
            max_matched_entries,
            ctx,
            consume,
        );
    }

    /// Whether no record for `hint` lies in (`from_sequence`, `through`].
    /// A batch capped by scanned work examines only a prefix, so the scan
    /// continues until a match, the end of the journal, or past `through`:
    /// a caller advancing a watermark on this answer never skips pending
    /// work.
    pub fn noMatchingRecordThrough(self: Source, alloc: Allocator, from_sequence: u64, hint: TargetHint, through: u64) !bool {
        // The hint's own index settles it in one seek, however much other
        // consumers' work lies in between.
        if (self.vtable.hint_record_between) |record_between| if (try record_between(self.ptr, hint, from_sequence, through)) |found| return !found;
        var cursor = try self.openMatchingCursor(alloc, from_sequence, hint);
        defer cursor.deinit(alloc);
        cursor.setUpperSequence(through);
        const Probe = struct {
            through: u64,
            pending: bool = false,
            fn consume(ptr: *anyopaque, at: u64, _: []const u8) !void {
                const probe: *@This() = @ptrCast(@alignCast(ptr));
                probe.pending = at <= probe.through;
            }
        };
        var probe = Probe{ .through = through };
        while (true) {
            const scan = try cursor.forEachNext(1, &probe, Probe.consume);
            if (scan.matched_entries != 0) return !probe.pending;
            if (!scan.scan_budget_exhausted or scan.last_sequence >= through) return true;
        }
    }

    pub fn openMatchingCursor(
        self: Source,
        alloc: Allocator,
        from_sequence: u64,
        hint: TargetHint,
    ) !MatchingCursor {
        return try self.vtable.open_matching_cursor(self.ptr, alloc, from_sequence, hint);
    }

    pub fn latestMatchingSequence(self: Source, alloc: Allocator, from_sequence: u64, hint: TargetHint) !u64 {
        return try self.vtable.latest_matching_sequence(self.ptr, alloc, from_sequence, hint);
    }

    pub fn collectEnrichmentDocumentGroups(self: Source, alloc: Allocator, from_sequence: u64) ![]PendingDocumentGroup {
        return try self.vtable.collect_enrichment_document_groups(self.ptr, alloc, from_sequence);
    }

    /// Stop only between complete replay records. Every key in a sequence
    /// must be processed before advancing the durable applied checkpoint.
    /// Bound discovery rather than rebuilding the remaining backlog. The
    /// document limit is soft: a single record must retain all of its keys.
    pub const EnrichmentWindow = struct {
        groups: []PendingDocumentGroup,
        last_sequence: u64,
    };

    pub const EnrichmentWindowLimits = struct {
        max_records: usize = 0,
        // A worker can persist a partial cursor or retry at any returned
        // sequence. Its selection must be recoverable from that record alone.
        resumable: bool = false,
        max_document_groups: usize = 0,
        max_input_bytes: usize = 0,
    };

    pub fn collectEnrichmentDocumentGroupsWindow(self: Source, alloc: Allocator, from_sequence: u64, limits: EnrichmentWindowLimits) !EnrichmentWindow {
        var pending = std.StringHashMapUnmanaged(PendingDocumentGroup).empty;
        errdefer cleanupPendingDocumentGroupMap(alloc, &pending);
        var scratch: change_journal_mod.BorrowedBinaryRecordScratch = .{};
        defer scratch.deinit(alloc);
        const Context = struct {
            groups: EnrichmentGroupContext,
            max_document_groups: usize,
            max_input_bytes: usize,
            input_bytes: usize = 0,
            last_sequence: u64 = 0,

            fn consume(ptr: *anyopaque, sequence: u64, encoded: []const u8) !void {
                const ctx: *@This() = @ptrCast(@alignCast(ptr));
                try EnrichmentGroupContext.consume(&ctx.groups, sequence, encoded);
                // Backend callbacks report StopReplayChunk before updating
                // their own progress. Record this complete sequence here.
                ctx.last_sequence = sequence;
                ctx.input_bytes +|= encoded.len;
                if ((ctx.max_document_groups != 0 and ctx.groups.pending.count() >= ctx.max_document_groups) or
                    (ctx.max_input_bytes != 0 and ctx.input_bytes >= ctx.max_input_bytes))
                    return StopReplayChunk.StopReplayChunk;
            }
        };
        var ctx: Context = .{
            .groups = .{ .alloc = alloc, .pending = &pending, .scratch = &scratch, .resumable = limits.resumable },
            .max_document_groups = limits.max_document_groups,
            .max_input_bytes = limits.max_input_bytes,
        };
        const stats = try self.forEachMatchingRecord(alloc, from_sequence, .enrichment, limits.max_records, &ctx, Context.consume);
        return .{ .groups = try pendingDocumentGroupsToOwnedSlice(alloc, &pending), .last_sequence = @max(stats.last_sequence, ctx.last_sequence) };
    }

    /// A parked ticket pins the journal below its sequence. Recover the
    /// selection from that exact record, once per distinct sequence in the
    /// bounded, sorted due wave. Never borrow keys past the callback.
    pub fn restoreRetrySelections(self: Source, alloc: Allocator, groups: []PendingDocumentGroup) !void {
        const Context = struct {
            alloc: Allocator,
            scratch: change_journal_mod.BorrowedBinaryRecordScratch = .{},
            rows: @import("../../../common/string_pointer_map.zig").StringPointerMap(PendingDocumentGroup) = .empty,
            sequence: u64 = 0,

            fn consume(raw: *anyopaque, sequence: u64, payload: []const u8) !void {
                const ctx: *@This() = @ptrCast(@alignCast(raw));
                if (sequence != ctx.sequence or !change_journal_mod.looksLikeBinaryRecord(payload)) return;
                const record = try change_journal_mod.decodeBinaryRecordBorrowedScratchSelected(ctx.alloc, payload, &ctx.scratch, .{
                    .changed_doc_keys = false,
                    .selection_documents = true,
                    .deleted_doc_keys = false,
                    .overwritten_doc_keys = false,
                    .receipts_only = true,
                });
                defer ctx.scratch.trimRetainedCapacity(ctx.alloc, 64 * 1024);
                if (try change_journal_mod.ReplaySelections.open(record)) |selections| {
                    var rows = selections;
                    for (record.changed_doc_keys, 0..) |doc, i| {
                        var outputs = try rows.next(doc, i + 1 == record.changed_doc_keys.len);
                        const group = ctx.rows.get(doc) orelse continue;
                        if (group.producers == null) group.producers = .empty;
                        try group.addOutputs(ctx.alloc, &outputs);
                    }
                    return;
                }
                // A newer job may already have replaced this producer's
                // generation. Its old ticket must stay targeted even when
                // no current request still has the original generation.
                if (record.changed_artifact_keys.len == 1 and internal_keys.isAssetReprocessReceiptKey(record.changed_artifact_keys[0])) {
                    const owner = try internal_keys.decodeDocumentComponentAlloc(ctx.alloc, record.changed_artifact_keys[0]) orelse return error.InvalidBinaryRecord;
                    defer ctx.alloc.free(owner);
                    if (ctx.rows.get(owner)) |group| group.first_target_sequence = sequence;
                    return;
                }
                for (record.changed_artifact_keys) |key| {
                    const producer = try change_journal_mod.ReplayProducer.decode(key) orelse continue;
                    const group = ctx.rows.get(producer.document) orelse continue;
                    if (group.producers == null) group.producers = .empty;
                    try group.addProducer(ctx.alloc, producer, null);
                }
            }
        };
        var ctx = Context{ .alloc = alloc };
        defer ctx.scratch.deinit(alloc);
        defer ctx.rows.deinit(alloc);
        var start: usize = 0;
        while (start < groups.len) {
            ctx.sequence = groups[start].sequence;
            ctx.rows.clearRetainingCapacity();
            while (start < groups.len and groups[start].sequence == ctx.sequence) : (start += 1) {
                try ctx.rows.put(alloc, groups[start].doc_key, &groups[start]);
            }
            if (ctx.sequence != 0)
                _ = try self.forEachMatchingRecord(alloc, ctx.sequence - 1, .enrichment, 1, &ctx, Context.consume);
        }
    }

    pub fn isSequenceVisible(self: Source, sequence: u64) !bool {
        return try self.vtable.is_sequence_visible(self.ptr, sequence);
    }
};

pub fn freePendingDocumentGroups(alloc: Allocator, groups: []PendingDocumentGroup) void {
    for (groups) |*group| {
        group.clearProducers(alloc);
        alloc.free(group.doc_key);
    }
    alloc.free(groups);
}

const journal_vtable = Source.VTable{
    .open_matching_cursor = journalOpenMatchingCursor,
    .for_each_matching_record = journalForEachMatchingRecord,
    .latest_matching_sequence = journalLatestMatchingSequence,
    .collect_enrichment_document_groups = journalCollectEnrichmentDocumentGroups,
    .is_sequence_visible = journalIsSequenceVisible,
};

const primary_store_vtable = Source.VTable{
    .open_matching_cursor = primaryStoreOpenMatchingCursor,
    .for_each_matching_record = primaryStoreForEachMatchingRecord,
    .latest_matching_sequence = primaryStoreLatestMatchingSequence,
    .collect_enrichment_document_groups = primaryStoreCollectEnrichmentDocumentGroups,
    .is_sequence_visible = primaryStoreIsSequenceVisible,
    .hint_record_between = primaryStoreHintRecordBetween,
};

fn primaryStoreHintRecordBetween(ptr: *anyopaque, hint: TargetHint, from_sequence: u64, through: u64) anyerror!?bool {
    const store: *docstore_mod.DocStore = @ptrCast(@alignCast(ptr));
    return try store.replayHintRecordBetween(hint, from_sequence, through);
}

const JournalMatchingCursor = struct {
    alloc: Allocator,
    journal: *change_journal_mod.Journal,
    next_sequence: u64,
    hint: TargetHint,
    /// See `MatchingCursor.setUpperSequence`.
    upper_sequence: u64 = std.math.maxInt(u64),
};

const PrimaryStoreMatchingCursor = struct {
    store: *docstore_mod.DocStore,
    kind_ordinal: u8,
    hint: TargetHint,
    next_sequence: u64,
    scan_lane_ordinal: u8,
    scan_txn: ?docstore_mod.DocStore.Txn = null,
    cursor: ?backend_erased.Cursor = null,
    entry: ?backend_erased.Entry = null,
    fallback_all: bool = false,
    hint_exhausted: bool = false,
    /// See `MatchingCursor.setUpperSequence`.
    upper_sequence: u64 = std.math.maxInt(u64),

    pub fn deinit(self: *@This()) void {
        if (self.cursor) |*cursor| cursor.close();
        if (self.scan_txn) |*txn| txn.abort();
        self.* = undefined;
    }

    fn openLane(self: *@This(), lane_ordinal: u8) !void {
        std.debug.assert(self.scan_txn == null);
        std.debug.assert(self.cursor == null);
        var txn = try self.store.beginReplayLaneScanTxn(lane_ordinal, self.next_sequence + 1);
        errdefer txn.abort();
        var scan_cursor = try txn.openCursor();
        errdefer scan_cursor.close();
        const lower = internal_keys.replayRangeLower(lane_ordinal, self.next_sequence + 1);
        const entry = try scan_cursor.seekAtOrAfter(lower[0..]);
        self.scan_lane_ordinal = lane_ordinal;
        self.scan_txn = txn;
        self.cursor = scan_cursor;
        self.entry = if (entry) |kv|
            if (internal_keys.parseReplayEntrySequence(kv.key, lane_ordinal) != null) kv else null
        else
            null;
    }
};

fn primaryStoreFallbackScanBudget(max_matched_entries: usize) usize {
    if (max_matched_entries == 0) return primary_store_fallback_scan_budget_max;
    const requested = max_matched_entries *| 32;
    return @min(@max(requested, primary_store_fallback_scan_budget_min), primary_store_fallback_scan_budget_max);
}

fn journalMatchingCursorForEachNext(
    cursor: *JournalMatchingCursor,
    stats_out: *MatchingRecordStats,
    max_matched_entries: usize,
    ctx: *anyopaque,
    consume: *const fn (ctx: *anyopaque, sequence: u64, payload: []const u8) anyerror!void,
) !MatchingRecordStats {
    const log_mod = @import("derived_log.zig");
    const Scan = struct {
        cursor: *JournalMatchingCursor,
        max_matched: usize,
        consumer_ctx: *anyopaque,
        consume: *const fn (*anyopaque, u64, []const u8) anyerror!void,
        stats: MatchingRecordStats = .{ .scan_batches = 1 },

        fn visit(self: *@This(), entry: log_mod.EntryView) !log_mod.ScanAction {
            if (entry.sequence > self.cursor.upper_sequence) return .stop;
            if (!try change_journal_mod.encodedRecordHasHint(entry.payload, self.cursor.hint)) {
                self.stats.scanned_entries += 1;
                self.stats.hint_filter_skips += 1;
                self.cursor.next_sequence = entry.sequence;
                return .@"continue";
            }
            self.consume(self.consumer_ctx, entry.sequence, entry.payload) catch |err| switch (err) {
                StopReplayChunk.StopReplayChunk => return .stop,
                else => return err,
            };
            self.stats.scanned_entries += 1;
            self.stats.matched_entries += 1;
            self.stats.last_sequence = entry.sequence;
            self.cursor.next_sequence = entry.sequence;
            return if (self.max_matched != 0 and self.stats.matched_entries >= self.max_matched) .stop else .@"continue";
        }
    };
    var scan = Scan{ .cursor = cursor, .max_matched = max_matched_entries, .consumer_ctx = ctx, .consume = consume };
    defer stats_out.* = scan.stats;
    // Payloads are borrowed only while collecting. The stream closes its read
    // transaction before apply, and rejected lookahead remains at the cursor.
    try cursor.journal.iterateOpaqueFromStreamingWithContext(cursor.next_sequence + 1, &scan, Scan.visit);
    return scan.stats;
}

fn primaryStoreMatchingCursorForEachNext(
    cursor: *PrimaryStoreMatchingCursor,
    stats_out: *MatchingRecordStats,
    max_matched_entries: usize,
    ctx: *anyopaque,
    consume: *const fn (ctx: *anyopaque, sequence: u64, payload: []const u8) anyerror!void,
) !MatchingRecordStats {
    if (cursor.hint_exhausted) return .{};
    var stats = MatchingRecordStats{ .scan_batches = 1 };
    defer stats_out.* = stats;
    const max_scanned_entries = if (cursor.fallback_all)
        primaryStoreFallbackScanBudget(max_matched_entries)
    else
        std.math.maxInt(usize);

    while (cursor.entry) |entry| {
        const sequence = internal_keys.parseReplayEntrySequence(entry.key, cursor.scan_lane_ordinal) orelse {
            cursor.entry = null;
            break;
        };
        // Past the bound: keep this entry current for a later, wider call.
        if (sequence > cursor.upper_sequence) return stats;
        if (cursor.fallback_all and !try change_journal_mod.encodedRecordHasHint(entry.value, cursor.hint)) {
            stats.scanned_entries += 1;
            stats.hint_filter_skips += 1;
            stats.last_sequence = sequence;
            cursor.next_sequence = sequence;
            cursor.entry = try cursor.cursor.?.next();
            if (stats.scanned_entries >= max_scanned_entries) {
                stats.scan_budget_exhausted = cursor.entry != null;
                return stats;
            }
            continue;
        }

        consume(ctx, sequence, entry.value) catch |err| switch (err) {
            // Keep this entry current: the builder rejected it before taking
            // ownership, so the following replay window must retry it.
            StopReplayChunk.StopReplayChunk => return stats,
            else => return err,
        };
        stats.scanned_entries += 1;
        stats.matched_entries += 1;
        stats.last_sequence = sequence;
        cursor.next_sequence = sequence;
        cursor.entry = try cursor.cursor.?.next();
        if (max_matched_entries != 0 and stats.matched_entries >= max_matched_entries) return stats;
    }
    cursor.hint_exhausted = true;
    return stats;
}

fn primaryStoreForEachMatchingRecordFallbackAll(
    store: *docstore_mod.DocStore,
    from_sequence: u64,
    hint: TargetHint,
    max_matched_entries: usize,
    max_scanned_entries: usize,
    ctx: *anyopaque,
    consume: *const fn (ctx: *anyopaque, sequence: u64, payload: []const u8) anyerror!void,
) !MatchingRecordStats {
    const Context = struct {
        consumer_ctx: *anyopaque,
        consume: *const fn (ctx: *anyopaque, sequence: u64, payload: []const u8) anyerror!void,
        hint: TargetHint,
        max_matched_entries: usize,
        stats: MatchingRecordStats = .{},

        fn handle(self: *@This(), sequence: u64, payload: []const u8) !void {
            self.stats.scanned_entries += 1;
            if (!try change_journal_mod.encodedRecordHasHint(payload, self.hint)) {
                self.stats.hint_filter_skips += 1;
                return;
            }
            try self.consume(self.consumer_ctx, sequence, payload);
            self.stats.matched_entries += 1;
            self.stats.last_sequence = sequence;
            if (self.max_matched_entries != 0 and self.stats.matched_entries >= self.max_matched_entries) {
                return StopReplayChunk.StopReplayChunk;
            }
        }
    };

    var callback_ctx = Context{
        .consumer_ctx = ctx,
        .consume = consume,
        .hint = hint,
        .max_matched_entries = max_matched_entries,
    };
    callback_ctx.stats.scan_batches = 1;
    const replay_stats = store.forEachReplayLaneFrom(
        internal_keys.replay_all_kind,
        from_sequence + 1,
        max_scanned_entries,
        &callback_ctx,
        Context.handle,
    ) catch |err| switch (err) {
        error.ReplayIndexUnavailable => return .{},
        StopReplayChunk.StopReplayChunk => return callback_ctx.stats,
        else => return err,
    };
    callback_ctx.stats.scanned_entries = @max(callback_ctx.stats.scanned_entries, replay_stats.scanned_entries);
    callback_ctx.stats.hint_filter_skips += replay_stats.hint_filter_skips;
    callback_ctx.stats.scan_batches = @max(callback_ctx.stats.scan_batches, replay_stats.scan_batches);
    callback_ctx.stats.last_sequence = @max(callback_ctx.stats.last_sequence, replay_stats.last_sequence);
    // The raw lane stops after `max_scanned_entries` entries whether or not
    // more follow; treat reaching the cap as unexamined remainder.
    callback_ctx.stats.scan_budget_exhausted = max_scanned_entries != 0 and replay_stats.scanned_entries >= max_scanned_entries;
    return callback_ctx.stats;
}

fn journalOpenMatchingCursor(
    ptr: *anyopaque,
    alloc: Allocator,
    from_sequence: u64,
    hint: TargetHint,
) !MatchingCursor {
    const journal: *change_journal_mod.Journal = @ptrCast(@alignCast(ptr));
    return .{
        .state = .{
            .journal = .{
                .alloc = alloc,
                .journal = journal,
                .next_sequence = from_sequence,
                .hint = hint,
            },
        },
    };
}

fn primaryStoreOpenMatchingCursor(
    ptr: *anyopaque,
    alloc: Allocator,
    from_sequence: u64,
    hint: TargetHint,
) !MatchingCursor {
    _ = alloc;
    const store: *docstore_mod.DocStore = @ptrCast(@alignCast(ptr));

    const kind_ordinal: u8 = @intCast(@backingInt(hint));
    var out = MatchingCursor{
        .state = .{
            .primary_store = .{
                .store = store,
                .kind_ordinal = kind_ordinal,
                .hint = hint,
                .next_sequence = from_sequence,
                .scan_lane_ordinal = kind_ordinal,
            },
        },
    };
    const cursor = &out.state.primary_store;
    // A shared-lane journal's per-hint lane holds only rows from the layout
    // before the upgrade (every one also in the shared lane), never the newer
    // writes: read the shared lane, filtered, from the start.
    if (store.sharedReplayLane() and kind_ordinal != internal_keys.replay_all_kind) {
        cursor.fallback_all = true;
        cursor.openLane(internal_keys.replay_all_kind) catch |err| switch (err) {
            error.ReplayIndexUnavailable => cursor.hint_exhausted = true,
            else => return err,
        };
        if (cursor.entry == null) cursor.hint_exhausted = true;
        return out;
    }
    cursor.openLane(kind_ordinal) catch |err| switch (err) {
        error.ReplayIndexUnavailable => {
            cursor.hint_exhausted = true;
            return out;
        },
        else => return err,
    };
    if (cursor.entry == null and kind_ordinal != internal_keys.replay_all_kind) {
        if (cursor.cursor) |*scan_cursor| scan_cursor.close();
        cursor.cursor = null;
        if (cursor.scan_txn) |*txn| txn.abort();
        cursor.scan_txn = null;
        cursor.fallback_all = true;
        cursor.openLane(internal_keys.replay_all_kind) catch |err| switch (err) {
            error.ReplayIndexUnavailable => cursor.hint_exhausted = true,
            else => return err,
        };
    }
    if (cursor.entry == null) cursor.hint_exhausted = true;
    return out;
}

fn journalForEachMatchingRecord(
    ptr: *anyopaque,
    alloc: Allocator,
    from_sequence: u64,
    hint: TargetHint,
    max_matched_entries: usize,
    ctx: *anyopaque,
    consume: *const fn (ctx: *anyopaque, sequence: u64, payload: []const u8) anyerror!void,
) !MatchingRecordStats {
    var cursor = try journalOpenMatchingCursor(ptr, alloc, from_sequence, hint);
    defer cursor.deinit(alloc);
    return try cursor.forEachNext(max_matched_entries, ctx, consume);
}

fn journalLatestMatchingSequence(
    ptr: *anyopaque,
    alloc: Allocator,
    from_sequence: u64,
    hint: TargetHint,
) !u64 {
    const journal: *change_journal_mod.Journal = @ptrCast(@alignCast(ptr));
    const log_mod = @import("derived_log.zig");
    const Context = struct {
        hint: TargetHint,
        latest: u64,
        fn visit(self: *@This(), entry: log_mod.EntryView) !log_mod.ScanAction {
            if (try change_journal_mod.encodedRecordHasHint(entry.payload, self.hint)) self.latest = entry.sequence;
            return .@"continue";
        }
    };
    _ = alloc;
    var ctx: Context = .{ .hint = hint, .latest = from_sequence };
    try journal.iterateOpaqueFromStreamingWithContext(from_sequence + 1, &ctx, Context.visit);
    return ctx.latest;
}

fn journalCollectEnrichmentDocumentGroups(ptr: *anyopaque, alloc: Allocator, from_sequence: u64) ![]PendingDocumentGroup {
    return collectEnrichmentDocumentGroups(Source.fromJournal(@ptrCast(@alignCast(ptr))), alloc, from_sequence);
}

fn journalIsSequenceVisible(ptr: *anyopaque, sequence: u64) !bool {
    const journal: *change_journal_mod.Journal = @ptrCast(@alignCast(ptr));
    return sequence <= journal.lastSequence();
}

fn primaryStoreForEachMatchingRecord(
    ptr: *anyopaque,
    alloc: Allocator,
    from_sequence: u64,
    hint: TargetHint,
    max_matched_entries: usize,
    ctx: *anyopaque,
    consume: *const fn (ctx: *anyopaque, sequence: u64, payload: []const u8) anyerror!void,
) !MatchingRecordStats {
    _ = alloc;
    const store: *docstore_mod.DocStore = @ptrCast(@alignCast(ptr));
    const Context = struct {
        consumer_ctx: *anyopaque,
        consume: *const fn (ctx: *anyopaque, sequence: u64, payload: []const u8) anyerror!void,
        stats: MatchingRecordStats = .{},

        fn handle(self: *@This(), sequence: u64, payload: []const u8) !void {
            self.stats.scanned_entries += 1;
            try self.consume(self.consumer_ctx, sequence, payload);
            self.stats.matched_entries += 1;
            self.stats.last_sequence = sequence;
        }

        fn handleErased(erased_ctx: *anyopaque, sequence: u64, payload: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(erased_ctx));
            return try self.handle(sequence, payload);
        }
    };

    var callback_ctx = Context{
        .consumer_ctx = ctx,
        .consume = consume,
    };
    callback_ctx.stats.scan_batches = 1;
    const replay_stats = store.forEachReplayLaneFrom(
        @intCast(@backingInt(hint)),
        from_sequence + 1,
        max_matched_entries,
        &callback_ctx,
        Context.handle,
    ) catch |err| switch (err) {
        error.ReplayIndexUnavailable => return try primaryStoreForEachMatchingRecordFallbackAll(
            store,
            from_sequence,
            hint,
            max_matched_entries,
            primaryStoreFallbackScanBudget(max_matched_entries),
            ctx,
            consume,
        ),
        StopReplayChunk.StopReplayChunk => return callback_ctx.stats,
        else => return err,
    };
    // A batch that ran out of scan budget before any match still made
    // progress: report where it stopped instead of rescanning the same
    // window through the fallback.
    // A shared-lane backend's hint lane already is the shared lane,
    // filtered: an empty batch is the answer, not a reason to scan the same
    // journal range again.
    if (replay_stats.matched_entries == 0 and !replay_stats.scan_budget_exhausted and !store.sharedReplayLane()) {
        return try primaryStoreForEachMatchingRecordFallbackAll(
            store,
            from_sequence,
            hint,
            max_matched_entries,
            primaryStoreFallbackScanBudget(max_matched_entries),
            ctx,
            consume,
        );
    }
    callback_ctx.stats.scanned_entries = @max(callback_ctx.stats.scanned_entries, replay_stats.scanned_entries);
    callback_ctx.stats.hint_filter_skips += replay_stats.hint_filter_skips;
    callback_ctx.stats.scan_batches = @max(callback_ctx.stats.scan_batches, replay_stats.scan_batches);
    callback_ctx.stats.last_sequence = @max(callback_ctx.stats.last_sequence, replay_stats.last_sequence);
    callback_ctx.stats.scan_budget_exhausted = replay_stats.scan_budget_exhausted;
    return callback_ctx.stats;
}

fn primaryStoreLatestMatchingSequence(
    ptr: *anyopaque,
    alloc: Allocator,
    from_sequence: u64,
    hint: TargetHint,
) !u64 {
    _ = alloc;
    const store: *docstore_mod.DocStore = @ptrCast(@alignCast(ptr));
    return try store.latestReplaySequenceForHint(hint, from_sequence);
}

fn primaryStoreCollectEnrichmentDocumentGroups(ptr: *anyopaque, alloc: Allocator, from_sequence: u64) ![]PendingDocumentGroup {
    return collectEnrichmentDocumentGroups(Source.fromPrimaryStore(@ptrCast(@alignCast(ptr)), null, null), alloc, from_sequence);
}

const EnrichmentGroupContext = struct {
    resumable: bool = false,
    models_pending: bool = false,
    alloc: Allocator,
    pending: *std.StringHashMapUnmanaged(PendingDocumentGroup),
    scratch: *change_journal_mod.BorrowedBinaryRecordScratch,

    fn consume(ctx_ptr: *anyopaque, sequence: u64, payload: []const u8) !void {
        const ctx: *@This() = @ptrCast(@alignCast(ctx_ptr));
        if (change_journal_mod.looksLikeBinaryRecord(payload)) {
            const record = try change_journal_mod.decodeBinaryRecordBorrowedScratchSelected(ctx.alloc, payload, ctx.scratch, .{
                .exclude_document_units = true,
                .deleted_doc_keys = false,
                .overwritten_doc_keys = false,
                .receipts_only = true,
            });
            defer ctx.scratch.trimRetainedCapacity(ctx.alloc, 64 * 1024);
            if (!recordHasEnrichmentHint(record)) return;
            try ctx.checkOverlap(record.changed_doc_keys, record.changed_artifact_keys.len != 0);
            // Retain only the returned group's unique keys; input payloads
            // and scratch descriptors are borrowed through this callback.
            if (try change_journal_mod.ReplaySelections.open(record)) |selections| {
                if (selections.model != null) ctx.models_pending = true;
                var rows = selections;
                for (record.changed_doc_keys, 0..) |doc, i| {
                    var outputs = try rows.next(doc, i + 1 == record.changed_doc_keys.len);
                    const group = try appendDocumentGroup(ctx.alloc, ctx.pending, sequence, doc, true);
                    try group.addOutputs(ctx.alloc, &outputs);
                }
                return;
            }
            if (record.changed_artifact_keys.len != 0 and
                try change_journal_mod.ReplayProducer.decode(record.changed_artifact_keys[0]) != null)
            {
                for (record.changed_doc_keys) |key|
                    _ = try appendDocumentGroup(ctx.alloc, ctx.pending, sequence, key, true);
                for (record.changed_artifact_keys) |key| {
                    const producer = try change_journal_mod.ReplayProducer.decode(key) orelse return error.InvalidBinaryRecord;
                    const group = ctx.pending.getPtr(producer.document) orelse return error.InvalidBinaryRecord;
                    if (group.sequence != sequence) return error.InvalidBinaryRecord;
                    try group.addProducer(ctx.alloc, producer, null);
                }
                for (record.changed_doc_keys) |key| {
                    if (ctx.pending.getPtr(key).?.producers) |names| if (names.count() == 0) return error.InvalidBinaryRecord;
                }
                return;
            }
            // Forced extraction writes exactly one guarded row. Any
            // ordinary write in the same group requires the full plan.
            const owner = if (record.changed_artifact_keys.len == 1)
                try internal_keys.decodeDocumentComponentAlloc(ctx.alloc, record.changed_artifact_keys[0])
            else
                null;
            defer if (owner) |doc| ctx.alloc.free(doc);
            for (record.changed_doc_keys) |key| {
                const targeted = owner != null and std.mem.eql(u8, owner.?, key);
                const prior = ctx.pending.get(key);
                const selected = if (prior) |prev| prev.producers != null else false;
                const first = if (prior) |prev|
                    if (selected and prev.first_target_sequence == 0) sequence else prev.first_target_sequence
                else
                    sequence;
                const group = try appendDocumentGroup(ctx.alloc, ctx.pending, sequence, key, targeted and selected);
                if (targeted) group.first_target_sequence = first;
            }
        } else {
            var record = try change_journal_mod.decodeRecord(ctx.alloc, payload);
            defer record.deinit();
            if (!recordHasEnrichmentHint(record.record)) return;
            try ctx.checkOverlap(record.record.changed_doc_keys, false);
            for (record.record.changed_doc_keys) |key| try appendPendingDocumentGroup(ctx.alloc, ctx.pending, sequence, key);
        }
    }

    // A retry must be reconstructible from its single journal record.
    // A narrower wake cannot replace an earlier one. Conversely, an
    // ordinary backfill covers all producers but cannot authorize replacing
    // an already accepted model output. Stop before changing the first
    // group in either overlapping record. Keep ordinary-only scans cheap.
    fn checkOverlap(ctx: *const @This(), documents: []const []const u8, scoped: bool) !void {
        if (!ctx.resumable or (!scoped and !ctx.models_pending) or ctx.pending.count() == 0) return;
        for (documents) |key| {
            const prior = ctx.pending.getPtr(key) orelse continue;
            if (scoped) return error.StopReplayChunk;
            const producers = prior.producers orelse continue;
            // Resumable groups never combine two scoped records.
            var values = producers.valueIterator();
            while (values.next()) |selection| if (selection.* == .model) return error.StopReplayChunk;
        }
    }
};

fn collectEnrichmentDocumentGroups(replay_source: Source, alloc: Allocator, from_sequence: u64) ![]PendingDocumentGroup {
    return (try replay_source.collectEnrichmentDocumentGroupsWindow(alloc, from_sequence, .{ .max_records = 0 })).groups;
}

fn primaryStoreIsSequenceVisible(ptr: *anyopaque, sequence: u64) !bool {
    const store: *docstore_mod.DocStore = @ptrCast(@alignCast(ptr));
    if (!(try store.hasReplayEntries())) return false;
    var txn = try store.beginProbeTxn();
    defer txn.abort();
    const key = internal_keys.replayEntryKey(internal_keys.replay_all_kind, sequence);
    _ = txn.get(key[0..]) catch |err| switch (err) {
        error.NotFound => return false,
        else => return err,
    };
    return true;
}

fn cleanupPendingDocumentGroupMap(alloc: Allocator, pending: *std.StringHashMapUnmanaged(PendingDocumentGroup)) void {
    var it = pending.iterator();
    while (it.next()) |entry| {
        entry.value_ptr.clearProducers(alloc);
        alloc.free(entry.key_ptr.*);
    }
    pending.deinit(alloc);
}

fn appendPendingDocumentGroup(
    alloc: Allocator,
    pending: *std.StringHashMapUnmanaged(PendingDocumentGroup),
    sequence: u64,
    doc_key: []const u8,
) !void {
    _ = try appendDocumentGroup(alloc, pending, sequence, doc_key, false);
}

fn appendDocumentGroup(
    alloc: Allocator,
    pending: *std.StringHashMapUnmanaged(PendingDocumentGroup),
    sequence: u64,
    doc_key: []const u8,
    scoped: bool,
) !*PendingDocumentGroup {
    // getOrPut grows before probing at capacity. Preserve allocation-free
    // updates there; new keys otherwise need only one lookup.
    const load_limit = @as(u64, pending.capacity()) * std.hash_map.default_max_load_percentage / 100;
    if (pending.count() >= load_limit) {
        if (pending.getPtr(doc_key)) |existing| {
            existing.merge(alloc, sequence, scoped);
            return existing;
        }
    }
    const gop = try pending.getOrPut(alloc, doc_key);
    if (gop.found_existing) {
        gop.value_ptr.merge(alloc, sequence, scoped);
        return gop.value_ptr;
    }
    // A failed ownership transfer must remove the borrowed map key.
    errdefer _ = pending.remove(doc_key);
    gop.key_ptr.* = try alloc.dupe(u8, doc_key);
    gop.value_ptr.* = .{
        .producers = if (scoped) .empty else null,
        .sequence = sequence,
        .doc_key = gop.key_ptr.*,
    };
    return gop.value_ptr;
}

fn pendingDocumentGroupsToOwnedSlice(
    alloc: Allocator,
    pending: *std.StringHashMapUnmanaged(PendingDocumentGroup),
) ![]PendingDocumentGroup {
    var groups = try alloc.alloc(PendingDocumentGroup, pending.count());
    var index: usize = 0;
    var it = pending.iterator();
    while (it.next()) |entry| : (index += 1) {
        groups[index] = entry.value_ptr.*;
    }
    pending.deinit(alloc);

    if (groups.len > 1) {
        stable_sort.sort(PendingDocumentGroup, groups, {}, struct {
            fn lessThan(_: void, lhs: PendingDocumentGroup, rhs: PendingDocumentGroup) bool {
                if (lhs.sequence != rhs.sequence) return lhs.sequence < rhs.sequence;
                return std.mem.order(u8, lhs.doc_key, rhs.doc_key) == .lt;
            }
        }.lessThan);
    }

    return groups;
}

fn recordHasEnrichmentHint(record: change_journal_mod.Record) bool {
    for (record.target_hints) |hint| {
        if (hint == .enrichment) return true;
    }
    return false;
}

test "replay source collects changed documents from thin change journal" {
    const alloc = std.testing.allocator;

    var temp_path_nonce: u64 = 0;
    var path_buf: [256]u8 = undefined;
    const path = blk: {
        const base = "/tmp/antfly-replay-source-journal-doc-test-";
        const ts = platform_time.monotonicNs();
        const nonce = @atomicRmw(u64, &temp_path_nonce, .Add, 1, .monotonic);
        const path_fmt = std.fmt.bufPrint(&path_buf, "{s}{d}-{d}\x00", .{ base, ts, nonce }) catch unreachable;
        break :blk @as([*:0]const u8, @ptrCast(path_fmt.ptr));
    };
    defer {
        var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
        defer io_impl.deinit();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), std.mem.span(path)) catch {};
    }

    var journal = try change_journal_mod.Journal.open(path, .{});
    defer journal.close();

    const first_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{ "doc:a", "doc:b" },
        .target_hints = &.{.enrichment},
    });
    defer alloc.free(first_payload);
    _ = try journal.appendOpaque(first_payload);

    const second_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 2,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{ .enrichment, .dense_vector },
    });
    defer alloc.free(second_payload);
    _ = try journal.appendOpaque(second_payload);

    const source = Source.fromJournal(&journal);
    const groups = try source.collectEnrichmentDocumentGroups(alloc, 0);
    defer freePendingDocumentGroups(alloc, groups);

    try std.testing.expectEqual(@as(usize, 2), groups.len);
    try std.testing.expectEqual(@as(u64, 1), groups[0].sequence);
    try std.testing.expect(!groups[0].coalesced);
    try std.testing.expect(groups[1].coalesced);
    try std.testing.expectEqualStrings("doc:b", groups[0].doc_key);
    try std.testing.expectEqual(@as(u64, 2), groups[1].sequence);
    try std.testing.expectEqualStrings("doc:a", groups[1].doc_key);
}

test "replay source collects changed documents from replay stream" {
    const alloc = std.testing.allocator;

    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const first_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{ "doc:a", "doc:b" },
        .target_hints = &.{.enrichment},
    });
    defer alloc.free(first_payload);
    try store.appendReplayOpaque(alloc, 1, first_payload);

    const second_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 2,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{ .enrichment, .dense_vector },
    });
    defer alloc.free(second_payload);
    try store.appendReplayOpaque(alloc, 2, second_payload);

    const source = Source.fromPrimaryStore(&store, null, null);
    const groups = try source.collectEnrichmentDocumentGroups(alloc, 0);
    defer freePendingDocumentGroups(alloc, groups);

    try std.testing.expectEqual(@as(usize, 2), groups.len);
    try std.testing.expectEqual(@as(u64, 1), groups[0].sequence);
    try std.testing.expectEqualStrings("doc:b", groups[0].doc_key);
    try std.testing.expectEqual(@as(u64, 2), groups[1].sequence);
    try std.testing.expectEqualStrings("doc:a", groups[1].doc_key);
}

test "replay source enrichment windows retain complete sequences and empty record progress" {
    var allocator_state: @import("../../test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    for (1..1025) |sequence| {
        const record = try change_journal_mod.encodeRecord(alloc, .{
            .sequence = sequence,
            .changed_doc_keys = if (sequence == 2) &.{} else &.{ "doc:a", "doc:b" },
            .target_hints = &.{.enrichment},
        });
        defer alloc.free(record);
        try store.appendReplayOpaque(alloc, sequence, record);
    }
    const source = Source.fromPrimaryStore(&store, null, null);
    const first = try source.collectEnrichmentDocumentGroupsWindow(alloc, 0, .{ .max_records = 1 });
    defer freePendingDocumentGroups(alloc, first.groups);
    try std.testing.expectEqual(@as(u64, 1), first.last_sequence);
    try std.testing.expectEqual(@as(usize, 2), first.groups.len);
    for (first.groups) |group| try std.testing.expectEqual(@as(u64, 1), group.sequence);

    const empty = try source.collectEnrichmentDocumentGroupsWindow(alloc, first.last_sequence, .{ .max_records = 1 });
    defer freePendingDocumentGroups(alloc, empty.groups);
    try std.testing.expectEqual(@as(u64, 2), empty.last_sequence);
    try std.testing.expectEqual(@as(usize, 0), empty.groups.len);

    const next = try source.collectEnrichmentDocumentGroupsWindow(alloc, empty.last_sequence, .{ .max_records = 128 });
    defer freePendingDocumentGroups(alloc, next.groups);
    try std.testing.expectEqual(@as(u64, 130), next.last_sequence);
    try std.testing.expectEqual(@as(usize, 2), next.groups.len);
    for (next.groups) |group| try std.testing.expectEqual(@as(u64, 130), group.sequence);

    var applied = next.last_sequence;
    while (applied < 1024) {
        const window = try source.collectEnrichmentDocumentGroupsWindow(alloc, applied, .{ .max_records = 128 });
        defer freePendingDocumentGroups(alloc, window.groups);
        try std.testing.expect(window.last_sequence > applied and window.last_sequence <= applied + 128);
        applied = window.last_sequence;
    }
    const exhausted = try source.collectEnrichmentDocumentGroupsWindow(alloc, applied, .{ .max_records = 128 });
    defer freePendingDocumentGroups(alloc, exhausted.groups);
    try std.testing.expectEqual(@as(u64, 0), exhausted.last_sequence);
    try std.testing.expectEqual(@as(usize, 0), exhausted.groups.len);
}

test "replay source enrichment windows resume journal and unhinted primary records" {
    var allocator_state: @import("../../test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    var journal = try change_journal_mod.Journal.open("enrichment-window-journal", .{ .backend = .lsm_memory });
    defer journal.close();
    for (1..5) |sequence| {
        const encoded = try change_journal_mod.encodeRecord(alloc, .{
            .sequence = sequence,
            .changed_doc_keys = if (sequence == 2) &.{} else &.{ "doc:a", "doc:b" },
            .target_hints = if (sequence == 1) &.{.full_text} else &.{.enrichment},
        });
        defer alloc.free(encoded);
        _ = try journal.appendOpaque(encoded);
    }
    const journal_source = Source.fromJournal(&journal);
    const empty = try journal_source.collectEnrichmentDocumentGroupsWindow(alloc, 0, .{ .max_records = 1 });
    defer freePendingDocumentGroups(alloc, empty.groups);
    try std.testing.expectEqual(@as(u64, 2), empty.last_sequence);
    try std.testing.expectEqual(@as(usize, 0), empty.groups.len);
    const complete = try journal_source.collectEnrichmentDocumentGroupsWindow(alloc, empty.last_sequence, .{ .max_records = 1 });
    defer freePendingDocumentGroups(alloc, complete.groups);
    try std.testing.expectEqual(@as(u64, 3), complete.last_sequence);
    try std.testing.expectEqual(@as(usize, 2), complete.groups.len);
    for (complete.groups) |group| try std.testing.expectEqual(@as(u64, 3), group.sequence);
    const tail = try journal_source.collectEnrichmentDocumentGroupsWindow(alloc, complete.last_sequence, .{ .max_records = 1 });
    defer freePendingDocumentGroups(alloc, tail.groups);
    try std.testing.expectEqual(@as(u64, 4), tail.last_sequence);

    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    var store = try docstore_mod.DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    {
        // A legacy all-record lane can consume its scan budget without
        // finding any enrichment. That is progress, not end of replay.
        var batch = try store.beginWriteBatch();
        errdefer batch.abort();
        try batch.put(internal_keys.replay_meta_init_key[0..], "");
        for (1..primary_store_fallback_scan_budget_min + 2) |sequence| {
            const encoded = try change_journal_mod.encodeRecord(alloc, .{
                .sequence = sequence,
                .changed_doc_keys = &.{ "doc:a", "doc:b" },
                .target_hints = if (sequence <= primary_store_fallback_scan_budget_min) &.{.full_text} else &.{.enrichment},
            });
            defer alloc.free(encoded);
            const key = internal_keys.replayEntryKey(internal_keys.replay_all_kind, sequence);
            try batch.put(&key, encoded);
        }
        try batch.commit();
    }
    const source = Source.fromPrimaryStore(&store, null, null);
    const skipped = try source.collectEnrichmentDocumentGroupsWindow(alloc, 0, .{ .max_records = 1 });
    defer freePendingDocumentGroups(alloc, skipped.groups);
    try std.testing.expectEqual(@as(u64, primary_store_fallback_scan_budget_min), skipped.last_sequence);
    try std.testing.expectEqual(@as(usize, 0), skipped.groups.len);
    const resumed = try source.collectEnrichmentDocumentGroupsWindow(alloc, skipped.last_sequence, .{ .max_records = 1 });
    defer freePendingDocumentGroups(alloc, resumed.groups);
    try std.testing.expectEqual(@as(u64, primary_store_fallback_scan_budget_min + 1), resumed.last_sequence);
    try std.testing.expectEqual(@as(usize, 2), resumed.groups.len);
}

test "replay source enrichment windows coalesce repeated updates and stop after complete document groups" {
    var allocator_state: @import("../../test_allocator.zig").TestAllocator = .{};
    defer allocator_state.deinit();
    const alloc = allocator_state.allocator();
    var journal = try change_journal_mod.Journal.open("enrichment-group-window", .{ .backend = .lsm_memory });
    defer journal.close();
    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    var store = try docstore_mod.DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{ .name = "hinted" }));
    defer store.close();
    var fallback_backend = mem_backend_mod.Backend.init(alloc, .{});
    defer fallback_backend.close();
    var fallback = try docstore_mod.DocStore.openRuntime(alloc, try fallback_backend.runtimeStore(alloc, .{}));
    defer fallback.close();
    {
        var batch = try fallback.beginWriteBatch();
        errdefer batch.abort();
        try batch.put(internal_keys.replay_meta_init_key[0..], "");
        for (1..259) |sequence| {
            const encoded = try change_journal_mod.encodeRecord(alloc, .{
                .sequence = sequence,
                .changed_doc_keys = if (sequence <= 256) &.{"doc:a"} else if (sequence == 257) &.{ "doc:b", "doc:c", "doc:d" } else &.{"doc:e"},
                .target_hints = &.{.enrichment},
            });
            defer alloc.free(encoded);
            _ = try journal.appendOpaque(encoded);
            try store.appendReplayOpaque(alloc, sequence, encoded);
            const key = internal_keys.replayEntryKey(internal_keys.replay_all_kind, sequence);
            try batch.put(&key, encoded);
        }
        try batch.commit();
    }
    for ([_]Source{ Source.fromJournal(&journal), Source.fromPrimaryStore(&store, null, null), Source.fromPrimaryStore(&fallback, null, null) }) |source| {
        const record_bound = try source.collectEnrichmentDocumentGroupsWindow(alloc, 0, .{ .max_records = 8, .max_document_groups = 2 });
        defer freePendingDocumentGroups(alloc, record_bound.groups);
        try std.testing.expectEqual(@as(u64, 8), record_bound.last_sequence);
        try std.testing.expectEqual(@as(usize, 1), record_bound.groups.len);

        const byte_bound = try source.collectEnrichmentDocumentGroupsWindow(alloc, 0, .{ .max_records = 4096, .max_document_groups = 128, .max_input_bytes = 1 });
        defer freePendingDocumentGroups(alloc, byte_bound.groups);
        try std.testing.expectEqual(@as(u64, 1), byte_bound.last_sequence);
        try std.testing.expectEqual(@as(usize, 1), byte_bound.groups.len);

        const first = try source.collectEnrichmentDocumentGroupsWindow(alloc, 0, .{ .max_records = 4096, .max_document_groups = 2 });
        defer freePendingDocumentGroups(alloc, first.groups);
        try std.testing.expectEqual(@as(u64, 257), first.last_sequence);
        try std.testing.expectEqual(@as(usize, 4), first.groups.len);
        try std.testing.expectEqualStrings("doc:a", first.groups[0].doc_key);
        try std.testing.expectEqual(@as(u64, 256), first.groups[0].sequence);
        for (first.groups[1..]) |group| try std.testing.expectEqual(@as(u64, 257), group.sequence);
        const resumed = try source.collectEnrichmentDocumentGroupsWindow(alloc, first.last_sequence, .{ .max_records = 4096, .max_document_groups = 2 });
        defer freePendingDocumentGroups(alloc, resumed.groups);
        try std.testing.expectEqual(@as(u64, 258), resumed.last_sequence);
        try std.testing.expectEqual(@as(usize, 1), resumed.groups.len);
        try std.testing.expectEqualStrings("doc:e", resumed.groups[0].doc_key);
    }
}

test "replay source stops after first matching record" {
    const alloc = std.testing.allocator;

    var temp_path_nonce: u64 = 0;
    var path_buf: [256]u8 = undefined;
    const path = blk: {
        const base = "/tmp/antfly-replay-source-journal-stop-test-";
        const ts = platform_time.monotonicNs();
        const nonce = @atomicRmw(u64, &temp_path_nonce, .Add, 1, .monotonic);
        const path_fmt = std.fmt.bufPrint(&path_buf, "{s}{d}-{d}\x00", .{ base, ts, nonce }) catch unreachable;
        break :blk @as([*:0]const u8, @ptrCast(path_fmt.ptr));
    };
    defer {
        var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
        defer io_impl.deinit();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), std.mem.span(path)) catch {};
    }

    var journal = try change_journal_mod.Journal.open(path, .{});
    defer journal.close();

    const first_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{.dense_vector},
    });
    defer alloc.free(first_payload);
    _ = try journal.appendOpaque(first_payload);

    const second_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 2,
        .changed_doc_keys = &.{"doc:b"},
        .target_hints = &.{.dense_vector},
    });
    defer alloc.free(second_payload);
    _ = try journal.appendOpaque(second_payload);

    const Context = struct {
        calls: usize = 0,
        last_sequence: u64 = 0,

        fn consume(ptr: *anyopaque, sequence: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            self.last_sequence = sequence;
            return StopReplayChunk.StopReplayChunk;
        }
    };

    var context = Context{};
    const stats = try Source.fromJournal(&journal).forEachMatchingRecord(
        alloc,
        0,
        .dense_vector,
        0,
        &context,
        Context.consume,
    );

    try std.testing.expectEqual(@as(usize, 1), context.calls);
    try std.testing.expectEqual(@as(u64, 1), context.last_sequence);
    try std.testing.expectEqual(@as(usize, 0), stats.matched_entries);
    try std.testing.expectEqual(@as(u64, 0), stats.last_sequence);
}

test "replay source primary store stops after first matching record" {
    const alloc = std.testing.allocator;

    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const first_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{.dense_vector},
    });
    defer alloc.free(first_payload);
    try store.appendReplayOpaque(alloc, 1, first_payload);

    const second_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 2,
        .changed_doc_keys = &.{"doc:b"},
        .target_hints = &.{.dense_vector},
    });
    defer alloc.free(second_payload);
    try store.appendReplayOpaque(alloc, 2, second_payload);

    const Context = struct {
        calls: usize = 0,
        last_sequence: u64 = 0,

        fn consume(ptr: *anyopaque, sequence: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            self.last_sequence = sequence;
            return StopReplayChunk.StopReplayChunk;
        }
    };

    var context = Context{};
    const stats = try Source.fromPrimaryStore(&store, null, null).forEachMatchingRecord(
        alloc,
        0,
        .dense_vector,
        0,
        &context,
        Context.consume,
    );

    try std.testing.expectEqual(@as(usize, 1), context.calls);
    try std.testing.expectEqual(@as(u64, 1), context.last_sequence);
    try std.testing.expectEqual(@as(usize, 0), stats.matched_entries);
    try std.testing.expectEqual(@as(u64, 0), stats.last_sequence);
}

test "replay source journal respects max matched entries" {
    const alloc = std.testing.allocator;

    var temp_path_nonce: u64 = 0;
    var path_buf: [256]u8 = undefined;
    const path = blk: {
        const base = "/tmp/antfly-replay-source-journal-limit-test-";
        const ts = platform_time.monotonicNs();
        const nonce = @atomicRmw(u64, &temp_path_nonce, .Add, 1, .monotonic);
        const path_fmt = std.fmt.bufPrint(&path_buf, "{s}{d}-{d}\x00", .{ base, ts, nonce }) catch unreachable;
        break :blk @as([*:0]const u8, @ptrCast(path_fmt.ptr));
    };
    defer {
        var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
        defer io_impl.deinit();
        std.Io.Dir.cwd().deleteTree(io_impl.io(), std.mem.span(path)) catch {};
    }

    var journal = try change_journal_mod.Journal.open(path, .{});
    defer journal.close();

    const first_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{.dense_vector},
    });
    defer alloc.free(first_payload);
    _ = try journal.appendOpaque(first_payload);

    const second_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 2,
        .changed_doc_keys = &.{"doc:b"},
        .target_hints = &.{.dense_vector},
    });
    defer alloc.free(second_payload);
    _ = try journal.appendOpaque(second_payload);

    const Context = struct {
        calls: usize = 0,
        last_sequence: u64 = 0,

        fn consume(ptr: *anyopaque, sequence: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            self.last_sequence = sequence;
        }
    };

    var context = Context{};
    const stats = try Source.fromJournal(&journal).forEachMatchingRecord(
        alloc,
        0,
        .dense_vector,
        1,
        &context,
        Context.consume,
    );

    try std.testing.expectEqual(@as(usize, 1), context.calls);
    try std.testing.expectEqual(@as(u64, 1), context.last_sequence);
    try std.testing.expectEqual(@as(usize, 1), stats.matched_entries);
    try std.testing.expectEqual(@as(u64, 1), stats.last_sequence);
}

test "replay source primary store respects max matched entries" {
    const alloc = std.testing.allocator;

    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const first_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{.dense_vector},
    });
    defer alloc.free(first_payload);
    try store.appendReplayOpaque(alloc, 1, first_payload);

    const second_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 2,
        .changed_doc_keys = &.{"doc:b"},
        .target_hints = &.{.dense_vector},
    });
    defer alloc.free(second_payload);
    try store.appendReplayOpaque(alloc, 2, second_payload);

    const Context = struct {
        calls: usize = 0,
        last_sequence: u64 = 0,

        fn consume(ptr: *anyopaque, sequence: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            self.last_sequence = sequence;
        }
    };

    var context = Context{};
    const stats = try Source.fromPrimaryStore(&store, null, null).forEachMatchingRecord(
        alloc,
        0,
        .dense_vector,
        1,
        &context,
        Context.consume,
    );

    try std.testing.expectEqual(@as(usize, 1), context.calls);
    try std.testing.expectEqual(@as(u64, 1), context.last_sequence);
    try std.testing.expectEqual(@as(usize, 1), stats.matched_entries);
    try std.testing.expectEqual(@as(u64, 1), stats.last_sequence);
}

test "replay source primary store hinted replay skips non-matching records before callback" {
    const alloc = std.testing.allocator;

    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const full_text_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:ft"},
        .target_hints = &.{.full_text},
    });
    defer alloc.free(full_text_payload);
    try store.appendReplayOpaque(alloc, 1, full_text_payload);

    const dense_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 2,
        .changed_doc_keys = &.{"doc:dense"},
        .target_hints = &.{.dense_vector},
    });
    defer alloc.free(dense_payload);
    try store.appendReplayOpaque(alloc, 2, dense_payload);

    const Context = struct {
        calls: usize = 0,
        last_sequence: u64 = 0,

        fn consume(ptr: *anyopaque, sequence: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            self.last_sequence = sequence;
        }
    };

    var context = Context{};
    const stats = try Source.fromPrimaryStore(&store, null, null).forEachMatchingRecord(
        alloc,
        0,
        .dense_vector,
        0,
        &context,
        Context.consume,
    );

    try std.testing.expectEqual(@as(usize, 1), context.calls);
    try std.testing.expectEqual(@as(u64, 2), context.last_sequence);
    try std.testing.expectEqual(@as(usize, 1), stats.matched_entries);
    try std.testing.expectEqual(@as(usize, 1), stats.scanned_entries);
    try std.testing.expectEqual(@as(usize, 0), stats.hint_filter_skips);
    try std.testing.expectEqual(@as(usize, 1), stats.scan_batches);
    try std.testing.expectEqual(@as(u64, 2), stats.last_sequence);
}

test "replay source primary store falls back to all lane when hint lane is missing" {
    const alloc = std.testing.allocator;

    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const full_text_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:ft"},
        .target_hints = &.{.full_text},
    });
    defer alloc.free(full_text_payload);

    const dense_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 2,
        .changed_doc_keys = &.{"doc:dense"},
        .target_hints = &.{.dense_vector},
    });
    defer alloc.free(dense_payload);

    var batch = try store.beginWriteBatch();
    errdefer batch.abort();
    try batch.put(internal_keys.replay_meta_init_key[0..], "");
    const full_text_key = internal_keys.replayEntryKey(internal_keys.replay_all_kind, 1);
    try batch.put(full_text_key[0..], full_text_payload);
    const dense_key = internal_keys.replayEntryKey(internal_keys.replay_all_kind, 2);
    try batch.put(dense_key[0..], dense_payload);
    try batch.commit();

    const Context = struct {
        calls: usize = 0,
        last_sequence: u64 = 0,

        fn consume(ptr: *anyopaque, sequence: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            self.last_sequence = sequence;
        }
    };

    var context = Context{};
    const stats = try Source.fromPrimaryStore(&store, null, null).forEachMatchingRecord(
        alloc,
        0,
        .dense_vector,
        0,
        &context,
        Context.consume,
    );

    try std.testing.expectEqual(@as(usize, 1), context.calls);
    try std.testing.expectEqual(@as(u64, 2), context.last_sequence);
    try std.testing.expectEqual(@as(usize, 1), stats.matched_entries);
    try std.testing.expectEqual(@as(usize, 2), stats.scanned_entries);
    try std.testing.expectEqual(@as(usize, 1), stats.hint_filter_skips);
    try std.testing.expectEqual(@as(usize, 1), stats.scan_batches);
    try std.testing.expectEqual(@as(u64, 2), stats.last_sequence);
}

test "replay source primary fallback cursor is bounded across unrelated rows" {
    const alloc = std.testing.allocator;

    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    var batch = try store.beginWriteBatch();
    errdefer batch.abort();
    try batch.put(internal_keys.replay_meta_init_key[0..], "");
    var sequence: u64 = 1;
    while (sequence <= primary_store_fallback_scan_budget_min) : (sequence += 1) {
        const payload = try change_journal_mod.encodeRecord(alloc, .{
            .sequence = sequence,
            .changed_doc_keys = &.{"doc:ft"},
            .target_hints = &.{.full_text},
        });
        defer alloc.free(payload);
        const key = internal_keys.replayEntryKey(internal_keys.replay_all_kind, sequence);
        try batch.put(key[0..], payload);
    }
    const dense_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = sequence,
        .changed_doc_keys = &.{"doc:dense"},
        .target_hints = &.{.dense_vector},
    });
    defer alloc.free(dense_payload);
    const dense_key = internal_keys.replayEntryKey(internal_keys.replay_all_kind, sequence);
    try batch.put(dense_key[0..], dense_payload);
    try batch.commit();

    const Context = struct {
        calls: usize = 0,
        last_sequence: u64 = 0,

        fn consume(ptr: *anyopaque, sequence_value: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            self.last_sequence = sequence_value;
        }
    };

    var cursor = try Source.fromPrimaryStore(&store, null, null).openMatchingCursor(alloc, 0, .dense_vector);
    defer cursor.deinit(alloc);

    var first = Context{};
    const first_stats = try cursor.forEachNext(1, &first, Context.consume);
    try std.testing.expectEqual(@as(usize, 0), first.calls);
    try std.testing.expectEqual(@as(usize, 0), first_stats.matched_entries);
    try std.testing.expectEqual(primary_store_fallback_scan_budget_min, first_stats.scanned_entries);
    try std.testing.expectEqual(@as(usize, primary_store_fallback_scan_budget_min), first_stats.hint_filter_skips);
    try std.testing.expectEqual(@as(u64, primary_store_fallback_scan_budget_min), first_stats.last_sequence);
    try std.testing.expect(first_stats.scan_budget_exhausted);

    var second = Context{};
    const second_stats = try cursor.forEachNext(1, &second, Context.consume);
    try std.testing.expect(!second_stats.scan_budget_exhausted);
    try std.testing.expectEqual(@as(usize, 1), second.calls);
    try std.testing.expectEqual(@as(u64, primary_store_fallback_scan_budget_min + 1), second.last_sequence);
    try std.testing.expectEqual(@as(usize, 1), second_stats.matched_entries);
    try std.testing.expectEqual(@as(usize, 1), second_stats.scanned_entries);
    try std.testing.expectEqual(@as(u64, primary_store_fallback_scan_budget_min + 1), second_stats.last_sequence);
}

// A one-match scan capped by scanned work before its first match must say so:
// a caller treating the empty batch as "reached the end" would skip the
// record past the cap.
test "replay source primary fallback reports an empty batch capped by scanned work" {
    const alloc = std.testing.allocator;

    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    var batch = try store.beginWriteBatch();
    errdefer batch.abort();
    try batch.put(internal_keys.replay_meta_init_key[0..], "");
    var sequence: u64 = 1;
    while (sequence <= primary_store_fallback_scan_budget_min) : (sequence += 1) {
        const payload = try change_journal_mod.encodeRecord(alloc, .{
            .sequence = sequence,
            .changed_doc_keys = &.{"doc:ft"},
            .target_hints = &.{.full_text},
        });
        defer alloc.free(payload);
        const key = internal_keys.replayEntryKey(internal_keys.replay_all_kind, sequence);
        try batch.put(key[0..], payload);
    }
    const resolution_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = sequence,
        .changed_doc_keys = &.{"doc:resolution"},
        .target_hints = &.{.resolution},
    });
    defer alloc.free(resolution_payload);
    const resolution_key = internal_keys.replayEntryKey(internal_keys.replay_all_kind, sequence);
    try batch.put(resolution_key[0..], resolution_payload);
    try batch.commit();

    const Context = struct {
        calls: usize = 0,
        last_sequence: u64 = 0,

        fn consume(ptr: *anyopaque, sequence_value: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            self.last_sequence = sequence_value;
        }
    };
    const source = Source.fromPrimaryStore(&store, null, null);
    var first = Context{};
    const first_stats = try source.forEachMatchingRecord(alloc, 0, .resolution, 1, &first, Context.consume);
    try std.testing.expectEqual(@as(usize, 0), first.calls);
    try std.testing.expect(first_stats.scan_budget_exhausted);
    try std.testing.expectEqual(@as(u64, primary_store_fallback_scan_budget_min), first_stats.last_sequence);

    var second = Context{};
    const second_stats = try source.forEachMatchingRecord(alloc, first_stats.last_sequence, .resolution, 1, &second, Context.consume);
    try std.testing.expectEqual(@as(usize, 1), second.calls);
    try std.testing.expectEqual(sequence, second.last_sequence);
    try std.testing.expect(!second_stats.scan_budget_exhausted);
}

// The watermark probe must see a record past the first capped scan window.
test "replay source noMatchingRecordThrough looks past a capped empty window" {
    const alloc = std.testing.allocator;

    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    var batch = try store.beginWriteBatch();
    errdefer batch.abort();
    try batch.put(internal_keys.replay_meta_init_key[0..], "");
    var sequence: u64 = 1;
    while (sequence <= primary_store_fallback_scan_budget_min) : (sequence += 1) {
        const payload = try change_journal_mod.encodeRecord(alloc, .{
            .sequence = sequence,
            .changed_doc_keys = &.{"doc:ft"},
            .target_hints = &.{.full_text},
        });
        defer alloc.free(payload);
        const key = internal_keys.replayEntryKey(internal_keys.replay_all_kind, sequence);
        try batch.put(key[0..], payload);
    }
    const enrichment_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = sequence,
        .changed_doc_keys = &.{"doc:enrich"},
        .target_hints = &.{.enrichment},
    });
    defer alloc.free(enrichment_payload);
    const enrichment_key = internal_keys.replayEntryKey(internal_keys.replay_all_kind, sequence);
    try batch.put(enrichment_key[0..], enrichment_payload);
    try batch.commit();

    const source = Source.fromPrimaryStore(&store, null, null);
    try std.testing.expect(!try source.noMatchingRecordThrough(alloc, 0, .enrichment, sequence));
    try std.testing.expect(try source.noMatchingRecordThrough(alloc, 0, .enrichment, sequence - 1));
}

test "replay source primary cursor resumes after stop chunk progress" {
    const alloc = std.testing.allocator;

    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const first_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:first"},
        .target_hints = &.{.dense_vector},
    });
    defer alloc.free(first_payload);
    try store.appendReplayOpaque(alloc, 1, first_payload);

    const second_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 2,
        .changed_doc_keys = &.{"doc:second"},
        .target_hints = &.{.dense_vector},
    });
    defer alloc.free(second_payload);
    try store.appendReplayOpaque(alloc, 2, second_payload);

    const Context = struct {
        calls: usize = 0,
        sequences: [4]u64 = .{ 0, 0, 0, 0 },

        fn stopAfterFirst(ptr: *anyopaque, sequence: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.sequences[self.calls] = sequence;
            self.calls += 1;
            if (self.calls > 1) return StopReplayChunk.StopReplayChunk;
        }

        fn consume(ptr: *anyopaque, sequence: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.sequences[self.calls] = sequence;
            self.calls += 1;
        }
    };

    var cursor = try Source.fromPrimaryStore(&store, null, null).openMatchingCursor(alloc, 0, .dense_vector);
    defer cursor.deinit(alloc);

    var context = Context{};
    const first = try cursor.forEachNext(0, &context, Context.stopAfterFirst);
    try std.testing.expectEqual(@as(usize, 2), context.calls);
    try std.testing.expectEqual(@as(u64, 1), context.sequences[0]);
    try std.testing.expectEqual(@as(u64, 2), context.sequences[1]);
    try std.testing.expectEqual(@as(u64, 1), first.last_sequence);

    const second = try cursor.forEachNext(0, &context, Context.consume);
    try std.testing.expectEqual(@as(usize, 3), context.calls);
    try std.testing.expectEqual(@as(u64, 2), context.sequences[2]);
    try std.testing.expectEqual(@as(u64, 2), second.last_sequence);
}

test "replay source primary store collects enrichment groups from hint lane" {
    const alloc = std.testing.allocator;

    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const full_text_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:ft"},
        .target_hints = &.{.full_text},
    });
    defer alloc.free(full_text_payload);

    const enrichment_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 2,
        .changed_doc_keys = &.{"doc:enriched"},
        .target_hints = &.{.enrichment},
    });
    defer alloc.free(enrichment_payload);

    try store.appendReplayOpaque(alloc, 1, full_text_payload);
    try store.appendReplayOpaque(alloc, 2, enrichment_payload);

    const groups = try Source.fromPrimaryStore(&store, null, null).collectEnrichmentDocumentGroups(alloc, 0);
    defer freePendingDocumentGroups(alloc, groups);

    try std.testing.expectEqual(@as(usize, 1), groups.len);
    try std.testing.expectEqual(@as(u64, 2), groups[0].sequence);
    try std.testing.expectEqualStrings("doc:enriched", groups[0].doc_key);
}

test "replay source primary store matching cursor resumes across bounded windows" {
    const alloc = std.testing.allocator;

    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    inline for (.{ 1, 2, 3 }) |sequence| {
        const payload = try change_journal_mod.encodeRecord(alloc, .{
            .sequence = sequence,
            .changed_doc_keys = &.{"doc"},
            .target_hints = &.{.dense_vector},
        });
        defer alloc.free(payload);
        try store.appendReplayOpaque(alloc, sequence, payload);
    }

    const Context = struct {
        calls: usize = 0,
        last_sequence: u64 = 0,

        fn consume(ptr: *anyopaque, sequence: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
            self.last_sequence = sequence;
        }
    };

    var cursor = try Source.fromPrimaryStore(&store, null, null).openMatchingCursor(alloc, 0, .dense_vector);
    defer cursor.deinit(alloc);

    var first = Context{};
    const first_stats = try cursor.forEachNext(1, &first, Context.consume);
    try std.testing.expectEqual(@as(usize, 1), first.calls);
    try std.testing.expectEqual(@as(u64, 1), first.last_sequence);
    try std.testing.expectEqual(@as(usize, 1), first_stats.matched_entries);
    try std.testing.expectEqual(@as(u64, 1), first_stats.last_sequence);

    var second = Context{};
    const second_stats = try cursor.forEachNext(1, &second, Context.consume);
    try std.testing.expectEqual(@as(usize, 1), second.calls);
    try std.testing.expectEqual(@as(u64, 2), second.last_sequence);
    try std.testing.expectEqual(@as(usize, 1), second_stats.matched_entries);
    try std.testing.expectEqual(@as(u64, 2), second_stats.last_sequence);
}

test "replay source primary store missing replay index behaves as empty stream" {
    const alloc = std.testing.allocator;

    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const Context = struct {
        calls: usize = 0,

        fn consume(ptr: *anyopaque, _: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.calls += 1;
        }
    };

    var cursor = try Source.fromPrimaryStore(&store, null, null).openMatchingCursor(alloc, 0, .dense_vector);
    defer cursor.deinit(alloc);

    var ctx = Context{};
    const stats = try cursor.forEachNext(1, &ctx, Context.consume);
    try std.testing.expectEqual(@as(usize, 0), ctx.calls);
    try std.testing.expectEqual(@as(usize, 0), stats.matched_entries);
    try std.testing.expectEqual(@as(u64, 0), stats.last_sequence);
}

test "replay source primary visibility checks the exact replay sequence" {
    const alloc = std.testing.allocator;

    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const first_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:one"},
    });
    defer alloc.free(first_payload);
    try store.appendReplayOpaque(alloc, 1, first_payload);

    const third_payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 3,
        .changed_doc_keys = &.{"doc:three"},
    });
    defer alloc.free(third_payload);
    try store.appendReplayOpaque(alloc, 3, third_payload);

    const source = Source.fromPrimaryStore(&store, null, null);
    try std.testing.expect(try source.isSequenceVisible(1));
    try std.testing.expect(!(try source.isSequenceVisible(2)));
    try std.testing.expect(try source.isSequenceVisible(3));
    try std.testing.expect(!(try source.isSequenceVisible(4)));
}

test "replay source journal cursor streams borrowed entries and resumes rejected records" {
    const alloc = std.testing.allocator;
    var journal = try change_journal_mod.Journal.open("streaming-cursor-regression", .{ .backend = .lsm_memory });
    defer journal.close();
    for (1..5) |sequence| {
        const payload = try change_journal_mod.encodeRecord(alloc, .{
            .sequence = sequence,
            .changed_doc_keys = &.{"document"},
            .target_hints = if (sequence == 1) &.{.graph} else &.{.full_text},
        });
        defer alloc.free(payload);
        _ = try journal.appendOpaque(payload);
    }
    // Only cursor construction may allocate through the replay allocator.
    // The old suffix materialization would fail on its first payload copy.
    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 1 });
    var cursor = try Source.fromJournal(&journal).openMatchingCursor(failing.allocator(), 0, .full_text);
    defer cursor.deinit(failing.allocator());
    const Context = struct {
        calls: usize = 0,
        last: u64 = 0,
        reject: bool = false,
        fn consume(ptr: *anyopaque, sequence: u64, payload: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.reject) return error.StopReplayChunk;
            if (!try change_journal_mod.encodedRecordHasHint(payload, .full_text)) return error.InvalidPayload;
            self.calls += 1;
            self.last = sequence;
        }
    };
    var context: Context = .{};
    const first = try cursor.forEachNext(1, &context, Context.consume);
    try std.testing.expectEqual(@as(usize, 1), first.hint_filter_skips);
    try std.testing.expectEqual(@as(u64, 2), first.last_sequence);
    context.reject = true;
    const rejected = try cursor.forEachNext(1, &context, Context.consume);
    try std.testing.expectEqual(@as(usize, 0), rejected.matched_entries);
    // A write between windows must not overlap a live journal scan transaction.
    const appended = try change_journal_mod.encodeRecord(alloc, .{ .sequence = 5, .changed_doc_keys = &.{"new"}, .target_hints = &.{.full_text} });
    defer alloc.free(appended);
    _ = try journal.appendOpaque(appended);
    context.reject = false;
    const rest = try cursor.forEachNext(0, &context, Context.consume);
    try std.testing.expectEqual(@as(usize, 3), rest.matched_entries);
    try std.testing.expectEqual(@as(u64, 5), context.last);
    try std.testing.expectEqual(@as(usize, 4), context.calls);
}

fn enrichmentOwnershipAllocationFailure(alloc: Allocator) !void {
    var pending = std.StringHashMapUnmanaged(PendingDocumentGroup).empty;
    defer cleanupPendingDocumentGroupMap(alloc, &pending);
    try appendPendingDocumentGroup(alloc, &pending, 1, "document");
    try appendPendingDocumentGroup(alloc, &pending, 2, "document");
    try appendPendingDocumentGroup(alloc, &pending, 3, "another");
}

test "replay source enrichment key ownership rolls back every allocation failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, enrichmentOwnershipAllocationFailure, .{});
}

test "replay source enrichment repeated document needs no new allocation" {
    const alloc = std.testing.allocator;
    var pending = std.StringHashMapUnmanaged(PendingDocumentGroup).empty;
    defer cleanupPendingDocumentGroupMap(alloc, &pending);
    try appendPendingDocumentGroup(alloc, &pending, 1, "document");
    const owned = pending.get("document").?.doc_key.ptr;
    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    try appendPendingDocumentGroup(failing.allocator(), &pending, 2, "document");
    try std.testing.expectEqual(@as(u64, 2), pending.get("document").?.sequence);
    try std.testing.expectEqual(owned, pending.get("document").?.doc_key.ptr);
}

test "replay source enrichment shares selective decode for binary and legacy sources" {
    const alloc = std.testing.allocator;
    var journal = try change_journal_mod.Journal.open("selected-enrichment", .{ .backend = .lsm_memory });
    defer journal.close();
    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try docstore_mod.DocStore.openRuntime(alloc, runtime_store);
    defer store.close();
    const first = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .deleted_doc_keys = &.{"unused-delete"},
        .overwritten_doc_keys = &.{"unused-overwrite"},
        .changed_artifact_keys = &.{"unused-artifact"},
        .target_hints = &.{.enrichment},
    });
    defer alloc.free(first);
    const legacy = "{\"version\":1,\"sequence\":2,\"changed_doc_keys\":[\"doc:b\",\"doc:a\"],\"target_hints\":[\"enrichment\"]}";
    _ = try journal.appendOpaque(first);
    _ = try journal.appendOpaque(legacy);
    try store.appendReplayOpaque(alloc, 1, first);
    try store.appendReplayOpaque(alloc, 2, legacy);
    for ([_]Source{ Source.fromJournal(&journal), Source.fromPrimaryStore(&store, null, null) }) |replay_source| {
        const groups = try replay_source.collectEnrichmentDocumentGroups(alloc, 0);
        defer freePendingDocumentGroups(alloc, groups);
        try std.testing.expectEqual(@as(usize, 2), groups.len);
        try std.testing.expectEqualStrings("doc:a", groups[0].doc_key);
        try std.testing.expectEqualStrings("doc:b", groups[1].doc_key);
        for (groups) |group| try std.testing.expectEqual(@as(u64, 2), group.sequence);
    }
    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    try std.testing.expectEqual(@as(u64, 2), try Source.fromJournal(&journal).latestMatchingSequence(failing.allocator(), 0, .enrichment));
    try std.testing.expectEqual(@as(u64, 1), try Source.fromJournal(&journal).latestMatchingSequence(failing.allocator(), 1, .graph));
}

test "replay source enrichment validates corruption in skipped binary fields" {
    const alloc = std.testing.allocator;
    var journal = try change_journal_mod.Journal.open("enrichment-corrupt-skipped", .{ .backend = .lsm_memory });
    defer journal.close();
    const encoded = try change_journal_mod.encodeRecord(alloc, .{ .sequence = 1, .changed_doc_keys = &.{"doc"}, .changed_artifact_keys = &.{"artifact"}, .target_hints = &.{.enrichment} });
    defer alloc.free(encoded);
    _ = try journal.appendOpaque(encoded[0 .. encoded.len - 1]);
    try std.testing.expectError(error.UnexpectedEndOfInput, Source.fromJournal(&journal).collectEnrichmentDocumentGroups(alloc, 0));
}

test "replay cursor exposes partial scan statistics on consumer failure for both sources" {
    const alloc = std.testing.allocator;
    var journal = try change_journal_mod.Journal.open("partial-scan-stats", .{ .backend = .lsm_memory });
    defer journal.close();
    var backend = mem_backend_mod.Backend.init(alloc, .{});
    defer backend.close();
    var store = try docstore_mod.DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    for (1..4) |sequence| {
        const encoded = try change_journal_mod.encodeRecord(alloc, .{ .sequence = sequence, .target_hints = if (sequence == 1) &.{.graph} else &.{.full_text} });
        defer alloc.free(encoded);
        _ = try journal.appendOpaque(encoded);
        try store.appendReplayOpaque(alloc, sequence, encoded);
    }
    const Context = struct {
        reject: bool = true,
        fn consume(ptr: *anyopaque, sequence: u64, _: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (sequence == 3 and self.reject) return error.ResourceBudgetExceeded;
        }
    };
    for ([_]Source{ Source.fromJournal(&journal), Source.fromPrimaryStore(&store, null, null) }, 0..) |source, i| {
        var cursor = try source.openMatchingCursor(alloc, 0, .full_text);
        defer cursor.deinit(alloc);
        var ctx: Context = .{};
        try std.testing.expectError(error.ResourceBudgetExceeded, cursor.forEachNext(0, &ctx, Context.consume));
        try std.testing.expectEqual(@as(usize, 1), cursor.last_scan_stats.matched_entries);
        try std.testing.expectEqual(@as(usize, if (i == 0) 2 else 1), cursor.last_scan_stats.scanned_entries);
        try std.testing.expectEqual(@as(usize, if (i == 0) 1 else 0), cursor.last_scan_stats.hint_filter_skips);
        try std.testing.expectEqual(@as(usize, 1), cursor.last_scan_stats.scan_batches);
        ctx.reject = false;
        const resumed = try cursor.forEachNext(0, &ctx, Context.consume);
        try std.testing.expectEqual(@as(usize, 1), resumed.matched_entries);
        try std.testing.expectEqual(@as(u64, 3), resumed.last_sequence);
    }
}

test "replay source enrichment duplicate updates at map capacity do not allocate" {
    const alloc = std.testing.allocator;
    var pending = std.StringHashMapUnmanaged(PendingDocumentGroup).empty;
    defer cleanupPendingDocumentGroupMap(alloc, &pending);
    for ([_][]const u8{ "a", "b", "c", "d", "e", "f" }, 0..) |key, i|
        try appendPendingDocumentGroup(alloc, &pending, i + 1, key);
    try std.testing.expectEqual(@as(u32, 8), pending.capacity());
    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    for (0..256) |i| try appendPendingDocumentGroup(failing.allocator(), &pending, i + 10, "a");
    try std.testing.expectEqual(@as(u64, 265), pending.get("a").?.sequence);
    try std.testing.expectEqual(@as(u32, 8), pending.capacity());
    try std.testing.expectError(error.OutOfMemory, appendPendingDocumentGroup(failing.allocator(), &pending, 300, "g"));
    try std.testing.expectEqual(@as(u32, 6), pending.count());
}

test "replay source enrichment resumable windows keep overlapping selections recoverable" {
    const a = std.testing.allocator;
    var journal = try change_journal_mod.Journal.open("enrichment-resume-overlap", .{ .backend = .lsm_memory });
    defer journal.close();
    var backend = mem_backend_mod.Backend.init(a, .{});
    defer backend.close();
    var store = try docstore_mod.DocStore.openRuntime(a, try backend.runtimeStore(a, .{ .name = "hinted" }));
    defer store.close();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const Lite = @import("../../lite/docstore.zig").Store;
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/replay.aflite", .{tmp.sub_path});
    defer a.free(path);
    var writer = try Lite.create(a, path, true);
    var closed = false;
    defer if (!closed) writer.close();
    const doc = "doc\x00a";
    for ([_][]const u8{ "", "pages", "chunks", "job" }, 1..) |name, sequence| {
        const key = if (name.len == 0) null else if (sequence == 4)
            try @import("../artifact_reprocess_intent.zig").receiptKeyAlloc(a, doc, "pages")
        else
            try (change_journal_mod.ReplayProducer{
                .document = doc,
                .name = name,
                .index = if (sequence == 2) "text" else null,
            }).encode(a);
        defer if (key) |k| a.free(k);
        const bytes = try change_journal_mod.encodeRecord(a, .{
            .sequence = sequence,
            .changed_doc_keys = &.{doc},
            .changed_artifact_keys = if (sequence == 4) &.{ "other", key.? } else if (key) |k| &.{k} else &.{},
            .target_hints = if (sequence == 4) &.{ .enrichment, .full_text } else &.{.enrichment},
        });
        defer a.free(bytes);
        _ = try journal.appendOpaque(bytes);
        try store.appendReplayOpaque(a, sequence, bytes);
        try writer.appendReplayOpaque(a, sequence, bytes);
    }
    writer.close();
    closed = true;
    var reopened = try Lite.open(a, path, true);
    defer reopened.close();
    var lite = try docstore_mod.DocStore.openRuntime(a, try reopened.runtimeStore(a));
    defer lite.close();
    for ([_]Source{ Source.fromJournal(&journal), Source.fromPrimaryStore(&store, null, null), Source.fromPrimaryStore(&lite, null, null) }) |source| {
        var cursor: u64 = 0;
        for (1..5) |sequence| {
            const wave = try source.collectEnrichmentDocumentGroupsWindow(a, cursor, .{ .resumable = true, .max_records = 64 });
            defer freePendingDocumentGroups(a, wave.groups);
            try std.testing.expectEqual(sequence, wave.last_sequence);
            try std.testing.expectEqual(@as(usize, 1), wave.groups.len);
            const retry = try a.alloc(PendingDocumentGroup, 1);
            retry[0] = .{ .doc_key = try a.dupe(u8, doc), .sequence = wave.groups[0].sequence };
            defer freePendingDocumentGroups(a, retry);
            try source.restoreRetrySelections(a, retry);
            for ([_]PendingDocumentGroup{ wave.groups[0], retry[0] }) |group| {
                if (sequence == 4) {
                    try std.testing.expectEqual(@as(u64, 4), group.first_target_sequence);
                    continue;
                }
                try std.testing.expectEqual(sequence == 1, group.includesProducer("other"));
                try std.testing.expectEqual(sequence != 3, group.includesProducer("pages"));
                try std.testing.expectEqual(sequence != 2, group.includesProducer("chunks"));
                try std.testing.expectEqual(sequence == 2, group.receiptConsumers("pages") != null);
            }
            cursor = wave.last_sequence;
        }
    }
}

test "replay source enrichment bounds producer selections by unique document bytes" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const large = try scratch.alloc(u8, 64 * 1024);
    @memset(large, 'x');
    large[7] = 0;
    large[large.len - 1] = 255;
    const small = "small\x00row";
    const Ref = @import("../enrichment/enrichment_types.zig").GeneratedEnrichmentRef;
    var refs: [17]Ref = undefined;
    for (refs[0..16], 0..) |*ref, i| {
        const name = try std.fmt.allocPrint(scratch, "producer:{d}", .{i});
        ref.* = .{ .kind = .asset, .index_name = name, .doc_key = large };
    }
    refs[16] = .{ .kind = .dense_embedding, .index_name = "vectors", .embedding_name = "embedding", .doc_key = small };
    var journal = try change_journal_mod.Journal.open("bounded-producers", .{ .backend = .lsm_memory });
    defer journal.close();
    const source = Source.fromJournal(&journal);
    for ([_]?[]const u8{ null, "owner" }, 1..) |index, sequence| {
        const payload = try change_journal_mod.prepareProducerReplay(&arena, &refs, .{ .producers = index });
        try std.testing.expect(payload.len <= large.len + 1024);
        try change_journal_mod.finalizePreparedRecordSequence(payload, sequence);
        _ = try journal.appendOpaque(payload);
        const wave = try source.collectEnrichmentDocumentGroupsWindow(a, sequence - 1, .{ .resumable = true });
        defer freePendingDocumentGroups(a, wave.groups);
        try std.testing.expectEqual(@as(usize, 2), wave.groups.len);
        const retry = try a.alloc(PendingDocumentGroup, 1);
        retry[0] = .{ .doc_key = try a.dupe(u8, small), .sequence = sequence };
        defer freePendingDocumentGroups(a, retry);
        try source.restoreRetrySelections(a, retry);
        for ([_]PendingDocumentGroup{ wave.groups[0], wave.groups[1], retry[0] }) |group| {
            const first = std.mem.eql(u8, group.doc_key, large);
            const names = group.producers orelse return error.UnscopedProducerReplay;
            try std.testing.expectEqual(@as(u32, if (first) 16 else 1), names.count());
            try std.testing.expectEqual(first, group.includesProducer("producer:15"));
            try std.testing.expectEqual(!first, group.includesProducer("embedding"));
            const owners = group.receiptConsumers(if (first) "producer:0" else "embedding");
            if (index) |owner| {
                try std.testing.expectEqualStrings(owner, (owners orelse return error.MissingReceiptOwner)[0]);
            } else try std.testing.expect(owners == null);
        }
    }
}

test "content aware OCR local model replay survives a later document backfill without a source change" {
    const a = std.testing.allocator;
    var journal = try change_journal_mod.Journal.open("model-before-backfill", .{ .backend = .lsm_memory });
    defer journal.close();
    const source = Source.fromJournal(&journal);
    const target: change_journal_mod.ModelTarget = .{ .generation = 5, .epoch = 0, .digest = @splat(3) };
    const selected = try change_journal_mod.prepareModelReplay(a, "brief", target.epoch, .{ .generation = target.generation, .rows = &.{.{ .document = "one", .target = target.digest }} });
    defer a.free(selected);
    try change_journal_mod.finalizePreparedRecordSequence(selected, 1);
    _ = try journal.appendOpaque(selected);
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    for ([_][]const u8{ "other", "one" }, 2..) |doc, sequence| {
        const raw = try change_journal_mod.prepareProducerReplay(&arena, &.{.{ .kind = .asset, .index_name = "brief", .doc_key = doc }}, .document);
        try change_journal_mod.finalizePreparedRecordSequence(raw, sequence);
        _ = try journal.appendOpaque(raw);
    }
    const wave = try source.collectEnrichmentDocumentGroupsWindow(a, 0, .{ .resumable = true });
    defer freePendingDocumentGroups(a, wave.groups);
    try std.testing.expectEqual(@as(u64, 2), wave.last_sequence);
    try std.testing.expectEqual(@as(usize, 2), wave.groups.len);
    try std.testing.expectEqual(target, wave.groups[0].modelTarget("brief").?.*);
    const tail = try source.collectEnrichmentDocumentGroupsWindow(a, wave.last_sequence, .{ .resumable = true });
    defer freePendingDocumentGroups(a, tail.groups);
    try std.testing.expectEqual(@as(u64, 3), tail.last_sequence);
    try std.testing.expectEqual(@as(usize, 1), tail.groups.len);
    try std.testing.expect(tail.groups[0].producers == null);
}

test "content aware OCR model replay page keeps per-row targets through a partial retry" {
    const a = std.testing.allocator;
    var journal = try change_journal_mod.Journal.open("model-page", .{ .backend = .lsm_memory });
    defer journal.close();
    const source = Source.fromJournal(&journal);
    const rows = [_]@import("../artifact_publication.zig").InvocationPage.Row{
        .{ .document = "", .target = @splat(1) },
        .{ .document = "doc\x00", .target = @splat(2) },
        .{ .document = "doc\xff", .target = @splat(3) },
    };
    {
        const payload = try change_journal_mod.prepareModelReplay(a, "brief", 7, .{ .generation = 19, .catalog_revision = 71, .rows = &rows });
        defer a.free(payload);
        const single = try change_journal_mod.prepareModelReplay(a, "brief", 7, .{ .generation = 19, .catalog_revision = 71, .rows = rows[0..1] });
        defer a.free(single);
        // The per-row growth is exactly a length-prefixed ID and a digest.
        try std.testing.expectEqual(single.len + 2 * (4 + 4 + 32), payload.len);
        var decoded = try change_journal_mod.decodeBinaryRecordBorrowed(a, payload);
        defer decoded.deinit();
        var truncated = decoded.record;
        const header = truncated.changed_artifact_keys[0];
        truncated.changed_artifact_keys = &.{header[0 .. header.len - 1]};
        try std.testing.expectError(error.InvalidBinaryRecord, change_journal_mod.ReplaySelections.open(truncated));
        const Check = struct {
            fn run(alloc: Allocator, raw: []const u8) !void {
                var scratch: change_journal_mod.BorrowedBinaryRecordScratch = .{};
                defer scratch.deinit(alloc);
                var pending = std.StringHashMapUnmanaged(PendingDocumentGroup).empty;
                defer cleanupPendingDocumentGroupMap(alloc, &pending);
                var ctx = EnrichmentGroupContext{ .alloc = alloc, .pending = &pending, .scratch = &scratch };
                try EnrichmentGroupContext.consume(&ctx, 1, raw);
                try std.testing.expectEqual(@as(u32, 3), pending.count());
                try std.testing.expectEqual(@as(u8, 1), pending.get("").?.modelTarget("brief").?.digest[0]);
            }
        };
        try std.testing.checkAllAllocationFailures(a, Check.run, .{payload});
        try change_journal_mod.finalizePreparedRecordSequence(payload, 1);
        _ = try journal.appendOpaque(payload);
    }
    const wave = try source.collectEnrichmentDocumentGroupsWindow(a, 0, .{ .resumable = true, .max_document_groups = 1 });
    defer freePendingDocumentGroups(a, wave.groups);
    try std.testing.expectEqual(rows.len, wave.groups.len);
    for (rows, wave.groups) |row, group| {
        try std.testing.expectEqualStrings(row.document, group.doc_key);
        const selected = group.modelTarget("brief").?;
        try std.testing.expectEqual(row.target, selected.digest);
        try std.testing.expectEqual(@as(u64, 7), selected.epoch);
        try std.testing.expectEqual(@as(u64, 19), selected.generation);
        try std.testing.expectEqual(@as(u64, 71), selected.catalog_revision);
        try std.testing.expect(group.modelTarget("other") == null);
    }
    const retry = try a.alloc(PendingDocumentGroup, 1);
    retry[0] = .{ .doc_key = try a.dupe(u8, rows[1].document), .sequence = 1 };
    defer freePendingDocumentGroups(a, retry);
    try source.restoreRetrySelections(a, retry);
    try std.testing.expectEqual(wave.groups[1].modelTarget("brief").?.*, retry[0].modelTarget("brief").?.*);
}

test "content aware OCR replay source enrichment keeps model targets isolated across retries and merged index owners" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    var journal = try change_journal_mod.Journal.open("model-selection", .{ .backend = .lsm_memory });
    defer journal.close();
    const source = Source.fromJournal(&journal);
    const refs = [_]@import("../enrichment/enrichment_types.zig").GeneratedEnrichmentRef{
        .{ .kind = .asset, .index_name = "brief", .doc_key = "doc" },
        .{ .kind = .asset, .index_name = "other", .doc_key = "doc" },
    };
    const target: change_journal_mod.ModelTarget = .{ .generation = 5, .epoch = 2, .digest = @splat(3) };
    try std.testing.expectError(error.InvalidBatchRequest, change_journal_mod.prepareProducerReplay(&arena, &refs, .{ .model = &target }));
    for (1..4) |sequence| {
        const payload = if (sequence == 2)
            try change_journal_mod.prepareProducerReplay(&arena, refs[0..1], .{ .model = &target })
        else
            try change_journal_mod.prepareProducerReplay(&arena, &refs, .{ .producers = if (sequence == 1) "text" else "graph" });
        try change_journal_mod.finalizePreparedRecordSequence(payload, sequence);
        _ = try journal.appendOpaque(payload);
    }
    _ = arena.reset(.free_all);
    const wave = try source.collectEnrichmentDocumentGroupsWindow(a, 0, .{ .resumable = true });
    defer freePendingDocumentGroups(a, wave.groups);
    try std.testing.expectEqual(@as(u64, 1), wave.last_sequence);
    try std.testing.expect(wave.groups[0].modelTarget("brief") == null);
    const retry = try a.alloc(PendingDocumentGroup, 1);
    retry[0] = .{ .doc_key = try a.dupe(u8, "doc"), .sequence = 2 };
    defer freePendingDocumentGroups(a, retry);
    try source.restoreRetrySelections(a, retry);
    try std.testing.expectEqual(target, retry[0].modelTarget("brief").?.*);
    try std.testing.expect(retry[0].receiptConsumers("brief") == null and !retry[0].includesProducer("other"));
    const merged = try source.collectEnrichmentDocumentGroupsWindow(a, 0, .{});
    defer freePendingDocumentGroups(a, merged.groups);
    try std.testing.expectEqual(target, merged.groups[0].modelTarget("brief").?.*);
    try std.testing.expect(merged.groups[0].modelTarget("other") == null);
    try std.testing.expectEqual(@as(usize, 2), merged.groups[0].receiptConsumers("brief").?.len);
}

test "replay source enrichment rejects incomplete or extra producer lists and frees partial groups" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const refs = [_]@import("../enrichment/enrichment_types.zig").GeneratedEnrichmentRef{
        .{ .kind = .asset, .index_name = "p", .doc_key = "" },
        .{ .kind = .asset, .index_name = "q", .doc_key = "second" },
    };
    const encoded = try change_journal_mod.prepareProducerReplay(&arena, &refs, .{ .producers = "owner" });
    const ordinary = try change_journal_mod.prepareProducerReplay(&arena, &refs, .document);
    const docs = [_][]const u8{ "", "second", "third" };
    const expected = try change_journal_mod.encodeRecord(arena.allocator(), .{ .changed_doc_keys = docs[0..2], .target_hints = &.{.enrichment} });
    try std.testing.expectEqualSlices(u8, expected, ordinary);
    try std.testing.expect(change_journal_mod.isEnrichmentProjection(encoded));
    try std.testing.expect(!change_journal_mod.isEnrichmentProjection(encoded[0 .. encoded.len - 1]));
    const Check = struct {
        fn run(alloc: Allocator, raw: []const u8) !void {
            var scratch: change_journal_mod.BorrowedBinaryRecordScratch = .{};
            defer scratch.deinit(alloc);
            var pending = std.StringHashMapUnmanaged(PendingDocumentGroup).empty;
            defer cleanupPendingDocumentGroupMap(alloc, &pending);
            var ctx = EnrichmentGroupContext{ .alloc = alloc, .pending = &pending, .scratch = &scratch };
            try EnrichmentGroupContext.consume(&ctx, 1, raw);
            try std.testing.expectEqual(@as(u32, 2), pending.count());
            try std.testing.expect(!pending.get("").?.includesProducer("q"));
        }
    };
    try std.testing.checkAllAllocationFailures(a, Check.run, .{encoded});
    var decoded = try change_journal_mod.decodeBinaryRecordBorrowed(a, encoded);
    defer decoded.deinit();
    var record = decoded.record;
    for ([_]usize{ 0, 1, 3 }) |count| {
        record.changed_doc_keys = docs[0..count];
        try std.testing.expectError(error.InvalidBinaryRecord, Check.run(a, try change_journal_mod.encodeRecord(arena.allocator(), record)));
    }
    record.changed_doc_keys = docs[0..2];
    const meta = record.changed_artifact_keys[0];
    record.changed_artifact_keys = &.{meta[0 .. meta.len - 1]};
    try std.testing.expectError(error.UnexpectedEndOfInput, Check.run(a, try change_journal_mod.encodeRecord(arena.allocator(), record)));
    record.changed_artifact_keys = &.{"ordinary artifact"};
    try std.testing.expect(!change_journal_mod.isEnrichmentProjection(try change_journal_mod.encodeRecord(arena.allocator(), record)));
}

test "replay source enrichment unions targeted jobs with index admission in either order" {
    const alloc = std.testing.allocator;
    const doc = "a\x00b";
    const receipt = try @import("../artifact_reprocess_intent.zig").receiptKeyAlloc(alloc, doc, "retry");
    defer alloc.free(receipt);
    const admission = try (change_journal_mod.ReplayProducer{ .document = doc, .name = "pages", .index = null }).encode(alloc);
    defer alloc.free(admission);
    for ([_]bool{ false, true }) |job_first| {
        var scratch: change_journal_mod.BorrowedBinaryRecordScratch = .{};
        defer scratch.deinit(alloc);
        var pending = std.StringHashMapUnmanaged(PendingDocumentGroup).empty;
        defer cleanupPendingDocumentGroupMap(alloc, &pending);
        var ctx: EnrichmentGroupContext = .{ .alloc = alloc, .pending = &pending, .scratch = &scratch };
        const job_sequence: u64 = if (job_first) 1 else 2;
        for (1..4) |sequence| {
            const key = if (sequence == job_sequence) receipt else admission;
            const raw = try change_journal_mod.encodeRecord(alloc, .{
                .sequence = sequence,
                .changed_doc_keys = &.{doc},
                .changed_artifact_keys = if (sequence == 3) &.{} else &.{key},
                .target_hints = &.{.enrichment},
            });
            defer alloc.free(raw);
            try EnrichmentGroupContext.consume(&ctx, sequence, raw);
            if (sequence < 2) continue;
            const group = pending.get(doc).?;
            try std.testing.expect(group.includesProducer("pages"));
            try std.testing.expect(group.receiptConsumers("pages") == null);
            try std.testing.expectEqual(sequence == 2, group.targets(job_sequence));
            try std.testing.expectEqual(sequence == 3, group.includesProducer("unrelated"));
        }
    }
}

test "replay source enrichment receipt selections union and ordinary writes win in either order" {
    for ([_]bool{ false, true }) |grouped|
        try std.testing.checkAllAllocationFailures(std.testing.allocator, checkReceiptReplayUnion, .{grouped});
}

fn checkReceiptReplayUnion(alloc: Allocator, grouped: bool) !void {
    var scratch: change_journal_mod.BorrowedBinaryRecordScratch = .{};
    defer scratch.deinit(alloc);
    var pending = std.StringHashMapUnmanaged(PendingDocumentGroup).empty;
    defer cleanupPendingDocumentGroupMap(alloc, &pending);
    var ctx: EnrichmentGroupContext = .{ .alloc = alloc, .pending = &pending, .scratch = &scratch };
    const doc = "a\x00b";
    for ([_][]const u8{ "left", "right", "left", "", "right" }, 1..) |producer, sequence| {
        // Exercise every allocation in the production decoder and grouping
        // path independently of the fixture encoder's optional shrinks.
        const fixture = std.testing.allocator;
        const encoded = if (producer.len != 0) try (change_journal_mod.ReplayProducer{
            .document = doc,
            .name = producer,
            .index = if (sequence == 2) null else if (sequence == 3) "second" else "first",
        }).encode(fixture) else null;
        defer if (encoded) |key| fixture.free(key);
        var record = try change_journal_mod.recordFromDerivedBatch(fixture, .{
            .changed_artifact_keys = if (encoded) |key| &.{key} else &.{},
            .generated_enrichment_refs = &.{.{ .kind = .asset, .index_name = producer, .doc_key = doc }},
        }, sequence);
        defer change_journal_mod.deinitRecord(fixture, &record);
        const bytes = try change_journal_mod.encodeRecord(fixture, record);
        defer fixture.free(bytes);
        // Alternate the two formats so a retained owner can be joined
        // by an older selection, then cleared by an ordinary mutation.
        if (grouped and sequence % 2 != 0) {
            var arena = std.heap.ArenaAllocator.init(fixture);
            defer arena.deinit();
            const raw = try change_journal_mod.prepareProducerReplay(&arena, &.{.{ .kind = .asset, .index_name = producer, .doc_key = doc }}, .{ .producers = if (sequence == 3) "second" else "first" });
            try change_journal_mod.finalizePreparedRecordSequence(raw, sequence);
            try EnrichmentGroupContext.consume(&ctx, sequence, raw);
        } else try EnrichmentGroupContext.consume(&ctx, sequence, bytes);
        const group = pending.get(doc).?;
        try std.testing.expectEqual(sequence, group.sequence);
        try std.testing.expect(group.includesProducer("left"));
        if (sequence == 3) {
            const owners = group.receiptConsumers("left").?;
            try std.testing.expectEqual(@as(usize, 2), owners.len);
            try std.testing.expectEqualStrings("first", owners[0]);
            try std.testing.expectEqualStrings("second", owners[1]);
        }
        try std.testing.expect(group.receiptConsumers("right") == null);
        try std.testing.expectEqual(sequence >= 2, group.includesProducer("right"));
        try std.testing.expectEqual(sequence >= 4, group.includesProducer("unrelated"));
    }
}

test "replay source enrichment trims oversized scratch on filtered callback exits" {
    const alloc = std.testing.allocator;
    var scratch: change_journal_mod.BorrowedBinaryRecordScratch = .{};
    defer scratch.deinit(alloc);
    var pending = std.StringHashMapUnmanaged(PendingDocumentGroup).empty;
    defer cleanupPendingDocumentGroupMap(alloc, &pending);
    var ctx: EnrichmentGroupContext = .{ .alloc = alloc, .pending = &pending, .scratch = &scratch };
    const keys = @as([8192][]const u8, @splat("ignored"));
    const oversized = try change_journal_mod.encodeRecord(alloc, .{ .sequence = 1, .changed_doc_keys = &keys, .target_hints = &.{.full_text} });
    defer alloc.free(oversized);
    // Production scanners normally filter this record before the callback.
    // Cleanup remains bounded even if a source supplies it directly.
    try EnrichmentGroupContext.consume(&ctx, 1, oversized);
    try std.testing.expectEqual(@as(u32, 0), pending.count());
    try std.testing.expect(scratch.retainedCapacityBytes() <= 64 * 1024);
    const ordinary = try change_journal_mod.encodeRecord(alloc, .{ .sequence = 2, .changed_doc_keys = &.{"doc"}, .target_hints = &.{.enrichment} });
    defer alloc.free(ordinary);
    try EnrichmentGroupContext.consume(&ctx, 2, ordinary);
    try std.testing.expectEqual(@as(u64, 2), pending.get("doc").?.sequence);
}

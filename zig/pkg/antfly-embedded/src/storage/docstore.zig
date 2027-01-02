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

//! Document key-value store with centralized binary key encoding.
//!
//! Public document IDs are raw byte strings. Internal primary, TTL, artifact,
//! chunk, and graph records are encoded through storage/internal_keys.zig so
//! user-controlled IDs never share a delimiter namespace with derived records.

const std = @import("std");
const builtin = @import("builtin");
const build_options = @import("build_options");
const platform = @import("antfly_platform");
const Allocator = std.mem.Allocator;
const AtomicU64 = platform.atomic.Value(u64);
const fs_paths = @import("antfly_runtime_fs").fs_paths;
const backend_adapter = @import("backend_adapter.zig");
const backend_erased = @import("backend_erased.zig");
const backend_scan = @import("backend_scan.zig");
const backend_types = @import("backend_types.zig");
const change_journal_mod = @import("db/derived/change_journal.zig");
const replay_chunks = @import("db/derived/replay_chunks.zig");
const apply_state = @import("db/derived/apply_state.zig");
const replay_reference = @import("db/derived/replay_reference.zig");
const internal_keys = @import("internal_keys.zig");
const replay_journal_format = @import("replay_journal_format.zig");
const retained_effects = @import("retained_effects.zig");
const committed_history = @import("committed_history.zig");
const artifact_payload = @import("artifact_payload.zig");
const row_heap = @import("row_heap.zig");
const row_heap_scope = @import("row_heap_scope.zig");
const physical_table_catalog = @import("db/table_catalog.zig");
const lsm_backend = @import("lsm_backend.zig");
const mem_backend = @import("mem_backend.zig");
const platform_time = @import("antfly_platform").time;
const writer_locked_retry_count: usize = 1000;
const writer_locked_retry_sleep_ns: u64 = 100_000;

fn backoffWriterLockRetry(io: ?std.Io) void {
    if (io) |active_io| {
        active_io.sleep(std.Io.Duration.fromNanoseconds(@intCast(writer_locked_retry_sleep_ns)), .awake) catch {};
        return;
    }
    if (comptime builtin.os.tag == .freestanding) return;
    std.Io.Threaded.global_single_threaded.io().sleep(.fromNanoseconds(@intCast(writer_locked_retry_sleep_ns)), .awake) catch {};
}

const replay_hints = [_]change_journal_mod.TargetHint{
    .enrichment,
    .full_text,
    .dense_vector,
    .sparse_vector,
    .graph,
    .algebraic,
    .resolution,
    .promotion,
};

fn replayHintOrdinal(hint: change_journal_mod.TargetHint) u8 {
    return @intCast(@backingInt(hint));
}

fn replayHintFromSingleMask(mask: u8) ?change_journal_mod.TargetHint {
    if (mask == 0 or (mask & (mask - 1)) != 0) return null;
    inline for (@typeInfo(change_journal_mod.TargetHint).@"enum".field_values) |field_value| {
        if (mask == (@as(u8, 1) << @intCast(field_value))) return @fromBackingInt(@intCast(field_value));
    }
    return null;
}

fn encodeReplayNextSequence(sequence: u64) [8]u8 {
    var raw: [8]u8 = undefined;
    std.mem.writeInt(u64, &raw, sequence, .little);
    return raw;
}

fn encodeReplaySequence(sequence: u64) [8]u8 {
    var raw: [8]u8 = undefined;
    std.mem.writeInt(u64, &raw, sequence, .little);
    return raw;
}

fn decodeReplaySequence(raw: []const u8) ?u64 {
    if (raw.len != 8) return null;
    return std.mem.readInt(u64, raw[0..8], .little);
}

fn writeOriginalReplayHintEntries(txn: anytype, sequence: u64, mask: u8, payload: []const u8) !void {
    const latest_raw = encodeReplaySequence(sequence);
    for (replay_hints) |hint| {
        if ((mask & change_journal_mod.singleHintMask(hint)) == 0) continue;
        const key = internal_keys.replayEntryKey(replayHintOrdinal(hint), sequence);
        try txn.put(key[0..], payload);
        const latest_key = internal_keys.replayLatestSequenceKey(replayHintOrdinal(hint));
        try txn.put(latest_key[0..], latest_raw[0..]);
    }
}

/// WS5: journal credit ledger helpers shared by the append path
/// (`writeReplayEntries`) and the retirement path (`retireReplaySlice`).
fn loadJournalCreditLedger(txn: anytype) !internal_keys.JournalCreditLedger {
    const raw = txn.get(internal_keys.journal_credit_ledger_key[0..]) catch |err| switch (err) {
        error.NotFound => return internal_keys.JournalCreditLedger{},
        else => return err,
    };
    return internal_keys.JournalCreditLedger.decode(raw) orelse return error.CorruptReplayMetadata;
}

fn storeJournalCreditLedger(txn: anytype, ledger: internal_keys.JournalCreditLedger) !void {
    const raw = ledger.encode();
    try txn.put(internal_keys.journal_credit_ledger_key[0..], raw[0..]);
}

/// The credit ledger a scan of every lane entry reproduces: what the base
/// revision's journal is charged when it is upgraded in place.
const ReplayCreditScan = struct {
    ledger: internal_keys.JournalCreditLedger = .{},
    heads: ReplayCreditLaneHeads = @splat(0),
};

fn scanReplayJournalCredits(txn: anytype) !ReplayCreditScan {
    var scan: ReplayCreditScan = .{};
    for (replay_credit_lanes, 0..) |kind, i| {
        const head = replayCreditLaneHead(&scan.heads, i);
        var cursor = try txn.openPhysicalCursorAdapter();
        defer cursor.close();
        cursor.setLengthOnly();
        const lower = internal_keys.replayRangeLower(kind, 0);
        const upper = internal_keys.replayRangeUpper(kind);
        cursor.setUpperBound(&upper);
        var entry = try cursor.seekAtOrAfter(&lower);
        while (entry) |current| : (entry = try cursor.next()) {
            // Bounded by key as well: not every cursor honors the upper bound.
            if (current.key.len < 2 or current.key[0] != internal_keys.replay_namespace or current.key[1] != kind) break;
            const seq = internal_keys.parseReplayEntrySequence(current.key, kind) orelse continue;
            if (std.mem.readInt(u64, head, .little) == 0) std.mem.writeInt(u64, head, seq + 1, .little);
            scan.ledger = scan.ledger.charged(replay_journal_format.entryCharge(current.key.len, cursor.valueLen(current)), 1);
        }
    }
    const next = try replayCreditNextSequence(txn);
    for (0..replay_credit_lanes.len) |i| {
        if (std.mem.readInt(u64, replayCreditLaneHead(&scan.heads, i), .little) == 0)
            std.mem.writeInt(u64, replayCreditLaneFloor(&scan.heads, i), next, .little);
    }
    return scan;
}

/// Brings a journal the base revision initialized up to the current format
/// in `txn`; see `replay_journal_format`.
const replay_hint_ordinals = blk: {
    var ordinals: [replay_hints.len]u8 = undefined;
    for (replay_hints, 0..) |hint, i| ordinals[i] = replayHintOrdinal(hint);
    break :blk ordinals;
};

const replay_credit_lanes = [_]u8{internal_keys.replay_all_kind} ++ replay_hint_ordinals;
// The first key in each lane is enough to detect base retirement, which
// only removes prefixes. A base append is detected separately by its head.
// Keep the sequence at which an empty lane was observed. Its next seek
// can start there, even if tombstones for the retired prefix still exist.
const ReplayCreditLaneHeads = [replay_credit_lanes.len * 16]u8;

fn replayCreditLaneHead(heads: *ReplayCreditLaneHeads, lane: usize) *[8]u8 {
    return heads[lane * 16 ..][0..8];
}

fn replayCreditLaneFloor(heads: *ReplayCreditLaneHeads, lane: usize) *[8]u8 {
    return heads[lane * 16 + 8 ..][0..8];
}

fn replayCreditBinding(heads: *const ReplayCreditLaneHeads, next: u64) u64 {
    return std.hash.Wyhash.hash(next, heads);
}

fn storeProtectedReplayCredit(txn: anytype, ledger: internal_keys.JournalCreditLedger, heads: *const ReplayCreditLaneHeads, next: u64) !void {
    const raw = ledger.encodeProtected(replayCreditBinding(heads, next));
    try txn.put(&internal_keys.journal_credit_ledger_key, &raw);
}

fn stampProtectedReplayCreditFormat(txn: anytype) !void {
    const version = internal_keys.encodeReplayJournalFormatVersion(internal_keys.replay_journal_format_protected_credit);
    try txn.put(&internal_keys.replay_journal_format_version_key, &version);
}

fn installProtectedReplayCredit(txn: anytype, heads: *const ReplayCreditLaneHeads, ledger: internal_keys.JournalCreditLedger, next: u64) !void {
    try storeProtectedReplayCredit(txn, ledger, heads, next);
    try txn.put(&internal_keys.journal_credit_lane_heads_key, heads);
    try stampProtectedReplayCreditFormat(txn);
    _ = txn.get(&internal_keys.journal_credit_totals_witness_key) catch |err| switch (err) {
        error.NotFound => return,
        else => return err,
    };
    try txn.delete(&internal_keys.journal_credit_totals_witness_key);
}

fn storeCompatibleReplayCredit(txn: anytype, ledger: internal_keys.JournalCreditLedger) !void {
    try storeJournalCreditLedger(txn, ledger);
    try txn.put(&internal_keys.journal_credit_totals_witness_key, &ledger.encode());
}

fn storeEmptyReplayCreditLaneHeads(txn: anytype, next: u64) !void {
    var heads: ReplayCreditLaneHeads = @splat(0);
    for (0..replay_credit_lanes.len) |lane| {
        std.mem.writeInt(u64, replayCreditLaneFloor(&heads, lane), next, .little);
    }
    try txn.put(&internal_keys.journal_credit_lane_heads_key, &heads);
    try storeCompatibleReplayCredit(txn, .{});
}

fn replayCreditLaneStart(heads: *const ReplayCreditLaneHeads, lane: usize) u64 {
    const head = std.mem.readInt(u64, heads[lane * 16 ..][0..8], .little);
    if (head != 0) return head - 1;
    return std.mem.readInt(u64, heads[lane * 16 + 8 ..][0..8], .little);
}

fn replayCreditNextSequence(txn: anytype) !u64 {
    const raw = replay_journal_format.getNextSequence(txn) catch |err| switch (err) {
        error.NotFound => return 0,
        else => return err,
    };
    return std.mem.readInt(u64, &raw, .little);
}

fn seekReplayCreditLaneHead(cursor: anytype, kind: u8, from: u64) !u64 {
    const lower = internal_keys.replayRangeLower(kind, from);
    const upper = internal_keys.replayRangeUpper(kind);
    cursor.setUpperBound(&upper);
    defer cursor.setUpperBound(null);
    const entry = (try cursor.seekAtOrAfter(&lower)) orelse return 0;
    const seq = internal_keys.parseReplayEntrySequence(entry.key, kind) orelse return 0;
    return seq + 1;
}

fn storedReplayCreditLaneHeads(txn: anytype) !?ReplayCreditLaneHeads {
    const raw = txn.get(&internal_keys.journal_credit_lane_heads_key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    if (raw.len != @sizeOf(ReplayCreditLaneHeads)) return null;
    return raw[0..@sizeOf(ReplayCreditLaneHeads)].*;
}

fn replayCreditsNeedRepair(txn: anytype) !bool {
    if (try replay_journal_format.baseWroteSince(txn)) return true;
    const stored = try storedReplayCreditLaneHeads(txn) orelse return true;
    const ledger_raw = txn.get(&internal_keys.journal_credit_ledger_key) catch |err| switch (err) {
        error.NotFound => return true,
        else => return err,
    };
    if (try replay_journal_format.state(txn) == .protected_credit) {
        const binding = internal_keys.JournalCreditLedger.protectedBinding(ledger_raw) orelse return true;
        if (binding != replayCreditBinding(&stored, try replayCreditNextSequence(txn))) return true;
    } else {
        const ledger = internal_keys.JournalCreditLedger.decode(ledger_raw) orelse return true;
        const expected = ledger.encode();
        const witness = txn.get(&internal_keys.journal_credit_totals_witness_key) catch |err| switch (err) {
            error.NotFound => return true,
            else => return err,
        };
        if (!std.mem.eql(u8, witness, &expected)) return true;
    }
    var cursor = try txn.openPhysicalCursorAdapter();
    defer cursor.close();
    cursor.setKeysOnly();
    for (replay_credit_lanes, 0..) |kind, i| {
        const expected = std.mem.readInt(u64, stored[i * 16 ..][0..8], .little);
        if (try seekReplayCreditLaneHead(&cursor, kind, replayCreditLaneStart(&stored, i)) != expected) return true;
    }
    return false;
}

fn upgradeLegacyReplayJournal(txn: anytype, keep_base_layout: bool) !void {
    const scan = try scanReplayJournalCredits(txn);
    try replay_journal_format.upgrade(txn, scan.ledger, &replay_hint_ordinals, keep_base_layout);
    if (keep_base_layout) {
        try txn.put(&internal_keys.journal_credit_lane_heads_key, &scan.heads);
        try storeCompatibleReplayCredit(txn, scan.ledger);
    }
}

pub fn replayCreditUpperBound(payload_len: usize, hint_payload_len: usize, lanes: u64) u64 {
    return internal_keys.replay_key_len + payload_len + lanes * (internal_keys.replay_key_len + hint_payload_len);
}

fn writeReplayEntries(alloc: Allocator, txn: anytype, sequence: u64, payload: []const u8) !void {
    // DB writers reserve and commit under the apply lock. Failed reservations
    // may leave holes, but a late writer must never fill a hole below an
    // already published cut: replay consumers may have passed it. Consensus
    // duplicate detection happens before opening this mutation transaction.
    if (sequence == std.math.maxInt(u64)) return error.InvalidBatchRequest;
    // A journal the base revision initialized is upgraded in this append's
    // own transaction (open normally already did it), before its
    // `next_sequence` is read from the current key; a fresh one is stamped.
    // A native transaction and a write batch have different ownership
    // fields but use the same on-disk lanes and journal credit ledger.
    const store = if (@TypeOf(txn) == *DocStore.Txn) txn.columnar_owner else txn.owner;
    const keep_base_layout = if (store) |owner| !owner.sharedReplayLane() else true;
    const journal_state = try replay_journal_format.state(txn);
    if (journal_state == .legacy) try upgradeLegacyReplayJournal(txn, keep_base_layout);
    const already_initialized = journal_state != .absent;
    if (!already_initialized) {
        const version_raw = internal_keys.encodeReplayJournalFormatVersion(internal_keys.replay_journal_format_current);
        try txn.put(internal_keys.replay_journal_format_version_key[0..], version_raw[0..]);
    }
    const previous = txn.get(internal_keys.replay_meta_next_sequence_key[0..]) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    // Stashed as a fixed-size copy (not the borrowed slice -- several more
    // `txn.get`/`txn.put` calls happen before it's used) so the `put` of
    // this same key below can hand it to `artifact_inputs.touch` instead of
    // that hook issuing its own second `txn.get` for the identical
    // pre-write value. See `Capture.replay_meta_previous_hint`.
    var previous_fixed: ?[8]u8 = null;
    if (previous) |raw| {
        if (raw.len != 8) return error.CorruptReplayMetadata;
        previous_fixed = raw[0..8].*;
        if (sequence < std.mem.readInt(u64, raw[0..8], .little)) {
            std.log.warn("replay append below the committed cut: sequence={d} next_sequence={d}", .{ sequence, std.mem.readInt(u64, raw[0..8], .little) });
            return error.InvalidBatchRequest;
        }
    }

    // WS5: this append is charged against the journal credit ledger in the
    // same transaction that grows the journal. Admission is checked against
    // an upper bound (every lane gets the full unfiltered payload) before any
    // key is written, so a refused append leaves no partial state behind.
    //
    // Every hint the record carries gets an entry in its lane, whatever
    // consumers are active (`replay_journal_format_v3`): where readers use
    // hint lanes, the filtered payload copy the base revision writes, so its
    // binary still finds every hinted record; on a shared-lane store, which
    // filters the all-lane at read time, an empty index entry, so "a record
    // for this hint in (a, b]" stays one seek.
    var input = try change_journal_mod.LaneInput.forAppend(alloc, payload, keep_base_layout);
    defer input.deinit(alloc);
    const mask_all = input.mask;
    const mask = if (keep_base_layout) mask_all else 0;
    const upper_bound_charge = replayCreditUpperBound(payload.len, if (keep_base_layout) input.bytes.len else 0, @popCount(mask_all));
    // Loaded once here for the admission check and reused below for the
    // final charge instead of a second `txn.get` of the same key: nothing
    // in between writes `journal_credit_ledger_key` (the puts above are to
    // unrelated replay-journal keys), so the bytes read here are still
    // exactly what a second read would return.
    var reserved_ledger: ?internal_keys.JournalCreditLedger = null;
    if (store) |owner| {
        const ledger = try loadJournalCreditLedger(txn);
        const admissible = owner.replayCreditCapacity();
        if (upper_bound_charge > admissible -| ledger.bytes) return error.JournalCreditCapacityExceeded;
        reserved_ledger = ledger;
    }

    // The init marker's value never changes once set; rewriting the same
    // empty string every commit cost this record its own document_index
    // leaf for no reason after the first append ever made.
    if (!already_initialized) try txn.put(internal_keys.replay_meta_init_key[0..], "");
    const next_raw = encodeReplayNextSequence(sequence + 1);
    txn.artifact_inputs.replay_meta_previous_hint = previous_fixed;
    try txn.put(internal_keys.replay_meta_next_sequence_key[0..], next_raw[0..]);
    if (keep_base_layout) try txn.put(replay_journal_format.legacy_next_sequence_key[0..], next_raw[0..]);
    const latest_raw = encodeReplaySequence(sequence);

    const all_key = internal_keys.replayEntryKey(internal_keys.replay_all_kind, sequence);
    try txn.put(all_key[0..], payload);
    const all_latest_key = internal_keys.replayLatestSequenceKey(internal_keys.replay_all_kind);
    try txn.put(all_latest_key[0..], latest_raw[0..]);

    var charged_bytes: u64 = internal_keys.replay_key_len + payload.len;
    var charged_records: u64 = 1;
    if (!keep_base_layout) for (replay_hints) |hint| {
        if ((mask_all & change_journal_mod.singleHintMask(hint)) == 0) continue;
        const index_key = internal_keys.replayEntryKey(replayHintOrdinal(hint), sequence);
        try txn.put(index_key[0..], "");
        charged_bytes += internal_keys.replay_key_len;
        charged_records += 1;
    };

    write_hints: {
        if (mask == 0) break :write_hints;
        if (mask == change_journal_mod.singleHintMask(.enrichment) and change_journal_mod.isEnrichmentProjection(input.bytes)) {
            try writeOriginalReplayHintEntries(txn, sequence, mask, input.bytes);
            charged_bytes += internal_keys.replay_key_len + input.bytes.len;
            charged_records += 1;
            break :write_hints;
        }

        var projection = change_journal_mod.LaneProjection.init(alloc, input.bytes) catch |err| {
            if (err == error.OutOfMemory) return err;
            try writeOriginalReplayHintEntries(txn, sequence, mask, input.bytes);
            charged_bytes = upper_bound_charge;
            charged_records += @popCount(mask);
            break :write_hints;
        };
        defer projection.deinit(alloc);
        var output = std.ArrayListUnmanaged(u8).empty;
        defer output.deinit(alloc);

        for (replay_hints) |hint| {
            if ((mask & change_journal_mod.singleHintMask(hint)) == 0) continue;
            const lane_payload = try projection.encode(alloc, hint, &output);
            const key = internal_keys.replayEntryKey(replayHintOrdinal(hint), sequence);
            try txn.put(key[0..], lane_payload);
            const latest_key = internal_keys.replayLatestSequenceKey(replayHintOrdinal(hint));
            try txn.put(latest_key[0..], latest_raw[0..]);
            charged_bytes += internal_keys.replay_key_len + lane_payload.len;
            charged_records += 1;
        }
    }

    if (store != null) {
        var ledger = reserved_ledger.?;
        ledger = ledger.charged(charged_bytes, charged_records);
        if (keep_base_layout) {
            const stored = try storedReplayCreditLaneHeads(txn);
            if (stored != null or !already_initialized) {
                const previous_heads: ReplayCreditLaneHeads = stored orelse @splat(0);
                var heads = previous_heads;
                for (replay_credit_lanes, 0..) |kind, i| {
                    if (i != 0 and (mask & (@as(u8, 1) << @intCast(kind))) == 0) continue;
                    const slot = replayCreditLaneHead(&heads, i);
                    if (std.mem.readInt(u64, slot, .little) == 0) {
                        std.mem.writeInt(u64, slot, sequence + 1, .little);
                        std.mem.writeInt(u64, replayCreditLaneFloor(&heads, i), 0, .little);
                    }
                }
                if (!already_initialized) for (0..replay_credit_lanes.len) |i| {
                    if (std.mem.readInt(u64, replayCreditLaneHead(&heads, i), .little) == 0)
                        std.mem.writeInt(u64, replayCreditLaneFloor(&heads, i), sequence + 1, .little);
                };
                if (!std.mem.eql(u8, &heads, &previous_heads)) try txn.put(&internal_keys.journal_credit_lane_heads_key, &heads);
                if (journal_state == .protected_credit)
                    try storeProtectedReplayCredit(txn, ledger, &heads, sequence + 1)
                else
                    try storeCompatibleReplayCredit(txn, ledger);
            } else try storeJournalCreditLedger(txn, ledger);
        } else try storeJournalCreditLedger(txn, ledger);
    }
}
// ============================================================================
// KV types
// ============================================================================

pub const KVPair = struct {
    key: []const u8,
    value: []const u8,
};

pub const OwnedKVPair = struct {
    key: []u8,
    value: []u8,
};

fn appendOwnedKVPairCopy(
    alloc: Allocator,
    results: *std.ArrayListUnmanaged(OwnedKVPair),
    key: []const u8,
    value: []const u8,
) !void {
    const owned_key = try alloc.dupe(u8, key);
    errdefer alloc.free(owned_key);
    const owned_value = try alloc.dupe(u8, value);
    errdefer alloc.free(owned_value);
    try results.append(alloc, .{ .key = owned_key, .value = owned_value });
}

pub const ReplayIterationStats = struct {
    scanned_entries: usize = 0,
    matched_entries: usize = 0,
    last_sequence: u64 = 0,
    hint_filter_skips: usize = 0,
    scan_batches: usize = 0,
    fallback_used: bool = false,
    /// See `backend_types.ReplayLaneIterationStats.scan_budget_exhausted`.
    scan_budget_exhausted: bool = false,
};

// ============================================================================
// ByteRange — shard ownership range
// ============================================================================

pub const ByteRange = @import("byte_range.zig").ByteRange;

// ============================================================================
// DocStore
// ============================================================================

pub const DocStoreOptions = struct {
    directory_key: ?lsm_backend.DirectoryKey = null,
    /// A writable cold reopen must not initialize a missing envelope or WAL.
    create_if_missing: bool = true,
    map_size: usize = 256 * 1024 * 1024,
    no_sync: bool = false,
    no_meta_sync: bool = false,
    read_only: bool = false,
};

fn applyGraphRetirement(txn: anytype, alloc: Allocator, key: []const u8, value: []const u8, maybe: *?bool) anyerror!void {
    const generation = try @import("graph_cleanup_contract.zig").retirementGeneration(value);
    if (generation != 0) {
        const previous = txn.get(internal_keys.graph_endpoint_cleanup_generation_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (previous != null and previous.?.len != 8) return error.InvalidGraphRetirement;
        const prior = if (previous) |bytes| std.mem.readInt(u64, bytes[0..8], .little) else 0;
        if (generation > prior) {
            var bytes: [8]u8 = undefined;
            std.mem.writeInt(u64, &bytes, generation, .little);
            try txn.put(internal_keys.graph_endpoint_cleanup_generation_key, &bytes);
        }
    }
    const artifact = try internal_keys.graphRetirementArtifactKeyAlloc(alloc, key);
    defer alloc.free(artifact);
    if (try retirementSuppressesRelationship(txn, alloc, artifact, value)) {
        txn.delete(artifact) catch |err| switch (err) {
            error.NotFound => {},
            else => return err,
        };
    }
    const ref = try internal_keys.graphRetirementRefKeyAlloc(alloc, key);
    defer alloc.free(ref);
    if (txn.get(ref)) |_| {} else |err| {
        if (err != error.NotFound) return err;
        const count = try graphRetirementCount(txn);
        const next = try std.math.add(u64, count, 1);
        var bytes: [8]u8 = undefined;
        std.mem.writeInt(u64, &bytes, next, .little);
        try txn.put(ref, "1");
        try txn.put(internal_keys.graph_retirement_count_key, &bytes);
    }
    // Old stores remain conservative until the bounded v3 migration completes.
    try txn.put(internal_keys.graph_retirement_present_key, "1");
    maybe.* = true;
}

fn graphRetirementCount(txn: anytype) !u64 {
    const bytes = txn.get(internal_keys.graph_retirement_count_key) catch |err| switch (err) {
        error.NotFound => return 0,
        else => return err,
    };
    if (bytes.len != 8) return error.InvalidGraphRetirement;
    return std.mem.readInt(u64, bytes[0..8], .little);
}

fn removeGraphRetirementReference(txn: anytype, alloc: Allocator, key: []const u8, maybe: *?bool) anyerror!void {
    if (!internal_keys.isGraphRetirementKey(key)) return;
    const ref = try internal_keys.graphRetirementRefKeyAlloc(alloc, key);
    defer alloc.free(ref);
    _ = txn.get(ref) catch |err| switch (err) {
        error.NotFound => return,
        else => return err,
    };
    const next = try std.math.sub(u64, try graphRetirementCount(txn), 1);
    var bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &bytes, next, .little);
    try txn.delete(ref);
    try txn.put(internal_keys.graph_retirement_count_key, &bytes);
    maybe.* = null;
}

fn graphRetirementsPresentCached(txn: anytype, maybe: *?bool) !bool {
    if (maybe.* == null) {
        if (txn.get(internal_keys.graph_incoming_ready_key)) |_| {
            maybe.* = try graphRetirementCount(txn) != 0;
            return maybe.*.?;
        } else |err| if (err != error.NotFound) return err;
        // Without a complete local directory, absence of metadata proves
        // nothing about primary markers (physical range copies omit metadata).
        maybe.* = true;
    }
    return maybe.*.?;
}

fn graphRelationshipRetiredCached(txn: anytype, alloc: Allocator, key: []const u8, maybe: *?bool) !bool {
    if (!internal_keys.isGraphEdgeArtifactKey(key)) return false;
    if (!try graphRetirementsPresentCached(txn, maybe)) return false;
    return graphRelationshipRetiredInTxn(txn, alloc, key);
}

fn graphRelationshipRetiredInTxn(txn: anytype, alloc: Allocator, key: []const u8) !bool {
    if (!internal_keys.isGraphEdgeArtifactKey(key)) return false;
    const retirement = try internal_keys.graphRetirementKeyAlloc(alloc, key);
    defer alloc.free(retirement);
    const stamp = txn.get(retirement) catch |err| switch (err) {
        error.NotFound => return false,
        else => return err,
    };
    return retirementSuppressesRelationship(txn, alloc, key, stamp);
}

fn retirementSuppressesRelationship(txn: anytype, alloc: Allocator, key: []const u8, stamp: []const u8) !bool {
    const contract = @import("graph_cleanup_contract.zig");
    const generation = try contract.retirementGeneration(stamp);
    const end = internal_keys.findComponentTerminator(key, 1) orelse return error.InvalidGraphSegment;
    const owner = try internal_keys.decodeBodyAlloc(alloc, key[1..end]);
    defer alloc.free(owner);
    const job_key = try contract.ownerJobKeyAlloc(alloc, owner);
    defer alloc.free(job_key);
    const job_value = txn.get(job_key) catch |err| switch (err) {
        error.NotFound => return true,
        else => return err,
    };
    // A changed owner starts a new lifecycle atomically. Its fresh document
    // projection may publish before bounded history collection has finished.
    return generation >= (try contract.decodeOwnerJob(job_key, job_value)).generation;
}

fn columnarMutationToken(txn: anytype, cached: *?internal_keys.ColumnarMutationToken) !internal_keys.ColumnarMutationToken {
    if (cached.*) |token| return token;
    const old = txn.get(internal_keys.relational_columnar_mutation_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    const previous = if (old) |bytes| blk: {
        if (bytes.len != 8) return error.InvalidColumnMutationVersion;
        break :blk std.mem.readInt(u64, bytes[0..8], .little);
    } else 0;
    const version = std.math.add(u64, previous, 1) catch return error.ColumnMutationVersionExhausted;
    var bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &bytes, version, .little);
    try txn.put(internal_keys.relational_columnar_mutation_key, &bytes);
    const token = internal_keys.relationalColumnarMutationToken(version);
    cached.* = token;
    return token;
}

fn updateGraphEndpointCleanupAdmission(txn: anytype, alloc: Allocator, key: []const u8, endpoint: ?[]const u8) anyerror!void {
    if (!std.mem.startsWith(u8, key, internal_keys.graph_endpoint_cleanup_prefix)) return;
    const decoded_endpoint = if (endpoint) |value| (try @import("graph_cleanup_contract.zig").decode(key, value)).endpoint else null;
    const ref = try std.mem.concat(alloc, u8, &.{ internal_keys.graph_endpoint_cleanup_ref_prefix, key[internal_keys.graph_endpoint_cleanup_prefix.len..] });
    defer alloc.free(ref);
    const raw_count = txn.get(internal_keys.graph_endpoint_cleanup_count_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    var count: u64 = 0;
    if (raw_count) |raw| {
        if (raw.len != 8) return error.InvalidGraphSegment;
        count = std.mem.readInt(u64, raw[0..8], .little);
    } else {
        // A partial older queue has no complete admission summary. Preserve
        // the conservative fallback until it drains, then initialize anew.
        if (try txn.hasPrefix(internal_keys.graph_endpoint_cleanup_prefix)) {
            if (endpoint == null) txn.delete(ref) catch |err| if (err != error.NotFound) return err;
            return;
        }
    }
    const already_active = if (txn.get(ref)) |_| true else |err| if (err == error.NotFound) false else return err;
    if (decoded_endpoint) |target| {
        if (!already_active) {
            const ready = if (txn.get(internal_keys.graph_incoming_ready_key)) |_| true else |err| if (err == error.NotFound) false else return err;
            var active = !ready;
            if (ready) {
                const prefix = try internal_keys.graphIncomingPrefixAlloc(alloc, target);
                defer alloc.free(prefix);
                active = try txn.hasPrefix(prefix);
            }
            if (active) {
                count = try std.math.add(u64, count, 1);
                try txn.put(ref, "1");
            }
        }
    } else if (already_active) {
        count = try std.math.sub(u64, count, 1);
        try txn.delete(ref);
    }
    var bytes: [8]u8 = undefined;
    std.mem.writeInt(u64, &bytes, count, .little);
    try txn.put(internal_keys.graph_endpoint_cleanup_count_key, &bytes);
}

pub const DocStore = struct {
    /// Actual native primary identity, installed by its DB owner. Transaction
    /// adapters inherit this authority; request JSON never supplies it.
    native_relation_pin: ?@import("../common/relation_persistence.zig").PhysicalPin = null,
    payload_store: ?artifact_payload.Store = null,
    payload_capture_inline: bool = false,
    payload_migration_allowance: ?u64 = null,
    payload_policy_mutex: std.Io.Mutex = .init,
    row_heap_active: std.atomic.Value(bool) = .init(false),
    /// Scheduling hint only. The durable retirement counters, reader epochs
    /// and primary transaction remain the authority for every deletion.
    row_heap_collection_pending: std.atomic.Value(bool) = .init(false),
    // Shares payload_policy_mutex with source/reader admission. Old current-tip
    // probes protect immutable heap bodies; stable snapshots use backend MVCC.
    row_heap_epochs: row_heap.Epochs = .{},
    row_heap_collection_mutex: std.Io.Mutex = .init,
    payload_recovery_required: std.atomic.Value(bool) = .init(false),
    alloc: Allocator,
    /// Process-local wake hint, published only after successful row/schema
    /// commits. Durable mutation IDs and timers remain the restart authority.
    columnar_revision: @import("antfly_platform").atomic.Value(u64) = .init(0),
    /// Owner-local invalidation for retained-query reuse. Includes primary
    /// metadata/graph/enrichment commits which need not append source replay.
    /// Increment before attempting commit: ambiguous backend outcomes invalidate.
    query_generation_revision: @import("antfly_platform").atomic.Value(u64) = .init(0),
    source_certificates: @import("source_proof_registry.zig").Registry(@import("document_mutation_revision.zig").Content) = .{},
    source_bulk_fences: std.atomic.Value(usize) = .init(0),
    // 0 unknown, 1 no retention catalog, 2 catalog may exist. Admission marks
    // this before its commit; an aborted admission merely leaves a safe probe.
    retained_effects_cache: std.atomic.Value(u8) = .init(0),
    committed_history_cache: std.atomic.Value(u8) = .init(0),
    runtime_store: backend_erased.Store,
    owns_runtime_store: bool,
    owned_lsm_backend: ?lsm_backend.BackendHandle,
    replay_index_state: std.atomic.Value(u8),
    next_replay_sequence_cached: AtomicU64,
    // Reservations are not visibility. Zero means the durable committed cut
    // has not yet been loaded; intentional persisted replay floors count.
    committed_replay_next_cached: AtomicU64 = .init(0),
    /// The backend adoption epoch these caches were derived under; see
    /// `revalidateAdoptedState`.
    adopted_epoch: AtomicU64 = .init(0),
    // A failed portable-import rollback leaves a durable recovery marker. Once
    // fenced, this handle must not expose the partial generation or accept
    // writes that restart recovery would later erase. Reopening constructs a
    // fresh handle and completes marker recovery before returning it.
    portable_import_recovery_required: std.atomic.Value(bool) = .init(false),
    // Directory publication and native generation adoption have a durable
    // commit point followed by an in-memory schema/catalog rebind. Normal
    // readers must observe neither an incremental copy nor a new keyspace
    // through the old runtime schema. Bounded atomic admission remains
    // substantially cheaper than taking DB's global apply lock on hot reads.
    // The high bit closes admission and the remaining bits count admitted
    // transactions. Packing both into one atomic makes reader admission versus
    // publication or teardown a single indivisible transition.
    portable_import_reader_state: std.atomic.Value(usize) = .init(0),
    // WS5: owner-queued journal retirement. `retirement_queue` is the
    // foreground-raised watermark; `active_consumer_hint_mask` gates which
    // hinted lanes an append writes (see replay_reference.zig); the credit
    // policy bounds how large the unretired journal may grow before a
    // producer append is refused.
    retirement_queue: replay_chunks.RetirementQueue = .{},
    active_consumer_hint_mask: std.atomic.Value(u8) = .init(replay_reference.all_hints_mask),
    journal_credit_capacity_bytes: u64 = std.math.maxInt(u64),
    journal_credit_progress_reserve_bytes: u64 = 0,
    // WS5: the DB layer's last computed "every registered consumer has
    // applied at least this sequence" watermark (`mutation_commit.zig`'s
    // `truncateReplayJournalIfSafeContext`, the same catalog-derived walk
    // that drives `active_consumer_hint_mask` above). `requestRetirement`
    // only ever raises a *requested* ceiling -- a foreground caller's own
    // just-applied sequence, not a cross-consumer minimum -- so nothing
    // before `serviceRetirement` validates that ceiling against what every
    // consumer has actually, durably applied. Default
    // `maxInt(u64)` ("no constraint observed yet") preserves prior
    // behavior for callers with no DB-layer consumer registry (native-only
    // tests, backends with no managed indexes).
    // WS5 (a): diagnostic only now -- `serviceRetirement` clamps against
    // `apply_state.minAppliedSequenceAcrossAllConsumers` (a fresh scan of
    // every progress-v2 record, done at drain time), not this field. Kept
    // for `noteSafeRetirementWatermark` callers/tests that want to assert
    // on the last value the DB layer's catalog walk computed.
    known_safe_retirement_watermark: @import("antfly_platform").atomic.Value(u64) = .init(std.math.maxInt(u64)),
    // WS5 (a): consumer-generic clamp hook. `apply_state.
    // minAppliedSequenceAcrossAllConsumers` only covers managed-index
    // progress-v2 records; enrichment (`enrichment/enrichment_state.zig`)
    // and resolution/promotion (`resolution_runtime.zig`) now also ride
    // along (per perf/lwa-integration) but keep their own, differently-
    // keyed progress records and import this very file, so `DocStore`
    // cannot import them back without a cycle. The DB layer registers a
    // callback here (`setExtraConsumerProgressProvider`) that reads those
    // other kinds fresh and returns their minimum applied sequence;
    // `serviceRetirement` clamps against it too, alongside the progress-v2
    // scan. `null` (no DB-layer registration yet, or a native-only caller
    // with no such consumers) contributes no additional constraint.
    extra_consumer_progress_ctx: ?*anyopaque = null,
    extra_consumer_progress_fn: ?ExtraConsumerProgressFn = null,

    pub const ExtraConsumerProgressFn = *const fn (ctx: *anyopaque, alloc: Allocator) anyerror!u64;

    const replay_index_unknown: u8 = 0;
    const replay_index_missing: u8 = 1;
    const replay_index_available: u8 = 2;
    const portable_import_publication_bit: usize = @as(usize, 1) << (@bitSizeOf(usize) - 1);
    const portable_import_reader_count_mask: usize = ~portable_import_publication_bit;

    pub const BackendStore = backend_adapter.Store(DocStore, Txn, Txn, Batch, .{
        .capabilities = backendCapabilities,
        .begin_read = beginReadTxn,
        .begin_probe = beginProbeTxn,
        .begin_current_scan = beginCurrentScanTxn,
        .begin_write = beginWriteTxn,
        .begin_batch = beginWriteBatch,
        .begin_batch_with_options = beginWriteBatchWithOptions,
    });

    pub const Txn = struct {
        range_mutation: @import("range_protection.zig").Mutation = .{},
        retained: retained_effects.Capture = .{},
        history: committed_history.Capture = .{},
        artifact_inputs: @import("artifact_input_capture.zig").Capture = .{},
        artifact_footprint: @import("artifact_footprint.zig").Capture = .{},
        document_revisions: @import("document_mutation_revision.zig").Capture = .{},
        mutation_capture: ?*@import("txn_mutation_capture.zig").Capture = null,
        payload_session: ?*artifact_payload.Session = null,
        alloc: Allocator,
        row_heap_probe_epoch: ?u64 = null,
        read: ?backend_erased.ReadTxn = null,
        probe: ?backend_erased.ProbeTxn = null,
        current_scan: ?backend_erased.CurrentScanTxn = null,
        write: ?backend_erased.WriteTxn = null,
        portable_import_reader_owner: ?*DocStore = null,
        columns_invalidated: bool = false,
        columnar_mutation: ?internal_keys.ColumnarMutationToken = null,
        graph_directory_checked: bool = false,
        graph_retirements_maybe: ?bool = null,
        columnar_owner: ?*DocStore = null,

        /// Compare live owners, not persistent IDs which survive restore.
        pub fn belongsTo(self: *const Txn, owner: *const DocStore) bool {
            return self.read != null and self.portable_import_reader_owner == owner;
        }

        /// Fork an immutable runtime read at the same visibility cut. Each
        /// fork has independent cursor scratch while the erased backend pins
        /// the original snapshot until its last child closes. Pin the
        /// parent's exact payload store, but give each fork its own arena.
        /// Releasing a repair chunk must also release its resolved vectors.
        pub fn forkRead(self: *Txn) !Txn {
            if (self.write != null or self.probe != null or self.current_scan != null)
                return error.ReadSnapshotForkUnsupported;
            const parent = if (self.read) |*read| read else return error.ReadSnapshotForkUnsupported;
            const owner = self.portable_import_reader_owner orelse return error.ReadSnapshotForkUnsupported;
            try owner.acquirePortableImportReader();
            errdefer owner.releasePortableImportReader();
            var fork = try parent.forkRead();
            errdefer fork.abort();
            // A migration may have changed the live policy since admission.
            // Inherit the pinned settings, with a private decoding arena.
            const payload = if (self.payload_session) |session| blk: {
                const child = try artifact_payload.Session.create(self.alloc, session.store);
                child.capture_inline = session.capture_inline;
                child.migration_allowance = session.migration_allowance;
                break :blk child;
            } else null;
            return .{
                .alloc = self.alloc,
                .read = fork,
                .payload_session = payload,
                .portable_import_reader_owner = owner,
            };
        }

        /// Parallel statement readers share the MVCC cut and the backing
        /// payload store, but must not share the payload decoding arena.
        pub fn forkStatementRead(self: *Txn) !Txn {
            return self.forkRead();
        }

        /// Preserve the immutable visibility cut through the erased Store
        /// adapter too. The returned handle retains its payload session and
        /// import-reader admission independently; it may outlive this handle.
        pub fn forkBorrowedRead(self: *Txn) !Txn {
            return self.forkRead();
        }

        /// Compatibility view for read operators that take a store and open
        /// independent cursors or probes. Every open forks this native read.
        /// Keep this transaction at a stable address until the view is closed
        /// and end all child reads before closing the view.
        pub fn borrowStatementStore(self: *Txn) !DocStore {
            const parent = if (self.read) |*handle| handle else return error.ReadSnapshotForkUnsupported;
            const owner = self.portable_import_reader_owner orelse return error.ReadSnapshotForkUnsupported;
            if (parent.vtable.fork_read == null or owner.backendCapabilities().read_snapshots != .snapshot)
                return error.ReadSnapshotForkUnsupported;
            const View = struct {
                fn releaseView(_: Allocator, _: *anyopaque) void {}
                fn viewCapabilities(_: *anyopaque) backend_types.Capabilities {
                    return .{ .write_batches = .none };
                }
                fn forkView(_: Allocator, ptr: *anyopaque) anyerror!backend_erased.ReadTxn {
                    const source: *backend_erased.ReadTxn = @ptrCast(@alignCast(ptr));
                    return source.forkRead();
                }
                fn denyWrite(_: Allocator, _: *anyopaque) anyerror!backend_erased.WriteTxn {
                    return error.ReadOnly;
                }
                fn denyBatch(_: Allocator, _: *anyopaque) anyerror!backend_erased.Batch {
                    return error.ReadOnly;
                }
                // The erased probe and current-scan fallbacks use begin_read.
                const operations: backend_erased.Store.VTable = .{
                    .deinit = releaseView,
                    .capabilities = viewCapabilities,
                    .begin_read = forkView,
                    .begin_write = denyWrite,
                    .begin_batch = denyBatch,
                };
            };
            return .{
                .alloc = self.alloc,
                .native_relation_pin = owner.native_relation_pin,
                .row_heap_active = .init(owner.row_heap_active.load(.acquire)),
                .payload_store = if (self.payload_session) |session| session.store else null,
                .payload_capture_inline = if (self.payload_session) |session| session.capture_inline else false,
                .payload_migration_allowance = if (self.payload_session) |session| session.migration_allowance else null,
                .runtime_store = .{ .allocator = self.alloc, .ptr = parent, .vtable = &View.operations },
                .owns_runtime_store = false,
                .owned_lsm_backend = null,
                .replay_index_state = .init(replay_index_unknown),
                .next_replay_sequence_cached = .init(0),
            };
        }

        pub const CursorAdapter = backend_erased.Cursor;
        pub const ReadAdapter = backend_adapter.ReadTxn(Txn, CursorAdapter, .{
            .abort = Txn.abort,
            .get = Txn.get,
            .open_cursor = Txn.openCursorAdapter,
        });
        pub const WriteAdapter = backend_adapter.WriteTxn(Txn, CursorAdapter, .{
            .abort = Txn.abort,
            .commit = Txn.commit,
            .get = Txn.get,
            .put = Txn.put,
            .delete = Txn.delete,
            .open_cursor = Txn.openCursorAdapter,
        });

        pub fn abort(self: *Txn) void {
            self.retained.deinit(self.alloc);
            self.history.deinit(self.alloc);
            self.artifact_inputs.deinit(self.alloc);
            self.document_revisions.deinit(self.alloc);
            const reader_owner = self.portable_import_reader_owner;
            const heap_epoch = self.row_heap_probe_epoch;
            // This is the store's last reference for this transaction. Keep
            // it through backend abort, row-heap cleanup and payload release.
            defer if (reader_owner) |owner| owner.releasePortableImportReader();
            // Resolve writer ownership before reporting uncommitted payloads.
            // Readers release their payload arena while the physical snapshot
            // still pins its key, just as a payload cursor does.
            if (self.write) |*write| write.abort();
            if (self.payload_session) |session| session.release();
            if (self.current_scan) |*current_scan| {
                current_scan.abort();
            } else if (self.probe) |*probe| {
                probe.abort();
            } else if (self.read) |*read| {
                read.abort();
            }
            self.* = undefined;
            if (heap_epoch) |epoch| reader_owner.?.releaseRowHeapProbe(epoch);
        }

        pub fn commit(self: *Txn) !void {
            if (self.columnar_owner) |owner| _ = owner.query_generation_revision.fetchAdd(1, .release);
            errdefer self.retained.poisoned = true;
            // A backend error need not prove that its commit was absent.
            // Reload the durable cut on the next observation, but never
            // rewind the reservation allocator (the outcome is ambiguous).
            errdefer if (self.columnar_owner) |owner| owner.committed_replay_next_cached.store(0, .release);
            try self.retained.stage(self.alloc, self);
            {
                self.retained.staging = true;
                defer self.retained.staging = false;
                try self.artifact_inputs.stage(self, self.retained.staged);
                try self.artifact_footprint.stage(self);
                try self.document_revisions.stage(self);
                try self.history.stage(self.alloc, self);
            }
            // NOT an `errdefer self.retained.deinit(...)` (and friends) here:
            // every caller of `commit()` in this codebase already pairs it
            // with its own `errdefer write.abort()` (see e.g.
            // `artifact_footprint.zig`'s `initializeEmpty`/`invalidate`),
            // and `abort()` deinits these same three. Adding a second deinit
            // here double-frees them -- `HashMapUnmanaged.deinit` sets the
            // map to `undefined`, so a caller's subsequent `abort()` would
            // crash (caught by the crash sweep as an "incorrect alignment"
            // panic inside `retained_effects.Capture.deinit`). Cleanup on a
            // failed commit is the caller's `abort()`, by convention.
            const reader_owner = self.portable_import_reader_owner;
            const columnar_owner = if (self.columnar_mutation != null or self.columns_invalidated) self.columnar_owner else null;
            const source_owner = self.columnar_owner;
            if (source_owner) |owner| owner.source_certificates.begin(&self.document_revisions.documents);
            defer if (source_owner) |owner| owner.source_certificates.end();
            const payload_session = self.payload_session;
            if (payload_session) |session| try session.stageReferenceEpoch(self);
            if (payload_session) |session| try session.prepareCommit();
            if (payload_session) |session| session.primary_commit_attempted = true;
            if (self.write) |*write| {
                try write.commit();
            } else {
                return error.ReadOnly;
            }
            if (payload_session) |session| {
                session.committed = true;
                session.release();
            }
            self.retained.deinit(self.alloc);
            self.history.deinit(self.alloc);
            self.artifact_inputs.deinit(self.alloc);
            self.document_revisions.deinit(self.alloc);
            self.* = undefined;
            if (columnar_owner) |owner| _ = owner.columnar_revision.fetchAdd(1, .release);
            if (reader_owner) |owner| owner.releasePortableImportReader();
        }

        pub fn get(self: *Txn, key: []const u8) ![]const u8 {
            const physical = try self.getPhysical(key);
            const value = try self.resolveRowValue(key, physical);
            if (self.payload_session) |session| return try session.get(key, value);
            // A live probe admitted before migration may observe a later
            // reference. Retry with a new source lease; never leak its encoding
            // or acquire a lease after reading a potentially retired reference.
            if (artifact_payload.isEmbeddingKey(key) and artifact_payload.isReference(value))
                return error.VectorMigrationReadEpochChanged;
            return value;
        }

        fn rowHeapReader(self: *Txn) ?row_heap.Reader {
            if (self.write) |*write| return row_heap.Reader.from(backend_erased.WriteTxn, write);
            if (self.read) |*read| return row_heap.Reader.from(backend_erased.ReadTxn, read);
            if (self.probe) |*probe| if (self.row_heap_probe_epoch != null) return row_heap.Reader.from(backend_erased.ProbeTxn, probe);
            return null;
        }
        fn resolveRowValue(self: *Txn, key: []const u8, raw: []const u8) ![]const u8 {
            if ((try row_heap.decode(key, raw)) == null) return raw;
            const reader = self.rowHeapReader() orelse return error.StorageReadTemporarilyUnavailable;
            return row_heap.resolve(reader, key, raw);
        }
        fn heapActive(self: *Txn) bool {
            const owner = self.columnar_owner orelse self.portable_import_reader_owner orelse return false;
            return owner.row_heap_active.load(.acquire);
        }

        /// Internal physical-maintenance primitive. A native rewrite admission
        /// must fence logical writers before calling it; the job cursor belongs
        /// in this SAME write transaction. This bypasses logical row hooks.
        pub fn relocatePhysicalRow(self: *Txn, key: []const u8, generation: row_heap.Generation, ordinal: u64) !u64 {
            const writer = if (self.write) |*write| write else return error.ReadOnly;
            const owner = self.columnar_owner orelse return error.ReadOnly;
            owner.lockPayloadPolicy();
            owner.row_heap_active.store(true, .release);
            owner.unlockPayloadPolicy();
            // A deployed DB reader rejects ATBL8 before exposing any primary
            // location. Capability and first physical row share this commit.
            const raw_catalog = writer.get(physical_table_catalog.key) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
            var facts = if (raw_catalog) |raw| try physical_table_catalog.Catalog.decode(raw) else physical_table_catalog.Catalog{};
            if (facts.row_heap_format == 0) {
                facts.row_heap_format = physical_table_catalog.maximum_row_heap_format;
                const encoded = try facts.encodeDurable();
                try writer.put(physical_table_catalog.key, encoded.slice());
            }
            return row_heap.relocate(self.alloc, writer, key, generation, ordinal);
        }

        /// Exact key presence in this transaction's view. Physical references
        /// prove presence without resolving external source/artifact payloads.
        pub fn contains(self: *Txn, key: []const u8) !bool {
            if (self.write) |*write| return write.contains(key);
            if (self.probe) |*probe| return try probe.contains(key);
            if (self.current_scan != null) return error.Unsupported;
            _ = self.read.?.get(key) catch |err| switch (err) {
                error.NotFound => return false,
                else => return err,
            };
            return true;
        }

        pub fn getArtifactMetadata(self: *Txn, key: []const u8) !artifact_payload.Metadata {
            const value = try self.getPhysical(key);
            const metadata = try artifact_payload.Metadata.decode(value);
            // Same-binary qualification control for the cost of reconstructing
            // source payloads in metadata consumers. Keep the API result equal.
            const control = if (@import("builtin").link_libc) std.c.getenv("ANTFLY_SOURCE_VECTOR_METADATA_ONLY") else null;
            if (control) |raw| {
                if (std.mem.eql(u8, std.mem.span(raw), "0")) {
                    if (self.payload_session) |session| _ = try session.get(key, value);
                }
            }
            return metadata;
        }

        fn getPhysical(self: *Txn, key: []const u8) ![]const u8 {
            if (self.write) |*write| return try write.get(key);
            if (self.probe) |*probe| return try probe.get(key);
            if (self.current_scan != null) return error.Unsupported;
            return try self.read.?.get(key);
        }

        /// Short-lived value lease, released when this transaction aborts.
        /// Immutable LSM bytes may be pinned rather than copied.
        pub fn getLeased(self: *Txn, key: []const u8) ![]const u8 {
            return self.getLeasedWithScratch(key, null);
        }

        /// A probe may resolve external vector payloads into the caller's
        /// scratch. The result is borrowed until scratch or the lease ends.
        pub fn getLeasedWithScratch(self: *Txn, key: []const u8, scratch: ?Allocator) ![]const u8 {
            if (self.probe) |*probe| {
                const physical = try probe.getLeased(key);
                const value = try self.resolveRowValue(key, physical);
                if (self.payload_session) |session| return try session.getAlloc(scratch orelse session.arena.allocator(), key, value);
                if (artifact_payload.isEmbeddingKey(key) and artifact_payload.isReference(value))
                    return error.VectorMigrationReadEpochChanged;
                return value;
            }
            return try self.get(key);
        }

        /// Like getManySortedPhysical, retain row and vector references without
        /// fetching their bodies. Closing the scope keeps the snapshot pinned.
        pub fn openPhysicalReadScope(self: *Txn, alloc: Allocator) !backend_erased.ReadScope {
            if (self.read) |*read| return read.openReadScope(alloc);
            if (self.write) |*write| return write.openReadScope(alloc);
            return error.ReadOnly;
        }

        /// Block-scoped values from this exact snapshot. Close scopes before
        /// aborting the transaction (which also owns the portable-import fence).
        pub fn openReadScope(self: *Txn, alloc: Allocator) !backend_erased.ReadScope {
            var physical = try self.openPhysicalReadScope(alloc);
            errdefer physical.close();
            return if (self.heapActive()) try row_heap_scope.wrap(alloc, physical) else physical;
        }

        /// Owned copies from one pinned generation, with read buffers released
        /// before return. Payloads use the caller's allocation lifetime too.
        pub fn getManySortedOwnedScoped(self: *Txn, alloc: Allocator, keys: []const []const u8, values: []?[]u8) !void {
            if (keys.len != values.len) return error.InvalidArgument;
            @memset(values, null);
            errdefer for (values) |*value| {
                if (value.*) |bytes| alloc.free(bytes);
                value.* = null;
            };
            if (self.read == null) return error.ReadOnly;
            if (keys.len == 0) return;
            var scope = try self.openReadScope(alloc);
            defer scope.close();
            const physical = try alloc.alloc(?[]const u8, keys.len);
            defer alloc.free(physical);
            try scope.getManySorted(keys, physical);
            for (keys, physical, values) |key, raw, *value| {
                const before = raw orelse continue;
                const bytes = try row_heap.resolve(&scope, key, before);
                if (artifact_payload.isEmbeddingKey(key) and artifact_payload.isReference(bytes)) {
                    const session = self.payload_session orelse return error.VectorMigrationReadEpochChanged;
                    // Read-only sessions have no prepared writes: resolving a
                    // reference returns an owned allocation from this allocator.
                    value.* = @constCast(try session.getAlloc(alloc, key, bytes));
                } else value.* = try alloc.dupe(u8, bytes);
            }
        }

        pub fn getOwnedScoped(self: *Txn, alloc: Allocator, key: []const u8) ![]u8 {
            var values: [1]?[]u8 = undefined;
            try self.getManySortedOwnedScoped(alloc, &.{key}, &values);
            return values[0] orelse error.NotFound;
        }

        pub fn getManySorted(self: *Txn, keys: []const []const u8, values: []?[]const u8) !void {
            try self.getManySortedPhysical(keys, values);
            var refs = false;
            for (keys, values) |key, value| if (value) |raw| {
                if ((try row_heap.decode(key, raw)) != null) refs = true;
            };
            if (refs) {
                const reader = self.rowHeapReader() orelse return error.StorageReadTemporarilyUnavailable;
                // Reader carries the exact source view/probe epoch. The raw
                // batch adapter retains its optimized physical-order read.
                if (self.read) |*read| try row_heap.resolveMany(self.alloc, read, keys, values) else if (self.write) |*write| try row_heap.resolveMany(self.alloc, write, keys, values) else if (self.probe) |*probe| try row_heap.resolveMany(self.alloc, probe, keys, values) else _ = reader;
            }
            if (self.payload_session) |session| {
                for (keys, values) |key, *value| if (value.*) |raw| {
                    value.* = try session.get(key, raw);
                };
            } else for (keys, values) |key, value| if (value) |raw| {
                if (artifact_payload.isEmbeddingKey(key) and artifact_payload.isReference(raw))
                    return error.VectorMigrationReadEpochChanged;
            };
        }

        /// Release borrowed physical probe results once the caller has
        /// consumed them. Unsupported backends keep them until abort.
        pub fn releasePhysicalProbeResults(self: *Txn) !bool {
            if (self.probe) |*probe| return probe.releaseResults();
            return false;
        }

        pub fn getManySortedPhysical(self: *Txn, keys: []const []const u8, values: []?[]const u8) !void {
            if (keys.len != values.len) return error.InvalidArgument;
            @memset(values, null);

            if (self.write) |*write| {
                for (keys, 0..) |key, i| {
                    values[i] = write.get(key) catch |err| switch (err) {
                        error.NotFound => null,
                        else => return err,
                    };
                }
                return;
            }
            if (self.probe) |*probe| {
                return try probe.getManySorted(keys, values);
            }
            if (self.current_scan != null) return error.Unsupported;
            return try self.read.?.getManySorted(keys, values);
        }

        /// Fetch values without admitting their source data blocks to the LSM
        /// cache. Callers should use this only when they retain a decoded or
        /// otherwise more useful representation of every returned value.
        pub fn getManySortedTransient(self: *Txn, keys: []const []const u8, values: []?[]const u8) !void {
            if (self.probe) |*probe| {
                try probe.getManySortedWithBlockCacheAdmission(keys, values, .transient);
                const Transient = struct {
                    probe: *backend_erased.ProbeTxn,
                    pub fn getManySorted(reader: *@This(), physical: []const []const u8, output: []?[]const u8) !void {
                        return reader.probe.getManySortedWithBlockCacheAdmission(physical, output, .transient);
                    }
                };
                for (keys, values) |key, value| if (value) |raw| {
                    if ((try row_heap.decode(key, raw)) != null and self.row_heap_probe_epoch == null) return error.StorageReadTemporarilyUnavailable;
                };
                var transient: Transient = .{ .probe = probe };
                try row_heap.resolveMany(self.alloc, &transient, keys, values);
                if (self.payload_session) |session| {
                    for (keys, values) |key, *value| if (value.*) |raw| {
                        value.* = try session.get(key, raw);
                    };
                } else for (keys, values) |key, value| if (value) |raw| {
                    if (artifact_payload.isEmbeddingKey(key) and artifact_payload.isReference(raw))
                        return error.VectorMigrationReadEpochChanged;
                };
                return;
            }
            return try self.getManySorted(keys, values);
        }

        /// Keep physical references in the transaction arena. Resolve payloads
        /// into bounded scratch and visit them only after source locks retire.
        pub fn consumeDenseManySorted(self: *Txn, alloc: Allocator, keys: []const []const u8, values: []?[]const u8, dims: usize, sink: artifact_payload.DenseSink) !artifact_payload.DenseReadStats {
            const session = self.payload_session orelse return error.Unsupported;
            const started = platform_time.monotonicNs();
            if (self.probe) |*probe| {
                try probe.getManySortedWithBlockCacheAdmission(keys, values, .transient);
            } else {
                try self.getManySortedPhysical(keys, values);
            }
            const primary_done = platform_time.monotonicNs();
            var stats = try session.consumeDenseMany(alloc, keys, values, dims, sink);
            stats.primary_lookup_ns += primary_done -| started;
            stats.payload_consume_ns += platform_time.monotonicNs() -| primary_done;
            return stats;
        }

        /// Requires the owner's exclusive apply admission. Read the durable
        /// cursor through this transaction, respecting outstanding reservations
        /// without making a reservation during a rollback-only preflight.
        pub fn nextReplaySequence(self: *Txn) !u64 {
            const owner = self.columnar_owner orelse return error.ReadOnly;
            return @max(1, try replayCreditNextSequence(self), owner.next_replay_sequence_cached.load(.acquire));
        }

        /// Stage a replay record atomically with the caller's native writes.
        /// The owner publishes the high water mark with observeExternalReplayCommit
        /// only after commit and after installing its matching in-memory range.
        pub fn stageReplayOpaque(self: *Txn, sequence: u64, payload: []const u8) !void {
            if (self.write == null or self.columnar_owner == null) return error.ReadOnly;
            try writeReplayEntries(self.alloc, self, sequence, payload);
        }

        pub fn put(self: *Txn, key: []const u8, value: []const u8) anyerror!void {
            if (self.heapActive()) try requireRowHeapCatalogFence(key, value);
            try updateGraphOwningTable(self, key, value);
            try updateGraphEndpointCleanupAdmission(self, self.alloc, key, value);
            if (internal_keys.isInternalUserKey(key) and !self.graph_directory_checked) {
                self.graph_directory_checked = true;
                try initializeEmptyGraphIncomingDirectory(self);
            }
            if (internal_keys.isGraphRetirementKey(key)) {
                try applyGraphRetirement(self, self.alloc, key, value, &self.graph_retirements_maybe);
            }
            try requireGraphEndpointWritable(self, self.alloc, key, value);
            if (try graphRelationshipRetiredCached(self, self.alloc, key, &self.graph_retirements_maybe)) return;

            try maintainGraphIncoming(self, self.alloc, key, value, false, false);
            try self.document_revisions.touchValueWithReader(self.alloc, self, key, value);
            try self.artifact_footprint.touch(key, value);
            try self.range_mutation.touch(self, key);
            try self.history.touch(self.alloc, self, key, value, if (self.columnar_owner) |owner| &owner.committed_history_cache else null);
            try self.artifact_inputs.touch(self.alloc, self, key, value);
            try self.retained.touch(self.alloc, self, key, internal_keys.isStoredDocumentRowKey(key), if (self.columnar_owner) |owner| &owner.retained_effects_cache else null);
            if (self.mutation_capture) |capture| try capture.touch(key);
            try self.markColumnarDirty(key, value);
            try self.invalidateColumns(key);

            const stored = if (self.payload_session) |session| try session.put(key, value) else value;
            const primary = if (self.payload_session) |session| session.primaryValue(value, stored) else stored;
            if (self.heapActive()) try row_heap.put(&self.write.?, key, primary) else try self.write.?.put(key, primary);
            if (self.payload_session) |session| try session.recordOwnership(&self.write.?, key, stored);
        }

        /// Stages removal of the scope in this write's native commit.
        pub fn deleteIndexCatalogScope(self: *Txn, scope: []const u8) !void {
            if (self.write) |*write| return write.deleteIndexCatalogScope(scope);
            return error.ReadOnly;
        }

        /// Stages index-catalog mutations into this write's native commit.
        pub fn putIndexCatalogBatch(self: *Txn, scope: []const u8, mutations: []const @import("native_catalog_backend.zig").Mutation) !void {
            if (self.write) |*write| return write.putIndexCatalogBatch(scope, mutations);
            return error.ReadOnly;
        }

        /// One index-catalog record at this write's tip
        /// (`backend_erased.WriteTxn.getIndexCatalogAlloc`).
        pub fn getIndexCatalogAlloc(self: *Txn, allocator: Allocator, scope: []const u8, namespace: ?[]const u8, key: []const u8) !?[]u8 {
            if (self.write) |*write| return write.getIndexCatalogAlloc(allocator, scope, namespace, key);
            return error.ReadOnly;
        }

        /// The history collector already applied the certificate charge and
        /// consumer-floor checks. This internal sidecar has no intent credit.
        pub fn deleteCollectedCompletionPlan(self: *Txn, id: [16]u8) !void {
            const key = @import("transaction_completion.zig").admission_prefix.* ++ id;
            try self.write.?.delete(&key);
        }

        pub fn delete(self: *Txn, key: []const u8) anyerror!void {
            try updateGraphEndpointCleanupAdmission(self, self.alloc, key, null);
            try removeGraphRetirementReference(self, self.alloc, key, &self.graph_retirements_maybe);
            if (try internal_keys.graphIncomingKeyAlloc(self.alloc, key)) |incoming| {
                defer self.alloc.free(incoming);
                self.delete(incoming) catch |err| switch (err) {
                    error.NotFound => {},
                    else => return err,
                };
            }
            try self.document_revisions.touchValue(self.alloc, key, null);
            try self.artifact_footprint.touch(key, null);
            try self.range_mutation.touch(self, key);
            try self.history.touch(self.alloc, self, key, null, if (self.columnar_owner) |owner| &owner.committed_history_cache else null);
            try self.artifact_inputs.touch(self.alloc, self, key, null);
            try self.retained.touch(self.alloc, self, key, internal_keys.isStoredDocumentRowKey(key), if (self.columnar_owner) |owner| &owner.retained_effects_cache else null);
            if (self.mutation_capture) |capture| try capture.touch(key);
            try self.markColumnarDirty(key, null);
            try self.invalidateColumns(key);

            if (self.heapActive()) try row_heap.remove(&self.write.?, key) else try self.write.?.delete(key);
            if (self.payload_session) |session| {
                if (artifact_payload.isEmbeddingKey(key)) session.reference_mutated = true;
                try session.recordOwnership(&self.write.?, key, null);
            }
        }

        fn markColumnarDirty(self: *Txn, key: []const u8, value: ?[]const u8) anyerror!void {
            if (!internal_keys.isRelationalRowKey(key)) return;
            const dirty = try internal_keys.relationalColumnarDirtyKeyAlloc(self.alloc, key);
            defer self.alloc.free(dirty);
            const token = try columnarMutationToken(self, &self.columnar_mutation);
            try self.put(dirty, &internal_keys.relationalColumnarDirtyRecord(token, if (value) |bytes| bytes.len else 0));
        }

        fn invalidateColumns(self: *Txn, key: []const u8) anyerror!void {
            if (self.columns_invalidated or !internal_keys.invalidatesRelationalColumns(key)) return;
            self.delete(internal_keys.relational_columnar_manifest_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            self.columns_invalidated = true;
        }

        pub fn openCursor(self: *Txn) !CursorAdapter {
            return try self.openCursorAdapter();
        }

        fn openCursorAdapter(self: *Txn) !CursorAdapter {
            return self.openForwardPrefixCursor(null);
        }

        /// Borrow the prefix until close. The caller must seek at or above
        /// the prefix and still check keys on raw backends. Guard logical
        /// resolution before reading a heap row or external artifact beyond
        /// the scan, including on backends without upper-bound support.
        pub fn openForwardPrefixCursor(self: *Txn, prefix: ?[]const u8) !CursorAdapter {
            var cursor_adapter = try self.openBackendCursorAdapter();
            errdefer cursor_adapter.close();
            return try wrapPayloadCursor(self.alloc, .logical, cursor_adapter, self.payload_session, self.current_scan != null or self.probe != null or self.heapActive(), self.rowHeapReader(), prefix);
        }

        pub fn hasPrefix(self: *Txn, prefix: []const u8) !bool {
            if (self.write) |*write| return try write.hasPrefix(prefix);
            var cursor = try self.openPhysicalCursorAdapter();
            defer cursor.close();
            const row = (try cursor.seekAtOrAfter(prefix)) orelse return false;
            return std.mem.startsWith(u8, row.key, prefix);
        }

        pub fn countPrefix(self: *Txn, prefix: []const u8) !u64 {
            var cursor = try self.openPhysicalCursorAdapter();
            defer cursor.close();
            return cursor.countPrefix(prefix);
        }

        pub fn openPhysicalKeyCursorAdapter(self: *Txn) !CursorAdapter {
            var cursor = try self.openPhysicalCursorAdapter();
            cursor.setKeysOnly();
            return cursor;
        }

        pub fn openPhysicalCursorAdapter(self: *Txn) !CursorAdapter {
            // "Physical" preserves external artifact references. Primary row
            // locations are a DocStore implementation detail: range transfer,
            // mutation retirement and portable export must still receive row
            // bytes, not a location without its out-of-range private body.
            // Backend snapshots/physical GC use runtime_store directly.
            var cursor = try self.openBackendCursorAdapter();
            errdefer cursor.close();
            return wrapPayloadCursor(self.alloc, .physical, cursor, null, self.heapActive(), self.rowHeapReader(), null);
        }

        fn openBackendCursorAdapter(self: *Txn) !CursorAdapter {
            if (self.write) |*write| return try write.openCursor();
            if (self.current_scan) |*current_scan| return try current_scan.openCursor();
            if (self.probe != null) return error.Unsupported;
            return try self.read.?.openCursor();
        }

        pub fn readAdapter(self: *Txn) ReadAdapter {
            return ReadAdapter.init(self);
        }

        pub fn writeAdapter(self: *Txn) WriteAdapter {
            return WriteAdapter.init(self);
        }
    };

    pub const Batch = struct {
        range_mutation: @import("range_protection.zig").Mutation = .{},
        retained: retained_effects.Capture = .{},
        history: committed_history.Capture = .{},
        artifact_inputs: @import("artifact_input_capture.zig").Capture = .{},
        artifact_footprint: @import("artifact_footprint.zig").Capture = .{},
        document_revisions: @import("document_mutation_revision.zig").Capture = .{},
        columnar_owner: ?*DocStore = null,
        payload_session: ?*artifact_payload.Session = null,
        alloc: Allocator,
        columns_invalidated: bool = false,
        columnar_mutation: ?internal_keys.ColumnarMutationToken = null,
        graph_directory_checked: bool = false,
        graph_retirements_maybe: ?bool = null,
        unordered_bulk_append_puts: bool = false,
        runtime: ?backend_erased.Batch = null,
        /// Set once this batch's `source_certificates.begin()` credit (if
        /// any) has been released via `end()`. `commitStaged`'s own
        /// `errdefer` and `StagedBatch.wait`'s `defer` are meant to be
        /// mutually exclusive paths to exactly one release, but both
        /// ultimately act on value-copied wrappers (`StagedBatch`,
        /// `StagedDocBatch`, `backend_erased.Ticket`) around this
        /// heap-resident `*Batch` -- a second release reached through any
        /// copy of those wrappers (observed empirically: WS3 concurrent
        /// capi writers, the first caller to ever make staged batches
        /// genuinely overlap) must not double-decrement another writer's
        /// in-flight count. See `releaseSourceCertificateOnce`.
        source_certificate_released: bool = false,

        pub fn setDagSourceImage(self: *Batch, image: backend_erased.Batch.DagSourceImage) !void {
            if (self.artifact_inputs.dag_expected_source != null) return error.GraphConstraintNotReady;
            self.artifact_inputs.dag_expected_source = image;
            self.artifact_inputs.allocator = self.alloc;
        }

        pub fn setCommitParticipant(self: *Batch, participant: @import("commit_participant.zig").Participant) !void {
            if (participant.queued) |queued| {
                if (self.runtime) |*runtime| {
                    try runtime.setQueuedParticipant(queued);
                } else return error.Unsupported;
            }
            try self.artifact_inputs.attach(participant);
        }

        /// The only path allowed to call `source_certificates.end()` for
        /// this batch. `owner` is `source_owner`/`columnar_owner` as
        /// captured at `commitStaged` time, not re-read from `self` here,
        /// so a caller's own capture stays authoritative even if `self`
        /// is reused before this runs. Idempotent: see
        /// `source_certificate_released`'s doc comment.
        fn releaseSourceCertificateOnce(self: *Batch, owner: ?*DocStore) void {
            if (self.source_certificate_released) {
                if (comptime @import("builtin").is_test) std.debug.print(
                    "source_certificates: ignored a second release for batch {*} (owner {?*})\n",
                    .{ self, owner },
                );
                return;
            }
            self.source_certificate_released = true;
            if (owner) |o| o.source_certificates.end();
        }

        pub const BatchTxn = struct {
            range_mutation: *@import("range_protection.zig").Mutation,
            retained: *retained_effects.Capture,
            history: *committed_history.Capture,
            history_cache: ?*std.atomic.Value(u8) = null,
            artifact_inputs: *@import("artifact_input_capture.zig").Capture,
            artifact_footprint: *@import("artifact_footprint.zig").Capture,
            document_revisions: *@import("document_mutation_revision.zig").Capture,
            retained_cache: ?*std.atomic.Value(u8) = null,
            payload_session: ?*artifact_payload.Session = null,
            alloc: Allocator,
            columns_invalidated: *bool,
            columnar_mutation: *?internal_keys.ColumnarMutationToken,
            graph_directory_checked: *bool,
            graph_retirements_maybe: *?bool,
            unordered_bulk_append_puts: bool = false,
            row_heap_active: bool = false,
            runtime: ?*backend_erased.Batch = null,
            // WS5: lets `setReplayOpaque` -> `writeReplayEntries` reach the
            // owning DocStore's consumer-hint mask and credit policy.
            owner: ?*DocStore = null,

            pub fn consumeDenseManySorted(self: @This(), alloc: Allocator, keys: []const []const u8, values: []?[]const u8, dims: usize, sink: artifact_payload.DenseSink) !artifact_payload.DenseReadStats {
                const session = self.payload_session orelse return error.Unsupported;
                if (keys.len != values.len) return error.InvalidArgument;
                const started = platform_time.monotonicNs();
                try self.runtime.?.getManySorted(keys, values);
                const primary_done = platform_time.monotonicNs();
                var stats = try session.consumeDenseMany(alloc, keys, values, dims, sink);
                stats.primary_lookup_ns += primary_done -| started;
                stats.payload_consume_ns += platform_time.monotonicNs() -| primary_done;
                return stats;
            }

            pub fn get(self: @This(), key: []const u8) ![]const u8 {
                const physical = try self.runtime.?.get(key);
                const value = try row_heap.resolve(self.runtime.?, key, physical);
                if (self.payload_session) |session| return try session.get(key, value);
                // A live probe admitted before migration may observe a later
                // reference. Retry with a new source lease; never leak its encoding
                // or acquire a lease after reading a potentially retired reference.
                if (artifact_payload.isEmbeddingKey(key) and artifact_payload.isReference(value))
                    return error.VectorMigrationReadEpochChanged;
                return value;
            }

            pub fn getManySorted(self: @This(), keys: []const []const u8, values: []?[]const u8) !void {
                if (keys.len != values.len) return error.InvalidArgument;
                @memset(values, null);

                try self.runtime.?.getManySorted(keys, values);
                try row_heap.resolveMany(self.alloc, self.runtime.?, keys, values);
                if (self.payload_session) |session| {
                    for (keys, values) |key, *value| if (value.*) |raw| {
                        value.* = try session.get(key, raw);
                    };
                }
            }

            pub fn put(self: @This(), key: []const u8, value: []const u8) anyerror!void {
                if (self.row_heap_active) try requireRowHeapCatalogFence(key, value);
                try updateGraphOwningTable(self, key, value);
                try updateGraphEndpointCleanupAdmission(self, self.alloc, key, value);
                if (internal_keys.isInternalUserKey(key) and !self.graph_directory_checked.*) {
                    self.graph_directory_checked.* = true;
                    try initializeEmptyGraphIncomingDirectory(self);
                }
                if (internal_keys.isGraphRetirementKey(key)) {
                    try applyGraphRetirement(self, self.alloc, key, value, self.graph_retirements_maybe);
                }
                try requireGraphEndpointWritable(self, self.alloc, key, value);
                if (try graphRelationshipRetiredCached(self, self.alloc, key, self.graph_retirements_maybe)) return;

                try maintainGraphIncoming(self, self.alloc, key, value, false, false);
                try self.document_revisions.touchValueWithReader(self.alloc, self, key, value);
                try self.artifact_footprint.touch(key, value);
                try self.range_mutation.touch(self, key);
                try self.history.touch(self.alloc, self, key, value, self.history_cache);
                try self.artifact_inputs.touch(self.alloc, self, key, value);
                try self.retained.touch(self.alloc, self, key, internal_keys.isStoredSourceRowKey(key), self.retained_cache);
                try self.markColumnarDirty(key, value);
                try self.invalidateColumns(key);

                const stored = if (self.payload_session) |session| try session.put(key, value) else value;
                const primary = if (self.payload_session) |session| session.primaryValue(value, stored) else stored;
                if (self.row_heap_active) try row_heap.put(self.runtime.?, key, primary) else try self.runtime.?.put(key, primary);
                if (self.payload_session) |session| try session.recordOwnership(self.runtime.?, key, stored);
            }

            pub fn appendPut(self: @This(), key: []const u8, value: []const u8) anyerror!void {
                return self.appendPutChecked(key, value, false);
            }

            fn appendPutChecked(self: @This(), key: []const u8, value: []const u8, retirement_checked: bool) anyerror!void {
                // Capturing historical values requires a read view. Leave the
                // unordered append arena once, rather than draining it for
                // every row while an outbound history consumer is active.
                try self.history.touch(self.alloc, self, key, value, self.history_cache);
                if (self.unordered_bulk_append_puts and self.history.enabled) return error.Unsupported;
                if (std.mem.startsWith(u8, key, internal_keys.graph_endpoint_cleanup_prefix) and self.unordered_bulk_append_puts) return error.Unsupported;
                try updateGraphOwningTable(self, key, value);
                try updateGraphEndpointCleanupAdmission(self, self.alloc, key, value);
                if (internal_keys.isInternalUserKey(key) and !self.graph_directory_checked.*) {
                    self.graph_directory_checked.* = true;
                    try initializeEmptyGraphIncomingDirectory(self);
                }
                if (internal_keys.isGraphRetirementKey(key)) {
                    if (self.unordered_bulk_append_puts) return error.Unsupported;
                    try applyGraphRetirement(self, self.alloc, key, value, self.graph_retirements_maybe);
                }
                // Read-dependent filtering cannot stay in the unordered append
                // arena: fall back once instead of draining it for every edge.
                if (!retirement_checked and self.unordered_bulk_append_puts and internal_keys.isGraphEdgeArtifactKey(key) and
                    try graphRetirementsPresentCached(self, self.graph_retirements_maybe)) return error.Unsupported;
                try requireGraphEndpointWritable(self, self.alloc, key, value);
                if (!retirement_checked and try graphRelationshipRetiredCached(self, self.alloc, key, self.graph_retirements_maybe)) return;

                try maintainGraphIncoming(self, self.alloc, key, value, true, retirement_checked);
                if (self.unordered_bulk_append_puts) try self.document_revisions.touchValue(self.alloc, key, value) else try self.document_revisions.touchValueWithReader(self.alloc, self, key, value);
                try self.artifact_footprint.touch(key, value);
                // Active tracking requires point updates for bucket counters.
                // Restore bulk writers publish into a fresh identity; they may
                // defer activation until their unordered import is complete.
                try self.range_mutation.touch(self, key);
                try self.artifact_inputs.touch(self.alloc, self, key, value);
                try self.retained.touch(self.alloc, self, key, internal_keys.isStoredSourceRowKey(key), self.retained_cache);
                if (self.unordered_bulk_append_puts and internal_keys.isRelationalRowKey(key)) {
                    // Keep auxiliary records in the bulk arena too. A regular
                    // put drains that arena into a sorted mutable map, causing
                    // quadratic insertion when dirty keys precede every row.
                    const dirty = try internal_keys.relationalColumnarDirtyKeyAlloc(self.alloc, key);
                    defer self.alloc.free(dirty);
                    const token = try columnarMutationToken(self, self.columnar_mutation);
                    try self.runtime.?.appendPut(dirty, &internal_keys.relationalColumnarDirtyRecord(token, value.len));
                } else {
                    try self.markColumnarDirty(key, value);
                }
                try self.invalidateColumns(key);

                const stored = if (self.payload_session) |session| try session.put(key, value) else value;
                const primary = if (self.payload_session) |session| session.primaryValue(value, stored) else stored;
                if (self.row_heap_active) {
                    if (self.unordered_bulk_append_puts) return error.RowHeapBulkAppendUnsupported;
                    try row_heap.put(self.runtime.?, key, primary);
                } else try self.runtime.?.appendPut(key, primary);
                if (self.payload_session) |session| try session.recordOwnership(self.runtime.?, key, stored);
            }

            pub fn deleteCollectedCompletionPlan(self: @This(), id: [16]u8) !void {
                const key = @import("transaction_completion.zig").admission_prefix.* ++ id;
                try self.runtime.?.delete(&key);
            }

            pub fn delete(self: @This(), key: []const u8) anyerror!void {
                try updateGraphEndpointCleanupAdmission(self, self.alloc, key, null);
                try removeGraphRetirementReference(self, self.alloc, key, self.graph_retirements_maybe);
                if (try internal_keys.graphIncomingKeyAlloc(self.alloc, key)) |incoming| {
                    defer self.alloc.free(incoming);
                    self.delete(incoming) catch |err| switch (err) {
                        error.NotFound => {},
                        else => return err,
                    };
                }
                try self.document_revisions.touchValue(self.alloc, key, null);
                try self.artifact_footprint.touch(key, null);
                try self.range_mutation.touch(self, key);
                try self.history.touch(self.alloc, self, key, null, self.history_cache);
                try self.artifact_inputs.touch(self.alloc, self, key, null);
                try self.retained.touch(self.alloc, self, key, internal_keys.isStoredSourceRowKey(key), self.retained_cache);
                try self.markColumnarDirty(key, null);
                try self.invalidateColumns(key);

                if (self.row_heap_active) try row_heap.remove(self.runtime.?, key) else try self.runtime.?.delete(key);
                if (self.payload_session) |session| {
                    if (artifact_payload.isEmbeddingKey(key)) session.reference_mutated = true;
                    try session.recordOwnership(self.runtime.?, key, null);
                }
            }

            fn markColumnarDirty(self: @This(), key: []const u8, value: ?[]const u8) anyerror!void {
                if (!internal_keys.isRelationalRowKey(key)) return;
                const dirty = try internal_keys.relationalColumnarDirtyKeyAlloc(self.alloc, key);
                defer self.alloc.free(dirty);
                const token = try columnarMutationToken(self, self.columnar_mutation);
                try self.put(dirty, &internal_keys.relationalColumnarDirtyRecord(token, if (value) |bytes| bytes.len else 0));
            }

            fn invalidateColumns(self: @This(), key: []const u8) anyerror!void {
                if (self.columns_invalidated.* or !internal_keys.invalidatesRelationalColumns(key)) return;
                self.delete(internal_keys.relational_columnar_manifest_key) catch |err| switch (err) {
                    error.NotFound => {},
                    else => return err,
                };
                self.columns_invalidated.* = true;
            }

            pub fn hasPrefix(self: @This(), prefix: []const u8) !bool {
                return try self.runtime.?.hasPrefix(prefix);
            }

            pub fn openCursor(self: @This()) !backend_erased.Cursor {
                var physical = try self.openPhysicalCursorAdapter();
                errdefer physical.close();
                return try wrapPayloadCursor(self.alloc, .logical, physical, self.payload_session, self.row_heap_active, row_heap.Reader.from(backend_erased.Batch, self.runtime.?), null);
            }

            pub fn openPhysicalCursorAdapter(self: @This()) !backend_erased.Cursor {
                return self.runtime.?.openCursor();
            }

            pub fn setReplayOpaque(self: @This(), sequence: u64, payload: []const u8) !void {
                try writeReplayEntries(self.alloc, self, sequence, payload);
            }

            /// WS4 phase 2: forwards to `backend_erased.Batch.putIndexCatalogBatch`
            /// -- supported only on Lite (`error.Unsupported` elsewhere) --
            /// so a `commit_participant.Participant` reached through this
            /// `BatchTxn` (see `commit_participant.View.putIndexCatalog`)
            /// can publish index-catalog records in the same native
            /// transaction as this batch's own primary-keyspace writes.
            pub fn putIndexCatalogBatch(self: @This(), scope: []const u8, mutations: []const @import("native_catalog_backend.zig").Mutation) !void {
                try self.runtime.?.putIndexCatalogBatch(scope, mutations);
            }

            /// One index-catalog record at this batch's tip.
            pub fn getIndexCatalogAlloc(self: @This(), allocator: Allocator, scope: []const u8, namespace: ?[]const u8, key: []const u8) !?[]u8 {
                return try self.runtime.?.getIndexCatalogAlloc(allocator, scope, namespace, key);
            }
        };

        pub const Adapter = backend_adapter.Batch(Batch, .{
            .abort = abort,
            .commit = commit,
            .get = batchGet,
            .put = batchPut,
            .delete = batchDelete,
        });

        /// Preserve the transactional ordered view through runtime erasure.
        /// Prepare-time journal accounting uses one prefix seek only when its
        /// durable aggregate has not yet been initialized.
        pub fn openCursor(self: *Batch) !backend_erased.Cursor {
            return self.asTxn().openCursor();
        }

        pub fn abort(self: *Batch) void {
            self.retained.deinit(self.alloc);
            self.history.deinit(self.alloc);
            self.artifact_inputs.deinit(self.alloc);
            self.document_revisions.deinit(self.alloc);
            const payload_session = self.payload_session;
            defer if (payload_session) |session| session.release();

            if (self.runtime) |*runtime| {
                runtime.abort();
            }
            self.* = undefined;
        }

        /// Returned by `commitStaged` (WS3). The batch's effects are applied
        /// (and, for backends with a staged commit phase, enqueued into a
        /// group some thread will drive to a shared fsync) by the time this
        /// is returned; `wait` blocks only for that durability. A caller may
        /// drop locks scoped to "a write is in flight" (the DB apply lock,
        /// the capi connection gate) between `commitStaged` returning and
        /// calling `wait`, instead of holding them across the fsync.
        ///
        /// `batch` must stay heap-resident until `wait` runs: it owns the
        /// staging captures (`retained`/`artifact_inputs`/`document_revisions`)
        /// that `source_certificates` and the payload session still reference
        /// while the group is in flight, mirroring the bracket `commit` used
        /// to hold open for its own duration.
        pub const StagedBatch = struct {
            alloc: Allocator,
            batch: *Batch,
            ticket: backend_erased.Ticket,
            /// Captured eagerly in `commitStaged`, not read back through
            /// `batch` here: success frees/invalidates `batch` before these
            /// run, so a lazy `batch.columnar_owner` read would be undefined
            /// memory by the time these fire.
            source_owner: ?*DocStore,
            payload_session: ?*artifact_payload.Session,
            /// Only set when this batch actually touched columnar state;
            /// bumped on successful durability, matching `commit`'s original
            /// success-only `columnar_revision` bump.
            bump_columnar_revision: ?*DocStore,

            /// Does not free `batch`'s own memory: that allocation (if any
            /// -- a plain `commit` caller's `batch` is typically a stack
            /// local it owns itself) belongs to whoever created it, not to
            /// this generic staged-commit path. The staged `put*` entry
            /// points below, which heap-allocate it, free it themselves
            /// after this returns.
            pub fn wait(self: StagedBatch) !void {
                _ = try self.waitSequence();
            }

            /// Like `wait`, also returning the commit sequence this batch's
            /// own native group committed at (0 on a backend with no such
            /// concept -- see `backend_erased.Ticket.waitSequence`).
            /// Regression-B test hook.
            pub fn waitSequence(self: StagedBatch) !u64 {
                // `self.batch` (not yet freed: the caller -- `StagedDocBatch.
                // wait`/`commit` -- only destroys it after this function has
                // returned) owns the one-shot guard, so a second `wait()`
                // reached through another copy of this value-type wrapper
                // cannot double-release `source_owner`'s certificate credit.
                defer self.batch.releaseSourceCertificateOnce(self.source_owner);
                const sequence = self.ticket.waitSequence() catch |err| {
                    self.batch.retained.poisoned = true;
                    if (self.source_owner) |owner| owner.committed_replay_next_cached.store(0, .release);
                    // Deliberately not releasing `retained`/`artifact_inputs`/
                    // `document_revisions` here even though `commitStaged`
                    // already staged them: not every caller reaches `wait`
                    // through `backend_erased.Batch.commitStaged`'s
                    // inert-vtable swap (which makes a caller's later
                    // `errdefer batch.abort()` a safe no-op once a ticket
                    // exists). A caller that drives this inner `StagedBatch`
                    // directly -- `db.zig`'s `saveIndexStatusSnapshots`, in
                    // particular -- still wraps `commit()` (`commitStaged`
                    // then `wait`) in its own `errdefer status_batch.abort()`
                    // and expects `abort()` to be the one place these three
                    // are released on any failure, including a failed
                    // `wait`. Releasing them here too double-frees (caught as
                    // an "incorrect alignment" panic inside
                    // `retained_effects.Capture.deinit`'s `keyIterator` on
                    // the now-`undefined` map). This path's leak when
                    // nothing else aborts is real (see git history for the
                    // attempted fix and why it was reverted) but needs a
                    // change to the abort/release contract itself, not a
                    // second release bolted on here.
                    return err;
                };
                if (self.payload_session) |session| {
                    session.committed = true;
                    session.release();
                }
                self.batch.retained.deinit(self.batch.alloc);
                self.batch.history.deinit(self.batch.alloc);
                self.batch.artifact_inputs.deinit(self.batch.alloc);
                self.batch.document_revisions.deinit(self.batch.alloc);
                if (self.bump_columnar_revision) |owner| _ = owner.columnar_revision.fetchAdd(1, .release);
                self.batch.* = undefined;
                return sequence;
            }
        };

        /// Stage this batch's writes and return once they are applied and
        /// enqueued for durability (WS3), instead of blocking for the fsync.
        /// `commit` is this plus an immediate `wait`, for callers with no
        /// locks of their own to drop in between.
        pub fn commitStaged(self: *Batch) !StagedBatch {
            return self.commitStagedWithSourceAdmission(null);
        }

        fn commitStagedWithSourceAdmission(self: *Batch, deferred_source: ?*?*artifact_payload.Session) !StagedBatch {
            if (self.columnar_owner) |owner| _ = owner.query_generation_revision.fetchAdd(1, .release);
            errdefer self.retained.poisoned = true;
            errdefer if (self.columnar_owner) |owner| owner.committed_replay_next_cached.store(0, .release);
            @import("db/write_stall_trace.zig").sourcePhase("primary_retained_stage");
            try self.retained.stage(self.alloc, self.asTxn());
            {
                self.retained.staging = true;
                defer self.retained.staging = false;
                @import("db/write_stall_trace.zig").sourcePhase("primary_inputs_stage");
                try self.artifact_inputs.stage(self.asTxn(), self.retained.staged);
                @import("db/write_stall_trace.zig").sourcePhase("primary_footprint_stage");
                try self.artifact_footprint.stage(self.asTxn());
                @import("db/write_stall_trace.zig").sourcePhase("primary_revisions_stage");
                try self.document_revisions.stage(self.asTxn());
                @import("db/write_stall_trace.zig").sourcePhase("primary_history_stage");
                try self.history.stage(self.alloc, self.asTxn());
            }
            // NOT an `errdefer` deinit of these three here, matching
            // `Txn.commit`: `backend_erased.Batch.commitStaged` only swaps
            // its own vtable to the inert `consumed_vtable` (making a
            // caller's later `errdefer batch.abort()` a safe no-op) *after*
            // this inner `commitStaged` has actually returned a
            // `StagedBatch`. A failure before that point leaves this batch
            // still abortable by convention, exactly like a failed
            // `Txn.commit`; double-releasing here would crash the same way
            // reverting `Txn.commit`'s own attempt at this did (see that
            // comment). Only `StagedBatch.wait` -- reached after a ticket
            // already exists, where that inert-vtable swap has already
            // happened and nothing else will ever call `abort()` again --
            // owns cleanup for a failure after staging.
            @import("db/write_stall_trace.zig").sourcePhase("primary_certificate_begin");
            const bump_columnar_revision = if (self.columnar_mutation != null or self.columns_invalidated) self.columnar_owner else null;
            const source_owner = self.columnar_owner;
            const payload_session = self.payload_session;
            if (source_owner) |owner| owner.source_certificates.begin(&self.document_revisions.documents);
            errdefer self.releaseSourceCertificateOnce(source_owner);
            @import("db/write_stall_trace.zig").sourcePhase("primary_reference_epoch");
            if (payload_session) |session| try session.stageReferenceEpoch(self);
            @import("db/write_stall_trace.zig").sourcePhase("source_session_prepare");
            if (payload_session) |session| try session.prepareCommitWithAdmission(deferred_source);
            if (payload_session) |session| session.primary_commit_attempted = true;
            @import("db/write_stall_trace.zig").sourcePhase("primary_backend_submit");
            const ticket = if (self.runtime) |*runtime| try runtime.commitStaged() else backend_erased.Ticket.alreadyDurable();
            @import("db/write_stall_trace.zig").sourcePhase("primary_backend_staged");
            return .{
                .alloc = self.alloc,
                .batch = self,
                .ticket = ticket,
                .source_owner = source_owner,
                .payload_session = payload_session,
                .bump_columnar_revision = bump_columnar_revision,
            };
        }

        pub fn commit(self: *Batch) !void {
            const staged = try self.commitStaged();
            try staged.wait();
        }

        pub fn asTxn(self: *Batch) BatchTxn {
            return .{
                .range_mutation = &self.range_mutation,
                .retained = &self.retained,
                .history = &self.history,
                .history_cache = if (self.columnar_owner) |owner| &owner.committed_history_cache else null,
                .artifact_inputs = &self.artifact_inputs,
                .artifact_footprint = &self.artifact_footprint,
                .document_revisions = &self.document_revisions,
                .retained_cache = if (self.columnar_owner) |owner| &owner.retained_effects_cache else null,
                .payload_session = self.payload_session,
                .alloc = self.alloc,
                .columns_invalidated = &self.columns_invalidated,
                .columnar_mutation = &self.columnar_mutation,
                .graph_directory_checked = &self.graph_directory_checked,
                .graph_retirements_maybe = &self.graph_retirements_maybe,
                .unordered_bulk_append_puts = self.unordered_bulk_append_puts,
                .row_heap_active = if (self.columnar_owner) |owner| owner.row_heap_active.load(.acquire) else false,
                .runtime = if (self.runtime) |*runtime| runtime else null,
                .owner = self.columnar_owner,
            };
        }

        pub fn get(self: *Batch, key: []const u8) ![]const u8 {
            return try self.asTxn().get(key);
        }

        pub fn put(self: *Batch, key: []const u8, value: []const u8) !void {
            try self.asTxn().put(key, value);
        }

        pub fn delete(self: *Batch, key: []const u8) !void {
            try self.asTxn().delete(key);
        }

        pub fn setReplayOpaque(self: *Batch, sequence: u64, payload: []const u8) !void {
            try self.asTxn().setReplayOpaque(sequence, payload);
        }

        fn batchGet(self: *Batch, key: []const u8) ![]const u8 {
            return try self.get(key);
        }

        fn batchPut(self: *Batch, key: []const u8, value: []const u8) !void {
            try self.put(key, value);
        }

        fn batchDelete(self: *Batch, key: []const u8) !void {
            try self.delete(key);
        }

        pub fn adapter(self: *Batch) Adapter {
            return Adapter.init(self);
        }
    };

    fn withWriteSerialization(store: backend_erased.Store) backend_erased.Store {
        var serialized = store;
        if (store.writeSerialization() == .gate) serialized.write_gate = store.writeSerialization().gate;
        return serialized;
    }

    pub fn open(alloc: Allocator, path: [*:0]const u8, opts: DocStoreOptions) !DocStore {
        var backend = try lsm_backend.BackendHandle.open(alloc, std.mem.span(path), .{
            .directory_key = opts.directory_key,
            .backend = .{
                .read_only = opts.read_only,
                .create_if_missing = opts.create_if_missing and !opts.read_only,
            },
            .wal_enabled = !opts.read_only,
        });
        errdefer backend.close();
        var runtime_store = try backend.backend.runtimeStore(alloc, .{});
        errdefer runtime_store.deinit();
        var opened: DocStore = .{
            .alloc = alloc,
            .runtime_store = withWriteSerialization(runtime_store),
            .row_heap_active = .init(try rowHeapPresent(runtime_store)),
            .owns_runtime_store = true,
            .owned_lsm_backend = backend,
            .replay_index_state = .init(replay_index_unknown),
            .next_replay_sequence_cached = .init(0),
        };
        if (!opts.read_only) try opened.upgradeLegacyReplayJournalAtOpen();
        return opened;
    }

    pub fn openRuntime(alloc: Allocator, store: anytype) !DocStore {
        var runtime_store = try initRuntimeStore(alloc, store);
        // A store handed over by value stays the caller's to release when the
        // open fails; only a wrapper made here is released here.
        errdefer if (runtime_store.owned and @TypeOf(store) != backend_erased.Store) runtime_store.store.deinit();
        var opened: DocStore = .{
            .alloc = alloc,
            .runtime_store = withWriteSerialization(runtime_store.store),
            .row_heap_active = .init(try rowHeapPresent(runtime_store.store)),
            .owns_runtime_store = runtime_store.owned,
            .owned_lsm_backend = null,
            .replay_index_state = .init(replay_index_unknown),
            .next_replay_sequence_cached = .init(0),
        };
        try opened.upgradeLegacyReplayJournalAtOpen();
        return opened;
    }

    /// Upgrades a journal the base revision initialized before this store
    /// serves anything: its next append, and every reader of
    /// `next_sequence`, expect the current layout. A read-only store cannot
    /// upgrade and is left as it is. An unknown format fails the open.
    fn upgradeLegacyReplayJournalAtOpen(self: *DocStore) !void {
        const keep_base_layout = !self.sharedReplayLane();
        const state = blk: {
            var probe = try self.beginProbeTxn();
            defer probe.abort();
            break :blk try replay_journal_format.state(&probe);
        };
        if (state == .absent or (state.isCurrent() and !keep_base_layout)) return;
        if (state.isCurrent()) {
            var read = try self.beginReadTxnWithBlockCacheAdmission(.transient);
            defer read.abort();
            if (!try replayCreditsNeedRepair(&read)) return;
        }
        var batch = self.beginWriteBatch() catch |err| switch (err) {
            error.ReadOnly => return,
            else => return err,
        };
        errdefer batch.abort();
        const txn = batch.asTxn();
        const write_state = try replay_journal_format.state(txn);
        if (write_state.isCurrent()) {
            if (!keep_base_layout or !try replayCreditsNeedRepair(txn)) {
                batch.abort();
                return;
            }
            if (write_state == .current and try replay_journal_format.baseWroteSince(txn)) {
                try upgradeLegacyReplayJournal(txn, keep_base_layout);
            } else {
                // Bootstrapping the witness or reconciling a retirement
                // changes accounting only. The remaining hint lanes retain
                // their existing coverage.
                const credits = try scanReplayJournalCredits(txn);
                if (write_state == .protected_credit) {
                    try installProtectedReplayCredit(txn, &credits.heads, credits.ledger, try replayCreditNextSequence(txn));
                } else {
                    try txn.put(&internal_keys.journal_credit_lane_heads_key, &credits.heads);
                    try storeCompatibleReplayCredit(txn, credits.ledger);
                }
            }
        } else {
            try upgradeLegacyReplayJournal(txn, keep_base_layout);
        }
        batch.commit() catch |err| switch (err) {
            error.ReadOnly => {
                batch.abort();
                return;
            },
            else => return err,
        };
    }

    /// Explicitly upgrade a non-Lite journal to the
    /// single-record credit encoding. Older binaries cannot write it.
    pub fn enableProtectedReplayCredit(self: *DocStore) !void {
        if (self.sharedReplayLane()) return error.Unsupported;
        {
            var probe = try self.beginProbeTxn();
            defer probe.abort();
            if (try replay_journal_format.state(&probe) == .protected_credit) return;
        }
        var batch = try self.beginWriteBatchWithOptions(.{ .block_cache_admission = .transient });
        errdefer batch.abort();
        const txn = batch.asTxn();
        switch (try replay_journal_format.state(txn)) {
            .absent => {
                const next = encodeReplayNextSequence(1);
                try txn.put(&internal_keys.replay_meta_init_key, "");
                try txn.put(&internal_keys.replay_meta_next_sequence_key, &next);
                try txn.put(&replay_journal_format.legacy_next_sequence_key, &next);
                var heads: ReplayCreditLaneHeads = @splat(0);
                for (0..replay_credit_lanes.len) |lane| {
                    std.mem.writeInt(u64, replayCreditLaneFloor(&heads, lane), 1, .little);
                }
                try installProtectedReplayCredit(txn, &heads, .{}, 1);
                try batch.commit();
                self.markReplayIndexAvailable();
                return;
            },
            .legacy => try upgradeLegacyReplayJournal(txn, true),
            .current => if (try replay_journal_format.baseWroteSince(txn)) try upgradeLegacyReplayJournal(txn, true),
            .protected_credit => {
                batch.abort();
                return;
            },
        }
        const credits: ReplayCreditScan = if (try replayCreditsNeedRepair(txn))
            try scanReplayJournalCredits(txn)
        else
            .{ .heads = (try storedReplayCreditLaneHeads(txn)).?, .ledger = try loadJournalCreditLedger(txn) };
        try installProtectedReplayCredit(txn, &credits.heads, credits.ledger, try replayCreditNextSequence(txn));
        try batch.commit();
    }

    pub fn close(self: *DocStore) void {
        self.drainReadersForClose(self.runtime_store.write_gate_io orelse payloadPolicyIo());
        self.source_certificates.deinit(self.alloc);
        if (self.owns_runtime_store) self.runtime_store.deinit();
        if (self.owned_lsm_backend) |*backend| backend.close();
        self.* = undefined;
    }

    fn backendCapabilities(self: *DocStore) backend_types.Capabilities {
        return self.runtime_store.capabilities();
    }

    /// See `backend_types.Capabilities.shared_replay_lane`.
    pub fn supportsVersionedProjection(self: *DocStore) bool {
        const caps = self.backendCapabilities();
        return caps.read_snapshots == .snapshot and caps.write_batches == .atomic;
    }

    pub fn sharedReplayLane(self: *DocStore) bool {
        return self.backendCapabilities().shared_replay_lane;
    }

    /// Preserve transaction coordination when this document facade wraps an
    /// existing runtime store, including stores whose callbacks hold a gate.
    pub fn writeSerialization(self: *const DocStore) backend_erased.WriteSerialization {
        return self.runtime_store.writeSerialization();
    }

    pub fn backendStore(self: *DocStore) BackendStore {
        return BackendStore.init(self);
    }

    pub fn sync(self: *DocStore, force: bool) !void {
        try self.ensurePortableImportOperational();
        try self.runtime_store.sync(force);
    }

    pub fn syncReplayState(self: *DocStore) !void {
        try self.ensurePortableImportOperational();
        try self.runtime_store.syncReplayState();
    }

    const PayloadMode = enum { logical, physical };
    const PayloadCursor = struct {
        mode: PayloadMode,
        physical: backend_erased.Cursor,
        session: ?*artifact_payload.Session,
        heap_reader: ?row_heap.Reader,
        forward_prefix: ?[]const u8,
        keys_only: bool = false,
        arena: std.heap.ArenaAllocator,

        pub fn close(self: *@This()) void {
            // Closing the physical cursor may drain the final snapshot
            // dependency. Finish using its allocator and payload source first.
            self.arena.deinit();
            if (self.session) |session| session.release();
            self.physical.close();
        }
        fn resolve(self: *@This(), entry: ?backend_erased.Entry, reverse: bool) !?backend_erased.Entry {
            _ = self.arena.reset(.retain_capacity);
            var current = entry;
            while (current) |value| {
                if (self.forward_prefix) |prefix| {
                    if (!std.mem.startsWith(u8, value.key, prefix)) return null;
                }
                if (row_heap.isPhysicalKey(value.key) or row_heap.isPhysicalMetadata(value.key)) {
                    current = if (reverse) try self.physical.prev() else try self.physical.next();
                    continue;
                }
                if (self.keys_only) return value;
                var body = value.value;
                if ((try row_heap.decode(value.key, body)) != null) {
                    const reader = self.heap_reader orelse return error.StorageReadTemporarilyUnavailable;
                    body = try row_heap.resolve(reader, value.key, body);
                }
                if (self.session) |session| return .{ .key = value.key, .value = try session.getAlloc(self.arena.allocator(), value.key, body) };
                if (self.mode == .logical and artifact_payload.isEmbeddingKey(value.key) and artifact_payload.isReference(body)) return error.VectorMigrationReadEpochChanged;
                return .{ .key = value.key, .value = body };
            }
            return null;
        }
        pub fn first(self: *@This()) !?backend_erased.Entry {
            return self.resolve(try self.physical.first(), false);
        }
        pub fn last(self: *@This()) !?backend_erased.Entry {
            return self.resolve(try self.physical.last(), true);
        }
        pub fn next(self: *@This()) !?backend_erased.Entry {
            return self.resolve(try self.physical.next(), false);
        }
        pub fn prev(self: *@This()) !?backend_erased.Entry {
            return self.resolve(try self.physical.prev(), true);
        }
        pub fn seekAtOrAfter(self: *@This(), key: []const u8) !?backend_erased.Entry {
            return self.resolve(try self.physical.seekAtOrAfter(key), false);
        }
        pub fn seekAtOrBefore(self: *@This(), key: []const u8) !?backend_erased.Entry {
            return self.resolve(try self.physical.seekAtOrBefore(key), true);
        }
        pub fn setUpperBound(self: *@This(), upper: ?[]const u8) void {
            self.physical.setUpperBound(upper);
        }
        pub fn boundPersistedRunBlockResidency(self: *@This()) void {
            self.physical.boundPersistedRunBlockResidency();
        }
        pub fn setKeysOnly(self: *@This()) void {
            self.keys_only = true;
            self.physical.setKeysOnly();
        }
    };

    fn wrapPayloadCursor(alloc: Allocator, mode: PayloadMode, physical: backend_erased.Cursor, session: ?*artifact_payload.Session, live: bool, heap_reader: ?row_heap.Reader, prefix: ?[]const u8) !backend_erased.Cursor {
        if (session == null and !live) return physical;
        if (session) |owner| owner.retain();
        errdefer if (session) |owner| owner.release();
        return try backend_erased.cursorFrom(alloc, PayloadCursor{
            .mode = mode,
            .physical = physical,
            .session = session,
            .heap_reader = heap_reader,
            .forward_prefix = prefix,
            .arena = std.heap.ArenaAllocator.init(alloc),
        });
    }
    fn requireRowHeapCatalogFence(key: []const u8, value: []const u8) !void {
        if (!std.mem.eql(u8, key, physical_table_catalog.key)) return;
        const facts = try physical_table_catalog.Catalog.decode(value);
        if (facts.row_heap_format != physical_table_catalog.maximum_row_heap_format) return error.RowHeapCatalogDowngrade;
    }
    fn rowHeapPresent(runtime: backend_erased.Store) !bool {
        var store = runtime;
        var read = try store.beginProbe();
        defer read.abort();
        const marker = read.get(row_heap.enabled_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (marker) |raw| if (!std.mem.eql(u8, raw, row_heap.magic)) return error.CorruptRowHeapCatalog;
        const raw_catalog = read.get(physical_table_catalog.key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        // Opaque low-level stores retain their old open contract. Interpret
        // table facts here only when they declare this physical extension;
        // ordinary schema/catalog validation remains the DB owner's boundary.
        if (marker == null) {
            const raw = raw_catalog orelse return false;
            if (raw.len < 8 or !std.mem.eql(u8, raw[0..4], "ATBL") or std.mem.readInt(u32, raw[4..8], .little) != 8) return false;
        }
        const required = if (raw_catalog) |raw| (try physical_table_catalog.Catalog.decode(raw)).row_heap_format else 0;
        if (marker != null and required == 0) return error.CorruptRowHeapCatalog;
        return required != 0;
    }

    fn releaseRowHeapProbe(self: *DocStore, epoch: u64) void {
        self.lockPayloadPolicy();
        defer self.unlockPayloadPolicy();
        self.row_heap_epochs.release(epoch);
    }

    pub const RowHeapCollection = struct { done: bool, waiting_for_readers: bool = false, rows: u32 = 0, bytes: u64 = 0 };

    /// Leader/primary maintenance callers supply their existing write fence.
    /// The callback-free collector changes physical records only. Its bounded
    /// key page and retirement removals share a transaction with the debt count.
    pub fn collectRowHeap(self: *DocStore, maximum_rows: u32) !RowHeapCollection {
        if (maximum_rows == 0 or maximum_rows > 2048) return error.InvalidArgument;
        if (!self.row_heap_collection_mutex.tryLock()) return .{ .done = false };
        defer self.row_heap_collection_mutex.unlock(payloadPolicyIo());
        if (!self.row_heap_active.load(.acquire)) return .{ .done = true };
        try self.ensurePortableImportOperational();
        var store = self.runtime_store;
        const observed = observation: {
            var probe = try store.beginProbe();
            defer probe.abort();
            break :observation .{ .clock = try row_heap.retirementClock(&probe), .bytes = try row_heap.retiredBytes(&probe) };
        };
        if (observed.bytes == 0) {
            self.row_heap_collection_pending.store(false, .release);
            self.lockPayloadPolicy();
            defer self.unlockPayloadPolicy();
            if (self.row_heap_epochs.collectible()) |fence| try self.row_heap_epochs.finish(fence);
            return .{ .done = true };
        }
        if (observed.clock == 0) return error.CorruptRowHeapCatalog;
        self.lockPayloadPolicy();
        self.row_heap_epochs.mark(observed.clock) catch |err| {
            self.unlockPayloadPolicy();
            return err;
        };
        const fence = self.row_heap_epochs.collectible();
        self.unlockPayloadPolicy();
        const committed_fence = fence orelse {
            // A retained probe may be long lived. Audit at the ordinary idle
            // cadence instead of hot-polling the reader's release.
            self.row_heap_collection_pending.store(false, .release);
            return .{ .done = false, .waiting_for_readers = true };
        };
        var arena: std.heap.ArenaAllocator = .init(self.alloc);
        defer arena.deinit();
        const a = arena.allocator();
        var writer = try store.beginWrite();
        var committed = false;
        defer if (!committed) writer.abort();
        var selected: std.ArrayList([]const u8) = .empty;
        var complete = false;
        {
            var cursor = try writer.openCursor();
            defer cursor.close();
            cursor.setKeysOnly();
            var current = try cursor.seekAtOrAfter(row_heap.retirement_prefix);
            while (current) |entry| {
                if (!std.mem.startsWith(u8, entry.key, row_heap.retirement_prefix)) break;
                if (entry.key.len != row_heap.retirement_key_len) return error.CorruptRowHeapCatalog;
                if (std.mem.readInt(u64, entry.key[row_heap.retirement_prefix.len..][0..8], .big) > committed_fence) break;
                if (selected.items.len == maximum_rows) break;
                try selected.append(a, try a.dupe(u8, entry.key));
                current = try cursor.next();
            }
            complete = if (current) |entry| !std.mem.startsWith(u8, entry.key, row_heap.retirement_prefix) or
                (entry.key.len == row_heap.retirement_key_len and std.mem.readInt(u64, entry.key[row_heap.retirement_prefix.len..][0..8], .big) > committed_fence) else true;
        }
        var bytes: u64 = 0;
        for (selected.items) |key| bytes += try row_heap.collectRetired(&writer, key, committed_fence);
        if (selected.items.len != 0) try writer.commit() else writer.abort();
        committed = true;
        if (complete) {
            self.lockPayloadPolicy();
            defer self.unlockPayloadPolicy();
            try self.row_heap_epochs.finish(committed_fence);
        }
        var done = false;
        if (complete) {
            var check = try store.beginProbe();
            defer check.abort();
            done = try row_heap.retiredBytes(&check) == 0;
        }
        self.row_heap_collection_pending.store(!done, .release);
        return .{ .done = done, .rows = @intCast(selected.items.len), .bytes = bytes };
    }

    fn lockPayloadPolicy(self: *DocStore) void {
        // This synchronous ABI has no borrowed task Io. Use the non-spawning
        // synchronization Io, as the backend's other synchronous gates do.
        // Admission can wait for the backend lock: spinning here starves its
        // holder under concurrent query hydration and CPU quotas.
        self.payload_policy_mutex.lockUncancelable(payloadPolicyIo());
    }

    fn payloadPolicyIo() std.Io {
        return if (builtin.os.tag == .freestanding) .failing else std.Io.Threaded.global_single_threaded.io();
    }

    fn unlockPayloadPolicy(self: *DocStore) void {
        self.payload_policy_mutex.unlock(payloadPolicyIo());
    }

    /// DB apply admission excludes writers. Reader admission holds this mutex
    /// until its primary view and source lease have both been captured.
    pub fn configurePayloadPolicy(self: *DocStore, store: ?artifact_payload.Store, capture_inline: bool, migration_allowance: ?u64) void {
        self.lockPayloadPolicy();
        defer self.unlockPayloadPolicy();
        self.payload_store = store;
        self.payload_capture_inline = capture_inline;
        self.payload_migration_allowance = migration_allowance;
    }

    fn createPayloadSession(self: *DocStore) !?*artifact_payload.Session {
        if (self.payload_recovery_required.load(.acquire)) return error.VectorMigrationRecoveryRequired;
        const store = self.payload_store orelse return null;
        const session = try artifact_payload.Session.create(self.alloc, store);
        session.capture_inline = self.payload_capture_inline;
        session.migration_allowance = self.payload_migration_allowance;
        return session;
    }

    fn createWritePayloadSession(self: *DocStore) !?*artifact_payload.Session {
        // A Lite writer slot may be held by a dense-index transaction whose
        // vector callback opens a primary probe. Do not hold the policy mutex
        // while waiting for that slot: probes need it to capture their own
        // payload session before the writer can finish.
        self.lockPayloadPolicy();
        defer self.unlockPayloadPolicy();
        return try self.createPayloadSession();
    }

    /// Capture a local physical root only after logical read admission.
    /// Its existing lifetime covers all descendants, even if the statement
    /// token expires while a fork or a cursor is still being drained.
    pub fn beginStatementRead(self: *DocStore, db: anytype, admission: backend_types.Namespace.BlockCacheAdmission) !Txn {
        if (db.core.store != self) return error.PreparedGenerationChanged;
        var txn = try self.beginReadTxnWithBlockCacheAdmission(admission);
        errdefer txn.abort();
        try txn.read.?.bindSnapshot(.capture(db));
        return txn;
    }

    pub fn beginReadTxn(self: *DocStore) !Txn {
        return try self.beginReadTxnWithBlockCacheAdmission(.retain);
    }

    /// Runtime namespaces authenticate persisted blocks before exposing values.
    pub fn valuesAreAuthenticated(_: *const DocStore) bool {
        return true;
    }

    pub fn beginReadTxnWithBlockCacheAdmission(
        self: *DocStore,
        admission: backend_types.Namespace.BlockCacheAdmission,
    ) !Txn {
        try self.acquirePortableImportReader();
        errdefer self.releasePortableImportReader();
        self.revalidateAdoptedState();
        var txn = try self.beginReadTxnUncheckedWithBlockCacheAdmission(admission);
        txn.portable_import_reader_owner = self;
        return txn;
    }

    fn beginReadTxnUnchecked(self: *DocStore) !Txn {
        return try self.beginReadTxnUncheckedWithBlockCacheAdmission(.retain);
    }

    fn beginReadTxnUncheckedWithBlockCacheAdmission(
        self: *DocStore,
        admission: backend_types.Namespace.BlockCacheAdmission,
    ) !Txn {
        self.lockPayloadPolicy();
        defer self.unlockPayloadPolicy();
        const payload_session = try self.createPayloadSession();
        errdefer if (payload_session) |session| session.release();
        return .{
            .payload_session = payload_session,
            .alloc = self.alloc,
            .read = try self.runtime_store.beginReadWithBlockCacheAdmission(admission),
        };
    }

    /// Each getManySorted call observes a single commit. A preliminary
    /// point probe may observe an earlier version, so include its key in
    /// the batch when the comparison must cover it too.
    pub fn beginAtomicBatchRead(self: *DocStore) !Txn {
        var txn = try self.beginProbeTxn();
        if (txn.probe) |probe| if (!probe.vtable.get_many_sorted_is_atomic) {
            txn.abort();
            return self.beginReadTxn();
        };
        return txn;
    }

    /// Read a sorted set of keys from one committed view without cloning the
    /// full mutable LSM state. The returned lease owns `values`; abort it after
    /// consuming them. Only this batch is snapshot-consistent: subsequent get
    /// calls on a live probe may see later commits. Backends without an atomic
    /// point-batch capability use their ordinary read snapshot instead.
    pub fn readManyConsistent(self: *DocStore, keys: []const []const u8, values: []?[]const u8) !Txn {
        var txn = try self.beginAtomicBatchRead();
        errdefer txn.abort();
        try txn.getManySorted(keys, values);
        return txn;
    }

    /// Open a current-tip probe transaction for hot single-writer point reads.
    ///
    /// This reads the live mutable view without cloning an LSM snapshot.
    pub fn beginProbeTxn(self: *DocStore) !Txn {
        return try self.beginProbeTxnWithBlockCacheAdmission(.retain);
    }

    pub fn beginProbeTxnWithBlockCacheAdmission(
        self: *DocStore,
        admission: backend_types.Namespace.BlockCacheAdmission,
    ) !Txn {
        try self.acquirePortableImportReader();
        errdefer self.releasePortableImportReader();
        self.revalidateAdoptedState();
        self.lockPayloadPolicy();
        defer self.unlockPayloadPolicy();
        const heap_epoch: ?u64 = if (self.row_heap_active.load(.acquire)) try self.row_heap_epochs.acquire() else null;
        errdefer if (heap_epoch) |epoch| self.row_heap_epochs.release(epoch);
        const payload_session = try self.createPayloadSession();
        errdefer if (payload_session) |session| session.release();
        var txn: Txn = .{
            .payload_session = payload_session,
            .row_heap_probe_epoch = heap_epoch,
            .alloc = self.alloc,
            .probe = try self.runtime_store.beginProbeWithBlockCacheAdmission(admission),
        };
        txn.portable_import_reader_owner = self;
        return txn;
    }

    /// Open a current-tip replay scan transaction for ordered replay walks.
    ///
    /// This follows append-only lanes without widening the point-probe API.
    pub fn beginCurrentScanTxn(self: *DocStore) !Txn {
        try self.acquirePortableImportReader();
        errdefer self.releasePortableImportReader();
        self.lockPayloadPolicy();
        defer self.unlockPayloadPolicy();
        const payload_session = try self.createPayloadSession();
        errdefer if (payload_session) |session| session.release();
        var txn: Txn = .{
            .payload_session = payload_session,
            .alloc = self.alloc,
            .current_scan = try self.runtime_store.beginCurrentScan(),
        };
        txn.portable_import_reader_owner = self;
        return txn;
    }

    /// Open one stable replay-lane generation. Runtime LSM implementations
    /// narrow the mutable snapshot to this lane; callers may retain the
    /// transaction and cursor while consuming several bounded replay chunks.
    pub fn beginReplayLaneScanTxn(self: *DocStore, kind_ordinal: u8, from_sequence: u64) !Txn {
        try self.acquirePortableImportReader();
        errdefer self.releasePortableImportReader();
        // Keep the replay-index observation and its lane scan on one side
        // of a primary replacement, including when the observation is cached.
        if (!(try self.hasReplayEntries())) return error.ReplayIndexUnavailable;
        self.lockPayloadPolicy();
        defer self.unlockPayloadPolicy();
        const payload_session = try self.createPayloadSession();
        errdefer if (payload_session) |session| session.release();
        var txn: Txn = .{
            .payload_session = payload_session,
            .alloc = self.alloc,
            .current_scan = try self.runtime_store.beginReplayLaneScan(kind_ordinal, from_sequence),
        };
        txn.portable_import_reader_owner = self;
        return txn;
    }

    pub const GraphEndpointCleanupPage = struct {
        guards: []const @import("graph_cleanup_contract.zig").Guard = &.{},
        alloc: Allocator,
        writes: []KVPair,
        replay_writes: []KVPair = &.{},
        deletes: []const []const u8,
        inspected: usize,
        bytes: usize,
        pub fn deinit(self: *@This()) void {
            for (self.guards) |guard| self.alloc.free(guard.endpoint);
            if (self.guards.len != 0) self.alloc.free(self.guards);
            for (self.writes) |row| {
                self.alloc.free(row.key);
                self.alloc.free(row.value);
            }
            for (self.replay_writes) |row| {
                self.alloc.free(row.key);
                self.alloc.free(row.value);
            }
            if (self.replay_writes.len != 0) self.alloc.free(self.replay_writes);
            for (self.deletes) |key| self.alloc.free(key);
            self.alloc.free(self.writes);
            self.alloc.free(self.deletes);
            self.* = undefined;
        }
    };

    pub fn graphIncomingDirectoryReady(self: *DocStore) !bool {
        var read = try self.beginReadTxn();
        defer read.abort();
        _ = read.get(internal_keys.graph_incoming_ready_key) catch |err| switch (err) {
            error.NotFound => return false,
            else => return err,
        };
        return true;
    }

    fn hasPrefixTxn(txn: *Txn, prefix: []const u8) !bool {
        var cursor = try txn.openPhysicalCursorAdapter();
        defer cursor.close();
        const row = (try cursor.seekAtOrAfter(prefix)) orelse return false;
        return std.mem.startsWith(u8, row.key, prefix);
    }

    pub fn hasGraphEndpointCleanup(self: *DocStore) !bool {
        var read = try self.beginReadTxn();
        defer read.abort();
        return try hasPrefixTxn(&read, internal_keys.graph_endpoint_cleanup_prefix) or try hasPrefixTxn(&read, internal_keys.graph_owner_replay_prefix);
    }

    /// Empty endpoint jobs do not change the graph and need not fence reads.
    /// This transactionally maintained summary avoids scanning the job queue on
    /// every traversal. Old queues without a summary remain conservatively fenced.
    pub fn graphEndpointCleanupBlocksReads(self: *DocStore) !bool {
        var read = try self.beginReadTxn();
        defer read.abort();
        if (try hasPrefixTxn(&read, internal_keys.graph_owner_replay_prefix)) return true;
        const count = read.get(internal_keys.graph_endpoint_cleanup_count_key) catch |err| switch (err) {
            error.NotFound => {
                var cursor = try read.openPhysicalCursorAdapter();
                defer cursor.close();
                const row = (try cursor.seekAtOrAfter(internal_keys.graph_endpoint_cleanup_prefix)) orelse return false;
                return std.mem.startsWith(u8, row.key, internal_keys.graph_endpoint_cleanup_prefix);
            },
            else => return err,
        };
        if (count.len != 8) return error.InvalidGraphSegment;
        return std.mem.readInt(u64, count[0..8], .little) != 0;
    }

    /// Borrowed transaction check keeps every insertion path, including bulk
    /// append, behind the same durable target fence. Facts have no directory
    /// entry and deliberately retain their independent document lifecycle.
    /// The local lifecycle directory contains only targets in this physical
    /// namespace. Explicit foreign tags never participate in local deletion.
    fn localGraphInlineTarget(txn: anytype, alloc: Allocator, artifact: []const u8, value: []const u8) !?[]const u8 {
        const target = internal_keys.graphInlineTargetComponent(artifact) orelse return null;
        const codec = @import("db/enrichment/artifact_codec.zig");
        if (std.mem.startsWith(u8, value, &codec.magic)) {
            const edge = try codec.decodeGraphEdgeBorrowed(value);
            var scratch = @import("../graph/metadata_tables.zig").Scratch.init(alloc, null);
            defer scratch.deinit();
            const source_table = try scratch.table(edge.metadata_json, "source_table");
            const target_table = try scratch.table(edge.metadata_json, "target_table");
            if (source_table != null or target_table != null) {
                const here = txn.get(internal_keys.graph_owning_table_key) catch |err| switch (err) {
                    error.NotFound => return null,
                    else => return err,
                };
                // Equal document keys in a foreign source table do not make
                // an independently owned fact into a source-owned inline edge.
                if (!@import("../graph/metadata_tables.zig").inlineEndpointsAreLocal(source_table, target_table, here)) return null;
            }
        }
        return target;
    }

    /// Recheck a planned endpoint deletion against the current routing value.
    /// A same-identity write may have moved the relationship to a foreign table.
    pub fn graphRelationshipLocallyOwned(txn: anytype, alloc: Allocator, artifact: []const u8) !bool {
        const value = txn.get(artifact) catch |err| switch (err) {
            error.NotFound => return false,
            else => return err,
        };
        return try localGraphInlineTarget(txn, alloc, artifact, value) != null;
    }

    fn maintainGraphIncoming(txn: anytype, alloc: Allocator, artifact: []const u8, value: []const u8, append: bool, incoming_checked: bool) !void {
        const physical_key = (try internal_keys.graphIncomingKeyAlloc(alloc, artifact)) orelse return;
        defer alloc.free(physical_key);
        const local_target = try localGraphInlineTarget(txn, alloc, artifact, value);
        if (local_target != null) {
            if (comptime @hasDecl(switch (@typeInfo(@TypeOf(txn))) {
                .pointer => |pointer| pointer.child,
                else => @TypeOf(txn),
            }, "appendPut")) {
                if (append) try txn.appendPut(physical_key, artifact) else try txn.put(physical_key, artifact);
            } else try txn.put(physical_key, artifact);
        } else {
            if (comptime @hasField(switch (@typeInfo(@TypeOf(txn))) {
                .pointer => |pointer| pointer.child,
                else => @TypeOf(txn),
            }, "unordered_bulk_append_puts")) {
                if (append and txn.unordered_bulk_append_puts) {
                    // The sorted bulk preflight proved that no prior local
                    // membership needs deleting before these fresh appends.
                    if (incoming_checked) return;
                    return error.Unsupported;
                }
            }
            txn.delete(physical_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
        }
    }

    fn updateGraphOwningTable(txn: anytype, key: []const u8, value: []const u8) !void {
        if (!std.mem.eql(u8, key, internal_keys.graph_owning_table_key)) return;
        const previous = txn.get(key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (previous) |name| if (std.mem.eql(u8, name, value)) return;
        try txn.put(internal_keys.graph_directory_reset_key, &.{0});
        for ([_][]const u8{ internal_keys.graph_incoming_ready_key, internal_keys.graph_incoming_cursor_key, internal_keys.graph_endpoint_cleanup_count_key }) |metadata_key| {
            txn.delete(metadata_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
        }
    }

    fn requireGraphEndpointWritable(txn: anytype, alloc: Allocator, artifact: []const u8, value: []const u8) !void {
        const target = (try localGraphInlineTarget(txn, alloc, artifact, value)) orelse return;
        const endpoint = try internal_keys.decodeBodyAlloc(alloc, target[0 .. target.len - 2]);
        defer alloc.free(endpoint);
        const key = try internal_keys.graphEndpointCleanupKeyAlloc(alloc, endpoint);
        defer alloc.free(key);
        _ = txn.get(key) catch |err| switch (err) {
            error.NotFound => return,
            else => return err,
        };
        return error.IntegrityTopologyBusy;
    }

    /// Planning reads only a bounded page. Applying the returned afterimages
    /// must be ordered with ordinary writes (DB apply lock / Raft). Successful
    /// retirements remove their own directory inputs atomically, so restarting
    /// at the prefix is both a durable cursor and an idempotent retry.
    pub fn prepareGraphEndpointCleanupPage(self: *DocStore, alloc: Allocator) !?GraphEndpointCleanupPage {
        const owner_only = blk: {
            var read = try self.beginReadTxn();
            defer read.abort();
            break :blk !try hasPrefixTxn(&read, internal_keys.graph_endpoint_cleanup_prefix) and try hasPrefixTxn(&read, internal_keys.graph_owner_replay_prefix);
        };
        // Owner revival needs only its own primary prefixes. An unrelated
        // incoming-directory upgrade must not delay its bounded input replay.
        if (owner_only) return self.prepareGraphOwnerReplayPage(alloc);
        if (!try self.backfillGraphIncomingDirectoryPage()) return .{ .alloc = alloc, .writes = try alloc.alloc(KVPair, 0), .deletes = try alloc.alloc([]const u8, 0), .inspected = 0, .bytes = 0 };
        var guards = std.ArrayListUnmanaged(@import("graph_cleanup_contract.zig").Guard).empty;
        errdefer {
            for (guards.items) |guard| alloc.free(guard.endpoint);
            guards.deinit(alloc);
        }
        var writes = std.ArrayListUnmanaged(KVPair).empty;
        var deletes = std.ArrayListUnmanaged([]const u8).empty;
        errdefer {
            for (writes.items) |row| {
                alloc.free(row.key);
                alloc.free(row.value);
            }
            for (deletes.items) |key| alloc.free(key);
            writes.deinit(alloc);
            deletes.deinit(alloc);
        }
        var inspected: usize = 0;
        var bytes: usize = 0;
        {
            var read = try self.beginReadTxn();
            defer read.abort();
            var jobs = try read.openPhysicalCursorAdapter();
            defer jobs.close();
            var incoming = try read.openPhysicalCursorAdapter();
            defer incoming.close();
            var job_row = try jobs.seekAtOrAfter(internal_keys.graph_endpoint_cleanup_prefix);
            if (job_row == null or !std.mem.startsWith(u8, job_row.?.key, internal_keys.graph_endpoint_cleanup_prefix)) return self.prepareGraphOwnerReplayPage(alloc);
            while (job_row) |job| {
                if (!std.mem.startsWith(u8, job.key, internal_keys.graph_endpoint_cleanup_prefix)) break;
                if (inspected + deletes.items.len >= 256) break;
                const incarnation = try @import("graph_cleanup_contract.zig").decode(job.key, job.value);
                const expected_job = try internal_keys.graphEndpointCleanupKeyAlloc(alloc, incarnation.endpoint);
                defer alloc.free(expected_job);
                if (!std.mem.eql(u8, expected_job, job.key)) return error.InvalidGraphSegment;
                const job_key = try alloc.dupe(u8, job.key);
                defer alloc.free(job_key);
                const guard_bytes = @sizeOf(@import("graph_cleanup_contract.zig").Guard) +| incarnation.endpoint.len;
                if (inspected + deletes.items.len > 0 and bytes +| guard_bytes > 256 * 1024) break;
                bytes +|= guard_bytes;
                const owned_endpoint = try alloc.dupe(u8, incarnation.endpoint);
                guards.append(alloc, .{ .endpoint = owned_endpoint, .generation = incarnation.generation }) catch |err| {
                    alloc.free(owned_endpoint);
                    return err;
                };
                const prefix = try internal_keys.graphIncomingPrefixAlloc(alloc, incarnation.endpoint);
                defer alloc.free(prefix);
                var row = try incoming.seekAtOrAfter(prefix);
                while (row) |entry| {
                    if (!std.mem.startsWith(u8, entry.key, prefix)) break;
                    if (inspected + deletes.items.len >= 256 or (inspected + deletes.items.len > 0 and bytes +| entry.key.len +| entry.value.len > 256 * 1024)) break;
                    const expected_entry = (try internal_keys.graphIncomingKeyAlloc(alloc, entry.value)) orelse return error.InvalidGraphSegment;
                    defer alloc.free(expected_entry);
                    if (!std.mem.eql(u8, expected_entry, entry.key)) return error.InvalidGraphSegment;
                    const retired = try internal_keys.graphRetirementKeyAlloc(alloc, entry.value);
                    const encoded = if (incarnation.generation != 0) @import("graph_cleanup_contract.zig").retirementValue(incarnation.generation) else undefined;
                    const value = alloc.dupe(u8, if (incarnation.generation != 0) &encoded else "1") catch |err| {
                        alloc.free(retired);
                        return err;
                    };
                    writes.append(alloc, .{ .key = retired, .value = value }) catch |err| {
                        alloc.free(retired);
                        alloc.free(value);
                        return err;
                    };
                    inspected += 1;
                    bytes +|= entry.key.len +| entry.value.len;
                    row = try incoming.next();
                }
                if (row != null and std.mem.startsWith(u8, row.?.key, prefix)) break;
                if (inspected + deletes.items.len >= 256 or (inspected + deletes.items.len > 0 and bytes +| job_key.len > 256 * 1024)) break;
                const owned_job = try alloc.dupe(u8, job_key);
                deletes.append(alloc, owned_job) catch |err| {
                    alloc.free(owned_job);
                    return err;
                };
                bytes +|= job_key.len;
                job_row = try jobs.next();
            }
        }
        const owned_writes = try writes.toOwnedSlice(alloc);
        errdefer {
            for (owned_writes) |row| {
                alloc.free(row.key);
                alloc.free(row.value);
            }
            alloc.free(owned_writes);
        }
        const owned_guards = try guards.toOwnedSlice(alloc);
        errdefer {
            for (owned_guards) |guard| alloc.free(guard.endpoint);
            alloc.free(owned_guards);
        }
        return .{ .guards = owned_guards, .alloc = alloc, .writes = owned_writes, .deletes = try deletes.toOwnedSlice(alloc), .inspected = inspected, .bytes = bytes };
    }

    /// Exact maintenance query: explicitly completes directory migration.
    /// Write admission must use mayHaveGraphRetirements instead.
    /// Owner revival uses the same replicated maintenance lane as endpoint
    /// cleanup. Each page owns at most 255 records plus its checkpoint and
    /// releases its source snapshot before publication.
    fn prepareGraphOwnerReplayPage(self: *DocStore, alloc: Allocator) !?GraphEndpointCleanupPage {
        const contract = @import("graph_cleanup_contract.zig");
        var read = try self.beginReadTxn();
        defer read.abort();
        var jobs = try read.openPhysicalCursorAdapter();
        defer jobs.close();
        const row = (try jobs.seekAtOrAfter(internal_keys.graph_owner_replay_prefix)) orelse return null;
        if (!internal_keys.isGraphOwnerReplayJobKey(row.key)) return null;
        const job = try contract.decodeOwnerJob(row.key, row.value);
        var page: GraphEndpointCleanupPage = .{ .alloc = alloc, .writes = try alloc.alloc(KVPair, 0), .deletes = try alloc.alloc([]const u8, 0), .inspected = 0, .bytes = row.key.len + @sizeOf(contract.Guard) + job.owner.len };
        errdefer page.deinit();
        page.guards = blk: {
            const owner = try alloc.dupe(u8, job.owner);
            errdefer alloc.free(owner);
            const guards = try alloc.alloc(contract.Guard, 1);
            guards[0] = .{ .endpoint = owner, .generation = job.generation, .kind = .owner_replay, .checkpoint_digest = contract.checkpointDigest(row.value) };
            break :blk guards;
        };
        var deletes = std.ArrayListUnmanaged([]const u8).empty;
        defer deletes.deinit(alloc);
        errdefer for (deletes.items) |key| alloc.free(key);
        var replay = std.ArrayListUnmanaged(KVPair).empty;
        defer replay.deinit(alloc);
        errdefer for (replay.items) |entry| {
            alloc.free(entry.key);
            alloc.free(entry.value);
        };
        const prefix = switch (job.phase) {
            .retirements => try internal_keys.graphRetirementPrefixAlloc(alloc, job.owner),
            .inputs => try internal_keys.artifactTypePrefixAlloc(alloc, job.owner, "asset"),
            .chunks => try internal_keys.artifactTypePrefixAlloc(alloc, job.owner, "chunk"),
            .resolutions => try internal_keys.artifactTypePrefixAlloc(alloc, job.owner, "resolution"),
        };
        defer alloc.free(prefix);
        if (job.cursor.len != 0 and !std.mem.startsWith(u8, job.cursor, prefix)) return error.InvalidGraphSegment;
        const start = if (job.cursor.len == 0) try alloc.dupe(u8, prefix) else try std.mem.concat(alloc, u8, &.{ job.cursor, &.{0} });
        defer alloc.free(start);
        var inputs = try read.openPhysicalCursorAdapter();
        defer inputs.close();
        var input = try inputs.seekAtOrAfter(start);
        var last: ?[]u8 = null;
        defer if (last) |key| alloc.free(key);
        while (input) |entry| {
            if (!std.mem.startsWith(u8, entry.key, prefix)) break;
            const value = if (job.phase != .retirements and contract.isReplayInput(entry.key)) try read.get(entry.key) else entry.value;
            const cost = entry.key.len +| (if (job.phase != .retirements and contract.isReplayInput(entry.key)) value.len else 0);
            if (page.inspected != 0 and (page.inspected >= 255 or page.bytes +| cost +| 21 +| job.owner.len +| entry.key.len > 256 * 1024)) break;
            if (job.phase == .retirements) {
                if (internal_keys.isGraphRetirementKey(entry.key) and try contract.retirementGeneration(value) < job.generation) {
                    const key = try alloc.dupe(u8, entry.key);
                    deletes.append(alloc, key) catch |err| {
                        alloc.free(key);
                        return err;
                    };
                }
            } else if (contract.isReplayInput(entry.key)) {
                try replay.ensureUnusedCapacity(alloc, 1);
                const key = try alloc.dupe(u8, entry.key);
                errdefer alloc.free(key);
                replay.appendAssumeCapacity(.{ .key = key, .value = try alloc.dupe(u8, value) });
            }
            const next_cursor = try alloc.dupe(u8, entry.key);
            if (last) |key| alloc.free(key);
            last = next_cursor;
            page.inspected += 1;
            page.bytes +|= cost;
            input = try inputs.next();
        }
        const complete = input == null or !std.mem.startsWith(u8, input.?.key, prefix);
        if (complete and job.phase == .resolutions) {
            const key = try alloc.dupe(u8, row.key);
            deletes.append(alloc, key) catch |err| {
                alloc.free(key);
                return err;
            };
        } else {
            try replay.ensureUnusedCapacity(alloc, 1);
            const key = try alloc.dupe(u8, row.key);
            errdefer alloc.free(key);
            const value = try contract.encodeOwnerJobAlloc(alloc, .{ .owner = job.owner, .generation = job.generation, .phase = if (complete) switch (job.phase) {
                .retirements => .inputs,
                .inputs => .chunks,
                .chunks => .resolutions,
                .resolutions => unreachable,
            } else job.phase, .cursor = if (complete) "" else last.? });
            replay.appendAssumeCapacity(.{ .key = key, .value = value });
            page.bytes +|= value.len;
        }
        alloc.free(page.deletes);
        page.deletes = try deletes.toOwnedSlice(alloc);
        page.replay_writes = try replay.toOwnedSlice(alloc);
        return page;
    }

    pub fn hasGraphRetirements(self: *DocStore) !bool {
        try self.ensureGraphIncomingDirectory();
        return self.mayHaveGraphRetirements();
    }

    /// Constant-time conservative admission hint. An incomplete directory
    /// returns true: callers check the authoritative owner/relationship prefix
    /// they need, rather than migrating unrelated primary rows on a write.
    /// Explicit migration/maintenance owns directory progress.
    pub fn mayHaveGraphRetirements(self: *DocStore) !bool {
        var txn = try self.beginReadTxn();
        defer txn.abort();
        var maybe: ?bool = null;
        return graphRetirementsPresentCached(&txn, &maybe);
    }

    pub fn graphRelationshipRetired(self: *DocStore, key: []const u8) !bool {
        var txn = try self.beginReadTxn();
        defer txn.abort();
        return graphRelationshipRetiredInTxn(&txn, self.alloc, key);
    }

    /// Physical range rewrites bypass per-key directory maintenance. Reset
    /// local derived state in bounded, restartable pages before rebuilding it.
    pub fn invalidateGraphDirectories(self: *DocStore) !void {
        var txn = try self.beginWriteTxn();
        errdefer txn.abort();
        // A new physical rewrite restarts clearing even if a previous rebuild
        // was interrupted: its checkpoint described a different primary range.
        try txn.put(internal_keys.graph_directory_reset_key, &.{0});
        for ([_][]const u8{ internal_keys.graph_incoming_ready_key, internal_keys.graph_incoming_cursor_key, internal_keys.graph_endpoint_cleanup_count_key }) |key| {
            txn.delete(key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
        }
        try txn.commit();
    }

    pub fn rebuildGraphDirectories(self: *DocStore) !void {
        try self.invalidateGraphDirectories();
        try self.ensureGraphIncomingDirectory();
    }

    /// A durable page checkpoint limits temporary memory and writer occupancy.
    /// Ordinary writes maintain the directory throughout migration, including
    /// artifacts inserted behind the checkpoint. Read and publication share
    /// each page's writer transaction, so deletes cannot race the backfill.
    pub fn backfillGraphIncomingDirectoryPage(self: *DocStore) !bool {
        var txn = try self.beginWriteTxn();
        errdefer txn.abort();
        // Upgrade key-only directories before granting v3 cleanup admission.
        if (txn.get(internal_keys.graph_incoming_legacy_ready_key)) |_| {
            try txn.put(internal_keys.graph_directory_reset_key, &.{0});
            try txn.delete(internal_keys.graph_incoming_legacy_ready_key);
        } else |err| if (err != error.NotFound) return err;
        const reset = txn.get(internal_keys.graph_directory_reset_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (reset) |phase| {
            if (phase.len != 1 or phase[0] > 2) return error.InvalidGraphRetirement;
            if (phase[0] < 2) {
                const current = phase[0];
                const prefix = if (current == 0) internal_keys.graph_incoming_prefix else internal_keys.graph_retirement_ref_prefix;
                var arena = std.heap.ArenaAllocator.init(self.alloc);
                defer arena.deinit();
                const alloc = arena.allocator();
                var keys = std.ArrayListUnmanaged([]const u8).empty;
                var bytes: usize = 0;
                var done = false;
                {
                    var cursor = try txn.openPhysicalCursorAdapter();
                    defer cursor.close();
                    var entry = try cursor.seekAtOrAfter(prefix);
                    while (entry) |row| {
                        if (!std.mem.startsWith(u8, row.key, prefix)) break;
                        try keys.append(alloc, try alloc.dupe(u8, row.key));
                        bytes +|= row.key.len;
                        entry = try cursor.next();
                        if (keys.items.len >= 256 or bytes >= 256 * 1024) break;
                    }
                    done = if (entry) |row| !std.mem.startsWith(u8, row.key, prefix) else true;
                }
                for (keys.items) |key| try txn.delete(key);
                if (done) {
                    try txn.put(internal_keys.graph_directory_reset_key, &.{current + 1});
                    if (current == 1) try txn.put(internal_keys.graph_retirement_count_key, &(@as([8]u8, @splat(0))));
                }
                try txn.commit();
                return false;
            }
        }
        if (txn.get(internal_keys.graph_incoming_ready_key)) |_| {
            txn.abort();
            return true;
        } else |err| if (err != error.NotFound) return err;
        var arena = std.heap.ArenaAllocator.init(self.alloc);
        defer arena.deinit();
        const alloc = arena.allocator();
        const checkpoint = txn.get(internal_keys.graph_incoming_cursor_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        const start = if (checkpoint) |key| try std.mem.concat(alloc, u8, &.{ key, &.{0} }) else &.{internal_keys.user_namespace};
        var entries = std.ArrayListUnmanaged(KVPair).empty;
        var last: ?[]const u8 = null;
        var done = false;
        var copied_bytes: usize = 0;
        {
            var cursor = try txn.openPhysicalCursorAdapter();
            defer cursor.close();
            cursor.setUpperBound(&.{internal_keys.user_namespace + 1});
            var entry = try cursor.seekAtOrAfter(start);
            var scanned: usize = 0;
            while (entry) |item| {
                last = try alloc.dupe(u8, item.key);
                copied_bytes +|= item.key.len;
                // Resolve external payloads through the transaction; routing
                // metadata is borrowed and never copied just to classify it.
                const graph_value = if (internal_keys.graphInlineTargetComponent(item.key) != null) try txn.get(item.key) else "";
                copied_bytes +|= graph_value.len;
                if (try localGraphInlineTarget(&txn, alloc, item.key, graph_value) != null) {
                    const key = (try internal_keys.graphIncomingKeyAlloc(alloc, item.key)).?;
                    const value = try alloc.dupe(u8, item.key);
                    try entries.append(alloc, .{ .key = key, .value = value });
                    copied_bytes +|= key.len +| value.len;
                }
                if (internal_keys.isGraphRetirementKey(item.key)) {
                    _ = try @import("graph_cleanup_contract.zig").retirementGeneration(item.value);
                    // Reusing marker puts makes restart and concurrent insert
                    // accounting idempotent through the reference directory.
                    try entries.append(alloc, .{ .key = last.?, .value = try alloc.dupe(u8, item.value) });
                }
                scanned += 1;
                entry = try cursor.next();
                // At most one oversized key is admitted in a page.
                if (scanned >= 256 or copied_bytes >= 256 * 1024) break;
            }
            done = entry == null;
        }
        for (entries.items) |item| try txn.put(item.key, item.value);
        if (done) {
            // Publish an explicit zero too: no marker has ever written a count.
            const count = try graphRetirementCount(&txn);
            var bytes: [8]u8 = undefined;
            std.mem.writeInt(u64, &bytes, count, .little);
            try txn.put(internal_keys.graph_retirement_count_key, &bytes);
            try txn.put(internal_keys.graph_incoming_ready_key, "1");
            txn.delete(internal_keys.graph_directory_reset_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
            txn.delete(internal_keys.graph_incoming_cursor_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
        } else try txn.put(internal_keys.graph_incoming_cursor_key, last.?);
        try txn.commit();
        return done;
    }

    pub fn ensureGraphIncomingDirectory(self: *DocStore) !void {
        const ready = self.get(self.alloc, internal_keys.graph_incoming_ready_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (ready) |value| {
            self.alloc.free(value);
            return;
        }
        while (!try self.backfillGraphIncomingDirectoryPage()) {}
    }

    fn initializeEmptyGraphIncomingDirectory(txn: anytype) anyerror!void {
        if (txn.get(internal_keys.graph_directory_reset_key)) |_| return else |err| if (err != error.NotFound) return err;
        if (txn.get(internal_keys.graph_incoming_ready_key)) |_| return else |err| if (err != error.NotFound) return err;
        if (txn.get(internal_keys.graph_incoming_cursor_key)) |_| return else |err| if (err != error.NotFound) return err;
        const empty = blk: {
            var cursor = try txn.openCursor();
            defer cursor.close();
            cursor.setUpperBound(&.{internal_keys.user_namespace + 1});
            break :blk try cursor.seekAtOrAfter(&.{internal_keys.user_namespace}) == null;
        };
        if (empty) {
            try txn.put(internal_keys.graph_retirement_count_key, &(@as([8]u8, @splat(0))));
            try txn.put(internal_keys.graph_incoming_ready_key, "1");
        }
    }

    pub fn beginWriteTxn(self: *DocStore) !Txn {
        return (try self.openWriteTxn(true)).?;
    }

    pub fn tryBeginWriteTxn(self: *DocStore) !?Txn {
        return self.openWriteTxn(false);
    }

    fn openWriteTxn(self: *DocStore, comptime wait_for_gate: bool) !?Txn {
        self.revalidateAdoptedState();
        try self.ensurePortableImportOperational();
        const payload_session = try self.createWritePayloadSession();
        errdefer if (payload_session) |session| session.release();
        return .{
            .payload_session = payload_session,
            .alloc = self.alloc,
            .columnar_owner = self,
            .write = if (wait_for_gate) try self.runtime_store.beginWrite() else try self.runtime_store.tryBeginWrite() orelse {
                if (payload_session) |session| session.release();
                return null;
            },
        };
    }

    pub fn beginWriteBatch(self: *DocStore) !Batch {
        return try self.beginWriteBatchWithOptions(.{});
    }

    pub fn beginWriteBatchWithOptions(self: *DocStore, options: backend_types.BatchOptions) !Batch {
        self.revalidateAdoptedState();
        try self.ensurePortableImportOperational();
        const payload_session = try self.createWritePayloadSession();
        errdefer if (payload_session) |session| session.release();
        return .{
            .payload_session = payload_session,
            .alloc = self.alloc,
            .columnar_owner = self,
            .history = .{ .capture_rows = options.capture_committed_rows },
            .runtime = try self.runtime_store.beginBatchWithOptions(options),
            .unordered_bulk_append_puts = options.mode == .bulk_ingest and self.runtime_store.capabilities().unordered_bulk_append_puts,
        };
    }

    pub fn beginBulkIngestSession(self: *DocStore) !void {
        try self.ensurePortableImportOperational();
        self.source_certificates.beginReplacement();
        errdefer self.source_certificates.end();
        try self.runtime_store.beginBulkIngestSession();
        _ = self.source_bulk_fences.fetchAdd(1, .monotonic);
    }

    pub fn finishBulkIngestSessionWithOptions(self: *DocStore, options: backend_types.BulkIngestFinishOptions) !void {
        try self.ensurePortableImportOperational();
        self.source_certificates.beginReplacement();
        defer self.source_certificates.end();
        try self.runtime_store.finishBulkIngestSessionWithOptions(options);
        self.releaseSourceBulkFence();
    }

    pub fn flushBufferedWritesWithOptions(self: *DocStore, options: backend_types.BulkIngestFinishOptions) !void {
        try self.ensurePortableImportOperational();
        self.source_certificates.beginReplacement();
        defer self.source_certificates.end();
        try self.runtime_store.flushBufferedWritesWithOptions(options);
    }

    pub fn abortBulkIngestSession(self: *DocStore) void {
        self.runtime_store.abortBulkIngestSession();
        self.releaseSourceBulkFence();
    }

    fn releaseSourceBulkFence(self: *DocStore) void {
        // Backends allow nested/concurrent bulk sessions. Retire exactly one
        // admission fence per completed or aborted session.
        var remaining = self.source_bulk_fences.load(.monotonic);
        while (remaining > 0) {
            if (self.source_bulk_fences.cmpxchgWeak(remaining, remaining - 1, .monotonic, .monotonic)) |actual| {
                remaining = actual;
            } else {
                self.source_certificates.end();
                return;
            }
        }
    }

    fn ensurePortableImportOperational(self: *const DocStore) !void {
        if (self.portable_import_recovery_required.load(.acquire)) {
            return error.PortableImportRecoveryRequired;
        }
    }

    fn acquirePortableImportReader(self: *DocStore) !void {
        try self.ensurePortableImportOperational();
        var state = self.portable_import_reader_state.load(.acquire);
        while (true) {
            if (state & portable_import_publication_bit != 0) return error.PortableImportPublicationInProgress;
            if (state == portable_import_reader_count_mask) return error.PortableImportReaderLimitReached;
            state = self.portable_import_reader_state.cmpxchgWeak(state, state + 1, .acquire, .monotonic) orelse break;
        }
        if (self.portable_import_recovery_required.load(.acquire)) {
            self.releasePortableImportReader();
            return error.PortableImportRecoveryRequired;
        }
    }

    fn releasePortableImportReader(self: *DocStore) void {
        const previous = self.portable_import_reader_state.fetchSub(1, .release);
        std.debug.assert(previous & portable_import_reader_count_mask > 0);
    }

    /// Enter the short reader-visible publication fence. DB's exclusive apply
    /// lock serializes publishers and ordinary writers; this atomic closes the
    /// remaining lock-free read path without penalizing reads with a mutex.
    pub fn beginPortableImportPublication(self: *DocStore, io: std.Io) !void {
        try self.ensurePortableImportOperational();
        var state = self.portable_import_reader_state.load(.acquire);
        while (true) {
            if (state & portable_import_publication_bit != 0) return error.PortableImportPublicationInProgress;
            state = self.portable_import_reader_state.cmpxchgWeak(
                state,
                state | portable_import_publication_bit,
                .acq_rel,
                .acquire,
            ) orelse break;
        }
        self.source_certificates.beginReplacement();
        self.waitForReaders(io);
    }

    /// The owner has stopped writers and publishers. Reuse the publication
    /// fence permanently, including on a failed import that requires recovery.
    /// DB teardown calls this with its executor before destroying indexes;
    /// close also covers standalone stores and is idempotent at this fence.
    pub fn drainReadersForClose(self: *DocStore, io: std.Io) void {
        _ = self.portable_import_reader_state.fetchOr(portable_import_publication_bit, .acq_rel);
        self.waitForReaders(io);
    }

    fn waitForReaders(self: *DocStore, io: std.Io) void {
        if (self.portable_import_reader_state.load(.acquire) & portable_import_reader_count_mask == 0) return;
        // Cancellation must not turn our only scheduler's yield into an
        // immediate error loop with the last reader still queued behind it.
        const protection = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(protection);
        while (self.portable_import_reader_state.load(.acquire) & portable_import_reader_count_mask != 0) {
            io.sleep(.fromMicroseconds(100), .awake) catch std.atomic.spinLoopHint();
        }
    }

    pub fn finishPortableImportPublication(self: *DocStore) void {
        self.source_certificates.end();
        self.retained_effects_cache.store(0, .release);
        self.committed_history_cache.store(0, .release);
        std.debug.assert(self.portable_import_reader_state.load(.monotonic) == portable_import_publication_bit);
        self.portable_import_reader_state.store(0, .release);
    }

    pub fn portableImportPublicationInProgress(self: *const DocStore) bool {
        return self.portable_import_reader_state.load(.acquire) & portable_import_publication_bit != 0;
    }

    pub fn requirePortableImportRecovery(self: *DocStore) void {
        self.portable_import_recovery_required.store(true, .release);
    }

    pub fn portableImportRecoveryRequired(self: *const DocStore) bool {
        return self.portable_import_recovery_required.load(.acquire);
    }

    pub fn put(self: *DocStore, key: []const u8, value: []const u8) !void {
        var txn = try self.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(key, value);
        try txn.commit();
    }

    /// Get a value by key. Caller owns the returned slice.
    pub fn get(self: *DocStore, alloc: Allocator, key: []const u8) ![]u8 {
        // A one-key lookup has no multi-operation snapshot to preserve, and
        // the result is copied before this function returns. Use the live
        // point-probe contract so the runtime LSM does not clone its complete
        // mutable generation for every metadata/artifact lookup.
        var txn = try self.beginProbeTxn();
        defer txn.abort();
        const val = txn.get(key) catch |err| switch (err) {
            error.NotFound => return error.NotFound,
            else => return err,
        };
        return try alloc.dupe(u8, val);
    }

    /// Privileged point read paired with scanPortableImportRollbackWithContext.
    /// It keeps recovery-required fencing intact while allowing the publisher
    /// to consult its durable rollback marker and bounded baseline journal.
    pub fn getPortableImportRollback(self: *DocStore, alloc: Allocator, key: []const u8) ![]u8 {
        try self.ensurePortableImportOperational();
        var txn = try self.beginReadTxnUnchecked();
        defer txn.abort();
        const val = txn.get(key) catch |err| switch (err) {
            error.NotFound => return error.NotFound,
            else => return err,
        };
        return try alloc.dupe(u8, val);
    }

    pub fn delete(self: *DocStore, key: []const u8) !void {
        var txn = try self.beginWriteTxn();
        errdefer txn.abort();
        try txn.delete(key);
        try txn.commit();
    }

    /// Inspect committed artifact metadata without fetching external vectors.
    pub fn getArtifactMetadata(self: *DocStore, key: []const u8) !artifact_payload.Metadata {
        var txn = try self.beginProbeTxn();
        defer txn.abort();
        return try txn.getArtifactMetadata(key);
    }

    /// Atomic batch: apply all writes and deletes in a single transaction.
    pub fn putBatch(self: *DocStore, writes: []const KVPair, deletes: []const []const u8) !void {
        try self.putBatchWithReplay(null, writes, deletes, null);
    }

    pub const GraphReclamationAuthority = ?struct {
        publication: @import("db/artifact_publication.zig").Authority,
        withdrawal: @import("db/artifact_inventory.zig").GraphWithdrawal,
    };

    fn graphReclamationAuthority(txn: anytype, alloc: Allocator, name: []const u8, tombstone: []const u8) !GraphReclamationAuthority {
        const source = (try @import("source_authority.zig").load(txn)) orelse return null;
        if (source.kind != .raft) return null;
        const active = (try @import("db/artifact_publication.zig").authority(txn)) orelse return null;
        if (!std.meta.eql(source.namespace, active.namespace)) return error.IndexArtifactCleanupPending;
        const generation = try internal_keys.indexArtifactCleanupCoverageGeneration(tombstone);
        return .{
            .publication = active,
            .withdrawal = try @import("db/artifact_inventory.zig").requireRetiredGraph(alloc, txn, active, name, generation),
        };
    }

    pub fn graphReclamationAuthorityBeforeScan(self: *DocStore, name: []const u8, tombstone: []const u8) !GraphReclamationAuthority {
        var txn = try self.beginReadTxn();
        defer txn.abort();
        return graphReclamationAuthority(&txn, self.alloc, name, tombstone);
    }

    /// Reclaim one bounded page under the existing retired index reservation.
    /// Compare its cursor and the catalog in the writer that commits the
    /// deletions, so a delayed page cannot affect a replacement generation.
    pub fn reclaimGraphIndexPage(
        self: *DocStore,
        tombstone: []const u8,
        expected: []const u8,
        authority_before_scan: GraphReclamationAuthority,
        next: []const u8,
        deletes: []const []const u8,
    ) !void {
        const name = try internal_keys.indexArtifactCleanupNameAlloc(self.alloc, tombstone);
        defer self.alloc.free(name);
        var batch = try self.beginWriteBatchWithOptions(.{});
        errdefer batch.abort();
        const current = batch.get(tombstone) catch |err| switch (err) {
            error.NotFound => return error.IndexArtifactCleanupPending,
            else => return err,
        };
        if (!std.mem.eql(u8, current, expected)) return error.IndexArtifactCleanupPending;
        const current_authority = try graphReclamationAuthority(&batch, self.alloc, name, tombstone);
        if (!std.meta.eql(authority_before_scan, current_authority)) return error.IndexArtifactCleanupPending;
        if (current_authority != null) batch.artifact_inputs.retired_graph_index = name;
        for (deletes) |key| {
            if (!internal_keys.matchesGraphArtifactIndexName(key, name)) return error.InvalidInternalUserKey;
            batch.delete(key) catch |err| if (err != error.NotFound) return err;
        }
        try batch.put(tombstone, next);
        try batch.commit();
    }

    pub const ReplayAppend = struct {
        sequence: u64,
        payload: []const u8,
    };

    pub const KeyPromotion = struct {
        source_key: []const u8,
        destination_key: []const u8,
    };

    /// Builds one value from the same write transaction used for key
    /// promotions. This lets callers serialize promotion source values while
    /// they are still borrowed and commit the derived write atomically.
    pub const TransactionalWriteBuilder = struct {
        ptr: *anyopaque,
        key: []const u8,
        build: *const fn (ptr: *anyopaque, alloc: Allocator, txn: *Batch.BatchTxn) anyerror![]u8,
    };

    /// Read-only predicate evaluated inside the exact write transaction that
    /// performs promotions and replay publication.
    pub const TransactionalGuard = struct {
        ptr: *anyopaque,
        validate: *const fn (ptr: *anyopaque, alloc: Allocator, txn: *Batch.BatchTxn) anyerror!void,
        validate_at_commit: ?*const fn (ptr: *anyopaque, alloc: Allocator, txn: *Batch.BatchTxn) anyerror!void = null,
    };

    /// A foreign rewrite may replace a previously local relationship. Detect
    /// those memberships with one sorted read before entering the append arena;
    /// fresh foreign bulk rows then avoid per-edge drains or a whole-batch fallback.
    fn graphBulkIncomingNeedsDelete(alloc: Allocator, txn: Batch.BatchTxn, writes: []const KVPair) !bool {
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const scratch = arena.allocator();
        var keys = std.ArrayListUnmanaged([]const u8).empty;
        for (writes) |write| {
            if (!internal_keys.isGraphEdgeArtifactKey(write.key) or try localGraphInlineTarget(txn, scratch, write.key, write.value) != null) continue;
            if (try internal_keys.graphIncomingKeyAlloc(scratch, write.key)) |key| try keys.append(scratch, key);
        }
        if (keys.items.len == 0) return false;
        const Order = struct {
            fn less(_: void, a: []const u8, b: []const u8) bool {
                return std.mem.order(u8, a, b) == .lt;
            }
        };
        std.sort.pdq([]const u8, keys.items, {}, Order.less);
        const values = try scratch.alloc(?[]const u8, keys.items.len);
        try txn.getManySorted(keys.items, values);
        for (values) |value| if (value != null) return true;
        return false;
    }

    /// Resolve retirements before admitting any append entries. The writer
    /// transaction pins both the checks and sorted ingestion atomically.
    fn graphBulkRetirementMask(alloc: Allocator, txn: Batch.BatchTxn, writes: []const KVPair) !?[]bool {
        for (writes) |write| try requireGraphEndpointWritable(txn, alloc, write.key, write.value);
        if (!try graphRetirementsPresentCached(txn, txn.graph_retirements_maybe)) return null;
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const scratch = arena.allocator();
        const Candidate = struct {
            key: []const u8,
            index: usize,
            fn less(_: void, left: @This(), right: @This()) bool {
                return std.mem.order(u8, left.key, right.key) == .lt;
            }
        };
        var candidates = std.ArrayListUnmanaged(Candidate).empty;
        for (writes, 0..) |write, index| {
            if (!internal_keys.isGraphEdgeArtifactKey(write.key)) continue;
            try candidates.append(scratch, .{ .key = try internal_keys.graphRetirementKeyAlloc(scratch, write.key), .index = index });
        }
        if (candidates.items.len == 0) return null;
        std.sort.pdq(Candidate, candidates.items, {}, Candidate.less);
        const keys = try scratch.alloc([]const u8, candidates.items.len);
        const values = try scratch.alloc(?[]const u8, candidates.items.len);
        for (candidates.items, keys) |candidate, *key| key.* = candidate.key;
        try txn.getManySorted(keys, values);
        const mask = try alloc.alloc(bool, writes.len);
        errdefer alloc.free(mask);
        @memset(mask, false);
        for (candidates.items, values) |candidate, value| if (value) |stamp| {
            mask[candidate.index] = try retirementSuppressesRelationship(txn, scratch, writes[candidate.index].key, stamp);
        };
        return mask;
    }

    /// Ordered metadata is redelivered by Raft. Do not run the foreground
    /// WriterLocked sleep loop under the shared Raft driver.
    pub fn tryPutOrderedMarkers(self: *DocStore, markers: []const KVPair) !void {
        return self.tryPutOrderedBatch(markers, &.{});
    }

    /// Consensus owns redelivery. Acquire admission before WAL and use the
    /// same publication reservation for inserts, updates and deletions.
    pub fn tryPutOrderedBatch(self: *DocStore, writes: []const KVPair, deletes: []const []const u8) !void {
        self.putBatchWithReplayOnceWithOptions(writes, deletes, null, .{ .try_write_gate = true, .write_domain = .primary, .reserve_publication_at_open = true }) catch |err| switch (err) {
            error.WriterLocked => return error.RaftApplyWriterUnavailable,
            else => return err,
        };
    }

    fn putBatchWithReplayOnceWithOptions(
        self: *DocStore,
        writes: []const KVPair,
        deletes: []const []const u8,
        replay: ?ReplayAppend,
        options: backend_types.BatchOptions,
    ) !void {
        return self.putBatchWithReplayOnceAndParticipant(writes, deletes, replay, options, null, 0);
    }

    /// Derive a source packet from the graph artifacts in the exact physical
    /// mutation plan. The caller holds the apply fence through intent prepare.
    /// Preview uses the native writer's preimage capture and discards all writes.
    pub fn previewDagSourceImage(
        self: *DocStore,
        scratch: Allocator,
        transaction: [16]u8,
        writes: []const KVPair,
        deletes: []const []const u8,
        budget: *@import("../graph/dag_validation.zig").Budget,
    ) !@import("db/dag_graph_effects.zig").PreparedSource {
        return self.previewDagSourceImageWithPublication(scratch, transaction, writes, deletes, budget, null, null);
    }

    fn previewDagSourceImageWithPublication(
        self: *DocStore,
        scratch: Allocator,
        transaction: [16]u8,
        writes: []const KVPair,
        deletes: []const []const u8,
        budget: *@import("../graph/dag_validation.zig").Budget,
        graph_publication: ?@import("db/artifact_publication.zig").Command,
        inputs: ?*PublicationInputReads,
    ) !@import("db/dag_graph_effects.zig").PreparedSource {
        var batch = try self.beginWriteBatchWithOptions(.{});
        defer batch.abort();
        var txn = batch.asTxn();
        var guard_reads: PublicationInputReads.Reader = .{ .inner = &txn, .inputs = inputs };
        if (graph_publication) |command| {
            const publication = @import("db/artifact_publication.zig");
            if (inputs) |capture| {
                try capture.record(@import("db/artifact_inventory.zig").ordered_key);
                _ = try publication.LocalDagBinding.hasBindings(&guard_reads);
                for (command.mutations) |mutation| try capture.record(mutation.key);
            }
            const namespace = try guard_reads.get(&internal_keys.identity_namespace_key);
            if (!std.mem.eql(u8, namespace, &command.namespace)) return error.GraphConstraintOwnerChanged;
            const authority = try publication.requireCommandAuthority(&guard_reads, command);
            if (try @import("db/artifact_producer_obligations.zig").loadMetadata(&guard_reads)) |obligations| {
                try obligations.requireAuthority(authority);
                if (obligations.sealed_attempt != null) return error.GraphConstraintNotReady;
            }
            try publication.requireUnrejectedGraphCandidate(&guard_reads, command);
            if (try publication.ReceiptSet.init(command).alreadyPublished(&guard_reads))
                return error.EnrichmentSourceChanged;
            try publication.validateSourcesWithBudget(scratch, &guard_reads, command.namespace, command.sources, budget);
            try publication.validateArtifactSourcesWithBudget(scratch, &guard_reads, command.namespace, command.sources, command.artifact_sources, budget);
            try publication.validateArtifactSourcesWithBudget(scratch, &guard_reads, command.namespace, command.sources, command.mutation_preconditions, budget);
        }
        for (deletes) |key| {
            try budget.checkpoint();
            if (internal_keys.isGraphEdgeArtifactKey(key) or internal_keys.isStoredDocumentRowKey(key))
                txn.delete(key) catch |err| if (err != error.NotFound) return err;
        }
        for (writes) |write| {
            try budget.checkpoint();
            if (!internal_keys.isGraphEdgeArtifactKey(write.key) and !internal_keys.isStoredDocumentRowKey(write.key)) continue;
            try budget.consume(.bytes, write.value.len);
            try txn.put(write.key, write.value);
        }
        return batch.artifact_inputs.prepareDagSource(scratch, &guard_reads, transaction, budget);
    }

    /// Preview the actual graph keys written by an authenticated generated
    /// publication. The caller holds the apply fence. Catalog, primary,
    /// artifact dependency, and mutation guards share the preview snapshot.
    pub fn previewDagPublicationImage(
        self: *DocStore,
        scratch: Allocator,
        command: @import("db/artifact_publication.zig").Command,
        budget: *@import("../graph/dag_validation.zig").Budget,
    ) !@import("db/dag_graph_effects.zig").PreparedSource {
        return self.previewStagedDagPublicationImage(scratch, command, @import("db/dag_graph_effects.zig").publicationTransaction(command.publication_digest), budget);
    }

    pub fn previewStagedDagPublicationImage(self: *DocStore, scratch: Allocator, command: @import("db/artifact_publication.zig").Command, transaction: [16]u8, budget: *@import("../graph/dag_validation.zig").Budget) !@import("db/dag_graph_effects.zig").PreparedSource {
        return self.previewDagPublication(scratch, command, transaction, budget, null);
    }

    pub const FencedDagPublication = struct {
        image: @import("db/dag_graph_effects.zig").PreparedSource,
        inputs: []const [32]u8,
    };

    /// Capture the exact physical read and write set from one apply-fenced
    /// preview. The caller must acquire these locks before releasing apply.
    pub fn previewFencedDagPublication(self: *DocStore, scratch: Allocator, command: @import("db/artifact_publication.zig").Command, transaction: [16]u8, budget: *@import("../graph/dag_validation.zig").Budget) !FencedDagPublication {
        var inputs: PublicationInputReads = .{ .alloc = scratch, .budget = budget };
        defer inputs.keys.deinit(scratch);
        const image = try self.previewDagPublication(scratch, command, transaction, budget, &inputs);
        const digests = try scratch.dupe([32]u8, inputs.keys.keys());
        @import("sort_strings.zig").sortDigests(digests);
        return .{ .image = image, .inputs = digests };
    }

    const PublicationInputReads = struct {
        alloc: Allocator,
        budget: *@import("../graph/dag_validation.zig").Budget,
        keys: std.AutoArrayHashMapUnmanaged([32]u8, void) = .empty,

        const Reader = struct {
            inner: *Batch.BatchTxn,
            inputs: ?*PublicationInputReads,

            pub fn get(self: *Reader, key: []const u8) anyerror![]const u8 {
                if (self.inputs) |capture| try capture.record(key);
                return self.inner.get(key);
            }
        };

        fn record(self: *PublicationInputReads, key: []const u8) !void {
            const digest = @import("db/dag_publication_fence.zig").digest(key);
            if (self.keys.contains(digest)) return;
            try self.budget.consume(.requests, 1);
            try self.budget.consume(.bytes, key.len + @sizeOf([32]u8));
            try self.keys.put(self.alloc, digest, {});
        }
    };

    fn previewDagPublication(
        self: *DocStore,
        scratch: Allocator,
        command: @import("db/artifact_publication.zig").Command,
        transaction: [16]u8,
        budget: *@import("../graph/dag_validation.zig").Budget,
        inputs: ?*PublicationInputReads,
    ) !@import("db/dag_graph_effects.zig").PreparedSource {
        const publication = @import("db/artifact_publication.zig");
        if (command.mode != .publish or command.producer_kind != .graph) return error.InvalidBatchRequest;
        if (command.mutations.len > publication.max_mutations or command.sources.len > publication.max_source_documents or
            command.artifact_sources.len > publication.max_source_documents or
            command.mutation_preconditions.len > publication.max_source_documents - command.artifact_sources.len)
            return error.GraphConstraintCapacity;
        try budget.consume(.requests, command.mutations.len + command.sources.len + command.artifact_sources.len + command.mutation_preconditions.len);
        const encoded_size = try @import("db/artifact_publication_transport_codec.zig").encodedLength(command);
        try budget.consume(.bytes, encoded_size);
        if (!std.mem.eql(u8, &command.digest(), &command.publication_digest)) return error.InvalidBatchRequest;
        var writes: std.ArrayList(KVPair) = .empty;
        defer writes.deinit(scratch);
        var deletes: std.ArrayList([]const u8) = .empty;
        defer deletes.deinit(scratch);
        for (command.mutations) |mutation| {
            try budget.checkpoint();
            if (!internal_keys.isGraphEdgeArtifactKey(mutation.key)) continue;
            if (mutation.value) |value| {
                try writes.append(scratch, .{ .key = mutation.key, .value = value });
            } else try deletes.append(scratch, mutation.key);
        }
        const image = try self.previewDagSourceImageWithPublication(scratch, transaction, writes.items, deletes.items, budget, command, inputs);
        if (!std.mem.eql(u8, &image.namespace, &command.namespace)) return error.GraphConstraintOwnerChanged;
        return image;
    }

    /// Shared preparation for `putBatchWithReplayOnceAndParticipant` and its
    /// staged twin (WS3): builds and populates a `Batch`, stopping just
    /// short of committing it so the caller can choose `commit` (wait
    /// inline) or `commitStaged` (return a ticket instead).
    fn prepareBatchWithReplayAndParticipant(
        self: *DocStore,
        writes: []const KVPair,
        deletes: []const []const u8,
        replay: ?ReplayAppend,
        options: backend_types.BatchOptions,
        participant: ?@import("commit_participant.zig").Participant,
        history_commit_time_ns: i64,
        dag_merge_copy: ?@import("artifact_input_capture.zig").DagMergeCopy,
    ) !Batch {
        const has_owner_job = blk: {
            for (writes) |write| if (internal_keys.isGraphOwnerReplayJobKey(write.key)) break :blk true;
            break :blk false;
        };
        const bulk_candidate = deletes.len == 0 and options.mode == .bulk_ingest and !has_owner_job;
        // The retirement mask reads candidate markers from this same writer
        // transaction. It remains authoritative during directory migration,
        // so bulk ingestion never needs a foreground whole-store backfill.
        @import("db/write_stall_trace.zig").sourcePhase("primary_batch_open");
        var batch = try self.beginWriteBatchWithOptions(options);
        errdefer batch.abort();
        batch.history.history_commit_time_ns = history_commit_time_ns;
        @import("db/write_stall_trace.zig").sourcePhase("primary_batch_stage");
        if (participant) |observer| try batch.setCommitParticipant(observer);
        batch.artifact_inputs.dag_merge_copy = dag_merge_copy;
        var txn = batch.asTxn();
        const graph_bulk = bulk_candidate and !try graphBulkIncomingNeedsDelete(self.alloc, txn, writes);
        const retirement_mask = if (graph_bulk) try graphBulkRetirementMask(self.alloc, txn, writes) else null;
        defer if (retirement_mask) |mask| self.alloc.free(mask);
        for (deletes) |key| {
            txn.delete(key) catch |err| switch (err) {
                error.NotFound => {}, // ignore missing keys
                else => return err,
            };
        }
        var used_bulk_append = false;
        if (graph_bulk) {
            used_bulk_append = true;
            for (writes, 0..) |kv, index| {
                if (retirement_mask) |mask| if (mask[index]) continue;
                txn.appendPutChecked(kv.key, kv.value, true) catch |err| switch (err) {
                    error.Unsupported => {
                        used_bulk_append = false;
                        break;
                    },
                    else => return err,
                };
            }
        }
        if (!used_bulk_append) {
            for (writes) |kv| {
                try txn.put(kv.key, kv.value);
            }
        }
        @import("db/write_stall_trace.zig").sourcePhase("primary_replay_stage");
        if (replay) |entry| {
            try batch.setReplayOpaque(entry.sequence, entry.payload);
        }
        return batch;
    }

    fn putBatchWithReplayOnceAndParticipant(
        self: *DocStore,
        writes: []const KVPair,
        deletes: []const []const u8,
        replay: ?ReplayAppend,
        options: backend_types.BatchOptions,
        participant: ?@import("commit_participant.zig").Participant,
        history_commit_time_ns: i64,
    ) !void {
        var batch = try self.prepareBatchWithReplayAndParticipant(writes, deletes, replay, options, participant, history_commit_time_ns, null);
        errdefer batch.abort();
        try batch.commit();
    }

    /// A pending `markReplayIndexAvailable`/`observeCommittedReplaySequence`
    /// call, run from `StagedDocBatch.wait` only once the write is durable
    /// (WS2 §3.2: visibility only after durability) rather than eagerly when
    /// it is merely staged.
    const StagedReplayObservation = struct {
        store: *DocStore,
        sequence: u64,
    };

    /// Returned by the staged `put*` entry points (WS3): the batch is
    /// applied and enqueued for durability by the time this is returned.
    /// `wait` blocks only for that durability; a caller (mutation_commit.zig's
    /// `batchInternalPreparedOwned`) releases the DB apply lock and the capi
    /// connection gate between getting this and calling `wait`.
    pub const StagedDocBatch = struct {
        inner: Batch.StagedBatch,
        /// Owns `inner.batch`'s own heap allocation (the staged `put*` entry
        /// points below heap-box it so it survives past their return; `wait`
        /// is where it is finally freed, after `inner.wait` is done with it).
        heap_batch: *Batch,
        heap_alloc: Allocator,
        replay_observation: ?StagedReplayObservation = null,

        pub fn wait(self: StagedDocBatch) !void {
            _ = try self.waitSequence();
        }

        /// Like `wait`, also returning the commit sequence this batch's own
        /// native group committed at (0 on a backend with no such concept).
        /// Regression-B test hook; see `backend_erased.Ticket.waitSequence`.
        pub fn waitSequence(self: StagedDocBatch) !u64 {
            // `inner.wait()` (`Batch.StagedBatch.wait`) deliberately does
            // *not* release `heap_batch`'s retained/artifact_inputs/
            // document_revisions captures on failure -- that contract
            // (documented on `Batch.commitStaged`/`StagedBatch.wait`) leaves
            // them owned by `heap_batch` so a caller's own `errdefer
            // batch.abort()` is the one place that frees them, exactly
            // once. But no caller of this `StagedDocBatch` ever holds such
            // an `errdefer` on `heap_batch` -- `mutation_commit.zig`'s
            // `batchInternalPreparedOwned`, in particular, only ever calls
            // `wait()` itself (see its comment: "wait frees the ticket's
            // owned heap state unconditionally the first time"). Unlike the
            // success path below, a failure here used to fall straight
            // through to the unconditional `defer destroy(heap_batch)`
            // without ever calling `abort()` first, leaking those captures'
            // underlying allocations (the hash maps' backing arrays) even
            // though the struct that pointed to them was freed. This is
            // the one and only place responsible for finishing that abort
            // on this path, matching `backend_erased.zig`'s own `TicketBox`
            // wait_fn wrapper, which does the same for its layer.
            const sequence = self.inner.waitSequence() catch |err| {
                self.heap_batch.abort();
                self.heap_alloc.destroy(self.heap_batch);
                return err;
            };
            self.heap_alloc.destroy(self.heap_batch);
            if (self.replay_observation) |observation| {
                observation.store.markReplayIndexAvailable();
                observation.store.observeCommittedReplaySequence(observation.sequence);
            }
            return sequence;
        }
    };

    fn putBatchWithReplayStagedOnceAndParticipant(
        self: *DocStore,
        writes: []const KVPair,
        deletes: []const []const u8,
        replay: ?ReplayAppend,
        options: backend_types.BatchOptions,
        participant: ?@import("commit_participant.zig").Participant,
        history_commit_time_ns: i64,
        deferred_source: ?*?*artifact_payload.Session,
        dag_merge_copy: ?@import("artifact_input_capture.zig").DagMergeCopy,
    ) !StagedDocBatch {
        const batch_box = try self.alloc.create(Batch);
        errdefer self.alloc.destroy(batch_box);
        batch_box.* = try self.prepareBatchWithReplayAndParticipant(writes, deletes, replay, options, participant, history_commit_time_ns, dag_merge_copy);
        errdefer batch_box.abort();
        const staged = try batch_box.commitStagedWithSourceAdmission(deferred_source);
        return .{
            .inner = staged,
            .heap_batch = batch_box,
            .heap_alloc = self.alloc,
            .replay_observation = if (replay) |entry| .{ .store = self, .sequence = entry.sequence } else null,
        };
    }

    /// Stage a batch and return once it is applied and enqueued for
    /// durability (WS3), instead of blocking for the fsync. Retries exactly
    /// like `putBatchWithReplayAndParticipant` on `error.WriterLocked`;
    /// unlike it, this never retries after staging succeeds, since there is
    /// nothing left to retry once a ticket has been handed out.
    pub fn putBatchWithReplayStagedAndParticipant(
        self: *DocStore,
        io: ?std.Io,
        writes: []const KVPair,
        deletes: []const []const u8,
        replay: ?ReplayAppend,
        options: backend_types.BatchOptions,
        participant: ?@import("commit_participant.zig").Participant,
    ) !StagedDocBatch {
        return self.putBatchWithHistoryTimeStaged(io, writes, deletes, replay, options, participant, 0, null, null);
    }

    pub fn putBatchWithHistoryTimeStaged(
        self: *DocStore,
        io: ?std.Io,
        writes: []const KVPair,
        deletes: []const []const u8,
        replay: ?ReplayAppend,
        options: backend_types.BatchOptions,
        participant: ?@import("commit_participant.zig").Participant,
        history_commit_time_ns: i64,
        deferred_source: ?*?*artifact_payload.Session,
        dag_merge_copy: ?@import("artifact_input_capture.zig").DagMergeCopy,
    ) !StagedDocBatch {
        var attempt: usize = 0;
        while (true) : (attempt += 1) {
            return self.putBatchWithReplayStagedOnceAndParticipant(writes, deletes, replay, options, participant, history_commit_time_ns, deferred_source, dag_merge_copy) catch |err| switch (err) {
                error.WriterLocked => {
                    if (attempt >= writer_locked_retry_count) return err;
                    backoffWriterLockRetry(io);
                    continue;
                },
                else => return err,
            };
        }
    }

    pub fn putBatchWithReplayStagedWithOptions(
        self: *DocStore,
        io: ?std.Io,
        writes: []const KVPair,
        deletes: []const []const u8,
        replay: ?ReplayAppend,
        options: backend_types.BatchOptions,
    ) !StagedDocBatch {
        return self.putBatchWithReplayStagedAndParticipant(io, writes, deletes, replay, options, null);
    }

    fn putBatchWithReplayOnce(self: *DocStore, writes: []const KVPair, deletes: []const []const u8, replay: ?ReplayAppend) !void {
        try self.putBatchWithReplayOnceWithOptions(writes, deletes, replay, .{});
    }

    pub fn putBatchWithReplayWithOptions(
        self: *DocStore,
        io: ?std.Io,
        writes: []const KVPair,
        deletes: []const []const u8,
        replay: ?ReplayAppend,
        options: backend_types.BatchOptions,
    ) !void {
        return self.putBatchWithReplayAndParticipant(io, writes, deletes, replay, options, null);
    }

    pub fn putBatchWithReplayAndParticipant(
        self: *DocStore,
        io: ?std.Io,
        writes: []const KVPair,
        deletes: []const []const u8,
        replay: ?ReplayAppend,
        options: backend_types.BatchOptions,
        participant: ?@import("commit_participant.zig").Participant,
    ) !void {
        return self.putBatchWithHistoryTime(io, writes, deletes, replay, options, participant, 0);
    }

    /// The caller supplies a native clock sample or a protocol-qualified
    /// deterministic clock from the ordered entry.
    pub fn putBatchWithHistoryTime(
        self: *DocStore,
        io: ?std.Io,
        writes: []const KVPair,
        deletes: []const []const u8,
        replay: ?ReplayAppend,
        options: backend_types.BatchOptions,
        participant: ?@import("commit_participant.zig").Participant,
        history_commit_time_ns: i64,
    ) !void {
        var attempt: usize = 0;
        while (true) : (attempt += 1) {
            self.putBatchWithReplayOnceAndParticipant(writes, deletes, replay, options, participant, history_commit_time_ns) catch |err| switch (err) {
                error.WriterLocked => {
                    if (attempt >= writer_locked_retry_count) return err;
                    backoffWriterLockRetry(io);
                    continue;
                },
                else => return err,
            };
            if (replay) |entry| {
                self.markReplayIndexAvailable();
                self.observeCommittedReplaySequence(entry.sequence);
            }
            return;
        }
    }

    pub fn putBatchWithReplay(self: *DocStore, io: ?std.Io, writes: []const KVPair, deletes: []const []const u8, replay: ?ReplayAppend) !void {
        try self.putBatchWithReplayWithOptions(io, writes, deletes, replay, .{});
    }

    fn putBatchWithPromotionsAndReplayOnce(
        self: *DocStore,
        writes: []const KVPair,
        deletes: []const []const u8,
        promotions: []const KeyPromotion,
        replay: ?ReplayAppend,
        transactional_write: ?TransactionalWriteBuilder,
        transactional_guard: ?TransactionalGuard,
    ) !usize {
        var batch = try self.beginWriteBatchWithOptions(.{});
        errdefer batch.abort();
        var txn = batch.asTxn();
        if (transactional_guard) |guard| try guard.validate(guard.ptr, self.alloc, &txn);
        const built_value = if (transactional_write) |builder|
            try builder.build(builder.ptr, self.alloc, &txn)
        else
            null;
        defer if (built_value) |value| self.alloc.free(value);
        if (transactional_write) |builder| try txn.put(builder.key, built_value.?);
        var promoted_bytes: usize = 0;
        for (promotions) |promotion| {
            const value = txn.get(promotion.source_key) catch |err| switch (err) {
                error.NotFound => return error.InvalidKeyPromotion,
                else => return err,
            };
            promoted_bytes = std.math.add(usize, promoted_bytes, value.len) catch
                return error.KeyPromotionBytesOverflow;
            try txn.put(promotion.destination_key, value);
            try txn.delete(promotion.source_key);
        }
        for (deletes) |key| {
            txn.delete(key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
        }
        for (writes) |kv| try txn.put(kv.key, kv.value);
        if (replay) |entry| try batch.setReplayOpaque(entry.sequence, entry.payload);
        // Recheck immediately before commit. A guard may contain a wall-clock
        // lease expiry, and building a large replay value can outlive the tenure
        // even though no competing writer can modify the record mid-transaction.
        if (transactional_guard) |guard| if (guard.validate_at_commit) |validate|
            try validate(guard.ptr, self.alloc, &txn);
        try batch.commit();
        return promoted_bytes;
    }

    /// Atomically moves existing values to canonical keys while committing the
    /// accompanying mutations and replay record. Promotion values remain
    /// borrowed from the write transaction, so document-sized generations do
    /// not require a second heap copy.
    pub fn putBatchWithPromotionsAndReplay(
        self: *DocStore,
        io: ?std.Io,
        writes: []const KVPair,
        deletes: []const []const u8,
        promotions: []const KeyPromotion,
        replay: ?ReplayAppend,
    ) !usize {
        return try self.putBatchWithPromotionsReplayAndBuiltWrite(io, writes, deletes, promotions, replay, null, null);
    }

    pub fn putBatchWithPromotionsReplayAndBuiltWrite(
        self: *DocStore,
        io: ?std.Io,
        writes: []const KVPair,
        deletes: []const []const u8,
        promotions: []const KeyPromotion,
        replay: ?ReplayAppend,
        transactional_write: ?TransactionalWriteBuilder,
        transactional_guard: ?TransactionalGuard,
    ) !usize {
        var attempt: usize = 0;
        while (true) : (attempt += 1) {
            const promoted_bytes = self.putBatchWithPromotionsAndReplayOnce(
                writes,
                deletes,
                promotions,
                replay,
                transactional_write,
                transactional_guard,
            ) catch |err| switch (err) {
                error.WriterLocked => {
                    if (attempt >= writer_locked_retry_count) return err;
                    backoffWriterLockRetry(io);
                    continue;
                },
                else => return err,
            };
            if (replay) |entry| {
                self.markReplayIndexAvailable();
                self.observeCommittedReplaySequence(entry.sequence);
            }
            return promoted_bytes;
        }
    }

    /// Update the in-memory replay watermark after a replay entry was committed
    /// by an external atomic batch (for example transaction intent resolution).
    pub fn observeExternalReplayCommit(self: *DocStore, sequence: u64) void {
        self.markReplayIndexAvailable();
        self.observeCommittedReplaySequence(sequence);
    }

    pub fn lastReplaySequence(self: *DocStore, fallback_last: u64) u64 {
        const next = self.ensureCommittedReplayNextCached(fallback_last + 1);
        return if (next <= 1) 0 else next - 1;
    }

    pub fn lastReplaySequenceFromTxn(_: *DocStore, txn: *Txn, fallback_last: u64) !u64 {
        const raw = replay_journal_format.getNextSequence(txn) catch |err| switch (err) {
            error.NotFound => return fallback_last,
            else => return err,
        };
        if (raw.len != 8) return error.CorruptReplayMetadata;
        const next = std.mem.readInt(u64, raw[0..8], .little);
        return if (next <= 1) 0 else next - 1;
    }

    pub fn latestReplaySequenceForHint(self: *DocStore, hint: change_journal_mod.TargetHint, fallback_last: u64) !u64 {
        return try self.latestReplaySequenceForOrdinal(replayHintOrdinal(hint), fallback_last);
    }

    /// Whether a record carrying `hint` lies in (`from_sequence`,
    /// `through`], from one seek of the hint's lane: a current-format journal
    /// gives every such record an entry there from the index floor on. Null
    /// when the lane cannot say (an older layout, or a range below the floor).
    pub fn replayHintRecordBetween(self: *DocStore, hint: change_journal_mod.TargetHint, from_sequence: u64, through: u64) !?bool {
        if (from_sequence >= through) return false;
        var txn = try self.beginReadTxn();
        defer txn.abort();
        return replayHintRecordBetweenAtCut(&txn, hint, from_sequence, through);
    }

    /// Check only the journal owned by this statement. Unknown coverage
    /// cannot certify a reader, even when a newer store view has caught up.
    pub fn replayHintRecordBetweenAtCut(txn: *Txn, hint: change_journal_mod.TargetHint, from_sequence: u64, through: u64) !?bool {
        if (from_sequence >= through) return false;
        if (!(try replay_journal_format.state(txn)).isCurrent()) return null;
        if (try replay_journal_format.baseWroteSince(txn)) return null;
        const floor_raw = txn.get(internal_keys.replay_hint_index_floor_key[0..]) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (floor_raw) |raw| {
            const floor = decodeReplaySequence(raw) orelse return error.CorruptReplayMetadata;
            if (from_sequence +| 1 < floor) return null;
        }
        const ordinal = replayHintOrdinal(hint);
        var cursor = try txn.openPhysicalKeyCursorAdapter();
        defer cursor.close();
        const lower = internal_keys.replayRangeLower(ordinal, from_sequence + 1);
        const upper = internal_keys.replayRangeUpper(ordinal);
        cursor.setUpperBound(&upper);
        const entry = (cursor.seekAtOrAfter(&lower) catch |err| switch (err) {
            error.NotFound => return false,
            else => return err,
        }) orelse return false;
        if (entry.key.len != internal_keys.replay_key_len or entry.key[0] != internal_keys.replay_namespace or entry.key[1] != ordinal) return false;
        return std.mem.readInt(u64, entry.key[2..10], .big) <= through;
    }

    pub fn latestReplaySequenceForOrdinal(self: *DocStore, kind_ordinal: u8, fallback_last: u64) !u64 {
        if (!(try self.hasReplayEntries())) return fallback_last;
        // A shared-lane journal's producer head is the only live answer: a
        // per-hint marker there is a leftover of the layout before the
        // upgrade, frozen at whatever it last held, and would report a
        // target behind the hint's newer writes.
        if (self.sharedReplayLane()) return @max(self.lastReplaySequence(fallback_last), fallback_last);

        var txn = try self.beginProbeTxn();
        defer txn.abort();

        const key = internal_keys.replayLatestSequenceKey(kind_ordinal);
        const raw = txn.get(key[0..]) catch |err| switch (err) {
            // Journal sharing: a per-hint latest-sequence marker is no
            // longer written on every commit (see lite/docstore.zig's
            // `writeReplayEntries`). Its absence just means this lane's
            // progress now lives entirely in the single producer head
            // sequence -- an upper bound on "how far could this hint
            // possibly be behind," not an exact per-hint watermark. A
            // backend that still maintains the per-hint marker (anything
            // other than Lite, today) keeps its exact answer unchanged.
            error.NotFound => return @max(self.lastReplaySequence(fallback_last), fallback_last),
            else => return err,
        };
        const latest = decodeReplaySequence(raw) orelse return error.CorruptReplayMetadata;
        return if (latest > fallback_last) latest else fallback_last;
    }

    pub fn nextReplaySequence(self: *DocStore, fallback_next: u64) u64 {
        return self.ensureReplayNextSequenceCached(fallback_next);
    }

    /// Caches here are derived from durable state and advanced by this
    /// store's own commits. When the backend adopts commits it did not make
    /// through this store (another process, or a forwarded writer), drop
    /// them so the next use reloads, and bump the query revisions so result
    /// caches built on the old state are not reused.
    fn revalidateAdoptedState(self: *DocStore) void {
        const epoch = self.runtime_store.adoptionEpoch();
        const seen = self.adopted_epoch.load(.acquire);
        if (seen == epoch) return;
        if (self.adopted_epoch.cmpxchgStrong(seen, epoch, .acq_rel, .acquire) != null) return;
        // Raise, never lower: a writer of this store may hold a sequence it
        // reserved from this counter and has not committed yet; reloading
        // the committed cut beneath it would hand that sequence out again.
        if (self.next_replay_sequence_cached.load(.acquire) != 0) {
            const loaded = self.loadReplayNextSequenceFromStore(1);
            while (true) {
                const current = self.next_replay_sequence_cached.load(.acquire);
                if (current >= loaded) break;
                if (self.next_replay_sequence_cached.cmpxchgWeak(current, loaded, .acq_rel, .acquire) == null) break;
            }
        }
        self.committed_replay_next_cached.store(0, .release);
        if (self.replay_index_state.load(.monotonic) == replay_index_missing) self.replay_index_state.store(replay_index_unknown, .monotonic);
        self.retained_effects_cache.store(0, .release);
        _ = self.columnar_revision.fetchAdd(1, .acq_rel);
        _ = self.query_generation_revision.fetchAdd(1, .acq_rel);
    }

    /// Reconcile this store's replay admission after writer authority has
    /// verified the peer cut. Keep the local reservation counter monotonic.
    pub fn adoptWriterReplayCut(self: *DocStore) !u64 {
        self.revalidateAdoptedState();
        var txn = try self.beginProbeTxn();
        defer txn.abort();
        const sequence = try self.lastReplaySequenceFromTxn(&txn, 0);
        if (sequence != 0) self.observeCommittedReplaySequence(sequence);
        return sequence;
    }

    pub fn reserveNextReplaySequence(self: *DocStore, fallback_next: u64) u64 {
        self.revalidateAdoptedState();
        while (true) {
            if (self.next_replay_sequence_cached.load(.acquire) != 0) {
                return self.next_replay_sequence_cached.fetchAdd(1, .acq_rel);
            }
            _ = self.ensureReplayNextSequenceCached(fallback_next);
        }
    }

    pub fn appendReplayOpaque(self: *DocStore, alloc: Allocator, sequence: u64, payload: []const u8) !void {
        _ = alloc;
        var batch = try self.beginWriteBatch();
        errdefer batch.abort();
        try batch.setReplayOpaque(sequence, payload);
        try batch.commit();
        self.markReplayIndexAvailable();
        self.observeCommittedReplaySequence(sequence);
    }

    pub fn iterateReplayFrom(self: *DocStore, alloc: Allocator, from_sequence: u64) ![]backend_types.ReplayEntry {
        return try self.iterateReplayEntriesFromOrdinal(alloc, from_sequence, internal_keys.replay_all_kind);
    }

    pub fn hasReplayEntries(self: *DocStore) !bool {
        self.revalidateAdoptedState();
        switch (self.replay_index_state.load(.monotonic)) {
            replay_index_available => return true,
            replay_index_missing => return false,
            else => {},
        }

        var txn = try self.beginProbeTxn();
        defer txn.abort();
        _ = txn.get(internal_keys.replay_meta_init_key[0..]) catch |err| switch (err) {
            error.NotFound => {
                self.replay_index_state.store(replay_index_missing, .monotonic);
                return false;
            },
            else => return err,
        };
        self.markReplayIndexAvailable();
        return true;
    }

    pub fn ensureReplayIndexInitialized(self: *DocStore) !void {
        if (try self.hasReplayEntries()) return;

        var batch = try self.beginWriteBatch();
        errdefer batch.abort();
        if (try replay_journal_format.state(batch.asTxn()) != .absent) {
            batch.abort();
            self.markReplayIndexAvailable();
            return;
        }
        try batch.put(internal_keys.replay_meta_init_key[0..], "");
        // WS5: this bootstrap path stamps the journal exactly like the first
        // real append in writeReplayEntries does. Without it, a destination
        // store seeded this way (e.g. a DB split destination, via
        // ensureReplayFloor) looks "already initialized" with no version
        // marker, and its first real append fails UnsupportedReplayJournalFormat.
        const version_raw = internal_keys.encodeReplayJournalFormatVersion(internal_keys.replay_journal_format_current);
        try batch.put(internal_keys.replay_journal_format_version_key[0..], version_raw[0..]);
        const next_raw = encodeReplayNextSequence(1);
        try batch.put(internal_keys.replay_meta_next_sequence_key[0..], next_raw[0..]);
        if (!self.sharedReplayLane()) {
            try batch.put(replay_journal_format.legacy_next_sequence_key[0..], next_raw[0..]);
            try storeEmptyReplayCreditLaneHeads(batch.asTxn(), 1);
        }
        try batch.commit();
        self.markReplayIndexAvailable();
        _ = self.next_replay_sequence_cached.cmpxchgStrong(0, 1, .acq_rel, .acquire);
        _ = self.committed_replay_next_cached.cmpxchgStrong(0, 1, .acq_rel, .acquire);
    }

    pub fn ensureReplayNextSequenceAtLeast(self: *DocStore, next_sequence: u64) !void {
        if (next_sequence <= 1) return;
        // Range rewrites replace physical runs underneath the live handle.
        // A cached commit can outlive the journal keys that described it.
        // Confirm the floor on a native read, including on read-only opens.
        // A process-local reservation is never evidence of a durable cut.
        self.revalidateAdoptedState();
        const desired_next = next_sequence;
        {
            var read = try self.beginReadTxn();
            defer read.abort();
            const persisted = try replayCreditNextSequence(&read);
            if (persisted >= desired_next) {
                self.observeCommittedReplaySequence(persisted - 1);
                return;
            }
        }

        try self.advanceReplayFloor(desired_next);
    }

    /// The portable publisher holds the DB apply lock and has drained every
    /// reader. Its readers must stay fenced through the committed marker.
    /// Read the durable floor inside the journal write transaction, without
    /// opening a second, publicly admitted read on the fenced store.
    pub fn seedPortableImportReplayFloor(self: *DocStore, next_sequence: u64) !void {
        try self.ensurePortableImportOperational();
        if (self.portable_import_reader_state.load(.acquire) != portable_import_publication_bit)
            return error.PortableImportPublicationRequired;
        if (next_sequence > 1) try self.advanceReplayFloor(next_sequence);
    }

    fn advanceReplayFloor(self: *DocStore, desired_next: u64) !void {
        var next_raw: [8]u8 = undefined;
        std.mem.writeInt(u64, &next_raw, desired_next, .little);

        var batch = try self.beginWriteBatch();
        errdefer batch.abort();
        // An older journal is upgraded first: stamping the current format
        // over it would claim markers it never kept.
        const keep_base_layout = !self.sharedReplayLane();
        const journal_state = try replay_journal_format.state(batch.asTxn());
        switch (journal_state) {
            .absent => if (keep_base_layout) try storeEmptyReplayCreditLaneHeads(batch.asTxn(), desired_next),
            .legacy => try upgradeLegacyReplayJournal(batch.asTxn(), keep_base_layout),
            .current, .protected_credit => {},
        }
        const current_next = try replayCreditNextSequence(batch.asTxn());
        if (journal_state != .absent and current_next >= desired_next) {
            if (journal_state.isCurrent()) batch.abort() else try batch.commit();
            self.markReplayIndexAvailable();
            self.observeCommittedReplaySequence(current_next - 1);
            return;
        }
        try batch.put(internal_keys.replay_meta_init_key[0..], "");
        // See ensureReplayIndexInitialized: this must stamp the same version
        // marker writeReplayEntries stamps on its own bootstrap path, or a
        // store seeded only through this helper is rejected on its first
        // real append.
        const version_raw = internal_keys.encodeReplayJournalFormatVersion(if (journal_state == .protected_credit) internal_keys.replay_journal_format_protected_credit else internal_keys.replay_journal_format_current);
        try batch.put(internal_keys.replay_journal_format_version_key[0..], version_raw[0..]);
        try batch.put(internal_keys.replay_meta_next_sequence_key[0..], next_raw[0..]);
        if (keep_base_layout) try batch.put(replay_journal_format.legacy_next_sequence_key[0..], next_raw[0..]);
        if (journal_state == .protected_credit) {
            const txn = batch.asTxn();
            if (try storedReplayCreditLaneHeads(txn)) |heads| {
                const ledger = try loadJournalCreditLedger(txn);
                try storeProtectedReplayCredit(txn, ledger, &heads, desired_next);
            }
        }
        try batch.commit();

        self.markReplayIndexAvailable();
        self.observeCommittedReplaySequence(desired_next - 1);
    }

    fn markReplayIndexAvailable(self: *DocStore) void {
        self.replay_index_state.store(replay_index_available, .monotonic);
    }

    fn loadReplayNextSequenceFromStore(self: *DocStore, fallback_next: u64) u64 {
        var txn = self.beginProbeTxn() catch return fallback_next;
        defer txn.abort();
        const raw = replay_journal_format.getNextSequence(&txn) catch return fallback_next;
        if (raw.len != 8) return fallback_next;
        return std.mem.readInt(u64, raw[0..8], .little);
    }

    fn ensureReplayNextSequenceCached(self: *DocStore, fallback_next: u64) u64 {
        self.revalidateAdoptedState();
        const cached = self.next_replay_sequence_cached.load(.acquire);
        if (cached != 0) return cached;

        const loaded = self.loadReplayNextSequenceFromStore(fallback_next);
        if (self.next_replay_sequence_cached.cmpxchgStrong(0, loaded, .acq_rel, .acquire)) |existing| {
            return existing;
        }
        return loaded;
    }

    fn observeCommittedReplaySequence(self: *DocStore, sequence: u64) void {
        const desired_next = sequence + 1;
        while (true) {
            const current = self.committed_replay_next_cached.load(.acquire);
            if (current >= desired_next) break;
            if (self.committed_replay_next_cached.cmpxchgWeak(current, desired_next, .acq_rel, .acquire) == null) break;
        }
        while (true) {
            const current = self.next_replay_sequence_cached.load(.acquire);
            if (current >= desired_next) return;
            if (self.next_replay_sequence_cached.cmpxchgWeak(current, desired_next, .acq_rel, .acquire) == null) return;
        }
    }

    fn ensureCommittedReplayNextCached(self: *DocStore, fallback_next: u64) u64 {
        self.revalidateAdoptedState();
        const cached = self.committed_replay_next_cached.load(.acquire);
        if (cached != 0) return cached;
        // A transient probe/read failure is not a durable empty cut. Leave
        // the cache unknown so the next observation retries recovery.
        var txn = self.beginProbeTxn() catch return fallback_next;
        defer txn.abort();
        const raw = replay_journal_format.getNextSequence(&txn) catch |err| switch (err) {
            error.NotFound => return fallback_next,
            else => return fallback_next,
        };
        if (raw.len != 8) return fallback_next;
        const loaded = std.mem.readInt(u64, raw[0..8], .little);
        return self.committed_replay_next_cached.cmpxchgStrong(0, loaded, .acq_rel, .acquire) orelse loaded;
    }

    fn iterateReplayEntriesFromOrdinal(
        self: *DocStore,
        alloc: Allocator,
        from_sequence: u64,
        kind_ordinal: u8,
    ) ![]backend_types.ReplayEntry {
        if (!(try self.hasReplayEntries())) return error.ReplayIndexUnavailable;

        var entries = std.ArrayListUnmanaged(backend_types.ReplayEntry).empty;
        errdefer {
            for (entries.items) |*entry| entry.deinit(alloc);
            entries.deinit(alloc);
        }

        const Context = struct {
            alloc: Allocator,
            entries: *std.ArrayListUnmanaged(backend_types.ReplayEntry),

            fn handle(self_ctx: *@This(), sequence: u64, payload: []const u8) !void {
                try self_ctx.entries.ensureUnusedCapacity(self_ctx.alloc, 1);
                self_ctx.entries.appendAssumeCapacity(.{
                    .sequence = sequence,
                    .payload = try self_ctx.alloc.dupe(u8, payload),
                });
            }
        };

        var ctx = Context{
            .alloc = alloc,
            .entries = &entries,
        };
        try self.forEachReplayEntryFromOrdinal(from_sequence, kind_ordinal, &ctx, Context.handle);
        return try entries.toOwnedSlice(alloc);
    }

    fn forEachReplayEntryFromOrdinal(
        self: *DocStore,
        from_sequence: u64,
        kind_ordinal: u8,
        ctx: anytype,
        comptime callback: fn (@TypeOf(ctx), u64, []const u8) anyerror!void,
    ) !void {
        if (!(try self.hasReplayEntries())) return error.ReplayIndexUnavailable;
        _ = try self.forEachReplayLaneFrom(kind_ordinal, from_sequence, 0, ctx, callback);
    }

    pub fn forEachReplayLaneFrom(
        self: *DocStore,
        kind_ordinal: u8,
        from_sequence: u64,
        max_entries: usize,
        ctx: anytype,
        comptime callback: fn (@TypeOf(ctx), u64, []const u8) anyerror!void,
    ) !ReplayIterationStats {
        if (!(try self.hasReplayEntries())) return error.ReplayIndexUnavailable;

        const lane_stats = try self.runtime_store.forEachReplayLaneFrom(kind_ordinal, from_sequence, max_entries, ctx, callback);
        return .{
            .scanned_entries = lane_stats.scanned_entries,
            .matched_entries = lane_stats.matched_entries,
            .last_sequence = lane_stats.last_sequence,
            .scan_batches = lane_stats.scan_batches,
            .fallback_used = lane_stats.fallback_used,
            .scan_budget_exhausted = lane_stats.scan_budget_exhausted,
        };
    }

    pub fn iterateReplayEntriesFromHint(
        self: *DocStore,
        alloc: Allocator,
        from_sequence: u64,
        hint: change_journal_mod.TargetHint,
    ) ![]backend_types.ReplayEntry {
        return try self.iterateReplayEntriesFromOrdinal(alloc, from_sequence, replayHintOrdinal(hint));
    }

    pub fn forEachReplayEntryFromHint(
        self: *DocStore,
        from_sequence: u64,
        hint: change_journal_mod.TargetHint,
        ctx: anytype,
        comptime callback: fn (@TypeOf(ctx), u64, []const u8) anyerror!void,
    ) !void {
        return try self.forEachReplayEntryFromOrdinal(from_sequence, replayHintOrdinal(hint), ctx, callback);
    }

    pub fn forEachReplayFrom(
        self: *DocStore,
        from_sequence: u64,
        ctx: anytype,
        comptime callback: fn (@TypeOf(ctx), u64, []const u8) anyerror!void,
    ) !void {
        return try self.forEachReplayEntryFromOrdinal(from_sequence, internal_keys.replay_all_kind, ctx, callback);
    }

    pub fn forEachReplayFromMatchingHintMask(
        self: *DocStore,
        from_sequence: u64,
        required_hint_mask: u8,
        callback_ctx: *anyopaque,
        callback: backend_erased.Store.ReplayCallback,
    ) !void {
        var stats = ReplayIterationStats{};
        return try self.forEachReplayFromMatchingHintMaskWithStats(from_sequence, required_hint_mask, callback_ctx, callback, &stats);
    }

    pub fn forEachReplayFromMatchingHintMaskWithStats(
        self: *DocStore,
        from_sequence: u64,
        required_hint_mask: u8,
        callback_ctx: *anyopaque,
        callback: backend_erased.Store.ReplayCallback,
        stats: *ReplayIterationStats,
    ) !void {
        const Context = struct {
            callback_ctx: *anyopaque,
            callback: backend_erased.Store.ReplayCallback,

            fn pass(self_ctx: *@This(), sequence: u64, payload: []const u8) !void {
                try self_ctx.callback(self_ctx.callback_ctx, sequence, payload);
            }
        };

        var ctx = Context{
            .callback_ctx = callback_ctx,
            .callback = callback,
        };
        const lane_stats = if (required_hint_mask == 0)
            try self.forEachReplayLaneFrom(internal_keys.replay_all_kind, from_sequence, 0, &ctx, Context.pass)
        else if (replayHintFromSingleMask(required_hint_mask)) |hint|
            try self.forEachReplayLaneFrom(replayHintOrdinal(hint), from_sequence, 0, &ctx, Context.pass)
        else
            return error.Unsupported;
        stats.scanned_entries += lane_stats.scanned_entries;
        stats.matched_entries += lane_stats.matched_entries;
        stats.last_sequence = lane_stats.last_sequence;
        stats.scan_batches += lane_stats.scan_batches;
        stats.fallback_used = lane_stats.fallback_used;
    }

    pub fn forEachReplayFromMatchingHint(
        self: *DocStore,
        from_sequence: u64,
        hint: change_journal_mod.TargetHint,
        ctx: anytype,
        comptime callback: fn (@TypeOf(ctx), u64, []const u8) anyerror!void,
    ) !void {
        return try self.forEachReplayEntryFromHint(from_sequence, hint, ctx, callback);
    }

    /// Back-compat full drain, used directly by low-level tests: loop bounded
    /// chunks until retirement catches up to `up_to_sequence` (inclusive) or
    /// there is nothing left to do.
    pub fn truncateReplayUpTo(self: *DocStore, alloc: Allocator, up_to_sequence: u64) !void {
        while (true) {
            const stats = try self.retireReplaySlice(alloc, up_to_sequence, default_retirement_budget);
            if (stats.done) return;
        }
    }

    /// WS5: raise the foreground retirement watermark. Foreground/ack
    /// callers only ever call this -- never `retireReplaySlice` directly --
    /// so a write's acknowledgement never pays for a physical delete.
    pub fn requestRetirement(self: *DocStore, min_progress: u64) void {
        self.retirement_queue.request(min_progress);
    }

    /// WS5: gate which hinted lanes future appends write. Derived from the
    /// DB layer's consumer catalog (see replay_reference.zig); callers that
    /// never call this keep the safe all-hints default.
    pub fn setActiveConsumerHintMask(self: *DocStore, mask: u8) void {
        self.active_consumer_hint_mask.store(mask, .release);
    }

    /// WS5: the DB layer calls this every time it recomputes
    /// `min_applied` (alongside `setActiveConsumerHintMask`, same call
    /// site), so `serviceRetirement` below always clamps against a
    /// reasonably fresh cross-consumer minimum instead of trusting
    /// whatever ceiling a `requestRetirement` caller happened to pass.
    pub fn noteSafeRetirementWatermark(self: *DocStore, min_consumer_progress: u64) void {
        self.known_safe_retirement_watermark.store(min_consumer_progress, .release);
    }

    /// WS5 (a): register (or clear, with `null`) the consumer-generic
    /// clamp callback `serviceRetirement` additionally consults. See
    /// `extra_consumer_progress_fn`'s doc comment. Idempotent and cheap
    /// (two pointer stores); safe to call on every retirement-adjacent
    /// pass, not just once at open.
    pub fn setExtraConsumerProgressProvider(self: *DocStore, ctx: ?*anyopaque, fn_: ?ExtraConsumerProgressFn) void {
        self.extra_consumer_progress_ctx = ctx;
        self.extra_consumer_progress_fn = fn_;
    }

    pub fn replayCreditCapacity(self: *const DocStore) u64 {
        return self.journal_credit_capacity_bytes -| self.journal_credit_progress_reserve_bytes;
    }

    pub fn setJournalCreditPolicy(self: *DocStore, capacity_bytes: u64, progress_reserve_bytes: u64) void {
        self.journal_credit_capacity_bytes = capacity_bytes;
        self.journal_credit_progress_reserve_bytes = progress_reserve_bytes;
    }

    /// WS5 owner-only retirement entry point: one bounded, single-transaction
    /// chunk, across every lane, draining the watermark `requestRetirement`
    /// raised. The caller must already know it is the active owner (the Lite
    /// path-lease holder or the Raft leader) -- `is_owner` is not derived
    /// here, it is asserted, so a caller cannot mistake a skipped turn for a
    /// completed one.
    ///
    /// `requestRetirement` callers (foreground acks, replay catch-up, a
    /// caller's own just-applied sequence) raise a *requested* ceiling; they
    /// are never required to prove it is safe. Per `clampRetireTarget`'s doc
    /// comment, the owner must independently clamp to whatever every
    /// registered consumer has actually applied before physically deleting
    /// anything: `apply_state.minAppliedSequenceAcrossAllConsumers` (managed
    /// indexes) and `extra_consumer_progress_fn` (every other journal
    /// consumer kind: enrichments, resolvers/promotions, and anything else
    /// the DB layer registers) are that clamp, both read fresh every call.
    /// Their defaults (`maxInt(u64)`/no registration) preserve the
    /// historical unclamped behavior for a store with no such consumers.
    pub fn serviceRetirement(self: *DocStore, alloc: Allocator, is_owner: bool, budget: replay_chunks.RetirementBudget) !replay_chunks.RetirementStats {
        if (!is_owner) return error.RetirementRequiresOwner;
        const target = try self.retirement_queue.captureTarget(alloc, self, .inclusive) orelse return .{ .done = false };
        return try self.retireReplaySlice(alloc, target, budget);
    }

    const ReplayRetirementPlan = struct {
        stats: replay_chunks.RetirementStats = .{},
        deletes: std.ArrayListUnmanaged([internal_keys.replay_key_len]u8) = .empty,
        first_deleted: [replay_credit_lanes.len]?u64 = @splat(null),
        deleted_through: [replay_credit_lanes.len]u64 = @splat(0),
        heads: ?ReplayCreditLaneHeads = null,

        fn reset(plan: *ReplayRetirementPlan) void {
            plan.stats = .{};
            plan.deletes.clearRetainingCapacity();
            plan.first_deleted = @splat(null);
            plan.deleted_through = @splat(0);
            plan.heads = null;
        }
    };

    fn planReplayRetirement(
        txn: anytype,
        plan: *ReplayRetirementPlan,
        alloc: Allocator,
        up_to_sequence: u64,
        budget: replay_chunks.RetirementBudget,
        initial_heads: ?ReplayCreditLaneHeads,
        next: u64,
    ) !void {
        {
            var cursor = try txn.openPhysicalCursorAdapter();
            defer cursor.close();
            cursor.boundPersistedRunBlockResidency();
            cursor.setLengthOnly();
            // Keep hinted lanes ahead of the all-record lane.
            for (1..replay_credit_lanes.len + 1) |turn| {
                const lane = turn % replay_credit_lanes.len;
                const kind = replay_credit_lanes[lane];
                const from = if (initial_heads) |heads| replayCreditLaneStart(&heads, lane) else 0;
                if (from > up_to_sequence) continue;
                const lower = internal_keys.replayRangeLower(kind, from);
                const lane_end = internal_keys.replayRangeUpper(kind);
                const cutoff = internal_keys.replayRangeLower(kind, up_to_sequence +| 1);
                cursor.setUpperBound(if (up_to_sequence == std.math.maxInt(u64)) &lane_end else &cutoff);
                defer cursor.setUpperBound(null);
                var entry = try cursor.seekAtOrAfter(&lower);
                while (entry) |kv| : (entry = try cursor.next()) {
                    const sequence = internal_keys.parseReplayEntrySequence(kv.key, kind) orelse break;
                    if (sequence > up_to_sequence) break;
                    try plan.deletes.append(alloc, kv.key[0..internal_keys.replay_key_len].*);
                    plan.stats.keys_deleted += 1;
                    plan.stats.bytes_deleted += kv.key.len + cursor.valueLen(kv);
                    plan.stats.retired_through = @max(plan.stats.retired_through, sequence);
                    if (plan.first_deleted[lane] == null) plan.first_deleted[lane] = sequence;
                    plan.deleted_through[lane] = sequence + 1;
                    if (plan.stats.keys_deleted >= budget.max_keys or plan.stats.bytes_deleted >= budget.max_bytes) {
                        plan.stats.done = false;
                        break;
                    }
                }
                if (!plan.stats.done) break;
            }
        }
        if (plan.deletes.items.len == 0) return;
        if (initial_heads) |old_heads| {
            var heads = old_heads;

            {
                var cursor = try txn.openPhysicalCursorAdapter();
                defer cursor.close();
                cursor.setKeysOnly();
                for (replay_credit_lanes, plan.deleted_through, 0..) |kind, from, i| {
                    if (from == 0) continue;
                    const head = try seekReplayCreditLaneHead(&cursor, kind, from);
                    std.mem.writeInt(u64, replayCreditLaneHead(&heads, i), head, .little);
                    std.mem.writeInt(u64, replayCreditLaneFloor(&heads, i), if (head == 0) @max(from, next) else 0, .little);
                }
            }
            plan.heads = heads;
        }
    }

    fn replayRetirementPrefixesUnchanged(txn: anytype, plan: *const ReplayRetirementPlan) !bool {
        // Compatible writers can retire a lane without updating the
        // witness. Verify the physical prefix while holding the gate.
        var cursor = try txn.openPhysicalCursorAdapter();
        defer cursor.close();
        cursor.setKeysOnly();
        for (replay_credit_lanes, plan.first_deleted) |kind, first| {
            const sequence = first orelse continue;
            if (try seekReplayCreditLaneHead(&cursor, kind, 0) != sequence + 1) return false;
        }
        return true;
    }

    /// Appends advance the sequence and retirement changes the first key
    /// of each affected lane. Validate both before publishing a read plan.
    /// If they changed, replan once under writer serialization.
    fn retireReplaySlice(
        self: *DocStore,
        alloc: Allocator,
        up_to_sequence: u64,
        budget: replay_chunks.RetirementBudget,
    ) !replay_chunks.RetirementStats {
        if (up_to_sequence == 0 or !(try self.hasReplayEntries())) return .{};

        var plan: ReplayRetirementPlan = .{};
        defer plan.deletes.deinit(alloc);
        try plan.deletes.ensureTotalCapacityPrecise(alloc, @min(budget.max_keys, replay_truncate_batch_keys));

        const lanes_witnessed = !self.sharedReplayLane();
        var observed_heads: ?ReplayCreditLaneHeads = null;
        var observed_next: u64 = 0;
        {
            var read = try self.beginReadTxnWithBlockCacheAdmission(.transient);
            defer read.abort();
            if (lanes_witnessed) observed_heads = try storedReplayCreditLaneHeads(&read);
            observed_next = try replayCreditNextSequence(&read);
            try planReplayRetirement(&read, &plan, alloc, up_to_sequence, budget, observed_heads, observed_next);
            if (plan.deletes.items.len == 0) return plan.stats;
        }

        var batch = try self.beginWriteBatchWithOptions(.{ .block_cache_admission = .transient });
        var committed = false;
        defer if (!committed) batch.abort();
        const txn = batch.asTxn();
        const initial_heads = if (lanes_witnessed) try storedReplayCreditLaneHeads(txn) else null;
        const next = try replayCreditNextSequence(txn);
        const append_preserves_range = observed_next == next or (next > observed_next and observed_next > up_to_sequence);
        var reusable = false;
        const protected_credit = lanes_witnessed and try replay_journal_format.state(txn) == .protected_credit;
        if (!protected_credit and append_preserves_range and
            (!lanes_witnessed or (observed_heads != null and initial_heads != null)))
        {
            reusable = try replayRetirementPrefixesUnchanged(txn, &plan);
        }
        if ((protected_credit or reusable) and observed_heads != null and initial_heads != null and append_preserves_range) {
            const before = observed_heads.?;
            const current = initial_heads.?;
            reusable = true;
            for (plan.deleted_through, 0..) |from, lane| {
                if (from == 0) continue;
                const start = lane * 16;
                if (!std.mem.eql(u8, before[start..][0..16], current[start..][0..16])) {
                    reusable = false;
                    break;
                }
            }
            if (reusable) {
                const heads = &plan.heads.?;
                var cursor: ?backend_erased.Cursor = null;
                defer if (cursor) |*open_cursor| open_cursor.close();
                for (replay_credit_lanes, plan.deleted_through, 0..) |kind, from, lane| {
                    const start = lane * 16;
                    if (from == 0) {
                        heads[start..][0..16].* = current[start..][0..16].*;
                    } else if (observed_next != next and std.mem.readInt(u64, replayCreditLaneHead(heads, lane), .little) == 0) {
                        if (cursor == null) {
                            cursor = try txn.openPhysicalCursorAdapter();
                            cursor.?.setKeysOnly();
                        }
                        const head = try seekReplayCreditLaneHead(&cursor.?, kind, from);
                        std.mem.writeInt(u64, replayCreditLaneHead(heads, lane), head, .little);
                        std.mem.writeInt(u64, replayCreditLaneFloor(heads, lane), if (head == 0) @max(from, next) else 0, .little);
                    }
                }
            }
        }
        if (!reusable) {
            plan.reset();
            try planReplayRetirement(txn, &plan, alloc, up_to_sequence, budget, initial_heads, next);
            if (plan.deletes.items.len == 0) return plan.stats;
        }

        for (plan.deletes.items) |*key| try batch.delete(key);
        plan.stats.no_op = false;
        var ledger = try loadJournalCreditLedger(&batch);
        ledger = ledger.released(plan.stats.bytes_deleted, plan.stats.keys_deleted);
        if (plan.heads) |*heads| {
            try txn.put(&internal_keys.journal_credit_lane_heads_key, heads);
            if (try replay_journal_format.state(txn) == .protected_credit)
                try storeProtectedReplayCredit(txn, ledger, heads, next)
            else
                try storeCompatibleReplayCredit(txn, ledger);
        } else try storeJournalCreditLedger(&batch, ledger);

        try batch.commit();
        committed = true;
        return plan.stats;
    }

    const replay_truncate_batch_keys: usize = 4096;
    const default_retirement_budget = replay_chunks.RetirementBudget{
        .max_keys = replay_truncate_batch_keys,
        .max_bytes = replay_chunks.RetirementBudget.default_max_bytes,
    };

    /// Scan all keys with the given prefix. Caller owns returned slices.
    pub fn scanPrefix(self: *DocStore, alloc: Allocator, prefix: []const u8) ![]OwnedKVPair {
        var txn = try self.beginReadTxn();
        defer txn.abort();

        return try scanPrefixTxn(alloc, &txn, prefix);
    }

    /// Scan a prefix from an existing point-in-time read transaction.
    pub fn scanPrefixTxn(alloc: Allocator, txn: *Txn, prefix: []const u8) ![]OwnedKVPair {
        var cur = try txn.openForwardPrefixCursor(prefix);
        defer cur.close();

        var results = std.ArrayListUnmanaged(OwnedKVPair).empty;
        errdefer {
            for (results.items) |item| {
                alloc.free(item.key);
                alloc.free(item.value);
            }
            results.deinit(alloc);
        }

        // Seek to first key >= prefix
        const first = (try cur.seekAtOrAfter(prefix)) orelse return try alloc.dupe(OwnedKVPair, results.items);

        if (std.mem.startsWith(u8, first.key, prefix)) {
            try appendOwnedKVPairCopy(alloc, &results, first.key, first.value);
        } else {
            return try alloc.dupe(OwnedKVPair, results.items);
        }

        var entry = try cur.next();
        while (entry) |kv| : (entry = try cur.next()) {
            if (!std.mem.startsWith(u8, kv.key, prefix)) break;
            try appendOwnedKVPairCopy(alloc, &results, kv.key, kv.value);
        }

        const owned = try alloc.dupe(OwnedKVPair, results.items);
        results.deinit(alloc);
        return owned;
    }

    /// Scan up to `limit` keys with the given prefix after `after_key`.
    /// Caller owns returned slices.
    pub fn scanPrefixPage(
        self: *DocStore,
        alloc: Allocator,
        prefix: []const u8,
        after_key: ?[]const u8,
        limit: usize,
    ) ![]OwnedKVPair {
        return (try self.scanPrefixPageBytes(alloc, prefix, after_key, limit, std.math.maxInt(usize))).entries;
    }

    /// Copy complete records up to a combined key/value byte budget. A single
    /// oversized first record still advances the cursor.
    pub fn scanPrefixPageBytes(
        self: *DocStore,
        alloc: Allocator,
        prefix: []const u8,
        after_key: ?[]const u8,
        limit: usize,
        max_bytes: usize,
    ) !struct { entries: []OwnedKVPair, byte_limited: bool } {
        if (limit == 0) return .{ .entries = &.{}, .byte_limited = false };

        var txn = try self.beginReadTxn();
        defer txn.abort();

        var cur = try txn.openForwardPrefixCursor(prefix);
        defer cur.close();

        var results = std.ArrayListUnmanaged(OwnedKVPair).empty;
        errdefer {
            for (results.items) |item| {
                alloc.free(item.key);
                alloc.free(item.value);
            }
            results.deinit(alloc);
        }

        const bounded_after_key = if (after_key) |key| if (std.mem.startsWith(u8, key, prefix)) key else null else null;
        const seek_key = bounded_after_key orelse prefix;
        var remaining = max_bytes;
        var byte_limited = false;
        var entry = (try cur.seekAtOrAfter(seek_key)) orelse return .{ .entries = &.{}, .byte_limited = false };
        while (true) {
            if (!std.mem.startsWith(u8, entry.key, prefix)) break;
            if (bounded_after_key == null or std.mem.order(u8, entry.key, bounded_after_key.?) == .gt) {
                const size = entry.key.len +| entry.value.len;
                if (results.items.len != 0 and size > remaining) {
                    byte_limited = true;
                    break;
                }
                try appendOwnedKVPairCopy(alloc, &results, entry.key, entry.value);
                remaining -|= size;
                if (results.items.len >= limit) break;
                if (remaining == 0) {
                    byte_limited = true;
                    break;
                }
            }
            entry = (try cur.next()) orelse break;
        }

        const owned = try alloc.dupe(OwnedKVPair, results.items);
        results.deinit(alloc);
        return .{ .entries = owned, .byte_limited = byte_limited };
    }

    /// Scan only keys with the given prefix after `after_key`. Unlike
    /// `scanPrefixPage`, this never copies values into the caller allocator;
    /// maintenance cursors can therefore discover a very large value without
    /// transiently materializing it before their own admission checks run.
    pub fn scanPrefixKeysPage(
        self: *DocStore,
        alloc: Allocator,
        prefix: []const u8,
        after_key: ?[]const u8,
        limit: usize,
    ) ![][]u8 {
        if (limit == 0) return try alloc.dupe([]u8, &.{});

        var txn = try self.beginReadTxn();
        defer txn.abort();

        return scanPrefixKeysPageTxn(alloc, &txn, prefix, after_key, limit);
    }

    pub fn scanPrefixKeysPageTxn(alloc: Allocator, txn: *Txn, prefix: []const u8, after_key: ?[]const u8, limit: usize) ![][]u8 {
        if (limit == 0) return try alloc.dupe([]u8, &.{});
        var cur = try txn.openPhysicalKeyCursorAdapter();
        defer cur.close();

        var results = std.ArrayListUnmanaged([]u8).empty;
        errdefer {
            for (results.items) |key| alloc.free(key);
            results.deinit(alloc);
        }

        const bounded_after_key = if (after_key) |key| if (std.mem.startsWith(u8, key, prefix)) key else null else null;
        const seek_key = bounded_after_key orelse prefix;
        var entry = (try cur.seekAtOrAfter(seek_key)) orelse return try results.toOwnedSlice(alloc);
        while (true) {
            if (!std.mem.startsWith(u8, entry.key, prefix)) break;
            if (bounded_after_key == null or std.mem.order(u8, entry.key, bounded_after_key.?) == .gt) {
                try results.ensureUnusedCapacity(alloc, 1);
                results.appendAssumeCapacity(try alloc.dupe(u8, entry.key));
                if (results.items.len >= limit) break;
            }
            entry = (try cur.next()) orelse break;
        }
        return try results.toOwnedSlice(alloc);
    }

    /// Scan keys in [lower, upper). Caller owns returned slices.
    pub fn scanRange(self: *DocStore, alloc: Allocator, lower: []const u8, upper: []const u8) ![]OwnedKVPair {
        var txn = try self.beginReadTxn();
        defer txn.abort();

        return try scanRangeTxn(alloc, &txn, lower, upper);
    }

    /// Scan a range from an existing point-in-time read transaction.
    pub fn scanRangeTxn(alloc: Allocator, txn: *Txn, lower: []const u8, upper: []const u8) ![]OwnedKVPair {
        var cur = try txn.openCursor();
        defer cur.close();
        cur.setUpperBound(if (upper.len > 0) upper else null);

        var results = std.ArrayListUnmanaged(OwnedKVPair).empty;
        errdefer {
            for (results.items) |item| {
                alloc.free(item.key);
                alloc.free(item.value);
            }
            results.deinit(alloc);
        }

        // Seek to first key >= lower, or first key in the DB when lower is empty.
        const first = if (lower.len == 0)
            (try cur.first()) orelse return try alloc.dupe(OwnedKVPair, results.items)
        else
            (try cur.seekAtOrAfter(lower)) orelse return try alloc.dupe(OwnedKVPair, results.items);

        if (upper.len > 0 and std.mem.order(u8, first.key, upper) != .lt) {
            return try alloc.dupe(OwnedKVPair, results.items);
        }

        try appendOwnedKVPairCopy(alloc, &results, first.key, first.value);

        var entry = try cur.next();
        while (entry) |kv| : (entry = try cur.next()) {
            if (upper.len > 0 and std.mem.order(u8, kv.key, upper) != .lt) break;
            try appendOwnedKVPairCopy(alloc, &results, kv.key, kv.value);
        }

        const owned = try alloc.dupe(OwnedKVPair, results.items);
        results.deinit(alloc);
        return owned;
    }

    /// Scan only keys in [lower, upper). This avoids copying document values
    /// when callers need an atomic delete set for generation replacement.
    pub fn scanRangeKeys(self: *DocStore, alloc: Allocator, lower: []const u8, upper: []const u8) ![][]u8 {
        var txn = try self.beginReadTxn();
        defer txn.abort();

        var cur = try txn.openPhysicalCursorAdapter();
        defer cur.close();
        cur.setUpperBound(if (upper.len > 0) upper else null);

        var keys = std.ArrayListUnmanaged([]u8).empty;
        errdefer {
            for (keys.items) |key| alloc.free(key);
            keys.deinit(alloc);
        }
        var entry = if (lower.len == 0) try cur.first() else try cur.seekAtOrAfter(lower);
        while (entry) |kv| : (entry = try cur.next()) {
            if (upper.len > 0 and std.mem.order(u8, kv.key, upper) != .lt) break;
            const key = try alloc.dupe(u8, kv.key);
            errdefer alloc.free(key);
            try keys.append(alloc, key);
        }
        return try keys.toOwnedSlice(alloc);
    }

    pub fn findMedianKey(self: *DocStore, alloc: Allocator, lower: []const u8, upper: []const u8, options: ScanOptions) ![]u8 {
        var txn = try self.beginReadTxn();
        defer txn.abort();

        const visible_count = try countVisibleRange(&txn, lower, upper, options);
        if (visible_count == 0) return error.NotFound;

        return try copyVisibleKeyAtIndex(&txn, alloc, lower, upper, options, visible_count / 2);
    }

    // ====================================================================
    // Streaming scan — constant memory, callback-based
    // ====================================================================

    pub const ScanOptions = struct {
        /// The visitor consumes only keys. Skip both artifact and row-heap I/O.
        keys_only: bool = false,
        physical_payloads: bool = false,
        /// Return true to skip this key (callback not invoked).
        skip_fn: ?*const fn (key: []const u8) bool = null,
        reverse: bool = false,
        /// When set, scan starts at the first key strictly greater than lower.
        lower_exclusive: bool = false,
    };

    pub const ScanAction = enum { @"continue", stop };

    pub const ScanWithContextCallback = *const fn (
        ctx: ?*anyopaque,
        key: []const u8,
        value: []const u8,
    ) anyerror!ScanAction;

    /// Streaming scan over [lower, upper). Constant memory — callback sees
    /// borrowed storage slices directly (valid only for duration of call).
    /// If upper is empty, scans to end of database.
    pub fn scan(
        self: *DocStore,
        lower: []const u8,
        upper: []const u8,
        options: ScanOptions,
        callback: *const fn (key: []const u8, value: []const u8) anyerror!ScanAction,
    ) !void {
        const Adapter = struct {
            callback: *const fn (key: []const u8, value: []const u8) anyerror!ScanAction,

            fn run(ctx: ?*anyopaque, key: []const u8, value: []const u8) anyerror!ScanAction {
                const adapter: *@This() = @ptrCast(@alignCast(ctx orelse return error.InvalidArgument));
                return try adapter.callback(key, value);
            }
        };
        var adapter = Adapter{ .callback = callback };
        return try self.scanWithContext(lower, upper, options, &adapter, Adapter.run);
    }

    pub fn scanWithContext(
        self: *DocStore,
        lower: []const u8,
        upper: []const u8,
        options: ScanOptions,
        ctx: ?*anyopaque,
        callback: ScanWithContextCallback,
    ) !void {
        var txn = try self.beginReadTxn();
        defer txn.abort();
        try self.scanReadTxnWithContext(&txn, lower, upper, options, ctx, callback);
    }

    /// Privileged scan used only to roll back a publication while ordinary
    /// readers remain fenced. Recovery-required still blocks this handle.
    pub fn scanPortableImportRollbackWithContext(
        self: *DocStore,
        lower: []const u8,
        upper: []const u8,
        options: ScanOptions,
        ctx: ?*anyopaque,
        callback: ScanWithContextCallback,
    ) !void {
        try self.ensurePortableImportOperational();
        var txn = try self.beginReadTxnUnchecked();
        defer txn.abort();
        try self.scanReadTxnWithContext(&txn, lower, upper, options, ctx, callback);
    }

    /// Row-only owner traversal. Never advance through an owner's artifact
    /// tail: seek directly to the next encoded document prefix. Checkpoints
    /// run once per owner, including artifact-only owners, so cancellation and
    /// maintenance budgets do not depend on finding another live row.
    pub fn scanRelationalRowsReadTxnWithContext(
        self: *DocStore,
        txn: *Txn,
        lower: []const u8,
        upper: []const u8,
        ctx: ?*anyopaque,
        checkpoint: *const fn (?*anyopaque, []const u8) anyerror!ScanAction,
        callback: ScanWithContextCallback,
    ) !void {
        return self.scanRowKindReadTxnWithContext(txn, lower, upper, false, internal_keys.relational_row_kind, ctx, checkpoint, callback);
    }

    pub fn scanDocumentRowsReadTxnWithContext(
        self: *DocStore,
        txn: *Txn,
        lower: []const u8,
        upper: []const u8,
        ctx: ?*anyopaque,
        checkpoint: *const fn (?*anyopaque, []const u8) anyerror!ScanAction,
        callback: ScanWithContextCallback,
    ) !void {
        return self.scanRowKindReadTxnWithContext(txn, lower, upper, false, internal_keys.primary_kind, ctx, checkpoint, callback);
    }

    /// Visit one physical source row per owner, skipping artifact tails.
    pub fn scanStoredDocumentRowsReadTxnWithContext(
        self: *DocStore,
        txn: *Txn,
        lower: []const u8,
        upper: []const u8,
        reverse: bool,
        ctx: ?*anyopaque,
        checkpoint: *const fn (?*anyopaque, []const u8) anyerror!ScanAction,
        callback: ScanWithContextCallback,
    ) !void {
        if (reverse) return self.scanStoredDocumentRowsReverse(txn, lower, upper, ctx, checkpoint, callback);
        return self.scanRowKindReadTxnWithContext(txn, lower, upper, false, null, ctx, checkpoint, callback);
    }

    /// Visit primary IDs without resolving document payloads or walking
    /// each document's artifacts. The callback receives an empty value.
    pub fn scanDocumentKeysReadTxnWithContext(
        self: *DocStore,
        txn: *Txn,
        lower: []const u8,
        upper: []const u8,
        ctx: ?*anyopaque,
        callback: ScanWithContextCallback,
    ) !void {
        return self.scanRowKindReadTxnWithContext(txn, lower, upper, true, internal_keys.primary_kind, ctx, null, callback);
    }

    fn scanStoredDocumentRowsReverse(
        self: *DocStore,
        txn: *Txn,
        lower: []const u8,
        upper: []const u8,
        ctx: ?*anyopaque,
        checkpoint: *const fn (?*anyopaque, []const u8) anyerror!ScanAction,
        callback: ScanWithContextCallback,
    ) !void {
        var cursor = try txn.openPhysicalCursorAdapter();
        defer cursor.close();
        const end = if (upper.len != 0) upper else &[_]u8{internal_keys.user_namespace + 1};
        cursor.setUpperBound(end);
        var candidate: std.ArrayListUnmanaged(u8) = .empty;
        defer candidate.deinit(self.alloc);
        var entry = try cursor.seekAtOrBefore(end);
        while (entry) |item| {
            if (std.mem.order(u8, item.key, end) != .lt) {
                entry = try cursor.prev();
                continue;
            }
            if (std.mem.order(u8, item.key, lower) == .lt or !internal_keys.isInternalUserKey(item.key)) return;
            const term = internal_keys.findComponentTerminator(item.key, 1) orelse return error.InvalidInternalUserKey;
            candidate.clearRetainingCapacity();
            try candidate.appendSlice(self.alloc, item.key[0 .. term + 2]);
            try candidate.append(self.alloc, internal_keys.relational_row_kind);
            if (try checkpoint(ctx, candidate.items) == .stop) return;
            for ([_]u8{ internal_keys.relational_row_kind, internal_keys.primary_kind }) |kind| {
                candidate.items[term + 2] = kind;
                const row = (try cursor.seekAtOrBefore(candidate.items)) orelse continue;
                if (std.mem.eql(u8, row.key, candidate.items)) {
                    if (try callback(ctx, row.key, row.value) == .stop) return;
                    break;
                }
            }
            entry = try cursor.seekAtOrBefore(candidate.items[0 .. term + 2]);
        }
    }

    fn scanRowKindReadTxnWithContext(
        self: *DocStore,
        txn: *Txn,
        lower: []const u8,
        upper: []const u8,
        keys_only: bool,
        row_kind: ?u8,
        ctx: ?*anyopaque,
        checkpoint: ?*const fn (?*anyopaque, []const u8) anyerror!ScanAction,
        callback: ScanWithContextCallback,
    ) !void {
        var cursor = if (keys_only) try txn.openPhysicalKeyCursorAdapter() else if (row_kind == null) try txn.openPhysicalCursorAdapter() else try txn.openCursor();
        defer cursor.close();
        const end = if (upper.len != 0) upper else &[_]u8{internal_keys.user_namespace + 1};
        cursor.setUpperBound(end);
        const owner_start = &[_]u8{internal_keys.user_namespace};
        const start = if (std.mem.order(u8, lower, owner_start) == .lt) owner_start else lower;
        if (std.mem.order(u8, start, end) != .lt) return;
        var candidate = std.ArrayListUnmanaged(u8).empty;
        defer candidate.deinit(self.alloc);
        var entry = try cursor.seekAtOrAfter(start);
        while (entry) |item| {
            if (std.mem.order(u8, item.key, end) != .lt or !internal_keys.isInternalUserKey(item.key)) return;
            const term = internal_keys.findComponentTerminator(item.key, 1) orelse return error.InvalidInternalUserKey;
            candidate.clearRetainingCapacity();
            try candidate.appendSlice(self.alloc, item.key[0 .. term + 2]);
            try candidate.append(self.alloc, row_kind orelse internal_keys.primary_kind);
            if (checkpoint) |check| if (try check(ctx, candidate.items) == .stop) return;
            var current = item;
            if (std.mem.order(u8, current.key, candidate.items) == .lt) {
                current = (try cursor.seekAtOrAfter(candidate.items)) orelse return;
                if (!std.mem.startsWith(u8, current.key, candidate.items[0 .. term + 2])) {
                    entry = current;
                    continue;
                }
            }
            if (row_kind == null and !std.mem.eql(u8, current.key, candidate.items)) {
                candidate.items[term + 2] = internal_keys.relational_row_kind;
                if (std.mem.order(u8, current.key, candidate.items) == .lt) {
                    current = (try cursor.seekAtOrAfter(candidate.items)) orelse return;
                    if (!std.mem.startsWith(u8, current.key, candidate.items[0 .. term + 2])) {
                        entry = current;
                        continue;
                    }
                }
            }
            if (std.mem.eql(u8, current.key, candidate.items)) {
                if (try callback(ctx, current.key, if (keys_only) "" else current.value) == .stop) return;
            }
            // The final byte of the escaped owner's terminator is zero.
            // Its successor skips this owner, not documents extending its ID.
            candidate.items.len = term + 2;
            candidate.items[term + 1] = 1;
            if (std.mem.order(u8, candidate.items, end) != .lt) return;
            entry = try cursor.seekAtOrAfter(candidate.items);
        }
    }

    /// Copy a bounded page from a caller-owned snapshot. Keeping the transaction
    /// across pages preserves its source sequence during concurrent writes.
    pub fn scanReadTxnPage(
        self: *DocStore,
        alloc: Allocator,
        txn: *Txn,
        lower: []const u8,
        lower_exclusive: bool,
        upper: []const u8,
        max_items: usize,
        max_bytes: usize,
    ) !backend_scan.RangePage {
        if (max_items == 0 or max_bytes == 0) return error.InvalidArgument;
        const Context = struct {
            alloc: Allocator,
            lower: []const u8,
            exclusive: bool,
            max_items: usize,
            max_bytes: usize,
            bytes: usize = 0,
            reached_end: bool = true,
            items: std.ArrayListUnmanaged(backend_scan.OwnedKVPair) = .empty,

            fn visit(raw: ?*anyopaque, key: []const u8, value: []const u8) anyerror!ScanAction {
                const ctx: *@This() = @ptrCast(@alignCast(raw.?));
                if (ctx.exclusive and std.mem.eql(u8, key, ctx.lower)) return .@"continue";
                const bytes = std.math.add(usize, key.len, value.len) catch return error.OutOfMemory;
                if (ctx.items.items.len > 0 and
                    (ctx.items.items.len >= ctx.max_items or ctx.bytes > ctx.max_bytes -| bytes))
                {
                    ctx.reached_end = false;
                    return .stop;
                }
                const owned_key = try ctx.alloc.dupe(u8, key);
                errdefer ctx.alloc.free(owned_key);
                const owned_value = try ctx.alloc.dupe(u8, value);
                errdefer ctx.alloc.free(owned_value);
                try ctx.items.append(ctx.alloc, .{ .key = owned_key, .value = owned_value });
                ctx.bytes +|= bytes;
                return .@"continue";
            }
        };
        var ctx = Context{ .alloc = alloc, .lower = lower, .exclusive = lower_exclusive, .max_items = max_items, .max_bytes = max_bytes };
        errdefer {
            for (ctx.items.items) |item| {
                alloc.free(item.key);
                alloc.free(item.value);
            }
            ctx.items.deinit(alloc);
        }
        try self.scanReadTxnWithContext(txn, lower, upper, .{}, &ctx, Context.visit);
        return .{ .items = try ctx.items.toOwnedSlice(alloc), .reached_end = ctx.reached_end };
    }

    pub fn scanReadTxnWithContext(
        self: *DocStore,
        txn: *Txn,
        lower: []const u8,
        upper: []const u8,
        options: ScanOptions,
        ctx: ?*anyopaque,
        callback: ScanWithContextCallback,
    ) !void {
        _ = self;
        var cur = if (options.keys_only)
            try txn.openPhysicalKeyCursorAdapter()
        else if (options.physical_payloads)
            try txn.openPhysicalCursorAdapter()
        else
            try txn.openCursor();
        defer cur.close();
        if (!options.reverse) {
            cur.setUpperBound(if (upper.len > 0) upper else null);

            // Seek to first key >= lower (use .first when lower is empty)
            const first = if (lower.len == 0)
                (try cur.first()) orelse return
            else
                (try cur.seekAtOrAfter(lower)) orelse return;

            // Check upper bound
            if (upper.len > 0 and std.mem.order(u8, first.key, upper) != .lt) return;

            // Process first entry
            if (!options.lower_exclusive or lower.len == 0 or !std.mem.eql(u8, first.key, lower)) {
                if (options.skip_fn == null or !options.skip_fn.?(first.key)) {
                    const action = try callback(ctx, first.key, first.value);
                    if (action == .stop) return;
                }
            }

            // Iterate remaining
            var entry = try cur.next();
            while (entry) |kv| : (entry = try cur.next()) {
                if (upper.len > 0 and std.mem.order(u8, kv.key, upper) != .lt) break;
                if (options.skip_fn) |skip| {
                    if (skip(kv.key)) continue;
                }
                const action = try callback(ctx, kv.key, kv.value);
                if (action == .stop) return;
            }
            return;
        }

        var entry = if (upper.len == 0)
            try cur.last()
        else
            try cur.seekAtOrBefore(upper);
        while (entry) |kv| {
            if (upper.len > 0 and std.mem.order(u8, kv.key, upper) != .lt) {
                entry = try cur.prev();
                continue;
            }
            if (lower.len > 0 and std.mem.order(u8, kv.key, lower) == .lt) break;
            if (options.skip_fn == null or !options.skip_fn.?(kv.key)) {
                const action = try callback(ctx, kv.key, kv.value);
                if (action == .stop) return;
            }
            entry = try cur.prev();
        }
    }

    /// Free results from scanPrefix or scanRange.
    pub fn freeResults(alloc: Allocator, results: []OwnedKVPair) void {
        for (results) |item| {
            alloc.free(item.key);
            alloc.free(item.value);
        }
        alloc.free(results);
    }
};

const RuntimeStoreHandle = struct {
    store: backend_erased.Store,
    owned: bool,
};

fn initRuntimeStore(alloc: Allocator, store: anytype) !RuntimeStoreHandle {
    const T = @TypeOf(store);
    if (T == backend_erased.Store) return .{ .store = store, .owned = true };
    if (T == *backend_erased.Store) return .{ .store = store.*, .owned = false };

    switch (@typeInfo(T)) {
        .pointer => |ptr| {
            if (@typeInfo(ptr.child) == .@"struct" and @hasDecl(ptr.child, "backendStore")) {
                return .{
                    .store = try backend_erased.storeFrom(alloc, store.backendStore()),
                    .owned = true,
                };
            }
        },
        .@"struct" => {
            if (@hasDecl(T, "backendStore")) {
                return .{
                    .store = try backend_erased.storeFrom(alloc, store.backendStore()),
                    .owned = true,
                };
            }
        },
        else => {},
    }

    return .{
        .store = try backend_erased.storeFrom(alloc, store),
        .owned = true,
    };
}

fn countVisibleRange(
    txn: *DocStore.Txn,
    lower: []const u8,
    upper: []const u8,
    options: DocStore.ScanOptions,
) !usize {
    var cur = try txn.openCursor();
    defer cur.close();

    const first = if (lower.len == 0)
        (try cur.first()) orelse return 0
    else
        (try cur.seekAtOrAfter(lower)) orelse return 0;

    if (upper.len > 0 and std.mem.order(u8, first.key, upper) != .lt) return 0;

    var count: usize = 0;
    var entry = first;
    while (true) {
        if (options.skip_fn) |skip| {
            if (!skip(entry.key)) count += 1;
        } else {
            count += 1;
        }

        entry = (try cur.next()) orelse break;
        if (upper.len > 0 and std.mem.order(u8, entry.key, upper) != .lt) break;
    }

    return count;
}

fn copyVisibleKeyAtIndex(
    txn: *DocStore.Txn,
    alloc: Allocator,
    lower: []const u8,
    upper: []const u8,
    options: DocStore.ScanOptions,
    target_index: usize,
) ![]u8 {
    var cur = try txn.openCursor();
    defer cur.close();

    var entry = if (lower.len == 0)
        (try cur.first()) orelse return error.NotFound
    else
        (try cur.seekAtOrAfter(lower)) orelse return error.NotFound;

    if (upper.len > 0 and std.mem.order(u8, entry.key, upper) != .lt) return error.NotFound;

    var count: usize = 0;
    while (true) {
        if (options.skip_fn) |skip| {
            if (!skip(entry.key)) {
                if (count == target_index) return try alloc.dupe(u8, entry.key);
                count += 1;
            }
        } else {
            if (count == target_index) return try alloc.dupe(u8, entry.key);
            count += 1;
        }

        entry = (try cur.next()) orelse break;
        if (upper.len > 0 and std.mem.order(u8, entry.key, upper) != .lt) break;
    }

    return error.NotFound;
}

// ============================================================================
// KeyEncoder — static key construction helpers
// ============================================================================

pub const KeyEncoder = struct {
    /// Build edge key: <source>:i:<indexName>:out:<edgeType>:<target>:o
    pub fn makeEdgeKey(buf: []u8, source: []const u8, index_name: []const u8, edge_type: []const u8, target: []const u8) []const u8 {
        const result = std.fmt.bufPrint(buf, "{s}:i:{s}:out:{s}:{s}:o", .{ source, index_name, edge_type, target }) catch unreachable;
        return result;
    }

    /// Build reverse edge key: <target>:i:<indexName>:in:<edgeType>:<source>:i
    pub fn makeReverseEdgeKey(buf: []u8, target: []const u8, index_name: []const u8, edge_type: []const u8, source: []const u8) []const u8 {
        const result = std.fmt.bufPrint(buf, "{s}:i:{s}:in:{s}:{s}:i", .{ target, index_name, edge_type, source }) catch unreachable;
        return result;
    }

    /// Build edge prefix for scanning: <key>:i:<indexName>:out:<edgeType>:
    /// If edge_type is empty, prefix is: <key>:i:<indexName>:out:
    pub fn makeEdgePrefix(buf: []u8, key: []const u8, index_name: []const u8, edge_type: []const u8) []const u8 {
        if (edge_type.len > 0) {
            return std.fmt.bufPrint(buf, "{s}:i:{s}:out:{s}:", .{ key, index_name, edge_type }) catch unreachable;
        }
        return std.fmt.bufPrint(buf, "{s}:i:{s}:out:", .{ key, index_name }) catch unreachable;
    }

    /// Build reverse edge prefix: <key>:i:<indexName>:in:<edgeType>:
    pub fn makeReverseEdgePrefix(buf: []u8, key: []const u8, index_name: []const u8, edge_type: []const u8) []const u8 {
        if (edge_type.len > 0) {
            return std.fmt.bufPrint(buf, "{s}:i:{s}:in:{s}:", .{ key, index_name, edge_type }) catch unreachable;
        }
        return std.fmt.bufPrint(buf, "{s}:i:{s}:in:", .{ key, index_name }) catch unreachable;
    }

    /// Build embedding key: <doc>:i:<indexName>:e
    pub fn makeEmbeddingKey(buf: []u8, doc_key: []const u8, index_name: []const u8) []const u8 {
        return std.fmt.bufPrint(buf, "{s}:i:{s}:e", .{ doc_key, index_name }) catch unreachable;
    }

    /// Build summary key: <doc>:i:<indexName>:s
    pub fn makeSummaryKey(buf: []u8, doc_key: []const u8, index_name: []const u8) []const u8 {
        return std.fmt.bufPrint(buf, "{s}:i:{s}:s", .{ doc_key, index_name }) catch unreachable;
    }

    /// Build chunk key: <doc>:i:<indexName>:<chunkID>:c
    pub fn makeChunkKey(buf: []u8, doc_key: []const u8, index_name: []const u8, chunk_id: u32) []const u8 {
        return std.fmt.bufPrint(buf, "{s}:i:{s}:{d}:c", .{ doc_key, index_name, chunk_id }) catch unreachable;
    }

    /// Build enrichment prefix: <doc>:e:<type>:<name>:
    pub fn makeEnrichmentPrefix(buf: []u8, doc_key: []const u8, enrichment_type: []const u8, enrichment_name: []const u8) []const u8 {
        return std.fmt.bufPrint(buf, "{s}:e:{s}:{s}:", .{ doc_key, enrichment_type, enrichment_name }) catch unreachable;
    }

    /// Build root enrichment prefix: <doc>:e:
    pub fn makeEnrichmentRootPrefix(buf: []u8, doc_key: []const u8) []const u8 {
        return std.fmt.bufPrint(buf, "{s}:e:", .{doc_key}) catch unreachable;
    }

    /// Build enrichment type prefix: <doc>:e:<type>:
    pub fn makeEnrichmentTypePrefix(buf: []u8, doc_key: []const u8, enrichment_type: []const u8) []const u8 {
        return std.fmt.bufPrint(buf, "{s}:e:{s}:", .{ doc_key, enrichment_type }) catch unreachable;
    }

    /// Build enrichment chunk key: <doc>:e:chunk:<name>:<chunkID>
    pub fn makeEnrichmentChunkKey(buf: []u8, doc_key: []const u8, enrichment_name: []const u8, chunk_id: u32) []const u8 {
        return std.fmt.bufPrint(buf, "{s}:e:chunk:{s}:{d}", .{ doc_key, enrichment_name, chunk_id }) catch unreachable;
    }

    /// Build enrichment embedding key: <base>:e:embedding:<name>
    pub fn makeEnrichmentEmbeddingKey(buf: []u8, base_key: []const u8, enrichment_name: []const u8) []const u8 {
        return std.fmt.bufPrint(buf, "{s}:e:embedding:{s}", .{ base_key, enrichment_name }) catch unreachable;
    }

    /// Range start sentinel: <key>:\x00
    pub fn keyRangeStart(buf: []u8, key: []const u8) []const u8 {
        @memcpy(buf[0..key.len], key);
        buf[key.len] = ':';
        buf[key.len + 1] = 0x00;
        return buf[0 .. key.len + 2];
    }

    /// Range end sentinel: <key>:\xFF
    pub fn keyRangeEnd(buf: []u8, key: []const u8) []const u8 {
        @memcpy(buf[0..key.len], key);
        buf[key.len] = ':';
        buf[key.len + 1] = 0xFF;
        return buf[0 .. key.len + 2];
    }

    /// Check if a key is an edge key (contains ":i:" and ends with ":o").
    pub fn isEdgeKey(key: []const u8) bool {
        if (key.len < 6) return false; // minimum: "x:i:y:o"
        if (key[key.len - 2] != ':' or key[key.len - 1] != 'o') return false;
        return std.mem.indexOf(u8, key, ":i:") != null;
    }

    /// Parsed edge key components.
    pub const ParsedEdgeKey = struct {
        source: []const u8,
        index_name: []const u8,
        edge_type: []const u8,
        target: []const u8,
    };

    /// Parse an outgoing edge key: <source>:i:<indexName>:out:<edgeType>:<target>:o
    /// Also handles reverse edge keys: <target>:i:<indexName>:in:<edgeType>:<source>:i
    pub fn parseEdgeKey(key: []const u8) ?ParsedEdgeKey {
        // Find ":i:" marker
        const idx_marker = std.mem.indexOf(u8, key, ":i:") orelse return null;
        const before = key[0..idx_marker];
        const after_marker = key[idx_marker + 3 ..]; // <indexName>:out/in:<edgeType>:<target>:o/i

        // Try outgoing: <indexName>:out:<edgeType>:<target>:o
        if (std.mem.indexOf(u8, after_marker, ":out:")) |out_pos| {
            const index_name = after_marker[0..out_pos];
            const after_out = after_marker[out_pos + 5 ..]; // <edgeType>:<target>:o
            // Must end with ":o"
            if (after_out.len < 2) return null;
            if (after_out[after_out.len - 2] != ':' or after_out[after_out.len - 1] != 'o') return null;
            const rest = after_out[0 .. after_out.len - 2]; // <edgeType>:<target>
            const type_end = std.mem.indexOf(u8, rest, ":") orelse return null;
            return .{
                .source = before,
                .index_name = index_name,
                .edge_type = rest[0..type_end],
                .target = rest[type_end + 1 ..],
            };
        }

        // Try incoming: <indexName>:in:<edgeType>:<source>:i
        if (std.mem.indexOf(u8, after_marker, ":in:")) |in_pos| {
            const index_name = after_marker[0..in_pos];
            const after_in = after_marker[in_pos + 4 ..]; // <edgeType>:<source>:i
            // Must end with ":i"
            if (after_in.len < 2) return null;
            if (after_in[after_in.len - 2] != ':' or after_in[after_in.len - 1] != 'i') return null;
            const rest = after_in[0 .. after_in.len - 2]; // <edgeType>:<source>
            const type_end = std.mem.indexOf(u8, rest, ":") orelse return null;
            return .{
                .source = rest[type_end + 1 ..],
                .index_name = index_name,
                .edge_type = rest[0..type_end],
                .target = before,
            };
        }

        return null;
    }
};

// ============================================================================
// Tests
// ============================================================================

var tmp_path_nonce: u64 = 0;

fn tmpPath(buf: []u8) [*:0]const u8 {
    const base = "/tmp/antfly-docstore-test-";
    const ts = platform_time.monotonicNs();
    const nonce = @atomicRmw(u64, &tmp_path_nonce, .Add, 1, .monotonic);
    const slice = std.fmt.bufPrint(buf, "{s}{d}-{d}\x00", .{ base, ts, nonce }) catch unreachable;
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    fs_paths.createDirPathPortable(io_impl.io(), std.mem.span(@as([*:0]const u8, @ptrCast(slice.ptr)))) catch unreachable;
    return @ptrCast(slice.ptr);
}

fn cleanupTmp(path: [*:0]const u8) void {
    var io_impl = std.Io.Threaded.init(std.heap.page_allocator, .{});
    defer io_impl.deinit();
    std.Io.Dir.cwd().deleteTree(io_impl.io(), std.mem.span(path)) catch {};
}

test "docstore committed history captures initial and final images atomically across batches and rollback" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 1024 });
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    const namespace: committed_history.frame.Namespace = @splat(7);
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(&internal_keys.identity_namespace_key, &namespace);
        try @import("source_authority.zig").bind(&txn, .native, namespace);
        try txn.commit();
    }
    const a = try internal_keys.documentKeyAlloc(alloc, "a");
    defer alloc.free(a);
    const b = try internal_keys.documentKeyAlloc(alloc, "b");
    defer alloc.free(b);
    try store.put(a, "original");
    try store.put(internal_keys.public_schema_json_key, "schema-one");
    var consumer: committed_history.Consumer = undefined;
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        consumer = try committed_history.admit(&txn, namespace, @splat(1), committed_history.default_limit, 1000, 1);
        try txn.commit();
    }
    {
        var batch = try store.beginWriteBatchWithOptions(.{ .capture_committed_rows = false });
        errdefer batch.abort();
        try batch.put(a, "copied");
        try batch.commit();
    }
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(a, "intermediate");
        try txn.put(a, "replacement");
        try txn.put(b, "inserted");
        try txn.commit();
    }
    {
        var txn = try store.beginWriteTxn();
        try txn.put(a, "aborted");
        txn.abort();
    }
    {
        var batch = try store.beginWriteBatch();
        errdefer batch.abort();
        try batch.put(internal_keys.public_schema_json_key, "schema-two");
        try batch.put(a, "final");
        try batch.delete(b);
        batch.history.history_commit_time_ns = 123456789;
        try batch.commit();
    }
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    var txn = try store.beginReadTxn();
    defer txn.abort();
    try std.testing.expectEqual(@as(u64, 2), (try committed_history.load(&txn)).?.latest);
    for (1..3) |sequence| {
        const descriptor_raw = try scratch.dupe(u8, try txn.get(&committed_history.recordKey(sequence)));
        const descriptor = try committed_history.frame.Descriptor.decode(descriptor_raw, namespace, sequence);
        var source = try committed_history.ChunkSource(DocStore.Txn).init(alloc, &txn, descriptor);
        defer source.deinit();
        var reader: committed_history.frame.Reader = .{ .descriptor = descriptor, .source = source.source() };
        const header = try reader.header(scratch);
        try std.testing.expectEqual(@as(i64, if (sequence == 1) 0 else 123456789), header.value.committed_at_ns);
        try std.testing.expectEqual(committed_history.frame.TransactionScope.root_local, header.value.transaction_scope);
        try std.testing.expectEqual(@as(u32, 2), header.count);
        try std.testing.expectEqualStrings("schema-one", header.value.schema_before.?);
        try std.testing.expectEqualStrings(if (sequence == 1) "schema-one" else "schema-two", header.value.schema_after.?);
        const first = (try reader.next(scratch)).?;
        try std.testing.expectEqualSlices(u8, a, first.key);
        try std.testing.expectEqualStrings(if (sequence == 1) "copied" else "replacement", first.before.?);
        try std.testing.expectEqualStrings(if (sequence == 1) "replacement" else "final", first.after.?);
        const second = (try reader.next(scratch)).?;
        try std.testing.expectEqualSlices(u8, b, second.key);
        if (sequence == 1) {
            try std.testing.expect(second.operation() == .insert);
            try std.testing.expectEqualStrings("inserted", second.after.?);
        } else {
            try std.testing.expect(second.operation() == .delete);
            try std.testing.expectEqualStrings("inserted", second.before.?);
        }
        try std.testing.expect((try reader.next(scratch)) == null);
    }
    try std.testing.expectEqual(@as(u64, 0), consumer.start);
}

test "docstore committed history reserves prepared effects before voting and releases with resolution" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 1024 });
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    const namespace: committed_history.frame.Namespace = @splat(8);
    var consumer: committed_history.Consumer = undefined;
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(&internal_keys.identity_namespace_key, &namespace);
        try @import("source_authority.zig").bind(&txn, .native, namespace);
        consumer = try committed_history.admit(&txn, namespace, @splat(1), 4 * 1024 * 1024, 1000, 1);
        try txn.commit();
    }
    const primary = try internal_keys.documentKeyAlloc(alloc, "row");
    defer alloc.free(primary);
    const intent = "\x00\x00__txn_intents__:" ++ "0123456789abcdef" ++ ":row";
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(intent, "\x00{\"id\":\"row\"}");
        try txn.commit();
    }
    {
        var txn = try store.beginReadTxn();
        defer txn.abort();
        const state = (try committed_history.load(&txn)).?;
        try std.testing.expect(state.reserved_bytes > 2 * 1024 * 1024);
        try std.testing.expectEqual(@as(u64, 0), state.latest);
    }
    const filler = try alloc.alloc(u8, 2560 * 1024);
    defer alloc.free(filler);
    @memset(filler, 'x');
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        try txn.put(primary, filler);
        try std.testing.expectError(error.HistoryFull, txn.commit());
    }
    try std.testing.expectError(error.NotFound, store.get(alloc, primary));
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(primary, "{\"id\":\"row\"}");
        try txn.delete(intent);
        try txn.commit();
    }
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        const state = (try committed_history.load(&txn)).?;
        try std.testing.expectEqual(@as(u64, 0), state.reserved_bytes);
        try std.testing.expectEqual(@as(u64, 1), state.latest);
        try std.testing.expect(try committed_history.reclaim(&txn, namespace));
        try std.testing.expectEqual(@as(u64, 0), (try committed_history.load(&txn)).?.reclaimed);
        try committed_history.acknowledge(&txn, namespace, consumer.id, consumer.epoch, 0, 1);
        try std.testing.expect(try committed_history.reclaim(&txn, namespace));
        try std.testing.expectEqual(@as(u64, 0), (try committed_history.load(&txn)).?.retained_bytes);
        try std.testing.expectError(error.HistoryResynchronizationRequired, committed_history.read(alloc, &txn, namespace, consumer.id, consumer.epoch, 0));
        try txn.commit();
    }
}

test "docstore committed history consumer epochs fence stale cursors and protect other consumers" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 1024 });
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    const namespace: committed_history.frame.Namespace = @splat(9);
    const intent = "\x00\x00__txn_intents__:" ++ "0123456789abcdef" ++ ":row";
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(&internal_keys.identity_namespace_key, &namespace);
        try @import("source_authority.zig").bind(&txn, .native, namespace);
        try txn.commit();
    }
    try store.put(intent, "\x00before-enrollment");
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        try std.testing.expectError(error.HistoryPreparedTransactionsPresent, committed_history.admit(&txn, namespace, @splat(1), committed_history.default_limit, 1000, 1));
    }
    try store.delete(intent);
    var first: committed_history.Consumer = undefined;
    var second: committed_history.Consumer = undefined;
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        first = try committed_history.admit(&txn, namespace, @splat(1), committed_history.default_limit, 1000, 1);
        second = try committed_history.admit(&txn, namespace, @splat(2), committed_history.default_limit, 1000, 1);
        try txn.commit();
    }
    const row = try internal_keys.documentKeyAlloc(alloc, "row");
    defer alloc.free(row);
    try store.put(row, "event");
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try committed_history.acknowledge(&txn, namespace, first.id, first.epoch, 0, 1);
        try std.testing.expect(try committed_history.reclaim(&txn, namespace));
        try std.testing.expectEqual(@as(u64, 0), (try committed_history.load(&txn)).?.reclaimed);
        try std.testing.expectError(error.HistoryCheckpointConflict, committed_history.acknowledge(&txn, namespace, first.id, first.epoch, 0, 1));
        try committed_history.release(&txn, namespace, second.id, second.epoch);
        try std.testing.expect(try committed_history.reclaim(&txn, namespace));
        try std.testing.expectEqual(@as(u64, 0), (try committed_history.load(&txn)).?.retained_bytes);
        try committed_history.release(&txn, namespace, first.id, first.epoch);
        const replacement = try committed_history.admit(&txn, namespace, first.id, committed_history.default_limit, 2000, 2);
        try std.testing.expect(replacement.epoch > second.epoch);
        try std.testing.expectEqual(@as(u64, 1), replacement.start);
        try std.testing.expectError(error.HistoryResynchronizationRequired, committed_history.read(alloc, &txn, namespace, first.id, first.epoch, 1));
        try std.testing.expectError(error.HistoryResynchronizationRequired, committed_history.read(alloc, &txn, @splat(8), first.id, replacement.epoch, 1));
        try committed_history.release(&txn, namespace, replacement.id, replacement.epoch);
        try txn.commit();
    }
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        try txn.put(row, "must-roll-back");
        try std.testing.expectError(error.HistoryMixedControl, committed_history.admit(&txn, namespace, first.id, committed_history.default_limit, 3000, 3));
    }
    const value = try store.get(alloc, row);
    defer alloc.free(value);
    try std.testing.expectEqualStrings("event", value);
}

test "docstore statement timeline retains debt and decisions across abort and reopen" {
    const receipts = @import("db/apply_receipts.zig");
    const owner_state = receipts.visibility;
    const timeline = @import("statement_timeline.zig");
    const T = timeline.Time;
    const owner = owner_state.Owner{ .lineage = @splat(1), .incarnation = @splat(2) };
    const Harness = struct {
        fn entry(n: u64) owner_state.Entry {
            return .{ .owner = owner, .term = 3, .index = n, .predecessor = n - 1 };
        }
        fn apply(store: *DocStore, n: u64, command: owner_state.Command) !void {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            try std.testing.expectEqual(receipts.OrderedApplyDisposition.apply, try receipts.stageVisibility(&txn, entry(n), command));
            try txn.commit();
        }
        fn rejected(store: *DocStore, n: u64, command: owner_state.Command, expected: anyerror) !void {
            var txn = try store.beginWriteTxn();
            defer txn.abort();
            try std.testing.expectError(expected, receipts.stageVisibility(&txn, entry(n), command));
        }
        fn check(txn: *DocStore.Txn, index: u64, debt: ?T, expected: T) !void {
            const history = [_]timeline.Interval{.{ .since = T.tick(1), .upper = try T.tick(6).next() }};
            const marker = (try receipts.readOrderedApplyReceiptTxn(txn)).?;
            try std.testing.expectEqual(index, marker.index);
            const observed = try owner_state.component(txn, owner, marker, &history);
            try std.testing.expectEqual(debt, observed.unresolved_min);
            var scratch: [1]usize = undefined;
            try std.testing.expectEqual(@as(?T, expected), try timeline.select(&.{observed}, T.tick(1), &scratch));
        }
    };
    const id: [16]u8 = @splat(10);
    const other: [16]u8 = @splat(11);
    const baseline = T.tick(1);
    const vote = try baseline.next();
    const later = try vote.next();
    const resolution = owner_state.Command{ .resolve = .{ .id = id, .commit = T.tick(3) } };
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);
    {
        var store = try DocStore.open(std.testing.allocator, path, .{});
        defer store.close();
        try Harness.apply(&store, 1, .{ .baseline = baseline });
        try Harness.apply(&store, 2, .{ .prepare = .{ .id = id, .vote = .{ .physical = 1, .proposed = vote, .dependency = baseline } } });
        try Harness.apply(&store, 3, .{ .prepare = .{ .id = other, .vote = .{ .physical = 1, .proposed = later, .dependency = baseline } } });
        try Harness.apply(&store, 4, .{ .commit = .{ .physical = 2, .proposed = T.tick(2), .dependency = baseline } });
        {
            var pinned = try store.beginReadTxn();
            defer pinned.abort();
            var span: [1]timeline.Interval = undefined;
            const cut = try owner_state.primary(&pinned, owner, &span);
            try std.testing.expectEqual(T.tick(2), cut.closed);
            try std.testing.expectEqual(4, cut.close_position);
            try std.testing.expectEqual(vote, cut.unresolved_min.?);
            try std.testing.expectEqual(0, cut.history.len);
        }
        try Harness.apply(&store, 5, .{ .close = T.tick(6) });
        try Harness.rejected(&store, 6, .{ .commit = .{ .physical = 1, .proposed = T.tick(5), .dependency = baseline } }, error.StaleTimelineAssignment);
        try Harness.rejected(&store, 6, .{ .resolve = .{ .id = id, .commit = baseline } }, error.InvalidTimelineDecision);
        try Harness.rejected(&store, 6, .{ .close = T.tick(5) }, error.StaleTimelineClose);
        {
            // Losing the smallest key cannot advance safety to vote two.
            var damaged = try store.beginWriteTxn();
            defer damaged.abort();
            const family = internal_keys.globalReplayPrefix(.statement_timeline);
            var encoded: [16]u8 = undefined;
            std.mem.writeInt(u128, &encoded, @backingInt(vote), .big);
            try damaged.delete(&(family ++ [_]u8{2} ++ encoded ++ id));
            try std.testing.expectError(error.InvalidTimelineRecord, owner_state.component(&damaged, owner, .{ .term = 3, .index = 5 }, &.{}));
        }
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        _ = try receipts.stageVisibility(&txn, Harness.entry(6), resolution);
        try txn.put("row", "aborted");
    }
    {
        var store = try DocStore.open(std.testing.allocator, path, .{});
        defer store.close();
        {
            var before = try store.beginReadTxn();
            defer before.abort();
            try Harness.check(&before, 5, vote, baseline);
            try std.testing.expectError(error.NotFound, before.get("row"));
            var wrong = owner;
            wrong.incarnation = @splat(9);
            try std.testing.expectError(error.IncompatibleTimeline, owner_state.component(&before, wrong, .{ .term = 3, .index = 5 }, &.{}));
            try std.testing.expectError(error.CloseNotApplied, owner_state.component(&before, owner, .{ .term = 3, .index = 4 }, &.{}));
        }
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try std.testing.expectEqual(receipts.OrderedApplyDisposition.apply, try receipts.stageVisibility(&txn, Harness.entry(6), resolution));
        try txn.put("row", "committed");
        try txn.commit();
    }
    {
        var store = try DocStore.open(std.testing.allocator, path, .{});
        defer store.close();
        {
            var read = try store.beginReadTxn();
            defer read.abort();
            try Harness.check(&read, 6, later, vote);
            try std.testing.expectEqualStrings("committed", try read.get("row"));
        }
        {
            var dup = try store.beginWriteTxn();
            defer dup.abort();
            try std.testing.expectEqual(receipts.OrderedApplyDisposition.already_applied, try receipts.stageVisibility(&dup, Harness.entry(6), resolution));
            var foreign = Harness.entry(6);
            foreign.owner.lineage = @splat(55);
            try std.testing.expectError(error.IncompatibleTimeline, receipts.stageVisibility(&dup, foreign, resolution));
        }
        try Harness.apply(&store, 7, .{ .resolve = .{ .id = other, .commit = null } });
        var read = try store.beginReadTxn();
        defer read.abort();
        try Harness.check(&read, 7, null, T.tick(6));
    }
}

test "docstore put/get/delete" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    var store = try DocStore.open(std.testing.allocator, path, .{});
    defer store.close();

    try store.put("doc1", "hello");
    try store.put("doc2", "world");

    const val1 = try store.get(std.testing.allocator, "doc1");
    defer std.testing.allocator.free(val1);
    try std.testing.expectEqualStrings("hello", val1);

    const val2 = try store.get(std.testing.allocator, "doc2");
    defer std.testing.allocator.free(val2);
    try std.testing.expectEqualStrings("world", val2);

    try store.delete("doc1");
    try std.testing.expectError(error.NotFound, store.get(std.testing.allocator, "doc1"));
}

test "docstore retained row effects atomically coalesce and fence bounded source consumers" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 1024 });
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    try store.put(&internal_keys.identity_namespace_key, &@as(retained_effects.Namespace, @splat(1)));
    const a = try internal_keys.documentKeyAlloc(alloc, "a");
    defer alloc.free(a);
    const b = try internal_keys.documentKeyAlloc(alloc, "b");
    defer alloc.free(b);
    // Inactive stores cache absence and allocate no capture keys/values.
    try store.put(a, "initial");
    try std.testing.expectEqual(@as(u8, 1), store.retained_effects_cache.load(.acquire));
    const pin: [32]u8 = @splat(1);
    const other: [32]u8 = @splat(2);
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try std.testing.expectEqual(@as(u64, 0), try retained_effects.admit(&txn, @splat(1), 1, pin, retained_effects.default_limit));
        try std.testing.expectEqual(@as(u64, 0), try retained_effects.admit(&txn, @splat(1), 2, other, retained_effects.default_limit));
        try txn.commit();
    }
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        try txn.put(a, "aborted");
        try txn.delete(a);
    }
    {
        var batch = try store.beginWriteBatch();
        errdefer batch.abort();
        try batch.put(a, "intermediate");
        try batch.put(a, "final");
        try batch.put(b, "deleted in same transaction");
        try batch.delete(b);
        try batch.put("unrelated-index-key", "not a row");
        try batch.commit();
    }
    {
        const raw = try store.get(alloc, &retained_effects.recordKey(1));
        defer alloc.free(raw);
        var reader = try retained_effects.Reader.init(raw, 1);
        const first = (try reader.next()).?;
        try std.testing.expectEqualStrings(a, first.key);
        try std.testing.expectEqualStrings("final", first.value.?);
        const second = (try reader.next()).?;
        try std.testing.expectEqualStrings(b, second.key);
        try std.testing.expect(second.value == null);
        try std.testing.expect(try reader.next() == null);
        raw[raw.len - 1] ^= 1;
        try std.testing.expectError(error.RetainedEffectsCorrupt, retained_effects.Reader.init(raw, 1));
    }
    // A write transaction (including transaction-resolution adapters) shares
    // the same capture as batches; metadata-only writes don't consume sequence.
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(a, "second");
        try txn.commit();
    }
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try std.testing.expectEqual(@as(u64, 2), (try retained_effects.load(&txn)).?.latest);
        try std.testing.expectError(error.RetainedEffectsCursorMismatch, retained_effects.acknowledge(&txn, @splat(1), 1, pin, 0, 3));
        try std.testing.expectError(error.RetainedEffectsFenceMismatch, retained_effects.acknowledge(&txn, @splat(1), 1, other, 0, 1));
        try retained_effects.acknowledge(&txn, @splat(1), 1, pin, 0, 2);
        // Idempotent admission returns original cut, not advanced acknowledgement.
        try std.testing.expectEqual(@as(u64, 0), try retained_effects.admit(&txn, @splat(1), 1, pin, retained_effects.default_limit));
        try std.testing.expectEqual(@as(usize, 0), try retained_effects.reclaim(&txn, @splat(1), 1, 1));
        try retained_effects.acknowledge(&txn, @splat(1), 2, other, 0, 2);
        try std.testing.expectEqual(@as(usize, 1), try retained_effects.reclaim(&txn, @splat(1), 1, 1));
        try std.testing.expectEqual(@as(u64, 1), (try retained_effects.load(&txn)).?.reclaimed);
        try txn.commit();
    }
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try std.testing.expectEqual(@as(usize, 1), try retained_effects.reclaim(&txn, @splat(1), 128, 1024));
        try std.testing.expectEqual(@as(u64, 0), (try retained_effects.load(&txn)).?.retained_bytes);
        try retained_effects.release(&txn, @splat(1), 1, pin);
        try retained_effects.release(&txn, @splat(1), 1, pin);
        try retained_effects.release(&txn, @splat(1), 2, other);
        try std.testing.expectError(error.RetainedEffectsFenceMismatch, retained_effects.admit(&txn, @splat(1), 1, pin, retained_effects.default_limit));
        try txn.commit();
    }
    try store.put(a, "after release");
    try std.testing.expectError(error.NotFound, store.get(alloc, &retained_effects.recordKey(3)));
}

test "docstore retained row effects bound admission and abort oversized atomic writes" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 1024 });
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    try store.put(&internal_keys.identity_namespace_key, &@as(retained_effects.Namespace, @splat(1)));
    const key = try internal_keys.documentKeyAlloc(alloc, "large");
    defer alloc.free(key);
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        _ = try retained_effects.admit(&txn, @splat(1), 1, @splat(1), retained_effects.max_frame_bytes);
        try txn.commit();
    }
    const value = try alloc.alloc(u8, retained_effects.max_frame_bytes);
    defer alloc.free(value);
    @memset(value, 'x');
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        try txn.put(key, value);
        try std.testing.expectError(error.RetainedEffectsFull, txn.commit());
        try std.testing.expectError(error.RetainedEffectsTransactionFailed, txn.commit());
    }
    try std.testing.expectError(error.NotFound, store.get(alloc, key));
    try std.testing.expectError(error.NotFound, store.get(alloc, &retained_effects.recordKey(1)));
    try store.put(key, "fits");
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        try std.testing.expectError(error.RetainedEffectsFull, retained_effects.admit(&txn, @splat(1), 2, @splat(2), retained_effects.max_frame_bytes));
        try txn.put(key, "ordinary write can still use admitted space");
        try std.testing.expectError(error.RetainedEffectsMixedControl, retained_effects.acknowledge(&txn, @splat(1), 1, @splat(1), 0, 1));
    }
}

test "docstore range tracking native LSM common prefix batch benchmark" {
    const range_protection = @import("range_protection.zig");
    const alloc = std.testing.allocator;
    var keys: [32][]u8 = undefined;
    var writes: [32]KVPair = undefined;
    var initialized: usize = 0;
    defer for (keys[0..initialized]) |key| alloc.free(key);
    for (&keys, &writes, 0..) |*key, *write, i| {
        var raw: [32]u8 = undefined;
        key.* = try internal_keys.documentKeyAlloc(alloc, try std.fmt.bufPrint(&raw, "doc:{d}", .{i}));
        initialized += 1;
        write.* = .{ .key = key.*, .value = "{\"value\":123,\"category\":\"bounded shared-prefix benchmark\"}" };
    }
    inline for (.{ false, true }) |active| {
        var backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 4096 });
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        if (active) try store.put(range_protection.activation_key, range_protection.activation_value);
        const started = std.Io.Clock.awake.now(std.testing.io).nanoseconds;
        for (0..100) |_| try store.putBatch(&writes, &.{});
        const elapsed = std.Io.Clock.awake.now(std.testing.io).nanoseconds - started;
        var read = try store.beginReadTxn();
        defer read.abort();
        try std.testing.expectEqual(@as(?u64, if (active) 100 else null), try range_protection.generation(&read, range_protection.bucket("doc:0")));
        std.debug.print("native LSM range tracking active={any} batches=100 rows_per_batch=32 elapsed_ns={d}\n", .{ active, elapsed });
    }
}

test "docstore range tracking survives native LSM reopen and rejects generation overflow atomically" {
    const range_protection = @import("range_protection.zig");
    const index_records = @import("db/relational/indexes/records.zig");
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const key = try internal_keys.documentKeyAlloc(alloc, "doc:one");
    defer alloc.free(key);
    const id = range_protection.bucket("doc:one");
    var component: std.ArrayList(u8) = .empty;
    defer component.deinit(alloc);
    try internal_keys.appendDocumentPrefix(&component, alloc, "doc:one");
    var forward: std.ArrayList(u8) = .empty;
    defer forward.deinit(alloc);
    const forward_prefix = try index_records.forwardPrefix(.{ .generation = 7, .slot = 2 });
    try forward.appendSlice(alloc, &forward_prefix);
    try forward.appendSlice(alloc, &.{ 0x80, 'x', 0, 0 });
    try forward.appendSlice(alloc, component.items[1..]);
    var footer: [4]u8 = undefined;
    std.mem.writeInt(u32, &footer, @intCast(component.items.len - 1), .big);
    try forward.appendSlice(alloc, &footer);
    const span = (try range_protection.indexSpanDigest(forward.items)).?;
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{ .flush_threshold_bytes = 4096 });
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        try store.put(range_protection.activation_key, range_protection.activation_value);
        try store.put(key, "before restart");
        try store.put(forward.items, "");
    }
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{ .flush_threshold_bytes = 4096 });
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        try store.put(key, "after restart");
        var read = try store.beginReadTxn();
        defer read.abort();
        try std.testing.expectEqual(@as(?u64, 2), try range_protection.generation(&read, id));
        try std.testing.expectEqual(@as(?u64, 1), try range_protection.indexGeneration(&read, span));
        const counter_key = range_protection.counterKey(id);
        const index_counter_key = range_protection.indexCounterKey(span);
        var exhausted: [8]u8 = undefined;
        std.mem.writeInt(u64, &exhausted, std.math.maxInt(u64), .little);
        try store.put(&counter_key, &exhausted);
        try store.put(&index_counter_key, &exhausted);
        try std.testing.expectError(error.RangeTrackingGenerationExhausted, store.put(key, "must never publish"));
        try std.testing.expectError(error.RangeTrackingGenerationExhausted, store.put(forward.items, "must never publish"));
        var current = try store.beginReadTxn();
        defer current.abort();
        try std.testing.expectEqualStrings("after restart", try current.get(key));
        try std.testing.expectEqualStrings("", try current.get(forward.items));
        try std.testing.expectEqual(@as(?u64, std.math.maxInt(u64)), try range_protection.generation(&current, id));
        try std.testing.expectEqual(@as(?u64, std.math.maxInt(u64)), try range_protection.indexGeneration(&current, span));
    }
}

test "docstore retained row effects resume across LSM reopen and keep aborted GC history" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const key = try internal_keys.documentKeyAlloc(alloc, "row");
    defer alloc.free(key);
    const timestamp_key = try internal_keys.ttlKeyAlloc(alloc, "row");
    defer alloc.free(timestamp_key);
    const pin: [32]u8 = @splat(3);
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{ .flush_threshold_bytes = 1024 * 1024 });
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        try store.put(&internal_keys.identity_namespace_key, &@as(retained_effects.Namespace, @splat(1)));
        {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            _ = try retained_effects.admit(&txn, @splat(1), 3, pin, retained_effects.default_limit);
            try txn.commit();
        }
        var timestamp: [8]u8 = undefined;
        std.mem.writeInt(u64, &timestamp, 111, .little);
        try store.putBatch(&.{ .{ .key = key, .value = "first epoch row bytes" }, .{ .key = timestamp_key, .value = &timestamp } }, &.{});
    }
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{ .flush_threshold_bytes = 1024 * 1024 });
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        // A fresh DocStore discovers retention before its first primary write.
        try store.delete(key);
        {
            var txn = try store.beginReadTxn();
            defer txn.abort();
            var first = (try retained_effects.read(&txn, @splat(1), 3, pin, 0)).?;
            const first_effect = (try first.next()).?;
            try std.testing.expectEqualStrings("first epoch row bytes", first_effect.value.?);
            try std.testing.expectEqual(@as(u64, 111), first_effect.timestamp);
            var second = (try retained_effects.read(&txn, @splat(1), 3, pin, 1)).?;
            const deleted = (try second.next()).?;
            try std.testing.expect(deleted.value == null);
            try std.testing.expectEqual(@as(u64, 0), deleted.timestamp);
            try std.testing.expect(try retained_effects.read(&txn, @splat(1), 3, pin, 2) == null);
        }
        {
            var txn = try store.beginWriteTxn();
            defer txn.abort();
            try retained_effects.acknowledge(&txn, @splat(1), 3, pin, 0, 2);
            try std.testing.expectEqual(@as(usize, 1), try retained_effects.reclaim(&txn, @splat(1), 1, 1));
        }
        {
            var txn = try store.beginReadTxn();
            defer txn.abort();
            const state = (try retained_effects.load(&txn)).?;
            try std.testing.expectEqual(@as(u64, 0), state.reclaimed);
            try std.testing.expect(try retained_effects.read(&txn, @splat(1), 3, pin, 0) != null);
        }
    }
}

test "docstore retained REF5 keeps an oversized after-image across reopen and reclaims bounded chunks" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const key = try internal_keys.documentKeyAlloc(alloc, "large-row");
    defer alloc.free(key);
    const value = try alloc.alloc(u8, 17 * 1024 * 1024);
    defer alloc.free(value);
    @memset(value, 'x');
    const pin: [32]u8 = @splat(7);
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{ .flush_threshold_bytes = 1024 * 1024 });
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        try store.put(&internal_keys.identity_namespace_key, &@as(retained_effects.Namespace, @splat(3)));
        var admit_txn = try store.beginWriteTxn();
        errdefer admit_txn.abort();
        _ = try retained_effects.admitWithCapabilities(&admit_txn, @splat(3), 1, pin, retained_effects.default_limit, false, true);
        try admit_txn.commit();
        try store.put(key, value);
    }
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{ .flush_threshold_bytes = 1024 * 1024 });
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        const scratch = try alloc.alloc(u8, @import("retained_frame.zig").chunk_bytes);
        defer alloc.free(scratch);
        var cache: @import("retained_frame.zig").View.ChunkCache = .{ .bytes = scratch };
        {
            var read = try store.beginReadTxn();
            defer read.abort();
            const frame = (try retained_effects.readFrame(&read, @splat(3), 1, pin, 0, &cache)).?;
            const view = switch (frame) {
                .chunked => |v| v,
                .contiguous => return error.TestUnexpectedResult,
            };
            try std.testing.expectEqual(@as(u32, 1), view.effect_count);
            const effect = try view.effectAt(0, &cache);
            try std.testing.expectEqual(@as(?u32, @intCast(value.len)), effect.value_len);
            var prefix: [4]u8 = undefined;
            try std.testing.expectEqual(prefix.len, try view.readAt(effect.value_offset, &prefix, &cache));
            try std.testing.expectEqualSlices(u8, "xxxx", &prefix);
            var suffix: [4]u8 = undefined;
            try std.testing.expectEqual(suffix.len, try view.readAt(effect.value_offset + @as(u32, @intCast(value.len)) - 4, &suffix, &cache));
            try std.testing.expectEqualSlices(u8, "xxxx", &suffix);
        }
        {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            try retained_effects.acknowledge(&txn, @splat(3), 1, pin, 0, 1);
            try txn.commit();
        }
        var complete = false;
        for (0..32) |_| {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            _ = try retained_effects.reclaim(&txn, @splat(3), 1, 1);
            const state = (try retained_effects.load(&txn)).?;
            complete = state.reclaimed == 1;
            if (complete) try std.testing.expectEqual(@as(u64, 0), state.retained_bytes);
            try txn.commit();
            if (complete) break;
        }
        try std.testing.expect(complete);
    }
}

test "docstore retained REF5 graph language persists exact value and tombstone across reopen" {
    const alloc = std.testing.allocator;
    const retained = @import("retained_effects.zig");
    const frame = @import("retained_frame.zig");
    const codec = @import("db/enrichment/artifact_codec.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const key = try internal_keys.graphEdgeArtifactKeyAlloc(alloc, "doc", "g", "links", "target");
    defer alloc.free(key);
    const value = try codec.encodeGraphEdgeAlloc(alloc, null, 7, 1, 0, 0, "");
    defer alloc.free(value);
    const pin: [32]u8 = @splat(9);
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{ .flush_threshold_bytes = 1024 * 1024 });
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        try store.put(&internal_keys.identity_namespace_key, &@as(retained.Namespace, @splat(3)));
        var admit = try store.beginWriteTxn();
        errdefer admit.abort();
        _ = try retained.admitWithArtifactCapabilities(&admit, @splat(3), 1, pin, retained.default_limit, true, true, true);
        try admit.commit();
        var put = try store.beginWriteTxn();
        errdefer put.abort();
        try put.put(&internal_keys.ordered_document_applied_entry_key, "entry-1");
        try put.put(key, value);
        try put.commit();
    }
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{ .flush_threshold_bytes = 1024 * 1024 });
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        const scratch = try alloc.alloc(u8, frame.chunk_bytes);
        defer alloc.free(scratch);
        var cache: frame.View.ChunkCache = .{ .bytes = scratch };
        {
            var read = try store.beginReadTxn();
            defer read.abort();
            const stored = (try retained.readFrame(&read, @splat(3), 1, pin, 0, &cache)).?;
            const view = switch (stored) {
                .chunked => |item| item,
                .contiguous => return error.TestUnexpectedResult,
            };
            try std.testing.expect(view.graph_artifacts);
            const effect = try view.effectAt(0, &cache);
            const copied = try alloc.alloc(u8, effect.value_len.?);
            defer alloc.free(copied);
            try std.testing.expectEqual(copied.len, try view.readAt(effect.value_offset, copied, &cache));
            try std.testing.expectEqualSlices(u8, value, copied);
        }
        var remove = try store.beginWriteTxn();
        errdefer remove.abort();
        try remove.put(&internal_keys.ordered_document_applied_entry_key, "entry-2");
        try remove.delete(key);
        try remove.commit();
        var read = try store.beginReadTxn();
        defer read.abort();
        const removed = (try retained.readFrame(&read, @splat(3), 1, pin, 1, &cache)).?;
        const view = switch (removed) {
            .chunked => |item| item,
            .contiguous => return error.TestUnexpectedResult,
        };
        try std.testing.expectEqual(@as(?u32, null), (try view.effectAt(0, &cache)).value_len);
    }
}

test "docstore retained integrity and row effects share an immutable atomic frame across reopen" {
    const alloc = std.testing.allocator;
    const integrity = @import("db/relational/integrity/contract.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/integrity-tail", .{tmp.sub_path});
    defer alloc.free(path);
    const primary = try internal_keys.documentKeyAlloc(alloc, "row");
    defer alloc.free(primary);
    const address = try integrity.Address.init(@splat(1), "parent");
    const claim_key = address.claimKey();
    const claim: integrity.Claim = .{ .tuple = "parent", .parent_table = "parents", .parent_key = "row", .schema_version = 1 };
    const claim_bytes = try claim.encode(alloc, address);
    defer alloc.free(claim_bytes);
    const reference: integrity.Reference = .{ .child_table = "children", .child_key = "child", .constraint_name = "fk", .constraint_generation = @splat(2) };
    const reference_key = try reference.key(address);
    const reference_bytes = try reference.encode(alloc, address);
    defer alloc.free(reference_bytes);
    const namespace: retained_effects.Namespace = @splat(1);
    const pin: [32]u8 = @splat(2);
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{});
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        try store.put(&internal_keys.identity_namespace_key, &namespace);
        {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            _ = try retained_effects.admit(&txn, namespace, 1, pin, retained_effects.default_limit);
            try txn.commit();
        }
        {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            try txn.put(primary, "first");
            try txn.put(&claim_key, claim_bytes);
            try txn.put(&reference_key, reference_bytes);
            try txn.commit();
        }
        {
            var txn = try store.beginWriteTxn();
            defer txn.abort();
            try txn.delete(&claim_key);
            try txn.delete(primary);
        }
        // Integrity-only edits are retained even without a primary rewrite;
        // coalescing records final values, not intermediate put/delete order.
        {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            try txn.delete(&claim_key);
            try txn.put(&claim_key, claim_bytes);
            try txn.delete(&reference_key);
            try txn.commit();
        }
        // Invalid source metadata cannot produce an unreadable committed log.
        try std.testing.expectError(error.RetainedEffectsCorrupt, store.put(&claim_key, "corrupt"));
    }
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{});
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        var txn = try store.beginReadTxn();
        defer txn.abort();
        var first = (try retained_effects.read(&txn, namespace, 1, pin, 0)).?;
        const saved_claim = (try first.next()).?;
        try std.testing.expect(saved_claim.isIntegrity());
        try std.testing.expectEqualSlices(u8, &claim_key, saved_claim.key);
        try std.testing.expectEqualSlices(u8, claim_bytes, saved_claim.value.?);
        try std.testing.expectEqual(@as(u64, 0), saved_claim.timestamp);
        const saved_reference = (try first.next()).?;
        try std.testing.expectEqualSlices(u8, &reference_key, saved_reference.key);
        try std.testing.expectEqualSlices(u8, reference_bytes, saved_reference.value.?);
        const saved_row = (try first.next()).?;
        try std.testing.expect(!saved_row.isIntegrity());
        try std.testing.expectEqualStrings("first", saved_row.value.?);
        try std.testing.expect(try first.next() == null);
        var second = (try retained_effects.read(&txn, namespace, 1, pin, 1)).?;
        try std.testing.expectEqualSlices(u8, claim_bytes, (try second.next()).?.value.?);
        const deleted = (try second.next()).?;
        try std.testing.expectEqualSlices(u8, &reference_key, deleted.key);
        try std.testing.expect(deleted.value == null);
        try std.testing.expect(try second.next() == null);
        try std.testing.expect(try retained_effects.read(&txn, namespace, 1, pin, 2) == null);
        try std.testing.expectEqualSlices(u8, claim_bytes, try txn.get(&claim_key));
    }
}

test "docstore retained document timestamps remain paired with overwritten afterimages across reopen" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const primary = try internal_keys.documentKeyAlloc(alloc, "row\x00binary");
    defer alloc.free(primary);
    const timestamp_key = try internal_keys.ttlKeyAlloc(alloc, "row\x00binary");
    defer alloc.free(timestamp_key);
    const namespace: retained_effects.Namespace = @splat(1);
    const pin: [32]u8 = @splat(2);
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{});
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        try store.put(&internal_keys.identity_namespace_key, &namespace);
        {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            _ = try retained_effects.admit(&txn, namespace, 1, pin, retained_effects.default_limit);
            try txn.commit();
        }
        for ([_]u64{ 111, 222 }) |timestamp| {
            var encoded: [8]u8 = undefined;
            std.mem.writeInt(u64, &encoded, timestamp, .little);
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            try txn.put(primary, if (timestamp == 111) "first" else "second");
            try txn.put(timestamp_key, &encoded);
            try txn.commit();
        }
        var timestamp_only: [8]u8 = undefined;
        std.mem.writeInt(u64, &timestamp_only, 333, .little);
        try store.put(timestamp_key, &timestamp_only);
        {
            var aborted = try store.beginWriteTxn();
            defer aborted.abort();
            std.mem.writeInt(u64, &timestamp_only, 444, .little);
            try aborted.put(timestamp_key, &timestamp_only);
        }
        const missing_timestamp = try internal_keys.ttlKeyAlloc(alloc, "not-a-row");
        defer alloc.free(missing_timestamp);
        try store.put(missing_timestamp, &timestamp_only);
    }
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{});
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        var txn = try store.beginReadTxn();
        defer txn.abort();
        for (0..3) |after| {
            var frame = (try retained_effects.read(&txn, namespace, 1, pin, after)).?;
            const effect = (try frame.next()).?;
            try std.testing.expectEqualStrings(if (after == 0) "first" else "second", effect.value.?);
            try std.testing.expectEqual(@as(u64, (after + 1) * 111), effect.timestamp);
            try std.testing.expectEqualStrings(primary, effect.key);
            try std.testing.expect(try frame.next() == null);
        }
        try std.testing.expect(try retained_effects.read(&txn, namespace, 1, pin, 3) == null);
    }
}

test "docstore retained row effects fence foreign native adoption without blocking target writes" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const source_namespace: retained_effects.Namespace = @splat(1);
    const target_namespace: retained_effects.Namespace = @splat(2);
    const pin: [32]u8 = @splat(3);
    const key = try internal_keys.documentKeyAlloc(alloc, "source");
    defer alloc.free(key);
    const target_key = try internal_keys.documentKeyAlloc(alloc, "target");
    defer alloc.free(target_key);
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{ .flush_threshold_bytes = 1024 * 1024 });
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        try store.put(&internal_keys.identity_namespace_key, &source_namespace);
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        _ = try retained_effects.admit(&txn, source_namespace, 1, pin, retained_effects.max_frame_bytes);
        try txn.commit();
        // Two large frames leave insufficient capacity for another small
        // mutation. Copied consumers must not impose that source pressure on
        // a target with a new namespace.
        const value = try alloc.alloc(u8, retained_effects.max_frame_bytes / 2 - 128);
        defer alloc.free(value);
        @memset(value, 'x');
        try store.put(key, value);
        try store.put(key, value);
    }
    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{ .flush_threshold_bytes = 1024 * 1024 });
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        {
            var txn = try store.beginReadTxn();
            defer txn.abort();
            // Same logical namespace survives native transfer/reopen.
            try std.testing.expect(try retained_effects.read(&txn, @splat(1), 1, pin, 0) != null);
        }
        const mutation = @as([2048]u8, @splat('t'));
        try std.testing.expectError(error.RetainedEffectsFull, store.put(target_key, &mutation));
        {
            // Native namespace adoption persists identity before target rows.
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            try txn.put(&internal_keys.identity_namespace_key, &target_namespace);
            try txn.put(target_key, &mutation);
            try txn.commit();
        }
        {
            var txn = try store.beginWriteTxn();
            defer txn.abort();
            const state = (try retained_effects.load(&txn)).?;
            try std.testing.expectEqual(@as(u64, 2), state.latest);
            try std.testing.expectEqualSlices(u8, &source_namespace, &state.namespace);
            try std.testing.expectError(error.RetainedEffectsNamespaceMismatch, retained_effects.read(&txn, @splat(1), 1, pin, 0));
            try std.testing.expectError(error.RetainedEffectsNamespaceMismatch, retained_effects.acknowledge(&txn, @splat(1), 1, pin, 0, 2));
            try std.testing.expectError(error.RetainedEffectsNamespaceMismatch, retained_effects.release(&txn, @splat(1), 1, pin));
            try std.testing.expectError(error.RetainedEffectsNamespaceMismatch, retained_effects.reclaim(&txn, @splat(1), 1, 1));
            try std.testing.expectError(error.RetainedEffectsNamespaceMismatch, retained_effects.admit(&txn, target_namespace, 2, @splat(4), retained_effects.max_frame_bytes));
            try std.testing.expectError(error.RetainedEffectsNamespaceMismatch, retained_effects.reclaimForeign(&txn, target_namespace, target_namespace, 1, 1));
            try std.testing.expectError(error.RetainedEffectsNamespaceMismatch, retained_effects.reclaimForeign(&txn, target_namespace, @splat(9), 1, 1));
            try std.testing.expectError(error.RetainedEffectsNamespaceMismatch, retained_effects.reclaimForeign(&txn, @splat(9), source_namespace, 1, 1));
        }
        {
            // In particular, a disabled foreign capture cannot become a
            // matching source after already missing a primary mutation.
            var txn = try store.beginWriteTxn();
            defer txn.abort();
            try txn.put(target_key, "must abort");
            try std.testing.expectError(error.RetainedEffectsMixedControl, txn.put(&internal_keys.identity_namespace_key, &source_namespace));
            try std.testing.expectError(error.RetainedEffectsTransactionFailed, txn.commit());
        }
        const target_value = try store.get(alloc, target_key);
        defer alloc.free(target_value);
        try std.testing.expectEqualSlices(u8, &mutation, target_value);
        {
            var txn = try store.beginWriteTxn();
            defer txn.abort();
            try std.testing.expectEqual(@as(usize, 1), try retained_effects.reclaimForeign(&txn, target_namespace, source_namespace, 1, 1));
        }
        {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            try std.testing.expectEqual(@as(u64, 0), (try retained_effects.load(&txn)).?.reclaimed);
            try std.testing.expectEqual(@as(usize, 1), try retained_effects.reclaimForeign(&txn, target_namespace, source_namespace, 1, 1));
            try txn.commit();
        }
        try store.put(target_key, "target remains writable during bounded cleanup");
        {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            const state = (try retained_effects.load(&txn)).?;
            try std.testing.expectEqual(@as(u64, 1), state.reclaimed);
            try std.testing.expect(!state.active());
            try std.testing.expectEqual(@as(usize, 1), try retained_effects.reclaimForeign(&txn, target_namespace, source_namespace, 1, 1));
            try std.testing.expect(try retained_effects.load(&txn) == null);
            try std.testing.expectError(error.RetainedEffectsNamespaceMismatch, retained_effects.admit(&txn, source_namespace, 1, pin, retained_effects.max_frame_bytes));
            // Epoch and pin may legitimately collide after adoption; the
            // explicit namespace must still fence every delayed old request.
            _ = try retained_effects.admit(&txn, target_namespace, 1, pin, retained_effects.max_frame_bytes);
            try txn.commit();
        }
        try store.put(target_key, "new scoped history");
        {
            var txn = try store.beginReadTxn();
            defer txn.abort();
            const state = (try retained_effects.load(&txn)).?;
            try std.testing.expectEqualSlices(u8, &target_namespace, &state.namespace);
            try std.testing.expectEqual(@as(u64, 1), state.latest);
            var record = (try retained_effects.read(&txn, target_namespace, 1, pin, 0)).?;
            try std.testing.expectEqualStrings("new scoped history", (try record.next()).?.value.?);
            try std.testing.expectError(error.RetainedEffectsNamespaceMismatch, retained_effects.read(&txn, source_namespace, 1, pin, 0));
            try std.testing.expectError(error.RetainedEffectsNamespaceMismatch, retained_effects.acknowledge(&txn, source_namespace, 1, pin, 0, 1));
            try std.testing.expectError(error.RetainedEffectsNamespaceMismatch, retained_effects.release(&txn, source_namespace, 1, pin));
            try std.testing.expectError(error.RetainedEffectsNamespaceMismatch, retained_effects.reclaim(&txn, source_namespace, 1, 1));
        }
    }
}

test "docstore retained row effects require durable identity but preserve unretained first-write initialization" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    const key = try internal_keys.documentKeyAlloc(alloc, "first");
    defer alloc.free(key);
    var txn = try store.beginWriteTxn();
    errdefer txn.abort();
    try std.testing.expectError(error.RetainedEffectsIdentityRequired, retained_effects.admit(&txn, @splat(1), 1, @splat(1), retained_effects.default_limit));
    try txn.put(key, "ordinary first row");
    try txn.put(&internal_keys.identity_namespace_key, &@as(retained_effects.Namespace, @splat(1)));
    try txn.commit();
    const value = try store.get(alloc, key);
    defer alloc.free(value);
    try std.testing.expectEqualStrings("ordinary first row", value);
}

test "docstore putBatch atomic" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    var store = try DocStore.open(std.testing.allocator, path, .{});
    defer store.close();

    // Pre-populate
    try store.put("key_a", "old_a");
    try store.put("key_b", "old_b");

    // Batch: write two new, delete one old
    const writes = [_]KVPair{
        .{ .key = "key_c", .value = "val_c" },
        .{ .key = "key_d", .value = "val_d" },
    };
    const deletes = [_][]const u8{"key_a"};
    try store.putBatch(&writes, &deletes);

    // key_a deleted
    try std.testing.expectError(error.NotFound, store.get(std.testing.allocator, "key_a"));

    // key_b unchanged
    const b = try store.get(std.testing.allocator, "key_b");
    defer std.testing.allocator.free(b);
    try std.testing.expectEqualStrings("old_b", b);

    // New keys exist
    const c_val = try store.get(std.testing.allocator, "key_c");
    defer std.testing.allocator.free(c_val);
    try std.testing.expectEqualStrings("val_c", c_val);
}

test "docstore scanPrefix" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    var store = try DocStore.open(std.testing.allocator, path, .{});
    defer store.close();

    try store.put("user:1", "alice");
    try store.put("user:2", "bob");
    try store.put("user:3", "carol");
    try store.put("item:1", "widget");
    try store.put("item:2", "gadget");

    const users = try store.scanPrefix(std.testing.allocator, "user:");
    defer DocStore.freeResults(std.testing.allocator, users);

    try std.testing.expectEqual(@as(usize, 3), users.len);
    try std.testing.expectEqualStrings("user:1", users[0].key);
    try std.testing.expectEqualStrings("alice", users[0].value);
    try std.testing.expectEqualStrings("user:3", users[2].key);
}

test "docstore scanRange" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    var store = try DocStore.open(std.testing.allocator, path, .{});
    defer store.close();

    try store.put("a", "1");
    try store.put("b", "2");
    try store.put("c", "3");
    try store.put("d", "4");
    try store.put("e", "5");

    // Range [b, d) should return b, c
    const results = try store.scanRange(std.testing.allocator, "b", "d");
    defer DocStore.freeResults(std.testing.allocator, results);

    try std.testing.expectEqual(@as(usize, 2), results.len);
    try std.testing.expectEqualStrings("b", results[0].key);
    try std.testing.expectEqualStrings("c", results[1].key);
}

test "docstore scanRange unbounded upper" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    var store = try DocStore.open(std.testing.allocator, path, .{});
    defer store.close();

    try store.put("a", "1");
    try store.put("b", "2");
    try store.put("c", "3");

    // Range [b, +inf) = empty upper bound
    const results = try store.scanRange(std.testing.allocator, "b", "");
    defer DocStore.freeResults(std.testing.allocator, results);

    try std.testing.expectEqual(@as(usize, 2), results.len);
    try std.testing.expectEqualStrings("b", results[0].key);
    try std.testing.expectEqualStrings("c", results[1].key);
}

fn skipInternalMedianKey(key: []const u8) bool {
    return std.mem.startsWith(u8, key, "\x00\x00__metadata__:") or
        std.mem.startsWith(u8, key, "splitstate:") or
        std.mem.startsWith(u8, key, "splitdelta:");
}

test "docstore findMedianKey ignores internal keys" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    var store = try DocStore.open(std.testing.allocator, path, .{});
    defer store.close();

    try store.put("a", "va");
    try store.put("b", "vb");
    try store.put("c", "vc");
    try store.put("d", "vd");
    try store.put("e", "ve");
    try store.put("\x00\x00__metadata__:schema", "meta");
    try store.put("splitstate:current", "state");
    try store.put("splitdelta:0001", "delta");

    const key = try store.findMedianKey(std.testing.allocator, "", "", .{ .skip_fn = &skipInternalMedianKey });
    defer std.testing.allocator.free(key);
    try std.testing.expectEqualStrings("c", key);
}

test "docstore findMedianKey respects range bounds" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    var store = try DocStore.open(std.testing.allocator, path, .{});
    defer store.close();

    try store.put("a", "va");
    try store.put("b", "vb");
    try store.put("c", "vc");
    try store.put("d", "vd");
    try store.put("e", "ve");

    const key = try store.findMedianKey(std.testing.allocator, "b", "e", .{});
    defer std.testing.allocator.free(key);
    try std.testing.expectEqualStrings("c", key);
}

test "ByteRange.contains" {
    // [b, d)
    const range = ByteRange{ .start = "b", .end = "d" };
    try std.testing.expect(!range.contains("a"));
    try std.testing.expect(range.contains("b"));
    try std.testing.expect(range.contains("c"));
    try std.testing.expect(!range.contains("d"));
    try std.testing.expect(!range.contains("e"));

    // Unbounded: ["", "")
    const all = ByteRange{ .start = "", .end = "" };
    try std.testing.expect(all.contains("anything"));

    // Half-bounded: [c, "")
    const from_c = ByteRange{ .start = "c", .end = "" };
    try std.testing.expect(!from_c.contains("b"));
    try std.testing.expect(from_c.contains("c"));
    try std.testing.expect(from_c.contains("z"));
}

test "KeyEncoder edge key round-trip" {
    var buf: [512]u8 = undefined;
    const key = KeyEncoder.makeEdgeKey(&buf, "doc1", "graph_idx", "cites", "paper2");
    try std.testing.expectEqualStrings("doc1:i:graph_idx:out:cites:paper2:o", key);
    try std.testing.expect(KeyEncoder.isEdgeKey(key));

    const parsed = KeyEncoder.parseEdgeKey(key).?;
    try std.testing.expectEqualStrings("doc1", parsed.source);
    try std.testing.expectEqualStrings("graph_idx", parsed.index_name);
    try std.testing.expectEqualStrings("cites", parsed.edge_type);
    try std.testing.expectEqualStrings("paper2", parsed.target);
}

test "KeyEncoder reverse edge key round-trip" {
    var buf: [512]u8 = undefined;
    const key = KeyEncoder.makeReverseEdgeKey(&buf, "paper2", "graph_idx", "cites", "doc1");
    try std.testing.expectEqualStrings("paper2:i:graph_idx:in:cites:doc1:i", key);

    const parsed = KeyEncoder.parseEdgeKey(key).?;
    try std.testing.expectEqualStrings("doc1", parsed.source);
    try std.testing.expectEqualStrings("graph_idx", parsed.index_name);
    try std.testing.expectEqualStrings("cites", parsed.edge_type);
    try std.testing.expectEqualStrings("paper2", parsed.target);
}

test "KeyEncoder enrichment keys" {
    var buf: [512]u8 = undefined;

    const emb = KeyEncoder.makeEmbeddingKey(&buf, "doc1", "emb_idx");
    try std.testing.expectEqualStrings("doc1:i:emb_idx:e", emb);

    const sum = KeyEncoder.makeSummaryKey(&buf, "doc1", "sum_idx");
    try std.testing.expectEqualStrings("doc1:i:sum_idx:s", sum);

    const chunk = KeyEncoder.makeChunkKey(&buf, "doc1", "chunk_idx", 42);
    try std.testing.expectEqualStrings("doc1:i:chunk_idx:42:c", chunk);

    const e_prefix = KeyEncoder.makeEnrichmentPrefix(&buf, "doc1", "chunk", "body_chunks_v1");
    try std.testing.expectEqualStrings("doc1:e:chunk:body_chunks_v1:", e_prefix);

    const e_root_prefix = KeyEncoder.makeEnrichmentRootPrefix(&buf, "doc1");
    try std.testing.expectEqualStrings("doc1:e:", e_root_prefix);

    const e_type_prefix = KeyEncoder.makeEnrichmentTypePrefix(&buf, "doc1", "chunk");
    try std.testing.expectEqualStrings("doc1:e:chunk:", e_type_prefix);

    const e_chunk = KeyEncoder.makeEnrichmentChunkKey(&buf, "doc1", "body_chunks_v1", 42);
    try std.testing.expectEqualStrings("doc1:e:chunk:body_chunks_v1:42", e_chunk);

    const e_emb = KeyEncoder.makeEnrichmentEmbeddingKey(&buf, "doc1", "body_dense_v1");
    try std.testing.expectEqualStrings("doc1:e:embedding:body_dense_v1", e_emb);

    const chunk_emb = KeyEncoder.makeEnrichmentEmbeddingKey(&buf, "doc1:e:chunk:body_chunks_v1:42", "body_dense_v1");
    try std.testing.expectEqualStrings("doc1:e:chunk:body_chunks_v1:42:e:embedding:body_dense_v1", chunk_emb);
}

test "KeyEncoder range sentinels" {
    var buf: [512]u8 = undefined;

    const start = KeyEncoder.keyRangeStart(&buf, "doc1");
    try std.testing.expectEqual(@as(usize, 6), start.len);
    try std.testing.expectEqualStrings("doc1:", start[0..5]);
    try std.testing.expectEqual(@as(u8, 0x00), start[5]);

    var buf2: [512]u8 = undefined;
    const end_key = KeyEncoder.keyRangeEnd(&buf2, "doc1");
    try std.testing.expectEqual(@as(usize, 6), end_key.len);
    try std.testing.expectEqualStrings("doc1:", end_key[0..5]);
    try std.testing.expectEqual(@as(u8, 0xFF), end_key[5]);
}

test "docstore streaming scan visits all keys" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    var store = try DocStore.open(std.testing.allocator, path, .{});
    defer store.close();

    try store.put("a", "1");
    try store.put("b", "2");
    try store.put("c", "3");
    try store.put("d", "4");
    try store.put("e", "5");

    const Context = struct {
        var count: usize = 0;
        var last_key: [1]u8 = undefined;
        fn cb(key: []const u8, _: []const u8) anyerror!DocStore.ScanAction {
            count += 1;
            last_key[0] = key[0];
            return .@"continue";
        }
    };
    Context.count = 0;

    // Scan [b, d) — should visit b, c
    try store.scan("b", "d", .{}, &Context.cb);
    try std.testing.expectEqual(@as(usize, 2), Context.count);
    try std.testing.expectEqual(@as(u8, 'c'), Context.last_key[0]);
}

test "docstore streaming scan supports reverse bounded ranges" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    var store = try DocStore.open(std.testing.allocator, path, .{});
    defer store.close();

    try store.put("a", "1");
    try store.put("b", "2");
    try store.put("c", "3");
    try store.put("d", "4");

    const Context = struct {
        var keys: [3]u8 = undefined;
        var count: usize = 0;

        fn cb(key: []const u8, _: []const u8) anyerror!DocStore.ScanAction {
            keys[count] = key[0];
            count += 1;
            return .@"continue";
        }
    };
    Context.count = 0;

    try store.scan("a", "d", .{ .reverse = true }, &Context.cb);
    try std.testing.expectEqual(@as(usize, 3), Context.count);
    try std.testing.expectEqual(@as(u8, 'c'), Context.keys[0]);
    try std.testing.expectEqual(@as(u8, 'b'), Context.keys[1]);
    try std.testing.expectEqual(@as(u8, 'a'), Context.keys[2]);
}

test "docstore streaming scan skip_fn" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    var store = try DocStore.open(std.testing.allocator, path, .{});
    defer store.close();

    try store.put("aa", "1");
    try store.put("ab", "2");
    try store.put("ba", "3");
    try store.put("bb", "4");

    const Context = struct {
        var count: usize = 0;
        fn skipB(key: []const u8) bool {
            return key[0] == 'b';
        }
        fn cb(_: []const u8, _: []const u8) anyerror!DocStore.ScanAction {
            count += 1;
            return .@"continue";
        }
    };
    Context.count = 0;

    // Scan all, skip keys starting with 'b'
    try store.scan("a", "", .{ .skip_fn = &Context.skipB }, &Context.cb);
    try std.testing.expectEqual(@as(usize, 2), Context.count); // only aa, ab
}

test "docstore streaming scan stop early" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    var store = try DocStore.open(std.testing.allocator, path, .{});
    defer store.close();

    try store.put("a", "1");
    try store.put("b", "2");
    try store.put("c", "3");
    try store.put("d", "4");

    const Context = struct {
        var count: usize = 0;
        fn cb(_: []const u8, _: []const u8) anyerror!DocStore.ScanAction {
            count += 1;
            if (count >= 2) return .stop;
            return .@"continue";
        }
    };
    Context.count = 0;

    try store.scan("a", "", .{}, &Context.cb);
    try std.testing.expectEqual(@as(usize, 2), Context.count);
}

test "docstore reopen preserves data" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    // Write data
    {
        var store = try DocStore.open(std.testing.allocator, path, .{});
        defer store.close();
        try store.put("persist_key", "persist_val");
    }

    // Reopen and verify
    {
        var store = try DocStore.open(std.testing.allocator, path, .{});
        defer store.close();
        const val = try store.get(std.testing.allocator, "persist_key");
        defer std.testing.allocator.free(val);
        try std.testing.expectEqualStrings("persist_val", val);
    }
}

test "docstore releases payload policy before runtime writer admission" {
    const Gate = struct {
        entered: std.atomic.Value(bool) = .init(false),
        released: std.atomic.Value(bool) = .init(false),

        fn wait(self: *@This()) void {
            self.entered.store(true, .release);
            while (!self.released.load(.acquire)) std.Thread.yield() catch {};
        }
    };
    const Intercept = struct {
        gate: *Gate,

        fn beginWrite(_: Allocator, ptr: *anyopaque) anyerror!backend_erased.WriteTxn {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.gate.wait();
            return error.TestWriterAdmissionReleased;
        }

        fn beginBatch(_: Allocator, ptr: *anyopaque) anyerror!backend_erased.Batch {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.gate.wait();
            return error.TestWriterAdmissionReleased;
        }

        pub fn beginBatchWithOptions(alloc: Allocator, ptr: *anyopaque, _: backend_types.BatchOptions) anyerror!backend_erased.Batch {
            return beginBatch(alloc, ptr);
        }
    };
    const Mode = enum { transaction, batch };
    const Runner = struct {
        store: *DocStore,
        mode: Mode,
        done: std.atomic.Value(bool) = .init(false),
        result: ?anyerror = null,

        fn run(self: *@This()) void {
            defer self.done.store(true, .release);
            switch (self.mode) {
                .transaction => {
                    var txn = self.store.beginWriteTxn() catch |err| {
                        self.result = err;
                        return;
                    };
                    txn.abort();
                },
                .batch => {
                    var batch = self.store.beginWriteBatchWithOptions(.{}) catch |err| {
                        self.result = err;
                        return;
                    };
                    batch.abort();
                },
            }
            self.result = error.TestUnexpectedWriterAdmission;
        }
    };

    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();

    const original_ptr = store.runtime_store.ptr;
    const original_vtable = store.runtime_store.vtable;
    defer {
        store.runtime_store.ptr = original_ptr;
        store.runtime_store.vtable = original_vtable;
    }
    var intercepted_vtable = original_vtable.*;
    intercepted_vtable.begin_write = Intercept.beginWrite;
    intercepted_vtable.begin_batch = Intercept.beginBatch;
    intercepted_vtable.begin_batch_with_options = Intercept.beginBatchWithOptions;
    store.runtime_store.vtable = &intercepted_vtable;

    inline for (.{ Mode.transaction, Mode.batch }) |mode| {
        var gate = Gate{};
        var intercept = Intercept{ .gate = &gate };
        store.runtime_store.ptr = &intercept;
        var runner = Runner{ .store = &store, .mode = mode };
        const thread = try std.Thread.spawn(.{}, Runner.run, .{&runner});
        while (!gate.entered.load(.acquire) and !runner.done.load(.acquire))
            std.Thread.yield() catch {};
        const reached_backend = gate.entered.load(.acquire);
        const policy_available = reached_backend and store.payload_policy_mutex.tryLock();
        if (policy_available) store.unlockPayloadPolicy();
        gate.released.store(true, .release);
        thread.join();
        try std.testing.expect(reached_backend);
        try std.testing.expect(policy_available);
        try std.testing.expectEqual(error.TestWriterAdmissionReleased, runner.result.?);
    }
}

test "docstore runtime lsm exposes large replaying graph artifact prefix batch immediately after commit" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});

    var backend = try lsm_backend.Backend.open(alloc, path, .{
        .flush_threshold_bytes = 32 * 1024 * 1024,
    });
    defer backend.close();

    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    var writes = std.ArrayListUnmanaged(KVPair).empty;
    defer writes.deinit(alloc);
    try writes.ensureTotalCapacity(alloc, 1500);

    var i: usize = 0;
    while (i < 1500) : (i += 1) {
        const target = try std.fmt.allocPrint(alloc, "doc:{d:0>4}", .{i});
        defer alloc.free(target);
        const key = try internal_keys.graphEdgeArtifactKeyAlloc(alloc, "doc:0000", "gr_v1", "links", target);
        errdefer alloc.free(key);
        const value = try std.fmt.allocPrint(alloc, "{{\"target\":\"{s}\"}}", .{target});
        errdefer alloc.free(value);
        try writes.append(alloc, .{ .key = key, .value = value });
    }
    defer {
        for (writes.items) |kv| {
            alloc.free(@constCast(kv.key));
            alloc.free(@constCast(kv.value));
        }
    }

    try store.putBatchWithReplay(null, writes.items, &.{}, .{
        .sequence = 1,
        .payload = "replay:graph",
    });

    const prefix = try internal_keys.graphArtifactIndexPrefixAlloc(alloc, "doc:0000", "gr_v1");
    defer alloc.free(prefix);
    const results = try store.scanPrefix(alloc, prefix);
    defer DocStore.freeResults(alloc, results);
    try std.testing.expectEqual(@as(usize, 1500), results.len);
}

test "docstore backend adapters expose txn cursor and batch operations" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    var store = try DocStore.open(std.testing.allocator, path, .{});
    defer store.close();

    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        var write = txn.writeAdapter();
        try write.put("doc:a", "1");
        var cur = try write.openCursor();
        try std.testing.expectEqualStrings("doc:a", (try cur.start(.{})).?.key);
        cur.close();
        try write.commit();
    }

    {
        var txn = try store.beginReadTxn();
        defer txn.abort();
        var read = txn.readAdapter();
        try std.testing.expectEqualStrings("1", try read.get("doc:a"));
    }

    {
        var batch = try store.beginWriteBatch();
        errdefer batch.abort();
        var batch_adapter = batch.adapter();
        try batch_adapter.put("doc:b", "2");
        try std.testing.expectEqualStrings("2", try batch_adapter.get("doc:b"));
        try batch_adapter.commit();
    }

    const results = try store.scanPrefix(std.testing.allocator, "doc:");
    defer DocStore.freeResults(std.testing.allocator, results);
    try std.testing.expectEqual(@as(usize, 2), results.len);
}

test "docstore backend store opens concrete txn and batch handles" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    var store = try DocStore.open(std.testing.allocator, path, .{});
    defer store.close();

    var backend = store.backendStore();
    try std.testing.expect(backend.capabilities().cursors);
    try std.testing.expectEqual(backend_types.WriteBatchMode.atomic, backend.capabilities().write_batches);

    {
        var txn = try backend.beginWrite();
        errdefer txn.abort();
        var write = txn.writeAdapter();
        try write.put("doc:x", "9");
        try write.commit();
    }

    {
        var txn = try backend.beginRead();
        defer txn.abort();
        var read = txn.readAdapter();
        try std.testing.expectEqualStrings("9", try read.get("doc:x"));
    }

    {
        var batch = try backend.beginBatch();
        errdefer batch.abort();
        var batch_adapter = batch.adapter();
        try batch_adapter.put("doc:y", "10");
        try batch_adapter.commit();
    }
}

test "docstore backend runtime erases store handles" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    var store = try DocStore.open(std.testing.allocator, path, .{});
    defer store.close();

    var runtime = try backend_erased.storeFrom(std.testing.allocator, store.backendStore());
    defer runtime.deinit();
    try std.testing.expect(runtime.capabilities().cursors);

    {
        var txn = try runtime.beginWrite();
        try txn.put("doc:r", "11");
        try txn.commit();
    }

    {
        var txn = try runtime.beginRead();
        defer txn.abort();
        try std.testing.expectEqualStrings("11", try txn.get("doc:r"));
        var cur = try txn.openCursor();
        defer cur.close();
        try std.testing.expectEqualStrings("doc:r", (try cur.seekAtOrAfter("doc:r")).?.key);
    }
}

test "docstore immutable presence retains its policy snapshot without copying large values" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    var backend = try lsm_backend.Backend.open(alloc, path, .{ .flush_threshold_bytes = 4096 });
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    const large = try alloc.alloc(u8, 4 * 1024 * 1024);
    defer alloc.free(large);
    @memset(large, 'p');
    try store.put("policy-program", large);
    var historical = blk: {
        var original = try store.beginReadTxn();
        defer original.abort();
        break :blk try original.forkRead();
    };
    defer historical.abort();
    try store.putBatch(&.{.{ .key = "next-program", .value = large }}, &.{"policy-program"});
    var current = try store.beginReadTxn();
    defer current.abort();
    const copies = backend.snapshotReadStats().point_value_copies;
    for (0..8) |_| {
        try std.testing.expect(try historical.contains("policy-program"));
        try std.testing.expect(!try historical.contains("next-program"));
        try std.testing.expect(!try historical.contains("missing"));
        try std.testing.expect(!try current.contains("policy-program"));
        try std.testing.expect(try current.contains("next-program"));
    }
    try std.testing.expectEqual(copies, backend.snapshotReadStats().point_value_copies);
}

test "ordered artifact inventory erased document snapshots retain their cut across fork and parent close" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    try store.putBatch(&.{.{ .key = "doc", .value = "old" }}, &.{});
    var runtime = try backend_erased.storeFrom(alloc, store.backendStore());
    defer runtime.deinit();
    var parent = try runtime.beginRead();
    var parent_open = true;
    defer if (parent_open) parent.abort();
    var child = try parent.forkRead();
    defer child.abort();
    parent.abort();
    parent_open = false;
    try store.putBatch(&.{.{ .key = "doc", .value = "new" }}, &.{});
    for (0..128) |_| {
        const next = try child.forkRead();
        child.abort();
        child = next;
        try std.testing.expectEqualStrings("old", try child.get("doc"));
        var cursor = try child.openCursor();
        defer cursor.close();
        try std.testing.expectEqualStrings("old", (try cursor.seekAtOrAfter("doc")).?.value);
    }
    var current = try runtime.beginRead();
    defer current.abort();
    try std.testing.expectEqualStrings("new", try current.get("doc"));
}

test "ordered artifact inventory replay reservations do not publish a committed cut" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    try store.ensureReplayIndexInitialized();
    const abandoned = store.reserveNextReplaySequence(1);
    const committed = store.reserveNextReplaySequence(1);
    try std.testing.expectEqual(@as(u64, 1), abandoned);
    try std.testing.expectEqual(@as(u64, 2), committed);
    try std.testing.expectEqual(@as(u64, 0), store.lastReplaySequence(0));
    try store.appendReplayOpaque(alloc, committed, "committed");
    try std.testing.expectEqual(committed, store.lastReplaySequence(0));
    try std.testing.expectError(error.InvalidBatchRequest, store.putBatchWithReplay(null, &.{.{ .key = "late", .value = "must abort" }}, &.{}, .{ .sequence = abandoned, .payload = "late" }));
    {
        var read = try store.beginReadTxn();
        defer read.abort();
        try std.testing.expectError(error.NotFound, read.get("late"));
        try std.testing.expectEqual(committed, try store.lastReplaySequenceFromTxn(&read, 0));
    }
    const entries = try store.iterateReplayFrom(alloc, abandoned);
    defer {
        for (entries) |*entry| entry.deinit(alloc);
        alloc.free(entries);
    }
    try std.testing.expectEqual(@as(usize, 1), entries.len);
    try std.testing.expectEqual(committed, entries[0].sequence);
    _ = store.reserveNextReplaySequence(1);
    _ = store.reserveNextReplaySequence(1);
    try std.testing.expectEqual(committed, store.lastReplaySequence(0));
    // A durable split/rebuild floor must not be suppressed by a higher
    // process-local reservation. Reopening reloads only the durable cut.
    try store.ensureReplayNextSequenceAtLeast(4);
    try std.testing.expectEqual(@as(u64, 3), store.lastReplaySequence(0));
    var reopened = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer reopened.close();
    try std.testing.expectEqual(@as(u64, 3), reopened.lastReplaySequence(0));
    try std.testing.expectEqual(@as(u64, 4), reopened.nextReplaySequence(1));
}

test "portable import seeds the replay floor while ordinary readers stay fenced" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    {
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        try std.testing.expectError(error.PortableImportPublicationRequired, store.seedPortableImportReplayFloor(5));
        try store.beginPortableImportPublication(std.Options.debug_io);
        defer store.finishPortableImportPublication();
        try std.testing.expectError(error.PortableImportPublicationInProgress, store.ensureReplayNextSequenceAtLeast(5));
        try store.seedPortableImportReplayFloor(5);
        try store.seedPortableImportReplayFloor(3);
        try std.testing.expectError(error.PortableImportPublicationInProgress, store.beginReadTxn());
    }
    var reopened = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer reopened.close();
    try std.testing.expectEqual(@as(u64, 4), reopened.lastReplaySequence(0));
    try reopened.appendReplayOpaque(alloc, 5, "after restore");
    try std.testing.expectEqual(@as(u64, 5), reopened.lastReplaySequence(0));
    var read = try reopened.beginReadTxn();
    defer read.abort();
    try std.testing.expect(!try replayCreditsNeedRepair(&read));
}

test "a store seeded only through ensureReplayNextSequenceAtLeast accepts its first real append" {
    // db.zig's ensureReplayFloor (used to bootstrap a DB split destination)
    // calls ensureReplayNextSequenceAtLeast before the destination ever takes
    // a real write. That bootstrap must stamp the same journal-format marker
    // writeReplayEntries stamps on its own first append: otherwise the store
    // looks "already initialized" (replay_meta_init_key is set) with no
    // version marker, and the first real append is rejected outright as an
    // unsupported pre-ledger journal.
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    try store.ensureReplayNextSequenceAtLeast(5);
    try std.testing.expectEqual(@as(u64, 4), store.lastReplaySequence(0));
    try store.appendReplayOpaque(alloc, 5, "payload");
    try std.testing.expectEqual(@as(u64, 5), store.lastReplaySequence(0));
    var read = try store.beginReadTxn();
    defer read.abort();
    try std.testing.expect(!try replayCreditsNeedRepair(&read));
}

test "ordered artifact inventory ambiguous replay commit reloads durable cut without reusing reservation" {
    const Fault = struct {
        inner: backend_erased.Batch,
        committed: bool = false,
        fn cast(ptr: *anyopaque) *@This() {
            return @ptrCast(@alignCast(ptr));
        }
        fn commit(_: Allocator, ptr: *anyopaque) !void {
            const self = cast(ptr);
            try self.inner.commit();
            self.committed = true;
            return error.TestCommitReplyLost;
        }
        fn abort(_: Allocator, ptr: *anyopaque) void {
            const self = cast(ptr);
            if (!self.committed) self.inner.abort();
        }
        fn get(ptr: *anyopaque, key: []const u8) ![]const u8 {
            return cast(ptr).inner.get(key);
        }
        fn put(ptr: *anyopaque, key: []const u8, value: []const u8) !void {
            return cast(ptr).inner.put(key, value);
        }
        fn delete(ptr: *anyopaque, key: []const u8) !void {
            return cast(ptr).inner.delete(key);
        }
        const vtable: backend_erased.Batch.VTable = .{ .commit = commit, .abort = abort, .get = get, .put = put, .delete = delete };
    };
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    try store.ensureReplayIndexInitialized();
    try std.testing.expectEqual(@as(u64, 0), store.lastReplaySequence(0));
    const reserved = store.reserveNextReplaySequence(1);
    var batch = try store.beginWriteBatch();
    var fault: Fault = .{ .inner = batch.runtime.? };
    batch.runtime = .{ .allocator = alloc, .ptr = &fault, .vtable = &Fault.vtable };
    try batch.setReplayOpaque(reserved, "committed despite lost reply");
    try std.testing.expectError(error.TestCommitReplyLost, batch.commit());
    batch.abort();
    try std.testing.expect(fault.committed);
    try std.testing.expectEqual(reserved, store.lastReplaySequence(0));
    try std.testing.expectEqual(reserved + 1, store.reserveNextReplaySequence(1));
}

test "docstore replay rows use replay keyspace" {
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    var store = try DocStore.open(std.testing.allocator, path, .{});
    defer store.close();

    try store.putBatchWithReplay(null, &.{
        .{ .key = "doc:a", .value = "A" },
    }, &.{}, .{
        .sequence = 1,
        .payload = "replay:1",
    });

    try std.testing.expectEqual(@as(u64, 1), store.lastReplaySequence(0));
    try std.testing.expectEqual(@as(u64, 2), store.nextReplaySequence(1));

    const entries = try store.iterateReplayFrom(std.testing.allocator, 1);
    defer {
        for (entries) |*entry| entry.deinit(std.testing.allocator);
        std.testing.allocator.free(entries);
    }
    try std.testing.expectEqual(@as(usize, 1), entries.len);
    try std.testing.expectEqualStrings("replay:1", entries[0].payload);

    try store.truncateReplayUpTo(std.testing.allocator, 1);
    const remaining = try store.iterateReplayFrom(std.testing.allocator, 1);
    defer {
        for (remaining) |*entry| entry.deinit(std.testing.allocator);
        std.testing.allocator.free(remaining);
    }
    try std.testing.expectEqual(@as(usize, 0), remaining.len);
}

test "docstore replay retirement pages keys within bounded memory and preserves unacknowledged rows" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    const cutoff: u64 = DocStore.replay_truncate_batch_keys * 2 + 17;
    const hints = [_]u8{ internal_keys.replay_all_kind, replayHintOrdinal(.dense_vector) };
    var sequence: u64 = 1;
    while (sequence <= cutoff + 1) {
        var batch = try store.beginWriteBatch();
        errdefer batch.abort();
        try batch.put(&internal_keys.replay_meta_init_key, "1");
        const end = @min(sequence + 1024, cutoff + 2);
        while (sequence < end) : (sequence += 1) {
            const payload = try change_journal_mod.encodeRecord(alloc, .{ .sequence = sequence, .changed_doc_keys = &.{"doc"}, .target_hints = &.{.dense_vector} });
            defer alloc.free(payload);
            for (hints) |hint| {
                const key = internal_keys.replayEntryKey(hint, sequence);
                try batch.put(&key, payload);
            }
        }
        try batch.commit();
    }
    const resources = @import("resource_manager.zig");
    var budgets = resources.Options.defaultBudgets();
    budgets[@backingInt(resources.Slice.lsm_read_working_set)] = .{ .hard_limit_bytes = 128 * 1024 };
    var manager = resources.ResourceManager.init(.{ .budgets = budgets, .memory_budget = .{ .hard_limit_bytes = 128 * 1024 } });
    defer manager.deinit(alloc);
    var bounded = resources.BudgetedAllocator.init(&manager, .lsm_read_working_set, alloc, 1);
    defer bounded.deinit();
    try store.truncateReplayUpTo(bounded.allocator(), cutoff);
    // A second pass has no retired debt. Both lanes preserve the next row.
    try store.truncateReplayUpTo(bounded.allocator(), cutoff);
    for (hints) |hint| {
        const retired = internal_keys.replayEntryKey(hint, cutoff);
        try std.testing.expectError(error.NotFound, store.get(alloc, &retired));
        const remaining = internal_keys.replayEntryKey(hint, cutoff + 1);
        const payload = try store.get(alloc, &remaining);
        defer alloc.free(payload);
        var decoded = try change_journal_mod.decodeRecord(alloc, payload);
        defer decoded.deinit();
        try std.testing.expectEqual(cutoff + 1, decoded.record.sequence);
    }
    try std.testing.expectEqual(@as(u64, 0), manager.sliceStats(.lsm_read_working_set).used_bytes);
}

test "docstore replay lanes preserve bounded asset publication metadata" {
    const a = std.testing.allocator;
    const root = try internal_keys.artifactNamedPrefixAlloc(a, "doc", "asset", "units");
    defer a.free(root);
    const child = try internal_keys.documentUnitArtifactKeyAlloc(a, "doc", "units", "page:000001");
    defer a.free(child);
    const embedding = try internal_keys.embeddingArtifactKeyForDocumentAlloc(a, "doc", "dense");
    defer a.free(embedding);
    const raw = try change_journal_mod.encodeRecord(a, .{ .sequence = 9, .changed_artifact_keys = &.{ root, child, embedding } });
    defer a.free(raw);
    var projection = try change_journal_mod.LaneProjection.init(a, raw);
    defer projection.deinit(a);
    var output = std.ArrayListUnmanaged(u8).empty;
    defer output.deinit(a);
    inline for (.{ change_journal_mod.TargetHint.full_text, .algebraic, .dense_vector, .sparse_vector, .graph }) |hint| {
        const payload = try projection.encode(a, hint, &output);
        var decoded = try change_journal_mod.decodeRecord(a, payload);
        defer decoded.deinit();
        const keys = decoded.record.changed_artifact_keys;
        try std.testing.expectEqualStrings(root, keys[0]);
        try std.testing.expectEqual(@as(usize, if (hint == .dense_vector or hint == .sparse_vector) 2 else 1), keys.len);
    }
}

test "docstore indexes replay rows by hint and truncates them" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    var store = try DocStore.open(alloc, path, .{});
    defer store.close();

    const embedding_artifact_key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc:a", "dv_v1");
    defer alloc.free(embedding_artifact_key);
    const graph_artifact_key = try internal_keys.graphEdgeArtifactKeyAlloc(alloc, "doc:a", "graph_v1", "links", "doc:b");
    defer alloc.free(graph_artifact_key);
    const graph_asset_artifact_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "relations_v1");
    defer alloc.free(graph_asset_artifact_key);
    const graph_chunk_artifact_key = try internal_keys.chunkArtifactKeyAlloc(alloc, "doc:a", "relation_chunks_v1", 0);
    defer alloc.free(graph_chunk_artifact_key);
    const record = change_journal_mod.Record{
        .sequence = 7,
        .changed_doc_keys = &.{"doc:a"},
        .deleted_doc_keys = &.{"doc:deleted"},
        .overwritten_doc_keys = &.{"doc:old"},
        .changed_artifact_keys = &.{ embedding_artifact_key, graph_artifact_key, graph_asset_artifact_key, graph_chunk_artifact_key },
        .target_hints = &.{ .dense_vector, .full_text, .graph },
    };
    const payload = try change_journal_mod.encodeRecord(alloc, record);
    defer alloc.free(payload);

    try store.putBatchWithReplay(null, &.{
        .{ .key = "doc:a", .value = "A" },
    }, &.{}, .{
        .sequence = 7,
        .payload = payload,
    });

    try std.testing.expect(try store.hasReplayEntries());
    try std.testing.expectEqual(DocStore.replay_index_available, store.replay_index_state.load(.monotonic));

    const all_entries = try store.iterateReplayFrom(alloc, 7);
    defer {
        for (all_entries) |*entry| entry.deinit(alloc);
        alloc.free(all_entries);
    }
    try std.testing.expectEqual(@as(usize, 1), all_entries.len);
    try std.testing.expectEqualSlices(u8, payload, all_entries[0].payload);

    const Probe = struct {
        fn run(a: Allocator, source: *DocStore) !void {
            const entries = try source.iterateReplayEntriesFromHint(a, 7, .dense_vector);
            defer {
                for (entries) |*entry| entry.deinit(a);
                a.free(entries);
            }
            try std.testing.expectEqual(1, entries.len);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, Probe.run, .{&store});

    const dense_entries = try store.iterateReplayEntriesFromHint(alloc, 7, .dense_vector);
    defer {
        for (dense_entries) |*entry| entry.deinit(alloc);
        alloc.free(dense_entries);
    }
    try std.testing.expectEqual(@as(usize, 1), dense_entries.len);
    try std.testing.expectEqual(@as(u64, 7), dense_entries[0].sequence);
    var dense_record = try change_journal_mod.decodeRecord(alloc, dense_entries[0].payload);
    defer dense_record.deinit();
    try std.testing.expectEqual(@as(usize, 1), dense_record.record.target_hints.len);
    try std.testing.expectEqual(change_journal_mod.TargetHint.dense_vector, dense_record.record.target_hints[0]);
    try std.testing.expectEqual(@as(usize, 1), dense_record.record.changed_doc_keys.len);
    try std.testing.expectEqual(@as(usize, 1), dense_record.record.deleted_doc_keys.len);
    try std.testing.expectEqual(@as(usize, 1), dense_record.record.overwritten_doc_keys.len);
    try std.testing.expectEqual(@as(usize, 2), dense_record.record.changed_artifact_keys.len);
    try std.testing.expectEqualStrings(embedding_artifact_key, dense_record.record.changed_artifact_keys[0]);
    try std.testing.expectEqualStrings(graph_asset_artifact_key, dense_record.record.changed_artifact_keys[1]);

    const full_text_entries = try store.iterateReplayEntriesFromHint(alloc, 7, .full_text);
    defer {
        for (full_text_entries) |*entry| entry.deinit(alloc);
        alloc.free(full_text_entries);
    }
    try std.testing.expectEqual(@as(usize, 1), full_text_entries.len);
    var full_text_record = try change_journal_mod.decodeRecord(alloc, full_text_entries[0].payload);
    defer full_text_record.deinit();
    try std.testing.expectEqual(@as(usize, 1), full_text_record.record.target_hints.len);
    try std.testing.expectEqual(change_journal_mod.TargetHint.full_text, full_text_record.record.target_hints[0]);
    try std.testing.expectEqual(@as(usize, 1), full_text_record.record.changed_doc_keys.len);
    try std.testing.expectEqual(@as(usize, 1), full_text_record.record.deleted_doc_keys.len);
    try std.testing.expectEqual(@as(usize, 1), full_text_record.record.overwritten_doc_keys.len);
    try std.testing.expectEqual(@as(usize, 1), full_text_record.record.changed_artifact_keys.len);
    try std.testing.expectEqualStrings(graph_asset_artifact_key, full_text_record.record.changed_artifact_keys[0]);

    const graph_entries = try store.iterateReplayEntriesFromHint(alloc, 7, .graph);
    defer {
        for (graph_entries) |*entry| entry.deinit(alloc);
        alloc.free(graph_entries);
    }
    try std.testing.expectEqual(@as(usize, 1), graph_entries.len);
    var graph_record = try change_journal_mod.decodeRecord(alloc, graph_entries[0].payload);
    defer graph_record.deinit();
    try std.testing.expectEqual(@as(usize, 1), graph_record.record.target_hints.len);
    try std.testing.expectEqual(change_journal_mod.TargetHint.graph, graph_record.record.target_hints[0]);
    try std.testing.expectEqual(@as(usize, 0), graph_record.record.changed_doc_keys.len);
    try std.testing.expectEqual(@as(usize, 1), graph_record.record.deleted_doc_keys.len);
    try std.testing.expectEqual(@as(usize, 0), graph_record.record.overwritten_doc_keys.len);
    try std.testing.expectEqual(@as(usize, 3), graph_record.record.changed_artifact_keys.len);
    try std.testing.expectEqualStrings(graph_artifact_key, graph_record.record.changed_artifact_keys[0]);
    try std.testing.expectEqualStrings(graph_asset_artifact_key, graph_record.record.changed_artifact_keys[1]);
    try std.testing.expectEqualStrings(graph_chunk_artifact_key, graph_record.record.changed_artifact_keys[2]);

    const sparse_entries = try store.iterateReplayEntriesFromHint(alloc, 7, .sparse_vector);
    defer {
        for (sparse_entries) |*entry| entry.deinit(alloc);
        alloc.free(sparse_entries);
    }
    try std.testing.expectEqual(@as(usize, 0), sparse_entries.len);

    try store.truncateReplayUpTo(alloc, 7);
    try std.testing.expect(try store.hasReplayEntries());
    try std.testing.expectEqual(DocStore.replay_index_available, store.replay_index_state.load(.monotonic));
    const after = try store.iterateReplayEntriesFromHint(alloc, 7, .dense_vector);
    defer {
        for (after) |*entry| entry.deinit(alloc);
        alloc.free(after);
    }
    try std.testing.expectEqual(@as(usize, 0), after.len);
}

test "WS5 DocStore serviceRetirement keeps the first unapplied entry for every consumer" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();

    inline for (.{ 1, 2, 3 }) |sequence| {
        const payload = try change_journal_mod.encodeRecord(alloc, .{
            .sequence = sequence,
            .changed_doc_keys = &.{"doc"},
            .target_hints = &.{.graph},
        });
        defer alloc.free(payload);
        try store.putBatchWithReplay(null, &.{.{ .key = "doc", .value = "value" }}, &.{}, .{ .sequence = sequence, .payload = payload });
    }
    const Pin = struct {
        fn firstRequired(raw: *anyopaque, _: Allocator) anyerror!u64 {
            const ptr: *const u64 = @ptrCast(@alignCast(raw));
            return ptr.*;
        }
    };
    var first_required: u64 = 1;
    store.setExtraConsumerProgressProvider(&first_required, Pin.firstRequired);
    try apply_state.contributeProgress(alloc, &store, &.{.{ .consumer = "graph", .sequence = 1 }}, &.{});
    store.requestRetirement(3);
    try std.testing.expect((try store.serviceRetirement(alloc, true, .{})).no_op);
    first_required = 3;
    try std.testing.expectEqual(1, (try store.serviceRetirement(alloc, true, .{})).retired_through);
    try apply_state.contributeProgress(alloc, &store, &.{.{ .consumer = "graph", .sequence = 3 }}, &.{});
    try std.testing.expectEqual(2, (try store.serviceRetirement(alloc, true, .{})).retired_through);
    const remaining = try store.iterateReplayFrom(alloc, 1);
    defer {
        for (remaining) |*entry| entry.deinit(alloc);
        alloc.free(remaining);
    }
    try std.testing.expectEqual(1, remaining.len);
    try std.testing.expectEqual(3, remaining[0].sequence);
    store.setExtraConsumerProgressProvider(null, null);
    try std.testing.expectEqual(3, (try store.serviceRetirement(alloc, true, .{})).retired_through);
}

test "WS5 DocStore serviceRetirement retires every lane in one commit and refuses non-owners" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    var store = try DocStore.open(alloc, path, .{});
    defer store.close();

    const payload = try change_journal_mod.encodeRecord(alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{ .dense_vector, .full_text },
    });
    defer alloc.free(payload);
    try store.putBatchWithReplay(null, &.{
        .{ .key = "doc:a", .value = "A" },
    }, &.{}, .{ .sequence = 1, .payload = payload });

    // Non-owner callers never retire anything.
    store.requestRetirement(1);
    try std.testing.expectError(error.RetirementRequiresOwner, store.serviceRetirement(alloc, false, .{}));
    try std.testing.expect(try store.hasReplayEntries());
    const all_entries_before = try store.iterateReplayFrom(alloc, 1);
    defer {
        for (all_entries_before) |*entry| entry.deinit(alloc);
        alloc.free(all_entries_before);
    }
    try std.testing.expectEqual(@as(usize, 1), all_entries_before.len);

    // The owner drains the watermark in one bounded retirement turn.
    const stats = try store.serviceRetirement(alloc, true, .{});
    try std.testing.expect(!stats.no_op);
    try std.testing.expect(stats.done);
    try std.testing.expectEqual(@as(u64, 1), stats.retired_through);

    const dense_after = try store.iterateReplayEntriesFromHint(alloc, 1, .dense_vector);
    defer {
        for (dense_after) |*entry| entry.deinit(alloc);
        alloc.free(dense_after);
    }
    try std.testing.expectEqual(@as(usize, 0), dense_after.len);
    const full_text_after = try store.iterateReplayEntriesFromHint(alloc, 1, .full_text);
    defer {
        for (full_text_after) |*entry| entry.deinit(alloc);
        alloc.free(full_text_after);
    }
    try std.testing.expectEqual(@as(usize, 0), full_text_after.len);
}

test "docstore releases replay credit only once for overlapping retirement plans" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    {
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        try store.appendReplayOpaque(alloc, 1, "first");
        try store.appendReplayOpaque(alloc, 2, "second");
        // Two views of the same backend must serialize their retirements.
        var other = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer other.close();
        const Retire = struct {
            fn run(doc: *DocStore, result: *anyerror!replay_chunks.RetirementStats) void {
                result.* = doc.retireReplaySlice(std.testing.allocator, 1, DocStore.default_retirement_budget);
            }
        };
        var first: anyerror!replay_chunks.RetirementStats = undefined;
        var second: anyerror!replay_chunks.RetirementStats = undefined;
        var thread = try std.Thread.spawn(.{}, Retire.run, .{ &other, &second });
        Retire.run(&store, &first);
        thread.join();
        try std.testing.expectEqual(@as(usize, 1), (try first).keys_deleted + (try second).keys_deleted);
    }
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    var read = try store.beginReadTxn();
    defer read.abort();
    try std.testing.expect(!try replayCreditsNeedRepair(&read));
    const ledger = try loadJournalCreditLedger(&read);
    try std.testing.expectEqual(@as(u64, 1), ledger.records);
    try std.testing.expectEqual(@as(u64, internal_keys.replay_key_len + "second".len), ledger.bytes);
}

test "compatible replay credit retirement detects an older writer changing the physical head" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    try store.appendReplayOpaque(alloc, 1, "first");
    try store.appendReplayOpaque(alloc, 2, "second");

    var plan: DocStore.ReplayRetirementPlan = .{};
    defer plan.deletes.deinit(alloc);
    const heads = blk: {
        var read = try store.beginReadTxn();
        defer read.abort();
        const observed = (try storedReplayCreditLaneHeads(&read)).?;
        try DocStore.planReplayRetirement(&read, &plan, alloc, 1, .{}, observed, 3);
        break :blk observed;
    };
    var batch = try store.beginWriteBatch();
    defer batch.abort();
    const txn = batch.asTxn();
    try std.testing.expect(try DocStore.replayRetirementPrefixesUnchanged(txn, &plan));
    try batch.delete(&internal_keys.replayEntryKey(internal_keys.replay_all_kind, 1));
    try std.testing.expectEqual(heads, (try storedReplayCreditLaneHeads(txn)).?);
    try std.testing.expect(!try DocStore.replayRetirementPrefixesUnchanged(txn, &plan));
}

test "docstore replay credit includes binary expansion of legacy hints" {
    const a = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);
    var store = try DocStore.open(a, path, .{});
    defer store.close();
    try std.testing.expect(!store.sharedReplayLane());

    // One-byte JSON strings take fewer bytes than length-prefixed keys.
    const keys: [256][]const u8 = @splat("x");
    const record: change_journal_mod.Record = .{ .sequence = 1, .target_hints = &.{.full_text}, .changed_doc_keys = &keys };
    const payload = try std.json.Stringify.valueAlloc(a, record, .{});
    defer a.free(payload);
    const lane = try change_journal_mod.encodeRecord(a, record);
    defer a.free(lane);
    try std.testing.expect(lane.len > payload.len);
    store.setJournalCreditPolicy(2 * (internal_keys.replay_key_len + payload.len), 0);
    try std.testing.expectError(error.JournalCreditCapacityExceeded, store.appendReplayOpaque(a, 1, payload));
    const total = 2 * internal_keys.replay_key_len + payload.len + lane.len;
    store.setJournalCreditPolicy(total, 0);
    {
        var batch = try store.beginWriteBatch();
        defer batch.abort();
        var denied = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
        try std.testing.expectError(error.OutOfMemory, writeReplayEntries(denied.allocator(), batch.asTxn(), 1, payload));
    }
    try store.appendReplayOpaque(a, 1, payload);
    var read = try store.beginReadTxn();
    defer read.abort();
    try std.testing.expectEqualStrings(payload, try read.get(&internal_keys.replayEntryKey(internal_keys.replay_all_kind, 1)));
    try std.testing.expectEqualSlices(u8, lane, try read.get(&internal_keys.replayEntryKey(replayHintOrdinal(.full_text), 1)));
    const ledger = try loadJournalCreditLedger(&read);
    try std.testing.expectEqual(total, ledger.bytes);
    try std.testing.expectEqual(2, ledger.records);
}

test "WS5 DocStore journal credit ledger is charged on append and released on retirement" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);

    var store = try DocStore.open(alloc, path, .{});
    defer store.close();

    try store.putBatchWithReplay(null, &.{
        .{ .key = "doc:a", .value = "A" },
    }, &.{}, .{ .sequence = 1, .payload = "replay:1" });

    const ledger_after_append = try store.get(alloc, internal_keys.journal_credit_ledger_key[0..]);
    defer alloc.free(ledger_after_append);
    const decoded_after_append = internal_keys.JournalCreditLedger.decode(ledger_after_append) orelse return error.TestUnexpectedResult;
    try std.testing.expect(decoded_after_append.bytes > 0);
    try std.testing.expectEqual(@as(u64, 1), decoded_after_append.records);

    store.requestRetirement(1);
    _ = try store.serviceRetirement(alloc, true, .{});

    const ledger_after_retire = try store.get(alloc, internal_keys.journal_credit_ledger_key[0..]);
    defer alloc.free(ledger_after_retire);
    const decoded_after_retire = internal_keys.JournalCreditLedger.decode(ledger_after_retire) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u64, 0), decoded_after_retire.bytes);
    try std.testing.expectEqual(@as(u64, 0), decoded_after_retire.records);
    var read = try store.beginReadTxn();
    defer read.abort();
    try std.testing.expect(!try replayCreditsNeedRepair(&read));
    const heads = (try storedReplayCreditLaneHeads(&read)).?;
    try std.testing.expectEqual(@as(u64, 2), replayCreditLaneStart(&heads, 0));
}

test "docstore relational bulk appends retain direct ingest and atomic dirty tokens" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{
        .flush_threshold = 1,
        .bulk_ingest_flush_threshold_multiplier = 2,
    });
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();

    {
        var batch = try store.beginWriteBatchWithOptions(.{ .mode = .bulk_ingest });
        errdefer batch.abort();
        var txn = batch.asTxn();
        try std.testing.expect(txn.unordered_bulk_append_puts);
        for (0..256) |i| {
            var id_buf: [16]u8 = undefined;
            const id = try std.fmt.bufPrint(&id_buf, "row:{d:0>4}", .{i});
            const key = try internal_keys.relationalRowKeyAlloc(alloc, id);
            defer alloc.free(key);
            try txn.appendPut(key, id);
        }
        try batch.commit();
    }
    const stats = backend.snapshotWriteStats();
    try std.testing.expectEqual(@as(u64, 1), stats.sorted_ingest_runs);
    try std.testing.expectEqual(@as(u64, 1), store.columnar_revision.load(.acquire));
    try std.testing.expectEqual(@as(u64, 0), stats.flushes);
    for (0..256) |i| {
        var id_buf: [16]u8 = undefined;
        const id = try std.fmt.bufPrint(&id_buf, "row:{d:0>4}", .{i});
        const key = try internal_keys.relationalRowKeyAlloc(alloc, id);
        defer alloc.free(key);
        const value = try store.get(alloc, key);
        defer alloc.free(value);
        try std.testing.expectEqualStrings(id, value);
        const dirty = try internal_keys.relationalColumnarDirtyKeyAlloc(alloc, key);
        defer alloc.free(dirty);
        const token = try store.get(alloc, dirty);
        defer alloc.free(token);
        try std.testing.expectEqualSlices(u8, &internal_keys.relationalColumnarDirtyRecord(internal_keys.relationalColumnarMutationToken(1), id.len), token);
    }
    const key = try internal_keys.relationalRowKeyAlloc(alloc, "row:0000");
    defer alloc.free(key);
    const dirty = try internal_keys.relationalColumnarDirtyKeyAlloc(alloc, key);
    defer alloc.free(dirty);
    {
        var batch = try store.beginWriteBatchWithOptions(.{ .mode = .bulk_ingest });
        errdefer batch.abort();
        var txn = batch.asTxn();
        try txn.appendPut(key, "first");
        try txn.appendPut(key, "last");
        try batch.commit();
    }
    {
        var batch = try store.beginWriteBatchWithOptions(.{ .mode = .bulk_ingest });
        defer batch.abort();
        try batch.asTxn().appendPut(key, "aborted");
    }
    const value = try store.get(alloc, key);
    defer alloc.free(value);
    try std.testing.expectEqualStrings("last", value);
    try std.testing.expectEqual(@as(u64, 2), store.columnar_revision.load(.acquire));
    const token = try store.get(alloc, dirty);
    defer alloc.free(token);
    try std.testing.expectEqualSlices(u8, &internal_keys.relationalColumnarDirtyRecord(internal_keys.relationalColumnarMutationToken(2), 4), token);
    try store.put(key, "last");
    const rewritten = try store.get(alloc, dirty);
    defer alloc.free(rewritten);
    try std.testing.expectEqualSlices(u8, &internal_keys.relationalColumnarDirtyRecord(internal_keys.relationalColumnarMutationToken(3), 4), rewritten);
    try store.delete(key);
    const deleted = try store.get(alloc, dirty);
    defer alloc.free(deleted);
    try std.testing.expectEqualSlices(u8, &internal_keys.relationalColumnarDirtyRecord(internal_keys.relationalColumnarMutationToken(4), 0), deleted);
    var exhausted: [8]u8 = undefined;
    std.mem.writeInt(u64, &exhausted, std.math.maxInt(u64), .little);
    try store.put(internal_keys.relational_columnar_mutation_key, &exhausted);
    try std.testing.expectError(error.ColumnMutationVersionExhausted, store.put(key, "must not commit"));
    try std.testing.expectError(error.NotFound, store.get(alloc, key));
    const still_deleted = try store.get(alloc, dirty);
    defer alloc.free(still_deleted);
    try std.testing.expectEqualSlices(u8, deleted, still_deleted);
    try std.testing.expectEqual(@as(u64, 4), store.columnar_revision.load(.acquire));
}

test "docstore snapshot pages bound copies and preserve the source epoch" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 1024 });
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    try store.put("a", "alpha");
    try store.put("b", "beta");
    try store.put("c", "gamma");
    var txn = try store.beginReadTxn();
    defer txn.abort();
    try store.put("b", "new beta");
    try store.put("d", "new row");

    // One oversized first row must still make progress; the next row must
    // not be copied past the page's byte budget.
    var first = try store.scanReadTxnPage(alloc, &txn, "a", false, "z", 10, 1);
    defer first.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), first.items.len);
    try std.testing.expect(!first.reached_end);
    var second = try store.scanReadTxnPage(alloc, &txn, first.items[0].key, true, "z", 1, 100);
    defer second.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), second.items.len);
    try std.testing.expectEqualStrings("beta", second.items[0].value);
    try std.testing.expect(!second.reached_end);
    var last = try store.scanReadTxnPage(alloc, &txn, second.items[0].key, true, "z", 10, 100);
    defer last.deinit(alloc);
    try std.testing.expectEqual(@as(usize, 1), last.items.len);
    try std.testing.expectEqualStrings("c", last.items[0].key);
    try std.testing.expect(last.reached_end);
    try std.testing.expectError(error.InvalidArgument, store.scanReadTxnPage(alloc, &txn, "", false, "z", 0, 100));
}

test "docstore runtime point get does not clone mutable snapshot" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 1024 });
    defer backend.close();

    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    try store.put("doc:a", "alpha");
    const before = backend.snapshotMaintenanceStats();
    const value = try store.get(alloc, "doc:a");
    defer alloc.free(value);
    try std.testing.expectEqualStrings("alpha", value);
    const before_copies = backend.snapshotReadStats().point_value_copies;
    {
        var probe = try store.beginProbeTxn();
        defer probe.abort();
        try std.testing.expect(try probe.contains("doc:a"));
        try std.testing.expect(!try probe.contains("doc:"));
        try std.testing.expect(!try probe.contains("doc:missing"));
        try store.delete("doc:a");
        try std.testing.expect(!try probe.contains("doc:a"));
    }
    try std.testing.expectEqual(before_copies, backend.snapshotReadStats().point_value_copies);
    const after = backend.snapshotMaintenanceStats();
    try std.testing.expectEqual(before.mutable_snapshot_clone_calls, after.mutable_snapshot_clone_calls);
}

test "docstore consistent point batch owns values without cloning mutable state" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 1024 });
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    try store.putBatch(&.{
        .{ .key = "counter:a", .value = "old-a" },
        .{ .key = "counter:b", .value = "old-b" },
    }, &.{});
    const before = backend.snapshotMaintenanceStats();
    var values: [3]?[]const u8 = undefined;
    var lease = try store.readManyConsistent(&.{ "counter:a", "counter:b", "counter:missing" }, &values);
    defer lease.abort();
    try store.putBatch(&.{
        .{ .key = "counter:a", .value = "new-a" },
        .{ .key = "counter:missing", .value = "new-c" },
    }, &.{"counter:b"});
    try std.testing.expectEqualStrings("old-a", values[0].?);
    try std.testing.expectEqualStrings("old-b", values[1].?);
    try std.testing.expect(values[2] == null);
    const after = backend.snapshotMaintenanceStats();
    try std.testing.expectEqual(before.mutable_snapshot_clone_calls, after.mutable_snapshot_clone_calls);
}

test "docstore runtime lsm hint replay iteration avoids ordinary read snapshots" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});

    var backend = try lsm_backend.Backend.open(alloc, path, .{
        .flush_threshold_bytes = 64 * 1024 * 1024,
    });
    defer backend.close();

    const runtime_store = try backend.runtimeStore(alloc, .{});
    var store = try DocStore.openRuntime(alloc, runtime_store);
    defer store.close();

    const record = change_journal_mod.Record{
        .sequence = 1,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{.full_text},
    };
    const payload = try change_journal_mod.encodeRecord(alloc, record);
    defer alloc.free(payload);

    try store.putBatchWithReplay(null, &.{.{ .key = "doc:a", .value = "{}" }}, &.{}, .{
        .sequence = 1,
        .payload = payload,
    });

    const Context = struct {
        seen: usize = 0,
        fn handle(self: *@This(), sequence: u64, entry_payload: []const u8) !void {
            try std.testing.expectEqual(@as(u64, 1), sequence);
            try std.testing.expect(entry_payload.len > 0);
            self.seen += 1;
        }

        fn handleErased(ptr: *anyopaque, sequence: u64, entry_payload: []const u8) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return try self.handle(sequence, entry_payload);
        }
    };
    var ctx = Context{};
    try store.forEachReplayEntryFromHint(1, .full_text, &ctx, Context.handle);
    try std.testing.expectEqual(@as(usize, 1), ctx.seen);

    var erased_ctx = Context{};
    var replay_stats = ReplayIterationStats{};
    try store.forEachReplayFromMatchingHintMaskWithStats(
        1,
        change_journal_mod.singleHintMask(.full_text),
        &erased_ctx,
        Context.handleErased,
        &replay_stats,
    );
    try std.testing.expectEqual(@as(usize, 1), erased_ctx.seen);
    try std.testing.expectEqual(@as(usize, 1), replay_stats.scan_batches);
    try std.testing.expectEqual(@as(usize, 1), replay_stats.scanned_entries);
    try std.testing.expectEqual(@as(usize, 1), replay_stats.matched_entries);
    try std.testing.expectEqual(@as(usize, 0), replay_stats.hint_filter_skips);
    const maintenance = backend.snapshotMaintenanceStats();
    try std.testing.expectEqual(@as(u64, 0), maintenance.mutable_snapshot_clone_by_reason[@backingInt(lsm_backend.MutableSnapshotReason.bound_read_txn)].calls);
    try std.testing.expectEqual(@as(u64, 0), maintenance.mutable_snapshot_clone_by_reason[@backingInt(lsm_backend.MutableSnapshotReason.namespace_read_txn)].calls);
}

test "docstore runtime lsm persists replay rows across namespace reopen" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();

    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});

    {
        var backend = try lsm_backend.Backend.open(alloc, path, .{
            .flush_threshold = 1,
        });
        defer backend.close();

        const runtime_store = try backend.runtimeStore(alloc, .{ .name = "docs" });
        var store = try DocStore.openRuntime(alloc, runtime_store);
        defer store.close();

        try store.putBatchWithReplay(null, &.{.{ .key = "doc:a", .value = "{}" }}, &.{}, .{
            .sequence = 1,
            .payload = "replay:1",
        });
        try store.sync(true);

        const live_entries = try store.iterateReplayFrom(alloc, 1);
        defer {
            for (live_entries) |*entry| entry.deinit(alloc);
            alloc.free(live_entries);
        }
        try std.testing.expectEqual(@as(usize, 1), live_entries.len);
    }

    var reopened_backend = try lsm_backend.Backend.open(alloc, path, .{});
    defer reopened_backend.close();

    const reopened_runtime_store = try reopened_backend.runtimeStore(alloc, .{ .name = "docs" });
    var reopened = try DocStore.openRuntime(alloc, reopened_runtime_store);
    defer reopened.close();

    const entries = try reopened.iterateReplayFrom(alloc, 1);
    defer {
        for (entries) |*entry| entry.deinit(alloc);
        alloc.free(entries);
    }
    try std.testing.expectEqual(@as(usize, 1), entries.len);
    try std.testing.expectEqualStrings("replay:1", entries[0].payload);
}

test "DAG source fence prevents primary and artifact writes until released" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    const document = try internal_keys.documentKeyAlloc(alloc, "source");
    defer alloc.free(document);
    const edge = try internal_keys.graphEdgeArtifactKeyAlloc(alloc, "source", "g", "R", "target");
    defer alloc.free(edge);
    const dag = @import("../graph/dag_authority.zig");
    const fence: dag.SourceFence = .{ .activation = @splat(1), .snapshot = @splat(2) };
    {
        var writer = try store.beginWriteTxn();
        errdefer writer.abort();
        try fence.acquire(&writer);
        try writer.commit();
    }
    try std.testing.expectError(error.GraphConstraintBusy, store.put(document, "{}"));
    try std.testing.expectError(error.GraphConstraintBusy, store.putBatch(&.{.{ .key = edge, .value = "edge" }}, &.{}));
    {
        var writer = try store.beginWriteTxn();
        defer writer.abort();
        try fence.release(&writer);
        try writer.put(document, "{}");
        try std.testing.expectError(error.GraphConstraintBusy, writer.commit());
    }
    {
        var writer = try store.beginWriteTxn();
        errdefer writer.abort();
        const stale: dag.SourceFence = .{ .activation = @splat(3), .snapshot = fence.snapshot };
        try std.testing.expectError(error.GraphConstraintAttemptConflict, stale.release(&writer));
        try fence.release(&writer);
        try writer.commit();
    }
    try store.put(document, "{}");
    try store.putBatch(&.{.{ .key = edge, .value = "edge" }}, &.{});
}

test "graph incoming directory follows primary transaction commit and rollback" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    const target = "target\x00binary";
    const legacy = try internal_keys.graphEdgeArtifactKeyAlloc(alloc, "source", "facts", "R", target);
    defer alloc.free(legacy);
    const explicit = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, "source", "facts", "R", target, "source", "id");
    defer alloc.free(explicit);
    const fact = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, "fact", "facts", "R", target, "source", "fact");
    defer alloc.free(fact);
    const prefix = try internal_keys.graphIncomingPrefixAlloc(alloc, target);
    defer alloc.free(prefix);
    const explicit_ref = (try internal_keys.graphIncomingKeyAlloc(alloc, explicit)).?;
    defer alloc.free(explicit_ref);
    try std.testing.expect((try internal_keys.graphIncomingKeyAlloc(alloc, fact)) == null);
    try store.putBatch(&.{ .{ .key = legacy, .value = "legacy" }, .{ .key = explicit, .value = "explicit" }, .{ .key = fact, .value = "fact" } }, &.{});
    {
        const refs = try store.scanPrefix(alloc, prefix);
        defer DocStore.freeResults(alloc, refs);
        try std.testing.expectEqual(@as(usize, 2), refs.len);
    }
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        try txn.delete(explicit);
        try std.testing.expectError(error.NotFound, txn.get(explicit_ref));
    }
    {
        var batch = try store.beginWriteBatch();
        defer batch.abort();
        try batch.delete(legacy);
    }
    const refs = try store.scanPrefix(alloc, prefix);
    defer DocStore.freeResults(alloc, refs);
    try std.testing.expectEqual(@as(usize, 2), refs.len);
    // Backfill an old store, then exercise maintenance after the ready marker.
    for (refs) |ref| try store.delete(ref.key);
    try store.delete(internal_keys.graph_incoming_ready_key);
    try store.ensureGraphIncomingDirectory();
    try store.ensureGraphIncomingDirectory();
    const recovered = try store.get(alloc, explicit_ref);
    defer alloc.free(recovered);
    try std.testing.expectEqualStrings(explicit, recovered);
    try store.delete(explicit);
    try std.testing.expectError(error.NotFound, store.get(alloc, explicit_ref));
    try store.put(explicit, "new");
    const renewed = try store.get(alloc, explicit_ref);
    defer alloc.free(renewed);
    try std.testing.expectEqualStrings(explicit, renewed);
}

test "graph incoming directory backfill resumes bounded pages" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);
    {
        var store = try DocStore.open(alloc, path, .{});
        defer store.close();
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const temporary = arena.allocator();
        var writes = std.ArrayListUnmanaged(KVPair).empty;
        for (0..800) |i| {
            const owner = try std.fmt.allocPrint(temporary, "{d:0>8}", .{i});
            const key = try internal_keys.graphEdgeArtifactKeyAlloc(temporary, owner, "g", "R", "target");
            try writes.append(temporary, .{ .key = key, .value = "payload" });
        }
        try store.putBatch(writes.items, &.{});
        const ready = try store.get(alloc, internal_keys.graph_incoming_ready_key);
        defer alloc.free(ready);
        try std.testing.expectEqualStrings("1", ready);
        // New stores are ready before deletion. Remove derived metadata to
        // simulate an old store and verify one work quantum is bounded.
        const refs = try store.scanPrefix(alloc, internal_keys.graph_incoming_prefix);
        defer DocStore.freeResults(alloc, refs);
        var deletes = std.ArrayListUnmanaged([]const u8).empty;
        for (refs) |ref| try deletes.append(temporary, ref.key);
        try deletes.append(temporary, internal_keys.graph_incoming_ready_key);
        try store.putBatch(&.{}, deletes.items);
        try std.testing.expect(!try store.backfillGraphIncomingDirectoryPage());
        const first_page = try store.scanPrefix(alloc, internal_keys.graph_incoming_prefix);
        defer DocStore.freeResults(alloc, first_page);
        try std.testing.expectEqual(@as(usize, 256), first_page.len);
        // Writers between pages must maintain entries behind the checkpoint,
        // and deletion ahead of it must not resurrect a stale directory entry.
        const late = try internal_keys.graphRelationshipArtifactKeyAlloc(temporary, "00000000", "g", "R", "target", "00000000", "late");
        try store.put(late, "late");
        try store.delete(writes.items[799].key);
    }
    {
        var store = try DocStore.open(alloc, path, .{});
        defer store.close();
        const checkpoint = try store.get(alloc, internal_keys.graph_incoming_cursor_key);
        defer alloc.free(checkpoint);
        var pages: usize = 0;
        while (true) {
            pages += 1;
            const complete = try store.backfillGraphIncomingDirectoryPage();
            try std.testing.expect(pages <= 3);
            if (complete) break;
        }
        try std.testing.expectError(error.NotFound, store.get(alloc, internal_keys.graph_incoming_cursor_key));
        const refs = try store.scanPrefix(alloc, internal_keys.graph_incoming_prefix);
        defer DocStore.freeResults(alloc, refs);
        try std.testing.expectEqual(@as(usize, 800), refs.len);
        const gone = try internal_keys.graphEdgeArtifactKeyAlloc(alloc, "00000799", "g", "R", "target");
        defer alloc.free(gone);
        const gone_ref = (try internal_keys.graphIncomingKeyAlloc(alloc, gone)).?;
        defer alloc.free(gone_ref);
        try std.testing.expectError(error.NotFound, store.get(alloc, gone_ref));
    }
}

test "graph relationship bulk ingestion preserves direct append and retirement" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 1, .bulk_ingest_flush_threshold_multiplier = 2 });
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const temporary = arena.allocator();
    var writes = std.ArrayListUnmanaged(KVPair).empty;
    for (0..512) |i| {
        const owner = try std.fmt.allocPrint(temporary, "{d:0>8}", .{i});
        const key = try internal_keys.graphRelationshipArtifactKeyAlloc(temporary, owner, "g", "R", "target", owner, "id");
        try writes.append(temporary, .{ .key = key, .value = "payload" });
    }
    {
        var batch = try store.beginWriteBatchWithOptions(.{ .mode = .bulk_ingest });
        errdefer batch.abort();
        var txn = batch.asTxn();
        for (writes.items) |write| try txn.appendPut(write.key, write.value);
        try batch.commit();
    }
    const stats = backend.snapshotWriteStats();
    try std.testing.expectEqual(@as(u64, 1), stats.sorted_ingest_runs);
    const refs = try store.scanPrefix(alloc, internal_keys.graph_incoming_prefix);
    defer DocStore.freeResults(alloc, refs);
    try std.testing.expectEqual(@as(usize, 512), refs.len);
    const retired = try internal_keys.graphRetirementKeyAlloc(temporary, writes.items[0].key);
    {
        var batch = try store.beginWriteBatch();
        defer batch.abort();
        try batch.put(retired, "1");
    }
    const before = try store.get(alloc, writes.items[0].key);
    defer alloc.free(before);
    try std.testing.expectEqualStrings("payload", before);
    try store.put(retired, "1");
    try std.testing.expectError(error.NotFound, store.get(alloc, writes.items[0].key));
    {
        var batch = try store.beginWriteBatchWithOptions(.{ .mode = .bulk_ingest });
        errdefer batch.abort();
        var txn = batch.asTxn();
        try std.testing.expectError(error.Unsupported, txn.appendPut(writes.items[0].key, "revived"));
        try txn.put(writes.items[0].key, "revived");
        try txn.put(writes.items[1].key, "updated");
        try batch.commit();
    }
    try std.testing.expectError(error.NotFound, store.get(alloc, writes.items[0].key));
    const after = try store.get(alloc, writes.items[1].key);
    defer alloc.free(after);
    try std.testing.expectEqualStrings("updated", after);
    const runs_before = backend.snapshotWriteStats().sorted_ingest_runs;
    try store.putBatchWithReplayWithOptions(null, writes.items, &.{}, null, .{ .mode = .bulk_ingest });
    try std.testing.expectEqual(runs_before + 1, backend.snapshotWriteStats().sorted_ingest_runs);
    try std.testing.expectError(error.NotFound, store.get(alloc, writes.items[0].key));
    try std.testing.expect(try store.hasGraphRetirements());
    try store.delete(retired);
    try std.testing.expect(!try store.hasGraphRetirements());
    const runs_after = backend.snapshotWriteStats().sorted_ingest_runs;
    try store.putBatchWithReplayWithOptions(null, writes.items, &.{}, null, .{ .mode = .bulk_ingest });
    try std.testing.expectEqual(runs_after + 1, backend.snapshotWriteStats().sorted_ingest_runs);
    const revived = try store.get(alloc, writes.items[0].key);
    defer alloc.free(revived);
    try std.testing.expectEqualStrings("payload", revived);
}

test "graph incoming directory backfill resumes bounded pages with retirement accounting" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    var markers = std.ArrayListUnmanaged(KVPair).empty;
    for (0..600) |i| {
        const owner = try std.fmt.allocPrint(scratch, "{d:0>8}", .{i});
        const artifact = try internal_keys.graphEdgeArtifactKeyAlloc(scratch, owner, "g", "R", "target");
        try markers.append(scratch, .{ .key = try internal_keys.graphRetirementKeyAlloc(scratch, artifact), .value = "1" });
    }
    try store.putBatch(markers.items, &.{});
    // Simulate a v1 store: primary markers and its conservative presence flag
    // survive, but v2 count/reference metadata does not exist yet.
    const refs = try store.scanPrefix(alloc, internal_keys.graph_retirement_ref_prefix);
    defer DocStore.freeResults(alloc, refs);
    var deletes = std.ArrayListUnmanaged([]const u8).empty;
    for (refs) |ref| try deletes.append(scratch, ref.key);
    try deletes.appendSlice(scratch, &.{ internal_keys.graph_incoming_ready_key, internal_keys.graph_retirement_count_key });
    try store.putBatch(&.{}, deletes.items);
    try std.testing.expect(!try store.backfillGraphIncomingDirectoryPage());
    const checkpoint = try store.get(alloc, internal_keys.graph_incoming_cursor_key);
    defer alloc.free(checkpoint);
    // Existing refs are idempotent; writes behind and deletes ahead of the
    // checkpoint compose with migration without double counting.
    try store.put(markers.items[0].key, "1");
    try store.delete(markers.items[599].key);
    const late_artifact = try internal_keys.graphRelationshipArtifactKeyAlloc(scratch, "00000000", "g", "R", "target", "00000000", "late");
    const late_marker = try internal_keys.graphRetirementKeyAlloc(scratch, late_artifact);
    try store.put(late_marker, "1");
    try store.ensureGraphIncomingDirectory();
    {
        var txn = try store.beginReadTxn();
        defer txn.abort();
        try std.testing.expectEqual(@as(u64, 600), try graphRetirementCount(&txn));
    }
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        try txn.delete(markers.items[0].key);
        try std.testing.expectEqual(@as(u64, 599), try graphRetirementCount(&txn));
    }
    try std.testing.expect(try store.hasGraphRetirements());
    {
        var txn = try store.beginReadTxn();
        defer txn.abort();
        try std.testing.expectEqual(@as(u64, 600), try graphRetirementCount(&txn));
    }
    var final_deletes = std.ArrayListUnmanaged([]const u8).empty;
    for (markers.items) |marker| try final_deletes.append(scratch, marker.key);
    try final_deletes.append(scratch, late_marker);
    try store.putBatch(&.{}, final_deletes.items);
    try std.testing.expect(!try store.hasGraphRetirements());
}

test "graph incoming directory backfill resumes bounded pages after physical reset" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    var markers = std.ArrayListUnmanaged(KVPair).empty;
    for (0..600) |i| {
        const owner = try std.fmt.allocPrint(scratch, "{d:0>8}", .{i});
        const artifact = try internal_keys.graphEdgeArtifactKeyAlloc(scratch, owner, "g", "R", "target");
        try markers.append(scratch, .{ .key = try internal_keys.graphRetirementKeyAlloc(scratch, artifact), .value = "1" });
    }
    try store.putBatch(markers.items, &.{});
    // Seed stale directories as a physical parent rewrite would retain them.
    const stale = try internal_keys.graphEdgeArtifactKeyAlloc(scratch, "gone", "g", "R", "target");
    const incoming = (try internal_keys.graphIncomingKeyAlloc(scratch, stale)).?;
    try store.put(incoming, stale);
    try store.invalidateGraphDirectories();
    // Model the crash window after physical pruning, which bypasses DocStore
    // delete hooks and leaves references to records that no longer exist.
    {
        var raw = try store.runtime_store.beginWrite();
        errdefer raw.abort();
        try raw.delete(markers.items[599].key);
        try raw.commit();
    }
    try store.delete(internal_keys.graph_retirement_present_key);
    // Missing presence metadata must never bypass a primary retirement.
    const artifact = try internal_keys.graphRetirementArtifactKeyAlloc(scratch, markers.items[0].key);
    try store.put(artifact, "revived");
    try std.testing.expectError(error.NotFound, store.get(alloc, artifact));
    try std.testing.expect(!try store.backfillGraphIncomingDirectoryPage());
    try std.testing.expect(!try store.backfillGraphIncomingDirectoryPage());
    // Resume with a new store handle after interrupting reference cleanup.
    var resumed = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer resumed.close();
    try resumed.ensureGraphIncomingDirectory();
    try std.testing.expectError(error.NotFound, resumed.get(alloc, incoming));
    try std.testing.expectError(error.NotFound, resumed.get(alloc, internal_keys.graph_directory_reset_key));
    var txn = try resumed.beginReadTxn();
    defer txn.abort();
    try std.testing.expectEqual(@as(u64, 599), try graphRetirementCount(&txn));
}

test "graph endpoint cleanup byte admission preserves independent facts" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    var long_source = try scratch.alloc(u8, 16000);
    @memset(long_source, 'x');
    for (0..30) |i| {
        long_source[0] = @intCast('A' + i);
        const artifact = try internal_keys.graphRelationshipArtifactKeyAlloc(scratch, long_source, "g", "R", "hub", long_source, "");
        try store.put(artifact, "edge");
    }
    const fact = try internal_keys.graphRelationshipArtifactKeyAlloc(scratch, "fact", "g", "R", "hub", "entity", "one");
    try store.put(fact, "fact");
    const job = try internal_keys.graphEndpointCleanupKeyAlloc(scratch, "hub");
    try store.put(job, "hub");
    var pages: usize = 0;
    var inspected: usize = 0;
    while (try store.prepareGraphEndpointCleanupPage(alloc)) |owned| {
        var page = owned;
        defer page.deinit();
        try std.testing.expect(page.inspected <= 256);
        try std.testing.expect(page.bytes <= 256 * 1024);
        inspected += page.inspected;
        try store.putBatch(page.writes, page.deletes);
        pages += 1;
    }
    try std.testing.expect(pages > 1);
    try std.testing.expectEqual(@as(usize, 30), inspected);
    const retained = try store.get(alloc, fact);
    defer alloc.free(retained);
    try std.testing.expectEqualStrings("fact", retained);
    try std.testing.expect(!try store.hasGraphEndpointCleanup());
}

test "graph endpoint cleanup byte admission releases partial page allocations" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    for ([_][]const u8{ "a", "b" }) |source| {
        const edge = try internal_keys.graphEdgeArtifactKeyAlloc(alloc, source, "g", "R", "hub");
        defer alloc.free(edge);
        try store.put(edge, "edge");
    }
    try store.ensureGraphIncomingDirectory();
    for ([_][]const u8{ "hub", "empty" }) |endpoint| {
        const job = try internal_keys.graphEndpointCleanupKeyAlloc(alloc, endpoint);
        defer alloc.free(job);
        try store.put(job, endpoint);
    }
    const Check = struct {
        fn run(page_alloc: Allocator, input: *DocStore) !void {
            var page = (try input.prepareGraphEndpointCleanupPage(page_alloc)).?;
            defer page.deinit();
            try std.testing.expectEqual(@as(usize, 2), page.writes.len);
            try std.testing.expectEqual(@as(usize, 2), page.deletes.len);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, Check.run, .{&store});
}

test "graph relationship bulk ingestion preserves direct append and retirement during migration" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 1, .bulk_ingest_flush_threshold_multiplier = 2 });
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    const writes = try scratch.alloc(KVPair, 600);
    for (writes, 0..) |*write, i| {
        const owner = try std.fmt.allocPrint(scratch, "owner:{d:0>4}", .{i});
        write.* = .{ .key = try internal_keys.graphRelationshipArtifactKeyAlloc(scratch, owner, "g", "R", "hub", owner, "id"), .value = "payload" };
    }
    try store.putBatch(writes, &.{});
    const retired = try internal_keys.graphRetirementKeyAlloc(scratch, writes[0].key);
    try store.put(retired, "1");
    try store.delete(internal_keys.graph_incoming_ready_key);
    // Incomplete directory/count coverage cannot cause retired bulk rows to
    // reappear, and unrelated rows still use the sorted append fast path.
    const before = backend.snapshotWriteStats().sorted_ingest_runs;
    try store.putBatchWithReplayWithOptions(null, writes, &.{}, null, .{ .mode = .bulk_ingest });
    try std.testing.expectEqual(before + 1, backend.snapshotWriteStats().sorted_ingest_runs);
    try std.testing.expectError(error.NotFound, store.get(alloc, writes[0].key));
    const live = try store.get(alloc, writes[1].key);
    defer alloc.free(live);
    try std.testing.expectEqualStrings("payload", live);
    try std.testing.expect(!try store.graphIncomingDirectoryReady());
    try std.testing.expectError(error.NotFound, store.get(alloc, internal_keys.graph_incoming_cursor_key));
    // Only bounded maintenance creates a migration checkpoint.
    try std.testing.expect(!try store.backfillGraphIncomingDirectoryPage());
    try std.testing.expect(!try store.graphIncomingDirectoryReady());
}

test "graph relationship bulk ingestion preserves direct append and retirement with initialized directory" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 1, .bulk_ingest_flush_threshold_multiplier = 2 });
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    // Populate the directory before the bulk transaction: initialization must
    // not accidentally hide unordered-overlay reads behind a mutable write.
    const initial = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, "seed", "g", "R", "target", "seed", "seed");
    defer alloc.free(initial);
    try store.put(initial, "seed");
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const scratch = arena.allocator();
    const writes = try scratch.alloc(KVPair, 4096);
    for (writes, 0..) |*write, i| {
        const owner = try std.fmt.allocPrint(scratch, "{d:0>8}", .{i});
        write.* = .{ .key = try internal_keys.graphRelationshipArtifactKeyAlloc(scratch, owner, "g", "R", "target", owner, "id"), .value = "payload" };
    }
    const before = backend.snapshotWriteStats().sorted_ingest_runs;
    try store.putBatchWithReplayWithOptions(null, writes, &.{}, null, .{ .mode = .bulk_ingest });
    try std.testing.expectEqual(before + 1, backend.snapshotWriteStats().sorted_ingest_runs);
    const refs = try store.scanPrefix(alloc, internal_keys.graph_incoming_prefix);
    defer DocStore.freeResults(alloc, refs);
    try std.testing.expectEqual(writes.len + 1, refs.len);
    const job = try internal_keys.graphEndpointCleanupKeyAlloc(scratch, "target");
    try store.put(job, "target");
    try std.testing.expectError(error.IntegrityTopologyBusy, store.putBatchWithReplayWithOptions(null, writes, &.{}, null, .{ .mode = .bulk_ingest }));
}

test "graph endpoint cleanup byte admission has bounded allocation growth for empty jobs" {
    var previous_bytes: usize = 0;
    for ([_]usize{ 64, 128, 256 }) |size| {
        var counter = std.testing.FailingAllocator.init(std.testing.allocator, .{});
        const alloc = counter.allocator();
        var backend = lsm_backend.Backend.init(alloc, .{ .flush_threshold = 1_000_000 });
        defer backend.close();
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        const initial = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, "seed", "g", "R", "target", "seed", "seed");
        defer alloc.free(initial);
        try store.put(initial, "seed");
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const scratch = arena.allocator();
        const writes = try scratch.alloc(KVPair, size);
        for (writes, 0..) |*write, i| {
            const endpoint = try std.fmt.allocPrint(scratch, "empty:{d}", .{i});
            write.* = .{ .key = try internal_keys.graphEndpointCleanupKeyAlloc(scratch, endpoint), .value = endpoint };
        }
        const before = counter.allocated_bytes;
        try store.putBatch(writes, &.{});
        const bytes = counter.allocated_bytes - before;
        // Allow tree/container growth, but reject repeated overlay copies
        // (the old cursor path grew by more than 3.5x on every doubling).
        if (previous_bytes != 0) try std.testing.expect(bytes < previous_bytes * 3);
        previous_bytes = bytes;
        try std.testing.expect(try store.hasGraphEndpointCleanup());
        try std.testing.expect(!try store.graphEndpointCleanupBlocksReads());
    }
}

test "graph endpoint cleanup byte admission observes pending incoming additions and deletions" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    const edge = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, "source", "g", "R", "target", "source", "id");
    defer alloc.free(edge);
    const job = try internal_keys.graphEndpointCleanupKeyAlloc(alloc, "target");
    defer alloc.free(job);
    try store.put(edge, "edge");
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try txn.delete(edge);
        try txn.put(job, "target");
        try txn.commit();
    }
    try std.testing.expect(!try store.graphEndpointCleanupBlocksReads());
    try store.delete(job);
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(edge, "edge");
        try txn.put(job, "target");
        try txn.commit();
    }
    try std.testing.expect(try store.graphEndpointCleanupBlocksReads());
}

test "graph qualified cleanup isolates foreign targets and foreign-source facts" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    try store.put(internal_keys.graph_owning_table_key, "facts");
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const codec = @import("db/enrichment/artifact_codec.zig");
    const metadata = [_][]const u8{ "{}", "{\"target_table\":\"facts\"}", "{\"target_table\":\"people\"}", "{\"source_table\":\"people\",\"target_table\":\"facts\"}" };
    var edges: [4][]const u8 = undefined;
    var values: [4][]const u8 = undefined;
    for (metadata, 0..) |raw, i| {
        edges[i] = try internal_keys.graphRelationshipArtifactKeyAlloc(a, "source", "g", "R", "shared", "source", try std.fmt.allocPrint(a, "{d}", .{i}));
        values[i] = try codec.encodeGraphEdgeAlloc(a, null, 1, 1, 0, 0, raw);
        try store.put(edges[i], values[i]);
    }
    try store.ensureGraphIncomingDirectory();
    const prefix = try internal_keys.graphIncomingPrefixAlloc(a, "shared");
    const refs = try store.scanPrefix(alloc, prefix);
    defer DocStore.freeResults(alloc, refs);
    try std.testing.expectEqual(@as(usize, 2), refs.len);
    const job = try internal_keys.graphEndpointCleanupKeyAlloc(a, "shared");
    try store.put(job, "shared");
    try std.testing.expectError(error.IntegrityTopologyBusy, store.put(edges[0], values[0]));
    try std.testing.expectError(error.IntegrityTopologyBusy, store.put(edges[1], values[1]));
    try store.put(edges[2], values[2]);
    try store.put(edges[3], values[3]);
    while (try store.prepareGraphEndpointCleanupPage(alloc)) |owned| {
        var page = owned;
        defer page.deinit();
        try store.putBatch(page.writes, page.deletes);
    }
    for (edges, 0..) |edge, i| try std.testing.expectEqual(i < 2, try store.graphRelationshipRetired(edge));
    for (edges[2..]) |edge| {
        const value = try store.get(alloc, edge);
        defer alloc.free(value);
    }
}

test "graph owner revival pages bound history and inputs and retain newer deletions" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const contract = @import("graph_cleanup_contract.zig");
    var rows = std.ArrayListUnmanaged(KVPair).empty;
    const input_value = try a.alloc(u8, 2048);
    @memset(input_value, 'x');
    for (0..600) |i| {
        const id = try std.fmt.allocPrint(a, "{d:0>4}", .{i});
        const edge = try internal_keys.graphRelationshipArtifactKeyAlloc(a, "owner", "g", "R", "target", "owner", id);
        try rows.append(a, .{ .key = try internal_keys.graphRetirementKeyAlloc(a, edge), .value = "1" });
        try rows.append(a, .{ .key = try internal_keys.artifactNamedPrefixAlloc(a, "owner", "asset", id), .value = input_value });
    }
    try store.putBatch(rows.items, &.{});
    const new_edge = try internal_keys.graphRelationshipArtifactKeyAlloc(a, "owner", "g", "R", "target", "owner", "new");
    const new_marker = try internal_keys.graphRetirementKeyAlloc(a, new_edge);
    const stamp = contract.retirementValue(51);
    try store.put(new_marker, &stamp);
    const job_key = try contract.ownerJobKeyAlloc(a, "owner");
    try store.put(job_key, try contract.encodeOwnerJobAlloc(a, .{ .owner = "owner", .generation = 50 }));
    try std.testing.expect(try store.graphEndpointCleanupBlocksReads());
    var pages: usize = 0;
    var inputs: usize = 0;
    while (try store.prepareGraphEndpointCleanupPage(alloc)) |owned| {
        var page = owned;
        defer page.deinit();
        try std.testing.expect(page.inspected <= 255);
        try std.testing.expect(page.bytes <= 256 * 1024);
        try std.testing.expect(page.deletes.len + page.replay_writes.len <= 256);
        for (page.replay_writes) |row| if (contract.isReplayInput(row.key)) {
            inputs += 1;
        };
        try store.putBatch(page.replay_writes, page.deletes);
        pages += 1;
    }
    try std.testing.expect(pages > 5);
    try std.testing.expectEqual(@as(usize, 600), inputs);
    const prefix = try internal_keys.graphRetirementPrefixAlloc(a, "owner");
    const remaining = try store.scanPrefixKeysPage(alloc, prefix, null, 10);
    defer {
        for (remaining) |key| alloc.free(key);
        alloc.free(remaining);
    }
    try std.testing.expectEqual(@as(usize, 1), remaining.len);
    try std.testing.expectEqualStrings(new_marker, remaining[0]);
    try std.testing.expect(!try store.graphEndpointCleanupBlocksReads());
}

test "graph owner revival planning releases every partial allocation" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    try store.ensureGraphIncomingDirectory();
    const contract = @import("graph_cleanup_contract.zig");
    const key = try contract.ownerJobKeyAlloc(alloc, "owner");
    defer alloc.free(key);
    const value = try contract.encodeOwnerJobAlloc(alloc, .{ .owner = "owner", .generation = 1, .phase = .inputs });
    defer alloc.free(value);
    try store.put(key, value);
    const input_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "owner", "asset", "a");
    defer alloc.free(input_key);
    try store.put(input_key, "input");
    const Case = struct {
        fn plan(a: Allocator, owner: *DocStore) !void {
            var page = (try owner.prepareGraphEndpointCleanupPage(a)).?;
            defer page.deinit();
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, Case.plan, .{&store});
}

test "graph qualified directory upgrade removes stale foreign membership and preserves revived artifacts" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    const codec = @import("db/enrichment/artifact_codec.zig");
    const contract = @import("graph_cleanup_contract.zig");
    const foreign = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, "a", "g", "R", "b", "a", "foreign");
    defer alloc.free(foreign);
    const local = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, "a", "g", "R", "b", "a", "local");
    defer alloc.free(local);
    const foreign_value = try codec.encodeGraphEdgeAlloc(alloc, null, 1, 1, 0, 0, "{\"target_table\":\"people\"}");
    defer alloc.free(foreign_value);
    const local_value = try codec.encodeGraphEdgeAlloc(alloc, null, 1, 1, 0, 0, "{}");
    defer alloc.free(local_value);
    const retired = try internal_keys.graphRetirementKeyAlloc(alloc, local);
    defer alloc.free(retired);
    try store.put(retired, "1");
    const job_key = try contract.ownerJobKeyAlloc(alloc, "a");
    defer alloc.free(job_key);
    const job_value = try contract.encodeOwnerJobAlloc(alloc, .{ .owner = "a", .generation = 2 });
    defer alloc.free(job_value);
    try store.put(job_key, job_value);
    try store.put(local, local_value);
    try store.put(foreign, foreign_value);
    const stale = (try internal_keys.graphIncomingKeyAlloc(alloc, foreign)).?;
    defer alloc.free(stale);
    try store.put(stale, foreign);
    try store.put(internal_keys.graph_incoming_legacy_ready_key, "1");
    try store.delete(internal_keys.graph_incoming_ready_key);
    try store.ensureGraphIncomingDirectory();
    const refs = try store.scanPrefix(alloc, internal_keys.graph_incoming_prefix);
    defer DocStore.freeResults(alloc, refs);
    try std.testing.expectEqual(@as(usize, 1), refs.len);
    try std.testing.expectEqualSlices(u8, local, refs[0].value);
    const revived = try store.get(alloc, local);
    defer alloc.free(revived);
    try std.testing.expectEqualSlices(u8, local_value, revived);
    try std.testing.expect(!try store.graphRelationshipRetired(local));
}

test "graph owner revival skips projected outputs and unrelated directory migration" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const rows = try a.alloc(KVPair, 600);
    for (rows, 0..) |*row, i| row.* = .{ .key = try internal_keys.graphRelationshipArtifactKeyAlloc(a, "owner", "g", "R", "b", "owner", try std.fmt.allocPrint(a, "{d}", .{i})), .value = "payload" };
    try store.putBatch(rows, &.{});
    try store.delete(internal_keys.graph_incoming_ready_key);
    const contract = @import("graph_cleanup_contract.zig");
    const job = try contract.ownerJobKeyAlloc(a, "owner");
    try store.put(job, try contract.encodeOwnerJobAlloc(a, .{ .owner = "owner", .generation = 2, .phase = .inputs }));
    var page = (try store.prepareGraphEndpointCleanupPage(alloc)).?;
    defer page.deinit();
    try std.testing.expectEqual(@as(usize, 0), page.inspected);
    try std.testing.expectEqual(@as(usize, 1), page.replay_writes.len);
    try std.testing.expectEqual(contract.OwnerPhase.chunks, (try contract.decodeOwnerJob(page.replay_writes[0].key, page.replay_writes[0].value)).phase);
    try std.testing.expect(!try store.graphIncomingDirectoryReady());
    try std.testing.expectError(error.NotFound, store.get(alloc, internal_keys.graph_incoming_cursor_key));
}

test "graph qualified bulk rewrites remove old local membership and admit fresh foreign rows" {
    const alloc = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);
    var store = try DocStore.open(alloc, path, .{});
    defer store.close();
    const codec = @import("db/enrichment/artifact_codec.zig");
    const edge = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, "a", "g", "R", "b", "a", "id");
    defer alloc.free(edge);
    const local = try codec.encodeGraphEdgeAlloc(alloc, null, 1, 1, 0, 0, "{}");
    defer alloc.free(local);
    const foreign = try codec.encodeGraphEdgeAlloc(alloc, null, 1, 1, 0, 0, "{\"target_table\":\"people\"}");
    defer alloc.free(foreign);
    try store.put(edge, local);
    try store.putBatchWithReplayWithOptions(null, &.{.{ .key = edge, .value = foreign }}, &.{}, null, .{ .mode = .bulk_ingest });
    const refs = try store.scanPrefix(alloc, internal_keys.graph_incoming_prefix);
    defer DocStore.freeResults(alloc, refs);
    try std.testing.expectEqual(@as(usize, 0), refs.len);
    const fresh = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, "a", "g", "R", "b", "a", "fresh");
    defer alloc.free(fresh);
    try store.putBatchWithReplayWithOptions(null, &.{.{ .key = fresh, .value = foreign }}, &.{}, null, .{ .mode = .bulk_ingest });
    for ([_][]const u8{ edge, fresh }) |key| {
        const actual = try store.get(alloc, key);
        defer alloc.free(actual);
        try std.testing.expectEqualSlices(u8, foreign, actual);
    }
    const job = try internal_keys.graphEndpointCleanupKeyAlloc(alloc, "b");
    defer alloc.free(job);
    try store.put(job, "b");
    var page = (try store.prepareGraphEndpointCleanupPage(alloc)).?;
    defer page.deinit();
    try std.testing.expectEqual(@as(usize, 0), page.writes.len);
}

test "graph endpoint cleanup bulk retirement mask releases ownership on decoding failure" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    const edge = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, "source", "g", "R", "target", "source", "id");
    defer alloc.free(edge);
    const marker = try internal_keys.graphRetirementKeyAlloc(alloc, edge);
    defer alloc.free(marker);
    // Bypass normal admission to simulate a damaged persisted stamp. The same
    // ownership path must unwind allocation and storage errors during decoding.
    {
        var raw = try backend.beginBatchWithOptions(.{});
        defer raw.abort();
        try raw.put(.{}, marker, "invalid");
        try raw.commit();
    }
    var batch = try store.beginWriteBatch();
    defer batch.abort();
    try std.testing.expectError(error.InvalidGraphRetirement, DocStore.graphBulkRetirementMask(alloc, batch.asTxn(), &.{.{ .key = edge, .value = "edge" }}));
}

test "sequence catalog journal persists creation RESTART independently of declared START through cold retry" {
    const sequence = @import("../system_catalog/sequences.zig");
    const journal = @import("../system_catalog/sequence_journal.zig");
    const Counter = journal.Store(DocStore.Txn);
    const a = std.testing.allocator;
    const record = try sequence.Record.create(.{ .start = 100, .restart = .{ .value = 7 }, .cache = 4 });
    const key: journal.Key = .{ .group = 31, .sequence_id = 29 };
    const request: journal.Request = .{ .expected = record.state, .request_id = @splat(9), .operation = .reserve };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buffer: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buffer, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    for (0..2) |pass| {
        var backend = try lsm_backend.Backend.open(a, path, .{});
        defer backend.close();
        var store = try DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
        defer store.close();
        if (pass == 0) {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            const counter: Counter = .{ .txn = &txn, .key = key };
            var invalid = record;
            invalid.state.is_called = true;
            try std.testing.expectError(error.InvalidSequenceDefinition, counter.initialize(a, invalid));
            try counter.initialize(a, record);
            try txn.commit();
        }
        var pinned = try store.beginReadTxn();
        defer pinned.abort();
        const reader: Counter = .{ .txn = &pinned, .key = key };
        const prior = (try reader.load(a, record.definition)).?;
        try std.testing.expectEqual(@as(i64, if (pass == 0) 7 else 10), prior.last_value);
        {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            const counter: Counter = .{ .txn = &txn, .key = key };
            const receipt = try counter.execute(a, record.definition, request);
            try std.testing.expectEqual(@as(i64, 7), receipt.lease.?.first);
            try std.testing.expectEqual(@as(u64, 4), receipt.lease.?.count);
            try std.testing.expectEqual(@as(i64, 10), receipt.state.last_value);
            try std.testing.expectEqual(@as(u64, 2), receipt.state.revision);
            try txn.commit();
        }
        try std.testing.expectEqualDeep(prior, (try reader.load(a, record.definition)).?);
        try std.testing.expectEqual(@as(i64, 100), record.definition.start);
    }
}

test "sequence catalog journal native LSM rollback cold retry and bounded retirement" {
    const sequence = @import("../system_catalog/sequences.zig");
    const journal = @import("../system_catalog/sequence_journal.zig");
    const Counter = journal.Store(DocStore.Txn);
    const ReadOnlyTxn = struct {
        inner: *DocStore.Txn,
        reads: usize = 0,
        pub fn get(self: *@This(), name: []const u8) ![]const u8 {
            self.reads += 1;
            return self.inner.get(name);
        }
    };
    const FailingTxn = struct {
        inner: *DocStore.Txn,
        fail_at: usize,
        writes: usize = 0,
        pub fn get(self: *@This(), name: []const u8) ![]const u8 {
            return self.inner.get(name);
        }
        pub fn put(self: *@This(), name: []const u8, value: []const u8) !void {
            self.writes += 1;
            if (self.writes == self.fail_at) return error.TestInjectedSequenceWriteFailure;
            try self.inner.put(name, value);
        }
        pub fn delete(self: *@This(), name: []const u8) !void {
            self.writes += 1;
            if (self.writes == self.fail_at) return error.TestInjectedSequenceWriteFailure;
            try self.inner.delete(name);
        }
    };
    const a = std.testing.allocator;
    const t = std.testing;
    const key: journal.Key = .{ .group = 31, .sequence_id = 17 };
    const initial_sequence = try sequence.Record.create(.{ .cache = 32 });
    const definition = initial_sequence.definition;
    const request: journal.Request = .{ .expected = initial_sequence.state, .request_id = @splat(1), .operation = .reserve };
    // This test exercises a real atomic storage transaction, not Raft or public
    // SQL activation. The catalog revision sentinel must never be rewritten by
    // allocation, and a restart opens an independent durable LSM owner.
    const catalog_key = "test.sequence.catalog-revision";
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    for (0..2) |pass| {
        var backend = try lsm_backend.Backend.open(a, path, .{});
        defer backend.close();
        var store = try DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
        defer store.close();
        if (pass == 0) {
            {
                var txn = try store.beginWriteTxn();
                errdefer txn.abort();
                const counter: Counter = .{ .txn = &txn, .key = key };
                try counter.initialize(a, initial_sequence);
                try t.expectError(error.SequenceCounterChanged, counter.initialize(a, initial_sequence));
                try txn.put(catalog_key, "7");
                try txn.commit();
            }
            var pinned = try store.beginReadTxn();
            defer pinned.abort();
            const reader: Counter = .{ .txn = &pinned, .key = key };
            try t.expectEqual(@as(u64, 1), (try reader.load(a, definition)).?.revision);
            try t.expect((try reader.observe(a, definition, request)) == null);
            try t.expectEqual(.ready, try reader.admission(a, definition, request));
            try t.expectEqual(@as(u64, 1), (try reader.load(a, definition)).?.revision);
            for ([_]usize{ 1, 2 }) |fail_at| {
                var txn = try store.beginWriteTxn();
                defer txn.abort();
                var failing: FailingTxn = .{ .inner = &txn, .fail_at = fail_at };
                const counter: journal.Store(FailingTxn) = .{ .txn = &failing, .key = key };
                try t.expectError(error.TestInjectedSequenceWriteFailure, counter.execute(a, definition, request));
            }
            {
                var txn = try store.beginWriteTxn();
                defer txn.abort();
                const entries = try DocStore.scanPrefixTxn(a, &txn, "\x00\x00__metadata__:sql_sequence_counters:v1:");
                defer {
                    for (entries) |entry| {
                        a.free(entry.key);
                        a.free(entry.value);
                    }
                    a.free(entries);
                }
                try t.expectEqual(@as(usize, 1), entries.len);
                try txn.put(entries[0].key, "{\"format\":1,\"identity\":{\"group\":32,\"sequence_id\":17},\"state\":{\"generation\":1,\"revision\":1,\"last_value\":1,\"is_called\":false}}");
                const counter: Counter = .{ .txn = &txn, .key = key };
                try t.expectError(error.InvalidSequenceState, counter.load(a, definition));
                // Missing call/revision fields cannot acquire defaults that
                // rewind an allocated counter during recovery.
                for ([_][]const u8{
                    "{\"format\":1,\"identity\":{\"group\":31,\"sequence_id\":17},\"state\":{\"generation\":1,\"revision\":1,\"last_value\":1}}",
                    "{\"format\":1,\"identity\":{\"group\":31,\"sequence_id\":17},\"state\":{\"generation\":1,\"last_value\":1,\"is_called\":false}}",
                    "{\"identity\":{\"group\":31,\"sequence_id\":17},\"state\":{\"generation\":1,\"revision\":1,\"last_value\":1,\"is_called\":false}}",
                }) |malformed| {
                    try txn.put(entries[0].key, malformed);
                    try t.expectError(error.InvalidSequenceState, counter.load(a, definition));
                }
            }
            {
                var txn = try store.beginWriteTxn();
                defer txn.abort();
                const counter: Counter = .{ .txn = &txn, .key = key };
                try t.expectEqual(@as(i64, 32), (try counter.execute(a, definition, request)).state.last_value);
                // Abort after staging both the state and receipt.
            }
            {
                var txn = try store.beginWriteTxn();
                errdefer txn.abort();
                const counter: Counter = .{ .txn = &txn, .key = key };
                try t.expectEqual(@as(u64, 1), (try counter.load(a, definition)).?.revision);
                const result = try counter.execute(a, definition, request);
                try t.expectEqual(@as(i64, 1), result.lease.?.first);
                try txn.commit();
            }
            try t.expectEqual(@as(u64, 1), (try reader.load(a, definition)).?.revision);
            // A pinned pre-allocation reader cannot observe the new receipt.
            try t.expect((try reader.observe(a, definition, request)) == null);
        } else {
            {
                var read_txn = try store.beginReadTxn();
                defer read_txn.abort();
                var readonly: ReadOnlyTxn = .{ .inner = &read_txn };
                const reader: journal.Store(ReadOnlyTxn) = .{ .txn = &readonly, .key = key };
                const observed = (try reader.observe(a, definition, request)).?;
                try t.expectEqual(@as(i64, 1), observed.lease.?.first);
                try t.expectEqual(@as(i64, 32), observed.state.last_value);
                try t.expectEqual(@as(usize, 2), readonly.reads);
                const Probe = struct {
                    fn run(allocator: std.mem.Allocator, source: journal.Store(ReadOnlyTxn), def: sequence.Definition, original: journal.Request) !void {
                        const result = (try source.observe(allocator, def, original)).?;
                        try std.testing.expectEqual(@as(i64, 1), result.lease.?.first);
                        try std.testing.expectEqual(@as(u64, 2), result.state.revision);
                    }
                };
                try std.testing.checkAllAllocationFailures(a, Probe.run, .{ reader, definition, request });
                var mismatch = request;
                mismatch.request_id = @splat(2);
                try t.expectError(error.SequenceCounterChanged, reader.observe(a, definition, mismatch));
                try t.expectEqualDeep(observed.state, (try reader.load(a, definition)).?);
            }
            {
                var damaged_txn = try store.beginWriteTxn();
                defer damaged_txn.abort();
                const entries = try DocStore.scanPrefixTxn(a, &damaged_txn, journal.allGroupsPrefix());
                defer {
                    for (entries) |entry| {
                        a.free(entry.key);
                        a.free(entry.value);
                    }
                    a.free(entries);
                }
                var checked = false;
                for (entries) |entry| {
                    if ((try journal.storedKey(entry.key)).?.revision != 2) continue;
                    var receipt = try journal.receiptBytes(a, entry.value, definition);
                    receipt.lease.?.first += 1;
                    receipt.lease.?.count -= 1;
                    const corrupted = try std.json.Stringify.valueAlloc(a, receipt, .{});
                    defer a.free(corrupted);
                    try damaged_txn.put(entry.key, corrupted);
                    const damaged: Counter = .{ .txn = &damaged_txn, .key = key };
                    try t.expectError(error.InvalidSequenceReceipt, damaged.observe(a, definition, request));
                    try t.expectEqualDeep(receipt.state, (try damaged.load(a, definition)).?);
                    checked = true;
                }
                try t.expect(checked);
            }
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            const counter: Counter = .{ .txn = &txn, .key = key };
            const replay = try counter.execute(a, definition, request);
            try t.expectEqual(@as(i64, 1), replay.lease.?.first);
            try t.expectEqual(@as(u64, 2), (try counter.load(a, definition)).?.revision);
            const wrong_group: Counter = .{ .txn = &txn, .key = .{ .group = 32, .sequence_id = 17 } };
            try t.expect((try wrong_group.load(a, definition)) == null);
            var state = replay.state;
            for (0..130) |_| {
                var next = request;
                next.expected = state;
                state = (try counter.execute(a, definition, next)).state;
            }
            // Missing old receipt is a conflict, never another allocation.
            try t.expectError(error.SequenceCounterChanged, counter.execute(a, definition, request));
            try t.expect((try counter.observe(a, definition, request)) == null);
            try t.expectEqualDeep(state, (try counter.load(a, definition)).?);
            const prefix = "\x00\x00__metadata__:sql_sequence_counters:v1:";
            const entries = try DocStore.scanPrefixTxn(a, &txn, prefix);
            defer {
                for (entries) |entry| {
                    a.free(entry.key);
                    a.free(entry.value);
                }
                a.free(entries);
            }
            try t.expectEqual(@as(usize, journal.retained_receipts + 1), entries.len);
            // Admission using an earlier counter must not overwrite a lease.
            const stale: sequence.Record = .{ .definition = definition, .state = replay.state };
            try t.expectError(error.SequenceCounterChanged, counter.alter(a, stale, .{ .restart = .{ .value = 1000 } }));
            const prior: sequence.Record = .{ .definition = definition, .state = state };
            try t.expectEqualDeep(prior, try counter.alter(a, prior, .{}));
            const restarted = try counter.alter(a, prior, .{ .restart = .{ .value = 1000 } });
            try t.expectError(error.SequenceCatalogChanged, counter.alter(a, prior, .{ .restart = .{ .value = 1000 } }));
            try t.expectError(error.SequenceCatalogChanged, counter.execute(a, restarted.definition, request));
            var fresh = request;
            fresh.expected = restarted.state;
            const first = try counter.execute(a, restarted.definition, fresh);
            try t.expectEqual(@as(i64, 1000), first.lease.?.first);
            fresh.expected = first.state;
            fresh.operation = .{ .set = .{ .value = 77, .called = false } };
            const reset = try counter.execute(a, restarted.definition, fresh);
            try t.expect(reset.lease == null);
            try t.expectEqualDeep(reset, try counter.execute(a, restarted.definition, fresh));
            fresh.expected = reset.state;
            fresh.operation = .reserve;
            try t.expectEqual(@as(i64, 77), (try counter.execute(a, restarted.definition, fresh)).lease.?.first);
            try counter.remove(a, restarted.definition);
            try t.expect((try counter.load(a, restarted.definition)) == null);
            const retired = try DocStore.scanPrefixTxn(a, &txn, prefix);
            defer a.free(retired);
            try t.expectEqual(@as(usize, 0), retired.len);
            try txn.commit();
        }
        const revision = try store.get(a, catalog_key);
        defer a.free(revision);
        try t.expectEqualStrings("7", revision);
    }
}

test "public graph metric borrowed wire content authority shares txn batch append abort and reopen boundaries" {
    const a = std.testing.allocator;
    const revision = @import("document_mutation_revision.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const key = try internal_keys.documentKeyAlloc(a, "doc");
    defer a.free(key);
    var expected: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash("last", &expected, .{});
    for (0..2) |pass| {
        var backend = try lsm_backend.Backend.open(a, path, .{ .flush_threshold_bytes = 1024 * 1024 });
        defer backend.close();
        var store = try DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
        defer store.close();
        if (pass == 0) {
            try store.put(key, "first");
            var pinned = try store.beginReadTxn();
            defer pinned.abort();
            const before = (try revision.loadContent(&pinned, key)).?;
            {
                var writer = try store.beginWriteTxn();
                defer writer.abort();
                try writer.put(key, "aborted");
            }
            {
                var batch = try store.beginWriteBatch();
                errdefer batch.abort();
                try batch.asTxn().appendPut(key, "last");
                try batch.commit();
            }
            try std.testing.expectEqualSlices(u8, &before.digest, &(try revision.loadContent(&pinned, key)).?.digest);
        }
        var current = try store.beginReadTxn();
        defer current.abort();
        try std.testing.expectEqualSlices(u8, &expected, &(try revision.loadContent(&current, key)).?.digest);
        try std.testing.expectEqualStrings("last", try current.get(key));
        if (pass == 1) {
            try store.delete(key);
            var deleted = try store.beginReadTxn();
            defer deleted.abort();
            try std.testing.expect((try revision.loadContent(&deleted, key)) == null);
            try std.testing.expectError(error.NotFound, deleted.get(key));
        }
    }
}

test "logical source certificates invalidate transaction and batch mutations including delete recreate" {
    const a = std.testing.allocator;
    const revision = @import("document_mutation_revision.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const x = try internal_keys.documentKeyAlloc(a, "x");
    defer a.free(x);
    const y = try internal_keys.documentKeyAlloc(a, "y");
    defer a.free(y);
    const key = revision.keyForPhysical(x).?;
    const identity = key[key.len - 32 ..].*;
    var backend = try lsm_backend.Backend.open(a, path, .{ .flush_threshold_bytes = 1024 * 1024 });
    defer backend.close();
    var store = try DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
    defer store.close();
    try store.put(x, "first");
    var captured = try store.beginReadTxn();
    defer captured.abort();
    const proof = (try revision.loadContent(&captured, x)).?;
    const initial = store.source_certificates.capture();
    store.source_certificates.put(a, initial, identity, .{ .content = proof, .timestamp = 0 });
    try store.put(y, "unrelated");
    try std.testing.expect(store.source_certificates.get(store.source_certificates.capture(), identity) != null);
    {
        var aborted = try store.beginWriteTxn();
        defer aborted.abort();
        try aborted.put(x, "aborted");
    }
    try std.testing.expect(store.source_certificates.get(store.source_certificates.capture(), identity) != null);
    {
        var batch = try store.beginWriteBatch();
        errdefer batch.abort();
        try batch.asTxn().appendPut(x, "second");
        try batch.commit();
    }
    try std.testing.expect(store.source_certificates.get(store.source_certificates.capture(), identity) == null);
    store.source_certificates.put(a, initial, identity, .{ .content = proof, .timestamp = 0 });
    try std.testing.expect(store.source_certificates.get(store.source_certificates.capture(), identity) == null);
    {
        var current = try store.beginReadTxn();
        defer current.abort();
        store.source_certificates.put(a, store.source_certificates.capture(), identity, .{ .content = (try revision.loadContent(&current, x)).?, .timestamp = 0 });
    }
    try store.delete(x);
    try store.put(x, "third");
    try std.testing.expect(store.source_certificates.get(store.source_certificates.capture(), identity) == null);
    try std.testing.expectEqualStrings("first", try captured.get(x));
    try store.beginBulkIngestSession();
    try store.beginBulkIngestSession();
    try std.testing.expect(store.source_certificates.capture() == null);
    store.abortBulkIngestSession();
    try std.testing.expect(store.source_certificates.capture() == null);
    try store.finishBulkIngestSessionWithOptions(.{});
    try std.testing.expect(store.source_certificates.capture() != null);
}

test "primary scan skips external resolution on heap cursors without weakening logical migration fences" {
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    const key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "dense");
    defer alloc.free(key);
    const artifact = try @import("db/enrichment/artifact_codec.zig").encodeDenseEmbeddingAlloc(alloc, 99, &.{ 1, 0 });
    defer alloc.free(artifact);
    const reference = (try artifact_payload.Reference.forArtifact(key, artifact)).encode();
    try store.put(key, &reference);
    store.row_heap_active.store(true, .release);
    var txn = try store.beginReadTxn();
    defer txn.abort();
    var physical = try txn.openPhysicalCursorAdapter();
    defer physical.close();
    try std.testing.expectEqualSlices(u8, &reference, (try physical.seekAtOrAfter(key)).?.value);
    var logical = try txn.openCursor();
    defer logical.close();
    try std.testing.expectError(error.VectorMigrationReadEpochChanged, logical.seekAtOrAfter(key));
}

test "docstore read and statement forks each retain one private session with the pinned payload policy" {
    const Payload = struct {
        data: []const u8,
        owner: *DocStore,
        readers: @import("snapshot_retention.zig").Readers = .init(0),
        retains: usize = 0,
        releases: usize = 0,
        released_after_drain: bool = false,

        fn retain(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.retains += 1;
        }
        fn release(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.releases += 1;
            if (self.owner.portable_import_reader_state.load(.acquire) & DocStore.portable_import_reader_count_mask == 0 or
                self.readers.load(.acquire) == 0)
                self.released_after_drain = true;
        }
        fn prepare(_: *anyopaque, _: []const artifact_payload.Prepared) !void {
            unreachable;
        }
        fn resolve(raw: *anyopaque, a: Allocator, _: []const u8, _: artifact_payload.Reference) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return a.dupe(u8, self.data);
        }
    };
    const alloc = std.testing.allocator;
    var backend = lsm_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    const key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "dense");
    defer alloc.free(key);
    const artifact = try @import("db/enrichment/artifact_codec.zig").encodeDenseEmbeddingAlloc(alloc, 99, &.{ 1, 0 });
    defer alloc.free(artifact);
    const reference = try artifact_payload.Reference.forArtifact(key, artifact);
    try store.put(key, &reference.encode());
    var payload = Payload{ .data = artifact, .owner = &store };
    store.configurePayloadPolicy(.{ .ptr = &payload, .vtable = &.{ .retain = Payload.retain, .release = Payload.release, .prepare = Payload.prepare, .resolve = Payload.resolve } }, true, 4096);
    {
        var statement = blk: {
            var parent = try store.beginReadTxn();
            defer parent.abort();
            try parent.read.?.bindSnapshot(.acquire(&payload.readers));
            store.configurePayloadPolicy(null, false, null);
            var page = try parent.forkRead();
            defer page.abort();
            var child = try page.forkStatementRead();
            errdefer child.abort();
            try std.testing.expectEqual(3, payload.retains);
            try std.testing.expectEqual(0, payload.releases);
            try std.testing.expect(page.payload_session.? != parent.payload_session.?);
            try std.testing.expect(child.payload_session.? != page.payload_session.?);
            try std.testing.expect(child.payload_session.? != parent.payload_session.?);
            break :blk child;
        };
        defer statement.abort();
        try std.testing.expectEqual(2, payload.releases);
        try std.testing.expect(statement.payload_session.?.capture_inline);
        try std.testing.expectEqual(@as(?u64, 4096), statement.payload_session.?.migration_allowance);
        try std.testing.expectEqualSlices(u8, artifact, try statement.get(key));
    }
    try std.testing.expectEqual(payload.retains, payload.releases);
    try std.testing.expect(!payload.released_after_drain);
    try std.testing.expectEqual(0, payload.readers.load(.acquire));
}

test "docstore close drains the final statement fork and row heap probe before releasing storage" {
    if (builtin.single_threaded) return error.SkipZigTest;
    const Drainer = struct {
        store: *DocStore,
        done: std.atomic.Value(bool) = .init(false),

        fn run(self: *@This()) void {
            self.store.drainReadersForClose(std.testing.io);
            self.done.store(true, .release);
        }

        fn expectClosed(result: anyerror!DocStore.Txn) !void {
            if (result) |txn| {
                var admitted = txn;
                admitted.abort();
                return error.UnexpectedReaderAdmission;
            } else |err| try std.testing.expectEqual(error.PortableImportPublicationInProgress, err);
        }
    };
    const a = std.testing.allocator;
    var backend = mem_backend.Backend.init(a, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
    defer store.close();
    try store.put("doc", "held");
    store.row_heap_active.store(true, .release);
    var readers: @import("snapshot_retention.zig").Readers = .init(0);
    var drainer = Drainer{ .store = &store };
    {
        var thread: ?std.Thread = null;
        defer if (thread) |worker| worker.join();
        var probe = try store.beginProbeTxn();
        defer probe.abort();
        {
            var child = blk: {
                var root = try store.beginReadTxn();
                defer root.abort();
                try root.read.?.bindSnapshot(.acquire(&readers));
                break :blk try root.forkStatementRead();
            };
            defer child.abort();
            thread = try std.Thread.spawn(.{}, Drainer.run, .{&drainer});
            const deadline = platform_time.monotonicNs() + std.time.ns_per_s;
            while (!store.portableImportPublicationInProgress() and platform_time.monotonicNs() < deadline)
                platform_time.yieldNow();
            try std.testing.expect(store.portableImportPublicationInProgress());
            try Drainer.expectClosed(store.beginReadTxn());
            try Drainer.expectClosed(store.beginProbeTxn());
            try Drainer.expectClosed(store.beginCurrentScanTxn());
            store.replay_index_state.store(DocStore.replay_index_missing, .monotonic);
            try Drainer.expectClosed(store.beginReplayLaneScanTxn(0, 0));
            try Drainer.expectClosed(child.forkRead());
            try std.testing.expectEqualStrings("held", try child.get("doc"));
            try std.testing.expectEqual(1, readers.load(.acquire));
            try std.testing.expect(!drainer.done.load(.acquire));
        }
        try std.testing.expectEqual(0, readers.load(.acquire));
        try std.testing.expect(!drainer.done.load(.acquire));
        try std.testing.expectEqualStrings("held", try probe.get("doc"));
    }
    try std.testing.expect(drainer.done.load(.acquire));
}

test "docstore scoped owned batches pin one generation and release external payloads" {
    var budget = @import("test_allocator.zig").BoundedAllocator.init(std.heap.page_allocator, std.math.maxInt(usize));
    defer std.debug.assert(budget.deinit() == 0);
    const alloc = budget.allocator();
    var backend = lsm_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    const Payload = struct {
        data: []const u8,
        resolves: usize = 0,
        fn retain(_: *anyopaque) void {}
        fn release(_: *anyopaque) void {}
        fn prepare(_: *anyopaque, _: []const artifact_payload.Prepared) !void {}
        fn resolve(raw: *anyopaque, a: Allocator, _: []const u8, _: artifact_payload.Reference) ![]u8 {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.resolves += 1;
            return a.dupe(u8, self.data);
        }
    };
    const codec = @import("db/enrichment/artifact_codec.zig");
    const data: [4096]f32 = @splat(1);
    const artifact = try codec.encodeDenseEmbeddingAlloc(alloc, 99, &data);
    defer alloc.free(artifact);
    var payload = Payload{ .data = artifact };
    const key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "doc", "dense");
    defer alloc.free(key);
    const reference = try artifact_payload.Reference.forArtifact(key, artifact);
    // Publish physical references before installing payload ownership policy.
    try store.put(key, &reference.encode());
    try store.put("a", "old");
    store.configurePayloadPolicy(.{ .ptr = &payload, .vtable = &.{ .retain = Payload.retain, .release = Payload.release, .prepare = Payload.prepare, .resolve = Payload.resolve } }, false, null);
    var txn = try store.beginReadTxn();
    defer txn.abort();
    try store.put("a", "new");
    const baseline = budget.live;
    budget.limit = baseline + 256 * 1024;
    const before = backend.snapshotReadStats();
    for (0..128) |_| {
        var keys = [_][]const u8{ "a", "absent", key };
        @import("sort_strings.zig").sort(&keys);
        var values: [3]?[]u8 = undefined;
        try txn.getManySortedOwnedScoped(alloc, &keys, &values);
        defer for (values) |value| if (value) |bytes| alloc.free(bytes);
        for (keys, values) |read_key, value| {
            if (std.mem.eql(u8, read_key, "a")) try std.testing.expectEqualStrings("old", value.?) else if (std.mem.eql(u8, read_key, "absent")) try std.testing.expect(value == null) else try std.testing.expectEqualSlices(u8, artifact, value.?);
        }
    }
    const after = backend.snapshotReadStats();
    try std.testing.expectEqual(@as(usize, 128), payload.resolves);
    try std.testing.expectEqual(@as(u64, 128), after.get_many_sorted_calls - before.get_many_sorted_calls);
    try std.testing.expectEqual(@as(u64, 384), after.get_many_sorted_keys - before.get_many_sorted_keys);
    try std.testing.expect(budget.live < baseline + 64 * 1024);
}

test "docstore committed history metadata grants fence late enrollment without per consumer tombstones" {
    const control = @import("history_consumer.zig");
    const a = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);
    var store = try DocStore.open(a, path, .{});
    var open = true;
    defer if (open) store.close();
    const namespace: control.Namespace = @splat(7);
    const incarnation: control.Digest = @splat(9);
    const first: control.Grant = .{ .namespace = namespace, .authority = incarnation, .sequence = 1, .consumer = @splat(1), .definition = @splat(4), .expires_at_seconds = 1000, .policy_revision = 1 };
    var second = first;
    second.sequence = 2;
    second.consumer = @splat(2);
    var first_native: committed_history.Consumer = undefined;
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(&internal_keys.identity_namespace_key, &namespace);
        try @import("source_authority.zig").bind(&txn, .native, namespace);
        first_native = try control.enroll(&txn, first);
        // Simulate a lost enrollment reply: the metadata owner will retire the
        // original grant without knowing its allocated native consumer epoch.
        _ = try control.enroll(&txn, second);
        try txn.commit();
    }
    const row = try internal_keys.documentKeyAlloc(a, "retained");
    defer a.free(row);
    try store.put(row, "one committed frame");
    var ref: control.Reference = .{ .namespace = namespace, .authority = incarnation, .consumer = first.consumer, .epoch = first_native.epoch, .grant = first.sequence, .definition = first.definition };
    const closed_second: control.Retirement = .{ .namespace = namespace, .authority = incarnation, .consumer = second.consumer, .definition = second.definition, .grant = second.sequence, .sequence = 3 };
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try control.acknowledge(&txn, ref, 0, 1);
        // Lost ACK response is idempotent; the other consumer still pins frame 1.
        try control.acknowledge(&txn, ref, 0, 1);
        _ = try committed_history.reclaim(&txn, namespace);
        try std.testing.expectEqual(@as(u64, 0), (try committed_history.load(&txn)).?.reclaimed);
        try control.retire(&txn, closed_second);
        try control.retire(&txn, closed_second);
        _ = try committed_history.reclaim(&txn, namespace);
        try std.testing.expectEqual(@as(u64, 1), (try committed_history.load(&txn)).?.reclaimed);
        try control.renew(&txn, ref, 1000, 2000);
        try control.renew(&txn, ref, 1000, 2000);
        const retried = try control.enroll(&txn, first);
        try std.testing.expectEqual(@as(u64, 2000), retried.expires_at_seconds);
        try std.testing.expectEqual(first_native.epoch, retried.epoch);
        try txn.commit();
    }
    store.close();
    open = false;
    store = try DocStore.open(a, path, .{});
    open = true;
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        try std.testing.expectError(error.HistoryResynchronizationRequired, control.enroll(&txn, second));
        var unknown = second;
        unknown.consumer = @splat(3);
        try std.testing.expectError(error.HistoryResynchronizationRequired, control.enroll(&txn, unknown));
        try std.testing.expectEqual(@as(u64, 3), (try control.load(&txn)).?.floor);
        try std.testing.expectEqual(@as(u64, 2000), (try control.inspect(&txn, ref)).expires_at_seconds);
    }
    // An older surviving consumer is not invalidated by another feed's cleanup.
    var refreshed = first;
    refreshed.sequence = 4;
    refreshed.expires_at_seconds = 2000;
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        const native = try control.enroll(&txn, refreshed);
        try std.testing.expectEqual(first_native.epoch, native.epoch);
        try std.testing.expectEqual(@as(u64, 0), native.start);
        try std.testing.expectEqual(@as(u64, 1), native.acknowledged);
        try txn.commit();
    }
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        try std.testing.expectError(error.HistoryConsumerConflict, control.inspect(&txn, ref));
        var old_close = closed_second;
        old_close.consumer = first.consumer;
        old_close.grant = first.sequence;
        old_close.sequence = 5;
        try std.testing.expectError(error.HistoryConsumerConflict, control.retire(&txn, old_close));
    }
    ref.grant = refreshed.sequence;
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try control.retire(&txn, .{ .namespace = namespace, .authority = incarnation, .consumer = ref.consumer, .definition = ref.definition, .grant = ref.grant, .sequence = 5 });
        try txn.commit();
    }
    {
        var txn = try store.beginReadTxn();
        defer txn.abort();
        try std.testing.expectEqual(@as(u64, 5), (try control.load(&txn)).?.floor);
        try std.testing.expect(!(try committed_history.load(&txn)).?.active());
        try std.testing.expectError(error.HistoryResynchronizationRequired, control.enroll(&txn, refreshed));
    }
}

test "docstore committed history consumer retirement before enrollment and rollback preserve fencing" {
    const control = @import("history_consumer.zig");
    const a = std.testing.allocator;
    var backend = lsm_backend.Backend.init(a, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
    defer store.close();
    const namespace: control.Namespace = @splat(7);
    const grant: control.Grant = .{ .namespace = namespace, .authority = @splat(9), .sequence = 1, .consumer = @splat(1), .definition = @splat(4), .expires_at_seconds = 1000, .policy_revision = 1 };
    const closed: control.Retirement = .{ .namespace = namespace, .authority = grant.authority, .consumer = grant.consumer, .definition = grant.definition, .grant = 1, .sequence = 2 };
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(&internal_keys.identity_namespace_key, &namespace);
        try @import("source_authority.zig").bind(&txn, .native, namespace);
        try txn.commit();
    }
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        _ = try control.enroll(&txn, grant);
    }
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try std.testing.expectEqual(@as(?control.State, null), try control.load(&txn));
        try std.testing.expectEqual(@as(?committed_history.State, null), try committed_history.load(&txn));
        try control.retire(&txn, closed);
        try txn.commit();
    }
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        try std.testing.expectError(error.HistoryResynchronizationRequired, control.enroll(&txn, grant));
        var newer = grant;
        newer.sequence = 3;
        newer.consumer = @splat(2);
        _ = try control.enroll(&txn, newer);
    }
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        const persisted = (try control.load(&txn)).?;
        try std.testing.expectEqual(@as(u64, 2), persisted.floor);
        try std.testing.expectEqual(@as(?committed_history.State, null), try committed_history.load(&txn));
        var corrupt = persisted.encode();
        corrupt[60] ^= 1;
        try std.testing.expectError(error.HistoryCorrupt, control.State.decode(&corrupt));
        var wrong = grant;
        wrong.sequence = 3;
        wrong.authority = @splat(8);
        try std.testing.expectError(error.HistoryResynchronizationRequired, control.enroll(&txn, wrong));
        const row = try internal_keys.documentKeyAlloc(a, "must rollback");
        defer a.free(row);
        try txn.put(row, "value");
        try std.testing.expectError(error.HistoryMixedControl, control.retire(&txn, closed));
    }
}

test "docstore source artifact abort reopen and bounded reclamation preserve authority" {
    const artifact = @import("source_plan_storage.zig");
    const a = std.testing.allocator;
    var path_buf: [256]u8 = undefined;
    const path = tmpPath(&path_buf);
    defer cleanupTmp(path);
    var store = try DocStore.open(a, path, .{});
    var open = true;
    defer if (open) store.close();
    var root: artifact.Root = .{ .authority = .native, .namespace = @splat(0), .generation = 0, .fence = @splat(4) };
    std.mem.writeInt(u64, root.namespace[0..8], 1, .big);
    var frame: [128]u8 = @splat(0);
    @memcpy(frame[0..4], "AFP1");
    std.mem.writeInt(u32, frame[4..8], 1, .little);
    std.mem.writeInt(u64, frame[8..16], 10, .little);
    std.mem.writeInt(u64, frame[16..24], 11, .little);
    std.mem.writeInt(u64, frame[24..32], 1, .little);
    const digest = try artifact.frozenDigest(&frame);
    @memcpy(frame[32..64], &digest);
    var checksum: artifact.Digest = undefined;
    std.crypto.hash.sha2.Sha256.hash(&frame, &checksum, .{});
    const hashes = [_]artifact.Digest{artifact.chunkDigest(0, &frame)};
    var attempt: [16]u8 = @splat(1);
    std.mem.writeInt(u64, attempt[0..8], 1, .big);
    const spec: artifact.Spec = .{ .namespace = artifact.namespaceFor(root, 1), .storage_epoch = 1, .binding = @splat(2), .domain = artifact.domainFor(@splat(2)), .attempt = attempt, .bytes = frame.len, .checksum = checksum, .plan_digest = digest, .chunk_hashes = &hashes };
    var position: artifact.Digest = @splat(0);
    std.mem.writeInt(u64, position[0..8], 1, .little);
    position[31] = 2;
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        try artifact.stageBegin(a, &txn, root, spec);
        try artifact.stageChunk(a, &txn, root, spec, 0, &frame);
    }
    var seal: artifact.Digest = undefined;
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try std.testing.expectEqual(@as(u16, 0), (try artifact.readQuota(&txn, root)).active);
        try artifact.stageBegin(a, &txn, root, spec);
        try artifact.stageChunk(a, &txn, root, spec, 0, &frame);
        seal = try artifact.stageSeal(a, &txn, root, spec, position);
        try txn.commit();
    }
    store.close();
    open = false;
    store = try DocStore.open(a, path, .{});
    open = true;
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        const bytes = try artifact.readSealedAlloc(a, &txn, root, spec, seal);
        defer a.free(bytes);
        try std.testing.expectEqualSlices(u8, &frame, bytes);
        std.mem.writeInt(u64, position[0..8], 2, .little);
        _ = try artifact.stageFence(a, &txn, root, spec, position);
        try txn.commit();
    }
    store.close();
    open = false;
    store = try DocStore.open(a, path, .{});
    open = true;
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try std.testing.expectError(error.SourceReceiptExpired, artifact.stageBegin(a, &txn, root, spec));
        try std.testing.expect(try artifact.stageReclaim(a, &txn, root, spec, 1));
        try txn.commit();
    }
    store.close();
    open = false;
    store = try DocStore.open(a, path, .{});
    open = true;
    {
        var txn = try store.beginWriteTxn();
        defer txn.abort();
        try std.testing.expect(try artifact.reclaimed(&txn, root, spec));
        try std.testing.expectEqual(@as(u64, 0), (try artifact.readQuota(&txn, root)).reserved);
        try std.testing.expectError(error.SourceReceiptExpired, artifact.stageBegin(a, &txn, root, spec));
    }
}

fn writeLegacyReplayJournal(store: *DocStore) !void {
    // The base revision's layout: no format marker, no credit ledger,
    // `next_sequence` under its old key, and a per-hint lane copy.
    var batch = try store.beginWriteBatch();
    errdefer batch.abort();
    try batch.put(internal_keys.replay_meta_init_key[0..], "");
    var next_raw: [8]u8 = undefined;
    std.mem.writeInt(u64, &next_raw, 2, .little);
    try batch.put(replay_journal_format.legacy_next_sequence_key[0..], next_raw[0..]);
    const all_key = internal_keys.replayEntryKey(internal_keys.replay_all_kind, 1);
    try batch.put(all_key[0..], "replay:1");
    const lane_key = internal_keys.replayEntryKey(replayHintOrdinal(.full_text), 1);
    try batch.put(lane_key[0..], "replay:1");
    try batch.commit();
}

test "docstore upgrades a base-revision replay journal when it opens" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    {
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        try writeLegacyReplayJournal(&store);
    }

    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    try std.testing.expectEqual(@as(u64, 1), store.lastReplaySequence(0));
    {
        var txn = try store.beginProbeTxn();
        defer txn.abort();
        // A store whose readers use hint lanes keeps the base key, so a base
        // binary rolled back onto it still reads where the journal is.
        try std.testing.expectEqual(@as(u64, 2), std.mem.readInt(u64, (try txn.get(replay_journal_format.legacy_next_sequence_key[0..]))[0..8], .little));
        // An older layout may have skipped a hint's appends: every marker
        // starts at the head.
        for (replay_hints) |hint| {
            const marker = internal_keys.replayLatestSequenceKey(replayHintOrdinal(hint));
            try std.testing.expectEqual(@as(?u64, 1), decodeReplaySequence(try txn.get(marker[0..])));
        }
        const version = internal_keys.decodeReplayJournalFormatVersion(try txn.get(internal_keys.replay_journal_format_version_key[0..]));
        try std.testing.expectEqual(@as(?u32, internal_keys.replay_journal_format_current), version);
        const ledger = internal_keys.JournalCreditLedger.decode(try txn.get(internal_keys.journal_credit_ledger_key[0..])) orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(@as(u64, 2), ledger.records);
        try std.testing.expectEqual(@as(u64, 2 * (internal_keys.replay_key_len + "replay:1".len)), ledger.bytes);
    }

    // The next journal-producing mutation succeeds.
    try store.putBatchWithReplay(null, &.{
        .{ .key = "doc:a", .value = "A" },
    }, &.{}, .{
        .sequence = 2,
        .payload = "replay:2",
    });
    try std.testing.expectEqual(@as(u64, 2), store.lastReplaySequence(0));
}

// A base binary rolled back onto an upgraded store appends in its own
// layout: the base key only, no ledger charge. The next open notices and
// reconciles.
test "docstore reconciles appends a base binary made after the upgrade" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    {
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        try writeLegacyReplayJournal(&store);
    }
    {
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        // The base binary's append of sequence 2.
        var batch = try store.beginWriteBatch();
        errdefer batch.abort();
        var next_raw: [8]u8 = undefined;
        std.mem.writeInt(u64, &next_raw, 3, .little);
        try batch.put(replay_journal_format.legacy_next_sequence_key[0..], next_raw[0..]);
        const all_key = internal_keys.replayEntryKey(internal_keys.replay_all_kind, 2);
        try batch.put(all_key[0..], "replay:2");
        try batch.commit();
        // Before any reconciliation (a read-only reopen never runs one), the
        // head is read from both keys in one snapshot.
        var txn = try store.beginProbeTxn();
        defer txn.abort();
        try std.testing.expectEqual(@as(u64, 2), try store.lastReplaySequenceFromTxn(&txn, 0));
    }
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    try std.testing.expectEqual(@as(u64, 2), store.lastReplaySequence(0));
    var txn = try store.beginProbeTxn();
    defer txn.abort();
    try std.testing.expectEqual(@as(u64, 3), std.mem.readInt(u64, (try txn.get(internal_keys.replay_meta_next_sequence_key[0..]))[0..8], .little));
    const ledger = internal_keys.JournalCreditLedger.decode(try txn.get(internal_keys.journal_credit_ledger_key[0..])) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u64, 3), ledger.records);
    const marker = internal_keys.replayLatestSequenceKey(replayHintOrdinal(.enrichment));
    try std.testing.expectEqual(@as(?u64, 2), decodeReplaySequence(try txn.get(marker[0..])));
}

// A base binary that only retires rows leaves both sequence keys agreeing;
// the ledger still has to stop charging them.
test "docstore reconciles rows a base binary retired after the upgrade" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    {
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        try writeLegacyReplayJournal(&store);
    }
    {
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        var batch = try store.beginWriteBatch();
        errdefer batch.abort();
        const lane_key = internal_keys.replayEntryKey(replayHintOrdinal(.full_text), 1);
        try batch.delete(lane_key[0..]);
        try batch.commit();
    }
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    var txn = try store.beginProbeTxn();
    defer txn.abort();
    const ledger = internal_keys.JournalCreditLedger.decode(try txn.get(internal_keys.journal_credit_ledger_key[0..])) orelse return error.TestUnexpectedResult;
    try std.testing.expectEqual(@as(u64, 1), ledger.records);
    try std.testing.expectEqual(@as(u64, internal_keys.replay_key_len + "replay:1".len), ledger.bytes);
    var read = try store.beginReadTxn();
    defer read.abort();
    try std.testing.expect(!try replayCreditsNeedRepair(&read));
}

test "docstore enables protected credit before its first replay append" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();

    try store.enableProtectedReplayCredit();
    try store.appendReplayOpaque(alloc, 1, "fresh");
    var read = try store.beginReadTxn();
    defer read.abort();
    try std.testing.expectEqual(replay_journal_format.State.protected_credit, try replay_journal_format.state(&read));
    try std.testing.expect(!try replayCreditsNeedRepair(&read));
    try std.testing.expectError(error.NotFound, read.get(&internal_keys.journal_credit_totals_witness_key));
}

test "docstore reconciles missing, malformed, and undercounted ledgers with a matching lane witness" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var stale: [internal_keys.JournalCreditLedger.protected_len]u8 = undefined;
    {
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        try store.appendReplayOpaque(alloc, 1, "kept");
        try store.enableProtectedReplayCredit();
        const raw = try store.get(alloc, &internal_keys.journal_credit_ledger_key);
        defer alloc.free(raw);
        stale = raw[0..stale.len].*;
        try store.appendReplayOpaque(alloc, 2, "kept");
    }
    for ([_]enum { missing, malformed, undercounted, stale_protected }{ .missing, .malformed, .undercounted, .stale_protected }) |damage| {
        {
            var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
            defer store.close();
            var batch = try store.beginWriteBatch();
            errdefer batch.abort();
            switch (damage) {
                .missing => try batch.delete(&internal_keys.journal_credit_ledger_key),
                .malformed => try batch.put(&internal_keys.journal_credit_ledger_key, "invalid"),
                .stale_protected => try batch.put(&internal_keys.journal_credit_ledger_key, &stale),
                .undercounted => try storeJournalCreditLedger(&batch, .{ .records = 1, .bytes = internal_keys.replay_key_len }),
            }
            try batch.commit();
        }
        var reopened = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer reopened.close();
        var read = try reopened.beginReadTxn();
        defer read.abort();
        try std.testing.expectError(error.NotFound, read.get(&internal_keys.journal_credit_totals_witness_key));
        const raw = try read.get(&internal_keys.journal_credit_ledger_key);
        const ledger = internal_keys.JournalCreditLedger.decodeProtected(raw) orelse return error.TestUnexpectedResult;
        try std.testing.expectEqual(@as(u64, 2), ledger.records);
        try std.testing.expectEqual(@as(u64, 2 * (internal_keys.replay_key_len + "kept".len)), ledger.bytes);
    }
}

test "docstore installs a credit witness without advancing hint coverage" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    {
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        try store.putBatchWithReplay(null, &.{}, &.{}, .{ .sequence = 1, .payload = "replay:1" });
        // Simulate a current-format journal written before the witness was added.
        var batch = try store.beginWriteBatch();
        errdefer batch.abort();
        try batch.delete(&internal_keys.journal_credit_lane_heads_key);
        try batch.commit();
    }
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    try std.testing.expectEqual(@as(?bool, false), try store.replayHintRecordBetween(.enrichment, 0, 1));
    var read = try store.beginReadTxn();
    defer read.abort();
    try std.testing.expect(!try replayCreditsNeedRepair(&read));
}

// Appends keep the base layout where readers use hint lanes: every hint the
// record carries gets its lane and marker, whatever consumers are active,
// and `next_sequence` stays under the base key too.
test "docstore appends stay readable by the base layout" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    store.setActiveConsumerHintMask(0);
    const payload = try change_journal_mod.encodeRecord(alloc, .{ .sequence = 1, .changed_doc_keys = &.{"doc"}, .target_hints = &.{ .enrichment, .dense_vector } });
    defer alloc.free(payload);
    try store.putBatchWithReplay(null, &.{.{ .key = "doc", .value = "v" }}, &.{}, .{ .sequence = 1, .payload = payload });

    var txn = try store.beginProbeTxn();
    defer txn.abort();
    try std.testing.expectEqual(@as(u64, 2), std.mem.readInt(u64, (try txn.get(replay_journal_format.legacy_next_sequence_key[0..]))[0..8], .little));
    for ([_]change_journal_mod.TargetHint{ .enrichment, .dense_vector }) |hint| {
        const lane = internal_keys.replayEntryKey(replayHintOrdinal(hint), 1);
        _ = try txn.get(lane[0..]);
        const marker = internal_keys.replayLatestSequenceKey(replayHintOrdinal(hint));
        try std.testing.expectEqual(@as(?u64, 1), decodeReplaySequence(try txn.get(marker[0..])));
    }
    const full_text_lane = internal_keys.replayEntryKey(replayHintOrdinal(.full_text), 1);
    try std.testing.expectError(error.NotFound, txn.get(full_text_lane[0..]));
    try std.testing.expectEqual(@as(?bool, true), try store.replayHintRecordBetween(.enrichment, 0, 1));
    try std.testing.expectEqual(@as(?bool, false), try store.replayHintRecordBetween(.enrichment, 1, 5));
    try std.testing.expectEqual(@as(?bool, false), try store.replayHintRecordBetween(.full_text, 0, 1));
}

// A read-only open never upgrades a base-revision journal; its sequence
// readers must still find `next_sequence` under the legacy key rather than
// report an empty journal.
test "docstore reads a base-revision journal's watermark before it is upgraded" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
    defer store.close();
    try writeLegacyReplayJournal(&store);
    try std.testing.expectEqual(@as(u64, 1), store.lastReplaySequence(0));
    var txn = try store.beginProbeTxn();
    defer txn.abort();
    try std.testing.expectEqual(@as(u64, 1), try store.lastReplaySequenceFromTxn(&txn, 0));
}

test "docstore refuses an unknown replay journal format when it opens" {
    const alloc = std.testing.allocator;
    var backend = mem_backend.Backend.init(alloc, .{});
    defer backend.close();
    {
        var store = try DocStore.openRuntime(alloc, try backend.runtimeStore(alloc, .{}));
        defer store.close();
        var batch = try store.beginWriteBatch();
        errdefer batch.abort();
        try batch.put(internal_keys.replay_meta_init_key[0..], "");
        const version_raw = internal_keys.encodeReplayJournalFormatVersion(7);
        try batch.put(internal_keys.replay_journal_format_version_key[0..], version_raw[0..]);
        try batch.commit();
    }
    var runtime = try backend.runtimeStore(alloc, .{});
    defer runtime.deinit();
    try std.testing.expectError(error.UnsupportedReplayJournalFormat, DocStore.openRuntime(alloc, &runtime));
}

test {
    _ = row_heap;
    _ = row_heap_scope;
    _ = @import("row_heap_benchmark.zig");
    _ = @import("row_heap_restore_test.zig");
}

test "docstore row heap placement preserves pinned rows batches logical cursors and bounded reader-safe collection" {
    const a = std.testing.allocator;
    var backend = mem_backend.Backend.init(a, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
    defer store.close();
    const first = try internal_keys.documentKeyAlloc(a, "a");
    defer a.free(first);
    const second = try internal_keys.documentKeyAlloc(a, "b");
    defer a.free(second);
    try store.put(first, "{\"status\":\"late\"}");
    try store.put(second, "{\"status\":\"early\"}");
    // The old current probe was admitted before the first format publication.
    var before = try store.beginProbeTxn();
    defer before.abort();
    var snapshot = try store.beginReadTxn();
    defer snapshot.abort();
    {
        var write = try store.beginWriteTxn();
        errdefer write.abort();
        _ = try write.relocatePhysicalRow(second, @splat(1), 0);
        _ = try write.relocatePhysicalRow(first, @splat(1), 1);
        try write.commit();
    }
    if (before.get(first)) |old| {
        // Backends whose probe is already a stable snapshot retain old inline
        // bytes. A current-tip probe must retry before following a new format.
        try std.testing.expectEqualStrings("{\"status\":\"late\"}", old);
    } else |err| try std.testing.expectEqual(error.StorageReadTemporarilyUnavailable, err);
    try std.testing.expectEqualStrings("{\"status\":\"late\"}", try snapshot.get(first));
    // New probes protect immutable payloads before reading their locations.
    var pinned = try store.beginProbeTxn();
    var pinned_open = true;
    defer if (pinned_open) pinned.abort();
    try std.testing.expectEqualStrings("{\"status\":\"late\"}", try pinned.get(first));
    var stable = try store.beginReadTxn();
    defer stable.abort();
    {
        var cursor = try stable.openCursor();
        defer cursor.close();
        var current = try cursor.first();
        var seen: usize = 0;
        while (current) |entry| {
            try std.testing.expect(!row_heap.isPhysicalKey(entry.key));
            try std.testing.expect(!row_heap.isPhysicalMetadata(entry.key));
            if (internal_keys.isStoredDocumentRowKey(entry.key)) {
                try std.testing.expect(!row_heap.isReference(entry.value));
                seen += 1;
            }
            current = try cursor.next();
        }
        try std.testing.expectEqual(@as(usize, 2), seen);
    }
    {
        var scope = try stable.openReadScope(a);
        defer scope.close();
        var projection: [1][]const u8 = undefined;
        try scope.getRanges(first, &.{.{ .offset = 11, .length = 4 }}, &projection);
        try std.testing.expectEqualStrings("late", projection[0]);
    }
    var values: [3]?[]const u8 = undefined;
    try stable.getManySorted(&.{ first, second, second }, &values);
    try std.testing.expectEqualStrings("{\"status\":\"early\"}", values[1].?);
    try std.testing.expectEqualStrings(values[1].?, values[2].?);
    var owned: [2]?[]u8 = undefined;
    try stable.getManySortedOwnedScoped(a, &.{ first, second }, &owned);
    defer for (owned) |value| if (value) |bytes| a.free(bytes);
    try std.testing.expectEqualStrings("{\"status\":\"late\"}", owned[0].?);
    {
        var batch = try store.beginWriteBatch();
        errdefer batch.abort();
        try batch.put(first, "{\"status\":\"updated\"}");
        try batch.delete(second);
        try batch.commit();
    }
    // Existing stable snapshots still see the original rows through their own
    // backend view; current probes can finish resolving retired locations.
    try std.testing.expectEqualStrings("{\"status\":\"late\"}", try stable.get(first));
    try std.testing.expectEqualStrings("{\"status\":\"early\"}", try stable.get(second));
    const delayed = try store.collectRowHeap(1);
    try std.testing.expect(delayed.waiting_for_readers);
    try std.testing.expect(!store.row_heap_collection_pending.load(.acquire));
    pinned.abort();
    pinned_open = false;
    var newer = try store.beginProbeTxn();
    defer newer.abort();
    const one = try store.collectRowHeap(1);
    try std.testing.expectEqual(@as(u32, 1), one.rows);
    try std.testing.expect(!one.done);
    try std.testing.expect(store.row_heap_collection_pending.load(.acquire));
    const two = try store.collectRowHeap(1);
    try std.testing.expectEqual(@as(u32, 1), two.rows);
    try std.testing.expect(two.done);
    try std.testing.expect(!store.row_heap_collection_pending.load(.acquire));
    // Collection did not wait for the post-mark probe, nor erase old MVCC data.
    try std.testing.expectEqualStrings("{\"status\":\"late\"}", try stable.get(first));
    try std.testing.expectEqualStrings("{\"status\":\"updated\"}", try newer.get(first));
    try std.testing.expectError(error.NotFound, newer.get(second));
    const ref = try row_heap.location(first, "{\"status\":\"late\"}", @splat(1), 1);
    var raw = try store.runtime_store.beginRead();
    defer raw.abort();
    try std.testing.expectError(error.NotFound, raw.get(&ref.physicalKey()));
}

test "docstore row heap cursors keep the fork and its single storage dependency after the facade is reused" {
    const a = std.testing.allocator;
    var backend = mem_backend.Backend.init(a, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
    defer store.close();
    const key = try internal_keys.documentKeyAlloc(a, "held");
    defer a.free(key);
    try store.put(key, "old");
    {
        var write = try store.beginWriteTxn();
        errdefer write.abort();
        _ = try write.relocatePhysicalRow(key, @splat(1), 0);
        try write.commit();
    }
    var readers: @import("snapshot_retention.zig").Readers = .init(0);
    var scan = blk: {
        var root = try store.beginReadTxn();
        defer root.abort();
        try root.read.?.bindSnapshot(.acquire(&readers));
        break :blk try root.forkRead();
    };
    var open = true;
    defer if (open) scan.abort();
    {
        var logical = try scan.openCursor();
        defer logical.close();
        {
            var physical = try scan.openPhysicalCursorAdapter();
            defer physical.close();
            scan.abort();
            open = false;
            try std.testing.expectEqual(1, readers.load(.acquire));
            try store.put(key, "new");
            try std.testing.expectEqual(1, (try store.collectRowHeap(1)).rows);
            // Reuse the same transaction slot for a cut with no old body.
            scan = try store.beginReadTxn();
            open = true;
            try std.testing.expectEqualStrings("new", try scan.get(key));
            try std.testing.expectEqualStrings("old", (try physical.seekAtOrAfter(key)).?.value);
        }
        try std.testing.expectEqual(1, readers.load(.acquire));
        try std.testing.expectEqualStrings("old", (try logical.seekAtOrAfter(key)).?.value);
    }
    try std.testing.expectEqual(0, readers.load(.acquire));
}

test "docstore row heap LSM restart keeps physical order atomic progress and logical revision" {
    const a = std.testing.allocator;
    const revision = @import("document_mutation_revision.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path = try std.fmt.bufPrint(&path_buf, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    const first = try internal_keys.documentKeyAlloc(a, "a");
    defer a.free(first);
    const second = try internal_keys.documentKeyAlloc(a, "b");
    defer a.free(second);
    const progress = "\x00\x00__metadata__:test_heap_progress";
    var original: revision.Content = undefined;
    for (0..3) |pass| {
        var backend = try lsm_backend.Backend.open(a, path, .{ .flush_threshold_bytes = 1024 * 1024 });
        defer backend.close();
        var store = try DocStore.openRuntime(a, try backend.runtimeStore(a, .{}));
        defer store.close();
        if (pass == 0) {
            try store.put(first, "{\"status\":\"zulu\"}");
            try store.put(second, "{\"status\":\"alpha\"}");
            {
                var read = try store.beginReadTxn();
                defer read.abort();
                original = (try revision.loadContent(&read, first)).?;
            }
            // Neither a location nor its progress may survive rollback.
            {
                var write = try store.beginWriteTxn();
                defer write.abort();
                _ = try write.relocatePhysicalRow(second, @splat(2), 0);
                try write.put(progress, "aborted");
            }
            {
                var read = try store.beginReadTxn();
                defer read.abort();
                try std.testing.expectError(error.NotFound, read.get(progress));
                try std.testing.expectEqualStrings("{\"status\":\"alpha\"}", try read.get(second));
            }
            {
                var write = try store.beginWriteTxn();
                errdefer write.abort();
                _ = try write.relocatePhysicalRow(second, @splat(3), 0);
                _ = try write.relocatePhysicalRow(first, @splat(3), 1);
                try write.put(progress, "complete");
                try write.commit();
            }
            try backend.flushBufferedWritesWithOptions(.{ .flush = true, .compact = true });
        }
        {
            var read = try store.beginReadTxn();
            defer read.abort();
            try std.testing.expectEqualStrings("complete", try read.get(progress));
            const content = (try revision.loadContent(&read, first)).?;
            if (pass < 2) {
                try std.testing.expectEqualDeep(original, content);
                try std.testing.expectEqualStrings("{\"status\":\"zulu\"}", try read.get(first));
                try std.testing.expectEqualStrings("{\"status\":\"alpha\"}", try read.get(second));
                var transferred = try read.openPhysicalCursorAdapter();
                defer transferred.close();
                const entry = (try transferred.seekAtOrAfter(first)).?;
                try std.testing.expectEqualStrings(first, entry.key);
                try std.testing.expectEqualStrings("{\"status\":\"zulu\"}", entry.value);
            } else {
                try std.testing.expect(content.revision > original.revision);
                try std.testing.expectEqualStrings("{\"status\":\"bravo\"}", try read.get(first));
                try std.testing.expectError(error.NotFound, read.get(second));
            }
        }
        if (pass < 2) {
            // Inspect the durable physical plane, not the logical cursor's
            // stable primary-key order. One compacted run orders bodies by
            // the rewrite ordinal independently of the document key.
            var raw = try store.runtime_store.beginRead();
            defer raw.abort();
            var cursor = try raw.openCursor();
            defer cursor.close();
            const early = (try cursor.seekAtOrAfter(row_heap.key_prefix)).?;
            try std.testing.expectEqualStrings("{\"status\":\"alpha\"}", early.value);
            const late = (try cursor.next()).?;
            try std.testing.expectEqualStrings("{\"status\":\"zulu\"}", late.value);
            const end = try cursor.next();
            try std.testing.expect(end == null or !row_heap.isPhysicalKey(end.?.key));
            const facts = try physical_table_catalog.Catalog.decode(try raw.get(physical_table_catalog.key));
            try std.testing.expectEqual(@as(u8, 1), facts.row_heap_format);
        }
        if (pass == 1) {
            // Opening a new process-equivalent store must register probes
            // before they can observe a location, and recover retirement debt.
            var probe = try store.beginProbeTxn();
            try std.testing.expectEqualStrings("{\"status\":\"zulu\"}", try probe.get(first));
            try store.put(first, "{\"status\":\"bravo\"}");
            try store.delete(second);
            try std.testing.expect((try store.collectRowHeap(1)).waiting_for_readers);
            probe.abort();
            // Leave the committed retirement records for a cold owner.
        }
        if (pass == 2) {
            try std.testing.expectEqual(@as(u32, 1), (try store.collectRowHeap(1)).rows);
            const last = try store.collectRowHeap(1);
            try std.testing.expectEqual(@as(u32, 1), last.rows);
            try std.testing.expect(last.done);
            var raw = try store.runtime_store.beginRead();
            defer raw.abort();
            const retired = try row_heap.location(first, "{\"status\":\"zulu\"}", @splat(3), 1);
            try std.testing.expectError(error.NotFound, raw.get(&retired.physicalKey()));
        }
        try store.sync(true);
    }
}

test "docstore key pages avoid row heap reads and own copied keys through allocation failure" {
    const allocator = std.testing.allocator;
    var backend = mem_backend.Backend.init(allocator, .{});
    defer backend.close();
    var store = try DocStore.openRuntime(allocator, try backend.runtimeStore(allocator, .{}));
    defer store.close();
    const first = try internal_keys.documentKeyAlloc(allocator, "a");
    defer allocator.free(first);
    const second = try internal_keys.documentKeyAlloc(allocator, "b");
    defer allocator.free(second);
    try store.put(first, "first");
    try store.put(second, "second");
    {
        var write = try store.beginWriteTxn();
        errdefer write.abort();
        _ = try write.relocatePhysicalRow(second, @splat(1), 0);
        try write.commit();
    }
    // The full keyspace includes the physical row and heap metadata underneath this cursor.
    {
        const keys = try store.scanPrefixKeysPage(allocator, "", null, 64);
        defer {
            for (keys) |key| allocator.free(key);
            allocator.free(keys);
        }
        var logical_count: usize = 0;
        for (keys) |key| {
            try std.testing.expect(!row_heap.isPhysicalKey(key) and !row_heap.isPhysicalMetadata(key));
            if (std.mem.eql(u8, key, first) or std.mem.eql(u8, key, second)) logical_count += 1;
        }
        try std.testing.expectEqual(@as(usize, 2), logical_count);
    }
    // Make a body fetch observable. Key enumeration can still advance past
    // the first row and return the second row's logical key.
    const reference = try row_heap.location(second, "second", @splat(1), 0);
    {
        var write = try store.runtime_store.beginWrite();
        errdefer write.abort();
        try write.delete(&reference.physicalKey());
        try write.commit();
    }
    try std.testing.expectError(error.DanglingRowHeapReference, store.get(allocator, second));
    const Check = struct {
        fn run(alloc: Allocator, input: *DocStore, after: []const u8, expected: []const u8) !void {
            const page = try input.scanPrefixKeysPage(alloc, expected[0 .. expected.len - 1], after, 16);
            defer {
                for (page) |key| alloc.free(key);
                alloc.free(page);
            }
            try std.testing.expectEqual(@as(usize, 1), page.len);
            try std.testing.expectEqualStrings(expected, page[0]);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(allocator, Check.run, .{ &store, first, second });
}

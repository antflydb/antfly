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

//! Framed write-ahead log for an immutable posting-segment store.
//!
//! A batch becomes query-visible only at its commit frame. Replay ignores a
//! complete or partial uncommitted tail, but rejects corruption in every
//! complete frame. The checksum covers record metadata as well as payload so
//! a damaged posting id, sequence, or commit marker cannot be accepted.

const std = @import("std");
const Crc32 = @import("antfly_hash").Crc32;
const Allocator = std.mem.Allocator;
const posting_segment = @import("posting_segment.zig");

pub const PostingId = posting_segment.PostingId;

const magic: u32 = 0x41465057; // AFPW
const version: u16 = 5;
const frame_header_len: usize = 48;
const checksum_offset: usize = 12;
const checksum_body_offset: usize = 16;
const max_frame_len: usize = 256 * 1024 * 1024;

pub const RecordKind = enum(u8) {
    base = 1,
    mutation = 2,
    centroid_directory = 3,
    quantized_checkpoint = 4,
    tombstone = 5,
    posting_state = 6,
    base_tombstone = 7,
    quantized_checkpoint_tombstone = 8,
    posting_state_tombstone = 9,
    /// Advances source coverage when a journal batch has no posting changes.
    coverage = 10,
    node_range = 11,
    vector_leaf = 12,
    vector_metadata = 13,
    index_metadata = 14,
    node_range_tombstone = 15,
    vector_leaf_tombstone = 16,
    vector_metadata_tombstone = 17,
    index_metadata_tombstone = 18,
    /// Immutable native row chunk; id zero is the durable allocation cursor.
    row_chunk = 19,
    commit = 255,
};

const replacement_patch_magic: [4]u8 = "AFPD".*;
const replacement_patch_version: u8 = 2;
const replacement_patch_header_len: usize = 32;
const replacement_patch_anchor_len: usize = 8;
const replacement_patch_anchor_stride: usize = 16;
const replacement_patch_min_copy_len: usize = 16;
const replacement_patch_copy_op: u8 = 0;
const replacement_patch_literal_op: u8 = 1;

/// Encodes a posting-local replacement as copy and literal operations. Copy
/// operations may reference any base offset, so an insertion or deletion in a
/// packed id/code array does not turn the shifted suffix into a large literal.
/// The base and result checksums make a patch fail closed if a WAL generation
/// is paired with the wrong segment or an earlier delta is missing.
pub fn encodeReplacementPatchAlloc(
    alloc: Allocator,
    target: RecordKind,
    base: []const u8,
    replacement: []const u8,
) ![]u8 {
    return (try encodeReplacementPatchImpl(alloc, target, base, replacement, false, false)).?;
}

/// Skip negative hash-table probes on large, fragmented replacements. A
/// positive still requires the original full anchor lookup and run match.
pub fn encodeFilteredReplacementPatchAlloc(
    alloc: Allocator,
    target: RecordKind,
    base: []const u8,
    replacement: []const u8,
) ![]u8 {
    if (base.len < 4096 or replacement.len < 4096 or base.len > 512 * 1024)
        return encodeReplacementPatchAlloc(alloc, target, base, replacement);
    return (try encodeReplacementPatchImpl(alloc, target, base, replacement, true, false)).?;
}

/// Returns the same patch as the full encoder when smaller than the raw
/// value. An unprofitable patch is never persisted, so avoid materializing
/// its trailing literals and computing both checksums.
pub fn smallerReplacementPatchAlloc(
    alloc: Allocator,
    target: RecordKind,
    base: []const u8,
    replacement: []const u8,
    filter: bool,
) !?[]u8 {
    if (filter and base.len >= 4096 and replacement.len >= 4096 and base.len <= 512 * 1024)
        return encodeReplacementPatchImpl(alloc, target, base, replacement, true, true);
    return encodeReplacementPatchImpl(alloc, target, base, replacement, false, true);
}

fn anchorBit(anchor: u64) u15 {
    return @truncate((anchor *% 0x9e3779b97f4a7c15) >> 49);
}

fn encodeReplacementPatchImpl(
    alloc: Allocator,
    target: RecordKind,
    base: []const u8,
    replacement: []const u8,
    comptime filter: bool,
    comptime smaller_only: bool,
) !?[]u8 {
    _ = try replacementPatchTarget(@backingInt(target));
    if (base.len > std.math.maxInt(u32) or replacement.len > std.math.maxInt(u32)) {
        return error.PostingWalRecordTooLarge;
    }

    // At least one nine-byte copy must fit. Literal-only patches grow.
    if (smaller_only and (replacement.len <= replacement_patch_header_len + 9 or base.len < replacement_patch_min_copy_len)) return null;

    // A point insertion or deletion in a packed posting preserves one long
    // prefix and suffix. This is the overwhelmingly common mutation shape,
    // and encoding it directly avoids allocating and populating an anchor
    // hash table for every changed node. More fragmented replacements fall
    // through to the general shifted-run matcher below.
    if (try encodePrefixSuffixReplacementPatchAlloc(alloc, target, base, replacement)) |patch| {
        return patch;
    }

    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    try out.resize(alloc, replacement_patch_header_len);

    // Index sparse base anchors. Replacement scanning remains byte-aligned, so
    // shifted runs still find the next aligned anchor while the per-mutation
    // hash table is four times smaller than the original four-byte sampling.
    // Runs too short to contain an aligned anchor are cheaper as literals.
    // One 4 KiB bitmap per encoder invocation. Collisions only add probes.
    var present: [if (filter) 512 else 0]u64 = @splat(0);
    var anchors = std.AutoHashMapUnmanaged(u64, u32).empty;
    defer anchors.deinit(alloc);
    if (base.len >= replacement_patch_anchor_len) {
        const anchor_count = (base.len - replacement_patch_anchor_len) / replacement_patch_anchor_stride + 1;
        try anchors.ensureTotalCapacity(alloc, @intCast(anchor_count));
        var base_offset: usize = 0;
        while (base_offset + replacement_patch_anchor_len <= base.len) : (base_offset += replacement_patch_anchor_stride) {
            const anchor = std.mem.readInt(u64, base[base_offset..][0..replacement_patch_anchor_len], .little);
            if (filter) {
                const bit = anchorBit(anchor);
                present[bit >> 6] |= @as(u64, 1) << @truncate(bit);
            }
            const gop = anchors.getOrPutAssumeCapacity(anchor);
            if (!gop.found_existing) gop.value_ptr.* = @intCast(base_offset);
        }
    }

    var op_count: u32 = 0;
    var replacement_offset: usize = 0;
    var literal_start: usize = 0;
    while (replacement_offset < replacement.len) {
        var copy_offset: usize = 0;
        var copy_len: usize = 0;
        if (replacement_offset + replacement_patch_anchor_len <= replacement.len) {
            const anchor = std.mem.readInt(u64, replacement[replacement_offset..][0..replacement_patch_anchor_len], .little);
            if (filter) {
                const bit = anchorBit(anchor);
                if (present[bit >> 6] & (@as(u64, 1) << @truncate(bit)) == 0) {
                    replacement_offset += 1;
                    continue;
                }
            }
            if (anchors.get(anchor)) |candidate_u32| {
                const candidate: usize = @intCast(candidate_u32);
                // The anchor already proves the first bytes equal. Use the
                // standard SIMD-aware comparison for the remaining run rather
                // than a dependent byte-at-a-time loop. The first differing
                // byte (and therefore every encoded patch operation) is
                // identical to the scalar matcher.
                const available = @min(base.len - candidate, replacement.len - replacement_offset);
                const tail_len = available - replacement_patch_anchor_len;
                const tail_match = std.mem.indexOfDiff(
                    u8,
                    base[candidate + replacement_patch_anchor_len ..][0..tail_len],
                    replacement[replacement_offset + replacement_patch_anchor_len ..][0..tail_len],
                ) orelse tail_len;
                const matched = replacement_patch_anchor_len + tail_match;
                if (matched >= replacement_patch_min_copy_len) {
                    copy_offset = candidate;
                    copy_len = matched;
                }
            }
        }
        if (copy_len == 0) {
            replacement_offset += 1;
            continue;
        }

        // Operations are append-only. The pending literal and this copy
        // are irrevocable even if the remaining suffix compresses perfectly.
        if (smaller_only) {
            const pending = replacement_offset - literal_start;
            const literal_cost = if (pending == 0) 0 else pending +| 5;
            if (out.items.len +| literal_cost +| 9 >= replacement.len) return null;
        }
        if (literal_start < replacement_offset) {
            try appendReplacementPatchLiteral(alloc, &out, replacement[literal_start..replacement_offset]);
            op_count += 1;
        }
        try appendReplacementPatchCopy(alloc, &out, copy_offset, copy_len);
        op_count += 1;
        replacement_offset += copy_len;
        literal_start = replacement_offset;
    }
    if (literal_start < replacement.len) {
        if (smaller_only and out.items.len +| 5 +| (replacement.len - literal_start) >= replacement.len) return null;
        try appendReplacementPatchLiteral(alloc, &out, replacement[literal_start..]);
        op_count += 1;
    }

    finishReplacementPatchHeader(out.items[0..replacement_patch_header_len], target, base, replacement, op_count);
    return try out.toOwnedSlice(alloc);
}

fn encodePrefixSuffixReplacementPatchAlloc(
    alloc: Allocator,
    target: RecordKind,
    base: []const u8,
    replacement: []const u8,
) !?[]u8 {
    const common_len = @min(base.len, replacement.len);
    const prefix_len = std.mem.indexOfDiff(u8, base[0..common_len], replacement[0..common_len]) orelse common_len;

    // Do not let the suffix overlap the already-accounted prefix. Comparing
    // backwards is cheap for point edits and stops immediately for unrelated
    // replacements, which are delegated to the general encoder.
    var suffix_len: usize = 0;
    const max_suffix_len = common_len - prefix_len;
    while (suffix_len < max_suffix_len and
        base[base.len - suffix_len - 1] == replacement[replacement.len - suffix_len - 1])
    {
        suffix_len += 1;
    }

    const prefix_copy_len = if (prefix_len >= replacement_patch_min_copy_len) prefix_len else 0;
    const suffix_copy_len = if (suffix_len >= replacement_patch_min_copy_len) suffix_len else 0;
    const literal_len = replacement.len - prefix_copy_len - suffix_copy_len;
    const copy_count: usize = @as(usize, @intFromBool(prefix_copy_len != 0)) +
        @as(usize, @intFromBool(suffix_copy_len != 0));
    const literal_count: usize = @intFromBool(literal_len != 0);
    const encoded_len = replacement_patch_header_len + copy_count * 9 + literal_count * 5 + literal_len;
    // Keep the general matcher for fragmented changes where it can recover
    // several shifted runs. The direct path is selected only when the one-edit
    // representation is already decisively compact.
    if (encoded_len >= replacement.len / 8) return null;

    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.ensureTotalCapacity(alloc, encoded_len);
    try out.resize(alloc, replacement_patch_header_len);
    var op_count: u32 = 0;
    if (prefix_copy_len != 0) {
        try appendReplacementPatchCopy(alloc, &out, 0, prefix_copy_len);
        op_count += 1;
    }
    if (literal_len != 0) {
        try appendReplacementPatchLiteral(
            alloc,
            &out,
            replacement[prefix_copy_len .. replacement.len - suffix_copy_len],
        );
        op_count += 1;
    }
    if (suffix_copy_len != 0) {
        try appendReplacementPatchCopy(alloc, &out, base.len - suffix_copy_len, suffix_copy_len);
        op_count += 1;
    }
    std.debug.assert(out.items.len == encoded_len);
    finishReplacementPatchHeader(out.items[0..replacement_patch_header_len], target, base, replacement, op_count);
    return try out.toOwnedSlice(alloc);
}

fn appendReplacementPatchCopy(
    alloc: Allocator,
    out: *std.ArrayListUnmanaged(u8),
    copy_offset: usize,
    copy_len: usize,
) !void {
    if (copy_offset > std.math.maxInt(u32) or copy_len > std.math.maxInt(u32)) {
        return error.PostingWalRecordTooLarge;
    }
    try out.append(alloc, replacement_patch_copy_op);
    var copy_header: [8]u8 = undefined;
    std.mem.writeInt(u32, copy_header[0..4], @intCast(copy_offset), .big);
    std.mem.writeInt(u32, copy_header[4..8], @intCast(copy_len), .big);
    try out.appendSlice(alloc, &copy_header);
}

fn finishReplacementPatchHeader(
    header: []u8,
    target: RecordKind,
    base: []const u8,
    replacement: []const u8,
    op_count: u32,
) void {
    std.debug.assert(header.len == replacement_patch_header_len);
    @memcpy(header[0..4], &replacement_patch_magic);
    header[4] = replacement_patch_version;
    header[5] = @backingInt(target);
    @memset(header[6..8], 0);
    std.mem.writeInt(u32, header[8..12], @intCast(base.len), .big);
    std.mem.writeInt(u32, header[12..16], @intCast(replacement.len), .big);
    std.mem.writeInt(u32, header[16..20], op_count, .big);
    @memset(header[20..24], 0);
    std.mem.writeInt(u32, header[24..28], Crc32.hash(base), .big);
    std.mem.writeInt(u32, header[28..32], Crc32.hash(replacement), .big);
}

fn appendReplacementPatchLiteral(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), bytes: []const u8) !void {
    if (bytes.len > std.math.maxInt(u32)) return error.PostingWalRecordTooLarge;
    try out.append(alloc, replacement_patch_literal_op);
    var len_buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &len_buf, @intCast(bytes.len), .big);
    try out.appendSlice(alloc, &len_buf);
    try out.appendSlice(alloc, bytes);
}

pub const DecodedReplacementPatch = struct {
    target: RecordKind,
    replacement: []u8,
};

pub fn applyReplacementPatchAlloc(
    alloc: Allocator,
    payload: []const u8,
    base: []const u8,
) !DecodedReplacementPatch {
    if (payload.len < replacement_patch_header_len) return error.CorruptedPostingPatch;
    if (!std.mem.eql(u8, payload[0..4], &replacement_patch_magic)) return error.BadPostingPatchMagic;
    if (payload[4] != replacement_patch_version) return error.UnsupportedPostingPatchVersion;
    if (payload[6] != 0 or payload[7] != 0) return error.UnsupportedPostingPatchFlags;
    const target = try replacementPatchTarget(payload[5]);
    const base_len: usize = @intCast(std.mem.readInt(u32, payload[8..12], .big));
    const replacement_len: usize = @intCast(std.mem.readInt(u32, payload[12..16], .big));
    const op_count: usize = @intCast(std.mem.readInt(u32, payload[16..20], .big));
    if (payload[20] != 0 or payload[21] != 0 or payload[22] != 0 or payload[23] != 0) return error.UnsupportedPostingPatchFlags;
    if (base.len != base_len or Crc32.hash(base) != std.mem.readInt(u32, payload[24..28], .big)) {
        return error.PostingPatchBaseMismatch;
    }
    const replacement = try alloc.alloc(u8, replacement_len);
    errdefer alloc.free(replacement);
    var payload_offset: usize = replacement_patch_header_len;
    var replacement_offset: usize = 0;
    for (0..op_count) |_| {
        if (payload_offset >= payload.len) return error.CorruptedPostingPatch;
        const op = payload[payload_offset];
        payload_offset += 1;
        switch (op) {
            replacement_patch_copy_op => {
                if (payload.len - payload_offset < 8) return error.CorruptedPostingPatch;
                const copy_offset: usize = @intCast(std.mem.readInt(u32, payload[payload_offset..][0..4], .big));
                const copy_len: usize = @intCast(std.mem.readInt(u32, payload[payload_offset + 4 ..][0..4], .big));
                payload_offset += 8;
                if (copy_offset > base.len or copy_len > base.len - copy_offset or
                    replacement_offset > replacement.len or copy_len > replacement.len - replacement_offset)
                {
                    return error.CorruptedPostingPatch;
                }
                @memcpy(replacement[replacement_offset..][0..copy_len], base[copy_offset..][0..copy_len]);
                replacement_offset += copy_len;
            },
            replacement_patch_literal_op => {
                if (payload.len - payload_offset < 4) return error.CorruptedPostingPatch;
                const literal_len: usize = @intCast(std.mem.readInt(u32, payload[payload_offset..][0..4], .big));
                payload_offset += 4;
                if (literal_len > payload.len - payload_offset or replacement_offset > replacement.len or
                    literal_len > replacement.len - replacement_offset)
                {
                    return error.CorruptedPostingPatch;
                }
                @memcpy(replacement[replacement_offset..][0..literal_len], payload[payload_offset..][0..literal_len]);
                payload_offset += literal_len;
                replacement_offset += literal_len;
            },
            else => return error.CorruptedPostingPatch,
        }
    }
    if (payload_offset != payload.len or replacement_offset != replacement.len) return error.CorruptedPostingPatch;
    if (Crc32.hash(replacement) != std.mem.readInt(u32, payload[28..32], .big)) {
        return error.PostingPatchResultMismatch;
    }
    return .{ .target = target, .replacement = replacement };
}

pub const Record = struct {
    kind: RecordKind,
    batch_id: u64,
    posting_id: PostingId,
    source_sequence: u64,
    payload: []const u8,
};

pub const BatchRecord = struct {
    kind: RecordKind,
    posting_id: PostingId,
    source_sequence: u64,
    payload: []const u8,
};

fn validateDataRecord(kind: RecordKind, posting_id: PostingId, payload_len: usize) !void {
    if (kind == .commit) return error.InvalidPostingWalRecord;
    if ((isTombstone(kind) or kind == .coverage) and payload_len != 0) return error.InvalidPostingWalRecord;
    if (kind == .coverage and posting_id != 0) return error.InvalidPostingWalRecord;
}

/// Encode one store append, including its commit frame. Validate headers
/// before checking headroom so malformed batches never trigger compaction.
/// No payload is copied or checksummed until the entire batch fits.
pub fn encodeBatchAlloc(
    alloc: Allocator,
    last_committed_batch: ?u64,
    previous_sequence: u64,
    batch_id: u64,
    records: []const BatchRecord,
    covered_source_sequence: u64,
    remaining_bytes: u64,
) ![]u8 {
    if (records.len == 0) return error.EmptyPostingWalBatch;
    var size: usize = frame_header_len;
    var sequence = previous_sequence;
    for (records, 0..) |record, i| {
        if (record.source_sequence < previous_sequence) return error.PostingWalOverlapsCheckpoint;
        if (record.source_sequence > covered_source_sequence) return error.InvalidPostingWalCommit;
        try validateDataRecord(record.kind, record.posting_id, record.payload.len);
        if (i == 0 and last_committed_batch != null and batch_id <= last_committed_batch.?) return error.OutOfOrderPostingWalBatch;
        if (record.source_sequence < sequence) return error.OutOfOrderPostingWalSequence;
        sequence = record.source_sequence;
        size = std.math.add(usize, size, try frameLength(record.payload.len)) catch return error.PostingWalTooLarge;
    }
    if (size > remaining_bytes) return error.PostingWalTooLarge;
    const bytes = try alloc.alloc(u8, size);
    var cursor: usize = 0;
    for (records) |record| {
        const end = cursor + frame_header_len + record.payload.len;
        encodeFrame(bytes[cursor..end], .{
            .kind = record.kind,
            .batch_id = batch_id,
            .posting_id = record.posting_id,
            .source_sequence = record.source_sequence,
            .payload = record.payload,
        });
        cursor = end;
    }
    encodeFrame(bytes[cursor..], .{
        .kind = .commit,
        .batch_id = batch_id,
        .posting_id = 0,
        .source_sequence = covered_source_sequence,
        .payload = &.{},
    });
    return bytes;
}

pub const Writer = struct {
    alloc: Allocator,
    out: std.ArrayListUnmanaged(u8) = .empty,
    open_batch: ?u64 = null,
    open_batch_records: usize = 0,
    open_batch_max_sequence: u64 = 0,
    last_committed_batch: ?u64 = null,
    covered_source_sequence: u64 = 0,

    pub fn init(alloc: Allocator) Writer {
        return .{ .alloc = alloc };
    }

    /// Starts a frame encoder after an already durable committed prefix. The
    /// returned writer emits only new frames while preserving global batch and
    /// source-sequence ordering checks.
    pub fn initAfterCommitted(alloc: Allocator, last_committed_batch: ?u64, covered_source_sequence: u64) Writer {
        return .{
            .alloc = alloc,
            .last_committed_batch = last_committed_batch,
            .covered_source_sequence = covered_source_sequence,
        };
    }

    pub fn deinit(self: *Writer) void {
        self.out.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn bytes(self: *const Writer) []const u8 {
        return self.out.items;
    }

    pub fn append(
        self: *Writer,
        kind: RecordKind,
        batch_id: u64,
        posting_id: PostingId,
        source_sequence: u64,
        payload: []const u8,
    ) !void {
        try validateDataRecord(kind, posting_id, payload.len);
        const starts_batch = self.open_batch == null;
        if (self.open_batch) |open_batch| {
            if (batch_id != open_batch) return error.InterleavedPostingWalBatch;
            if (source_sequence < self.open_batch_max_sequence) return error.OutOfOrderPostingWalSequence;
        } else {
            if (self.last_committed_batch) |last| {
                if (batch_id <= last) return error.OutOfOrderPostingWalBatch;
            }
            if (source_sequence < self.covered_source_sequence) return error.OutOfOrderPostingWalSequence;
        }
        try appendFrame(self.alloc, &self.out, .{
            .kind = kind,
            .batch_id = batch_id,
            .posting_id = posting_id,
            .source_sequence = source_sequence,
            .payload = payload,
        });
        if (starts_batch) self.open_batch = batch_id;
        self.open_batch_records += 1;
        self.open_batch_max_sequence = @max(self.open_batch_max_sequence, source_sequence);
    }

    pub fn commit(self: *Writer, batch_id: u64, covered_source_sequence: u64) !void {
        if (self.open_batch == null or self.open_batch.? != batch_id or self.open_batch_records == 0) {
            return error.InvalidPostingWalCommit;
        }
        if (covered_source_sequence < self.open_batch_max_sequence) return error.InvalidPostingWalCommit;
        try appendFrame(self.alloc, &self.out, .{
            .kind = .commit,
            .batch_id = batch_id,
            .posting_id = 0,
            .source_sequence = covered_source_sequence,
            .payload = &.{},
        });
        self.last_committed_batch = batch_id;
        self.covered_source_sequence = covered_source_sequence;
        self.open_batch = null;
        self.open_batch_records = 0;
        self.open_batch_max_sequence = 0;
    }
};

pub const Replay = struct {
    pub const Resolution = union(enum) {
        missing,
        tombstone,
        value: Record,
    };

    const Latest = union(enum) {
        tombstone,
        record_index: usize,
    };

    alloc: Allocator,
    records: std.ArrayListUnmanaged(Record) = .empty,
    posting_order: std.ArrayListUnmanaged(usize) = .empty,
    latest_by_kind: std.AutoHashMapUnmanaged(u128, Latest) = .empty,
    valid_bytes: usize = 0,
    committed_bytes: usize = 0,
    last_committed_batch: ?u64 = null,
    covered_source_sequence: u64 = 0,

    pub fn parse(alloc: Allocator, bytes: []const u8) !Replay {
        return parseFromBoundary(alloc, bytes, null, 0, false);
    }

    pub const commit_frame_len = frame_header_len;

    /// Verify the retained cursor belongs to the WAL captured at the peer cut.
    pub fn verifyCommitBoundary(bytes: []const u8, batch: u64, covered_sequence: u64) !void {
        const decoded = (try decodeFrame(bytes)) orelse return error.InvalidPostingWalCommit;
        const record = decoded.record;
        if (decoded.frame_len != bytes.len or record.kind != .commit or
            record.posting_id != 0 or record.payload.len != 0 or
            record.batch_id != batch or record.source_sequence != covered_sequence)
            return error.InvalidPostingWalCommit;
    }

    /// Parse the bytes following an already verified commit boundary.
    /// Byte counts in the result are relative to the supplied suffix.
    pub fn parseCommittedSuffix(alloc: Allocator, bytes: []const u8, last_batch: ?u64, covered_sequence: u64) !Replay {
        var replay = try parseFromBoundary(alloc, bytes, last_batch, covered_sequence, false);
        errdefer replay.deinit();
        if (replay.committed_bytes != bytes.len) return error.PostingWalUncommittedTail;
        return replay;
    }

    fn parseFromBoundary(alloc: Allocator, bytes: []const u8, last_batch: ?u64, covered_sequence: u64, comptime patches_only: bool) !Replay {
        var replay: Replay = .{
            .alloc = alloc,
            .last_committed_batch = last_batch,
            .covered_source_sequence = covered_sequence,
        };
        errdefer replay.deinit();

        try replay.consumeExtent(bytes, patches_only);
        try replay.buildPostingIndex();
        return replay;
    }

    /// The input holds all immutable WAL extents followed by the active
    /// file. Decode each frame once, keeping the ordering cursor across
    /// extents. Never complete a sealed record or batch with later bytes.
    pub fn parseWithSealedPrefix(alloc: Allocator, bytes: []const u8, sealed: []const Checkpoint.SealedWal) !Replay {
        var replay: Replay = .{ .alloc = alloc };
        errdefer replay.deinit();
        for (sealed) |extent| {
            if (extent.committed_bytes == 0 or extent.committed_bytes > bytes.len - replay.committed_bytes)
                return error.InvalidPostingWalBoundary;
            const end = replay.committed_bytes + @as(usize, @intCast(extent.committed_bytes));
            try replay.consumeExtent(bytes[0..end], false);
            if (replay.committed_bytes != end or replay.last_committed_batch != extent.last_batch or
                replay.covered_source_sequence != extent.covered_source_sequence)
                return error.InvalidPostingWalBoundary;
        }
        // Only the active suffix may contain an unfinished final batch.
        try replay.consumeExtent(bytes, false);
        try replay.buildPostingIndex();
        return replay;
    }

    fn consumeExtent(replay: *Replay, bytes: []const u8, comptime patches_only: bool) !void {
        var offset = replay.committed_bytes;
        var open_batch: ?u64 = null;
        var open_batch_start: usize = 0;
        var open_batch_records: usize = 0;
        var open_batch_max_sequence: u64 = 0;

        while (offset < bytes.len) {
            const decoded = (try decodeFrame(bytes[offset..])) orelse break;
            const record = decoded.record;
            const next_offset = std.math.add(usize, offset, decoded.frame_len) catch return error.CorruptedPostingWal;

            if (record.kind == .commit) {
                if (record.posting_id != 0 or record.payload.len != 0) return error.InvalidPostingWalCommit;
                if (open_batch == null or open_batch.? != record.batch_id or open_batch_records == 0) {
                    return error.InvalidPostingWalCommit;
                }
                if (record.source_sequence < open_batch_max_sequence) return error.InvalidPostingWalCommit;
                replay.last_committed_batch = record.batch_id;
                replay.covered_source_sequence = record.source_sequence;
                replay.committed_bytes = next_offset;
                open_batch = null;
                open_batch_records = 0;
                open_batch_max_sequence = 0;
            } else {
                if ((isTombstone(record.kind) or record.kind == .coverage) and record.payload.len != 0) return error.InvalidPostingWalRecord;
                if (record.kind == .coverage and record.posting_id != 0) return error.InvalidPostingWalRecord;
                if (open_batch) |batch_id| {
                    if (record.batch_id != batch_id) return error.InterleavedPostingWalBatch;
                    if (record.source_sequence < open_batch_max_sequence) return error.OutOfOrderPostingWalSequence;
                } else {
                    if (replay.last_committed_batch) |last| {
                        if (record.batch_id <= last) return error.OutOfOrderPostingWalBatch;
                    }
                    if (record.source_sequence < replay.covered_source_sequence) return error.OutOfOrderPostingWalSequence;
                    open_batch = record.batch_id;
                    open_batch_start = replay.records.items.len;
                }
                // Validate framing, CRC, ordering and commit coverage even for
                // rows that the checkpoint experiment won't look up.
                if (!patches_only or switch (record.kind) {
                    .base, .quantized_checkpoint, .mutation, .tombstone, .base_tombstone, .quantized_checkpoint_tombstone => true,
                    else => false,
                }) try replay.records.append(replay.alloc, record);
                open_batch_records += 1;
                open_batch_max_sequence = @max(open_batch_max_sequence, record.source_sequence);
            }

            offset = next_offset;
            replay.valid_bytes = offset;
        }

        if (open_batch != null) replay.records.shrinkRetainingCapacity(open_batch_start);
    }

    pub fn deinit(self: *Replay) void {
        self.latest_by_kind.deinit(self.alloc);
        self.posting_order.deinit(self.alloc);
        self.records.deinit(self.alloc);
        self.* = undefined;
    }

    /// Returns committed records for one posting in source/WAL order without
    /// scanning records belonging to other postings.
    pub fn recordsFor(self: *const Replay, posting_id: PostingId) PostingIterator {
        const start = self.postingLowerBound(posting_id);
        var end = start;
        while (end < self.posting_order.items.len and self.records.items[self.posting_order.items[end]].posting_id == posting_id) : (end += 1) {}
        return .{ .replay = self, .index = start, .end = end };
    }

    /// Returns the newest committed value for a posting and kind. A newer
    /// posting tombstone masks an older value. Replay builds a direct latest
    /// value table so query work does not grow with WAL-tail depth.
    pub fn latest(self: *const Replay, posting_id: PostingId, kind: RecordKind) ?Record {
        return switch (self.resolve(posting_id, kind)) {
            .value => |record| record,
            .missing, .tombstone => null,
        };
    }

    /// Distinguishes an absent WAL override from a tombstone, allowing callers
    /// to fall back to the immutable segment only in the former case.
    pub fn resolve(self: *const Replay, posting_id: PostingId, kind: RecordKind) Resolution {
        const resolved = self.latest_by_kind.get(postingKindKey(posting_id, kind)) orelse return .missing;
        return switch (resolved) {
            .tombstone => .tombstone,
            .record_index => |index| .{ .value = self.records.items[index] },
        };
    }

    fn buildPostingIndex(self: *Replay) !void {
        try self.posting_order.ensureTotalCapacity(self.alloc, self.records.items.len);
        for (self.records.items, 0..) |record, index| {
            if (record.kind != .coverage) self.posting_order.appendAssumeCapacity(index);
            if (record.kind == .tombstone) {
                inline for (lookup_record_kinds) |kind| {
                    try self.latest_by_kind.put(self.alloc, postingKindKey(record.posting_id, kind), .tombstone);
                }
            } else if (tombstoneTarget(record.kind)) |target| {
                try self.latest_by_kind.put(self.alloc, postingKindKey(record.posting_id, target), .tombstone);
            } else if (record.kind != .coverage) {
                try self.latest_by_kind.put(
                    self.alloc,
                    postingKindKey(record.posting_id, record.kind),
                    .{ .record_index = index },
                );
            }
        }
        std.mem.sort(usize, self.posting_order.items, self, replayPostingLessThan);
    }

    fn postingLowerBound(self: *const Replay, posting_id: PostingId) usize {
        var lo: usize = 0;
        var hi = self.posting_order.items.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            const record = self.records.items[self.posting_order.items[mid]];
            if (record.posting_id < posting_id) {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }
};

const lookup_record_kinds = [_]RecordKind{
    .base,
    .mutation,
    .centroid_directory,
    .quantized_checkpoint,
    .posting_state,
    .node_range,
    .vector_leaf,
    .vector_metadata,
    .index_metadata,
    .row_chunk,
};

/// Immutable row chunks are lookup values, but never patch bases.
/// Keep the writer, decoder and replay planner on the same wire contract.
pub fn replacementPatchTarget(tag: u8) !RecordKind {
    return switch (tag) {
        @backingInt(RecordKind.base) => .base,
        @backingInt(RecordKind.quantized_checkpoint) => .quantized_checkpoint,
        @backingInt(RecordKind.posting_state) => .posting_state,
        @backingInt(RecordKind.node_range) => .node_range,
        @backingInt(RecordKind.vector_leaf) => .vector_leaf,
        @backingInt(RecordKind.vector_metadata) => .vector_metadata,
        @backingInt(RecordKind.index_metadata) => .index_metadata,
        else => error.InvalidPostingPatchTarget,
    };
}

fn postingKindKey(posting_id: PostingId, kind: RecordKind) u128 {
    return (@as(u128, posting_id) << 8) | @backingInt(kind);
}

fn tombstoneTarget(kind: RecordKind) ?RecordKind {
    return switch (kind) {
        .base_tombstone => .base,
        .quantized_checkpoint_tombstone => .quantized_checkpoint,
        .posting_state_tombstone => .posting_state,
        .node_range_tombstone => .node_range,
        .vector_leaf_tombstone => .vector_leaf,
        .vector_metadata_tombstone => .vector_metadata,
        .index_metadata_tombstone => .index_metadata,
        else => null,
    };
}

fn isTombstone(kind: RecordKind) bool {
    return kind == .tombstone or tombstoneTarget(kind) != null;
}

pub const PostingIterator = struct {
    replay: *const Replay,
    index: usize,
    end: usize,

    pub fn next(self: *PostingIterator) ?Record {
        if (self.index >= self.end) return null;
        const record = self.replay.records.items[self.replay.posting_order.items[self.index]];
        self.index += 1;
        return record;
    }
};

fn replayPostingLessThan(replay: *const Replay, lhs_index: usize, rhs_index: usize) bool {
    const lhs = replay.records.items[lhs_index];
    const rhs = replay.records.items[rhs_index];
    if (lhs.posting_id != rhs.posting_id) return lhs.posting_id < rhs.posting_id;
    if (lhs.source_sequence != rhs.source_sequence) return lhs.source_sequence < rhs.source_sequence;
    return lhs_index < rhs_index;
}

const DecodedFrame = struct {
    record: Record,
    frame_len: usize,
};

fn frameLength(payload_len: usize) !usize {
    const total_len = std.math.add(usize, frame_header_len, payload_len) catch return error.PostingWalRecordTooLarge;
    if (total_len > max_frame_len or total_len > std.math.maxInt(u32)) return error.PostingWalRecordTooLarge;
    return total_len;
}

fn appendFrame(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), record: Record) !void {
    const total_len = try frameLength(record.payload.len);
    const start = out.items.len;
    try out.resize(alloc, start + total_len);
    encodeFrame(out.items[start..], record);
}

fn encodeFrame(frame: []u8, record: Record) void {
    const total_len = frame.len;
    std.debug.assert(total_len == frame_header_len + record.payload.len);
    std.mem.writeInt(u32, frame[0..4], magic, .big);
    std.mem.writeInt(u16, frame[4..6], version, .big);
    std.mem.writeInt(u16, frame[6..8], frame_header_len, .big);
    std.mem.writeInt(u32, frame[8..12], @intCast(total_len), .big);
    @memset(frame[checksum_offset..checksum_body_offset], 0);
    frame[16] = @backingInt(record.kind);
    @memset(frame[17..24], 0);
    std.mem.writeInt(u64, frame[24..32], record.batch_id, .big);
    std.mem.writeInt(u64, frame[32..40], record.posting_id, .big);
    std.mem.writeInt(u64, frame[40..48], record.source_sequence, .big);
    @memcpy(frame[frame_header_len..], record.payload);
    std.mem.writeInt(u32, frame[checksum_offset..checksum_body_offset], Crc32.hash(frame[checksum_body_offset..]), .big);
}

/// A rebased sealed WAL must still end each encrypted extent at a commit
/// boundary so a native checkpoint can pin any complete transaction prefix.
pub fn committedTransactionLen(bytes: []const u8) !usize {
    var offset: usize = 0;
    while (offset < bytes.len) {
        const frame = (try decodeFrame(bytes[offset..])) orelse return error.InvalidPostingWalBoundary;
        offset += frame.frame_len;
        if (frame.record.kind == .commit) return offset;
    }
    return error.InvalidPostingWalBoundary;
}

fn decodeFrame(bytes: []const u8) !?DecodedFrame {
    if (bytes.len < checksum_body_offset) return null;
    if (std.mem.readInt(u32, bytes[0..4], .big) != magic) return error.BadPostingWalMagic;
    const frame_version = std.mem.readInt(u16, bytes[4..6], .big);
    if (frame_version != version) return error.UnsupportedPostingWalVersion;
    if (std.mem.readInt(u16, bytes[6..8], .big) != frame_header_len) return error.UnsupportedPostingWalHeader;
    const total_len: usize = @intCast(std.mem.readInt(u32, bytes[8..12], .big));
    if (total_len < frame_header_len) return error.CorruptedPostingWal;
    if (total_len > max_frame_len) return error.PostingWalRecordTooLarge;
    if (bytes.len < total_len) return null;
    const frame = bytes[0..total_len];
    if (std.mem.readInt(u32, frame[checksum_offset..checksum_body_offset], .big) != Crc32.hash(frame[checksum_body_offset..])) {
        return error.PostingWalChecksumMismatch;
    }
    for (frame[17..24]) |reserved| if (reserved != 0) return error.UnsupportedPostingWalFlags;
    const kind: RecordKind = switch (frame[16]) {
        @backingInt(RecordKind.base) => .base,
        @backingInt(RecordKind.mutation) => .mutation,
        @backingInt(RecordKind.centroid_directory) => .centroid_directory,
        @backingInt(RecordKind.quantized_checkpoint) => .quantized_checkpoint,
        @backingInt(RecordKind.tombstone) => .tombstone,
        @backingInt(RecordKind.posting_state) => .posting_state,
        @backingInt(RecordKind.base_tombstone) => .base_tombstone,
        @backingInt(RecordKind.quantized_checkpoint_tombstone) => .quantized_checkpoint_tombstone,
        @backingInt(RecordKind.posting_state_tombstone) => .posting_state_tombstone,
        @backingInt(RecordKind.coverage) => .coverage,
        @backingInt(RecordKind.node_range) => .node_range,
        @backingInt(RecordKind.vector_leaf) => .vector_leaf,
        @backingInt(RecordKind.vector_metadata) => .vector_metadata,
        @backingInt(RecordKind.index_metadata) => .index_metadata,
        @backingInt(RecordKind.node_range_tombstone) => .node_range_tombstone,
        @backingInt(RecordKind.vector_leaf_tombstone) => .vector_leaf_tombstone,
        @backingInt(RecordKind.vector_metadata_tombstone) => .vector_metadata_tombstone,
        @backingInt(RecordKind.index_metadata_tombstone) => .index_metadata_tombstone,
        @backingInt(RecordKind.row_chunk) => .row_chunk,
        @backingInt(RecordKind.commit) => .commit,
        else => return error.InvalidPostingWalRecord,
    };
    return .{
        .record = .{
            .kind = kind,
            .batch_id = std.mem.readInt(u64, frame[24..32], .big),
            .posting_id = std.mem.readInt(u64, frame[32..40], .big),
            .source_sequence = std.mem.readInt(u64, frame[40..48], .big),
            .payload = frame[frame_header_len..],
        },
        .frame_len = total_len,
    };
}

pub const Checkpoint = struct {
    pub const max_delta_segments: usize = 8;
    pub const max_sealed_wals: usize = 8;
    const sealed_wals_offset: usize = 52 + max_delta_segments * 16;
    pub const encoded_len: usize = sealed_wals_offset + 4 + max_sealed_wals * 32 + 4;
    const checkpoint_magic: [4]u8 = "AFPC".*;
    const checkpoint_version: u16 = 4;

    pub const Segment = struct {
        generation: u64 = 0,
        checksum: u32 = 0,
        admission_checksum: u32 = 0,
    };

    pub const SealedWal = struct {
        generation: u64 = 0,
        committed_bytes: u64 = 0,
        covered_source_sequence: u64 = 0,
        last_batch: u64 = 0,
    };

    segment_generation: u64,
    segment_checksum: u32,
    segment_admission_checksum: u32 = 0,
    wal_generation: u64,
    wal_committed_bytes: u64,
    covered_source_sequence: u64,
    delta_segment_count: u8 = 0,
    delta_segments: [max_delta_segments]Segment = @as([max_delta_segments]Segment, @splat(.{})),
    sealed_wal_count: u8 = 0,
    sealed_wals: [max_sealed_wals]SealedWal = @as([max_sealed_wals]SealedWal, @splat(.{})),

    pub fn sealedWalBytes(self: Checkpoint) u64 {
        var bytes: u64 = 0;
        for (self.sealed_wals[0..self.sealed_wal_count]) |extent| bytes += extent.committed_bytes;
        return bytes;
    }

    pub fn retainsWal(self: Checkpoint, generation: u64) bool {
        if (self.wal_generation == generation) return true;
        for (self.sealed_wals[0..self.sealed_wal_count]) |extent| {
            if (extent.generation == generation) return true;
        }
        return false;
    }

    pub fn latestSegmentGeneration(self: Checkpoint) u64 {
        if (self.delta_segment_count == 0) return self.segment_generation;
        return self.delta_segments[self.delta_segment_count - 1].generation;
    }

    pub fn segmentCount(self: Checkpoint) usize {
        return 1 + @as(usize, self.delta_segment_count);
    }

    pub fn segment(self: Checkpoint, index: usize) Segment {
        std.debug.assert(index < self.segmentCount());
        if (index == 0) return .{
            .generation = self.segment_generation,
            .checksum = self.segment_checksum,
            .admission_checksum = self.segment_admission_checksum,
        };
        return self.delta_segments[index - 1];
    }

    pub fn encode(self: Checkpoint) [encoded_len]u8 {
        var out: [encoded_len]u8 = undefined;
        @memcpy(out[0..4], &checkpoint_magic);
        std.mem.writeInt(u16, out[4..6], checkpoint_version, .big);
        std.mem.writeInt(u16, out[6..8], 0, .big);
        std.mem.writeInt(u64, out[8..16], self.segment_generation, .big);
        std.mem.writeInt(u32, out[16..20], self.segment_checksum, .big);
        std.mem.writeInt(u32, out[20..24], self.segment_admission_checksum, .big);
        std.mem.writeInt(u64, out[24..32], self.wal_generation, .big);
        std.mem.writeInt(u64, out[32..40], self.wal_committed_bytes, .big);
        std.mem.writeInt(u64, out[40..48], self.covered_source_sequence, .big);
        out[48] = self.delta_segment_count;
        @memset(out[49..52], 0);
        var offset: usize = 52;
        for (self.delta_segments) |segment_descriptor| {
            std.mem.writeInt(u64, out[offset..][0..8], segment_descriptor.generation, .big);
            std.mem.writeInt(u32, out[offset + 8 ..][0..4], segment_descriptor.checksum, .big);
            std.mem.writeInt(u32, out[offset + 12 ..][0..4], segment_descriptor.admission_checksum, .big);
            offset += 16;
        }
        out[offset] = self.sealed_wal_count;
        @memset(out[offset + 1 ..][0..3], 0);
        offset += 4;
        for (self.sealed_wals) |extent| {
            std.mem.writeInt(u64, out[offset..][0..8], extent.generation, .big);
            std.mem.writeInt(u64, out[offset + 8 ..][0..8], extent.committed_bytes, .big);
            std.mem.writeInt(u64, out[offset + 16 ..][0..8], extent.covered_source_sequence, .big);
            std.mem.writeInt(u64, out[offset + 24 ..][0..8], extent.last_batch, .big);
            offset += 32;
        }
        std.mem.writeInt(u32, out[offset..][0..4], Crc32.hash(out[0..offset]), .big);
        return out;
    }

    pub fn decode(bytes: []const u8) !Checkpoint {
        if (bytes.len != encoded_len) return error.InvalidPostingCheckpoint;
        if (!std.mem.eql(u8, bytes[0..4], &checkpoint_magic)) return error.BadPostingCheckpointMagic;
        if (std.mem.readInt(u16, bytes[4..6], .big) != checkpoint_version) return error.UnsupportedPostingCheckpointVersion;
        if (std.mem.readInt(u16, bytes[6..8], .big) != 0) return error.UnsupportedPostingCheckpointFlags;
        const checkpoint_checksum_offset: usize = bytes.len - 4;
        if (std.mem.readInt(u32, bytes[checkpoint_checksum_offset..][0..4], .big) != Crc32.hash(bytes[0..checkpoint_checksum_offset])) {
            return error.PostingCheckpointChecksumMismatch;
        }
        var checkpoint: Checkpoint = .{
            .segment_generation = std.mem.readInt(u64, bytes[8..16], .big),
            .segment_checksum = std.mem.readInt(u32, bytes[16..20], .big),
            .segment_admission_checksum = std.mem.readInt(u32, bytes[20..24], .big),
            .wal_generation = std.mem.readInt(u64, bytes[24..32], .big),
            .wal_committed_bytes = std.mem.readInt(u64, bytes[32..40], .big),
            .covered_source_sequence = std.mem.readInt(u64, bytes[40..48], .big),
        };
        {
            checkpoint.delta_segment_count = bytes[48];
            if (checkpoint.delta_segment_count > max_delta_segments or
                !std.mem.allEqual(u8, bytes[49..52], 0)) return error.UnsupportedPostingCheckpointFlags;
            var offset: usize = 52;
            for (&checkpoint.delta_segments) |*segment_descriptor| {
                segment_descriptor.* = .{
                    .generation = std.mem.readInt(u64, bytes[offset..][0..8], .big),
                    .checksum = std.mem.readInt(u32, bytes[offset + 8 ..][0..4], .big),
                    .admission_checksum = std.mem.readInt(u32, bytes[offset + 12 ..][0..4], .big),
                };
                offset += 16;
            }
            var previous_generation = checkpoint.segment_generation;
            for (checkpoint.delta_segments[0..checkpoint.delta_segment_count]) |segment_descriptor| {
                if (segment_descriptor.generation <= previous_generation) return error.InvalidPostingCheckpoint;
                previous_generation = segment_descriptor.generation;
            }
            for (checkpoint.delta_segments[checkpoint.delta_segment_count..]) |segment_descriptor| {
                if (segment_descriptor.generation != 0 or segment_descriptor.checksum != 0 or
                    segment_descriptor.admission_checksum != 0) return error.InvalidPostingCheckpoint;
            }
        }
        {
            var offset: usize = sealed_wals_offset;
            checkpoint.sealed_wal_count = bytes[offset];
            if (checkpoint.sealed_wal_count > max_sealed_wals or !std.mem.allEqual(u8, bytes[offset + 1 ..][0..3], 0))
                return error.InvalidPostingCheckpoint;
            offset += 4;
            var previous_generation: u64 = 0;
            var previous_sequence = checkpoint.covered_source_sequence;
            var previous_batch: u64 = 0;
            var total: u64 = 0;
            for (&checkpoint.sealed_wals, 0..) |*extent, i| {
                extent.* = .{
                    .generation = std.mem.readInt(u64, bytes[offset..][0..8], .big),
                    .committed_bytes = std.mem.readInt(u64, bytes[offset + 8 ..][0..8], .big),
                    .covered_source_sequence = std.mem.readInt(u64, bytes[offset + 16 ..][0..8], .big),
                    .last_batch = std.mem.readInt(u64, bytes[offset + 24 ..][0..8], .big),
                };
                offset += 32;
                if (i >= checkpoint.sealed_wal_count) {
                    if (!std.meta.eql(extent.*, SealedWal{})) return error.InvalidPostingCheckpoint;
                    continue;
                }
                if (extent.generation <= previous_generation or extent.generation >= checkpoint.wal_generation or
                    extent.committed_bytes == 0 or extent.covered_source_sequence < previous_sequence or
                    (i != 0 and extent.last_batch <= previous_batch)) return error.InvalidPostingCheckpoint;
                total = std.math.add(u64, total, extent.committed_bytes) catch return error.InvalidPostingCheckpoint;
                previous_generation = extent.generation;
                previous_sequence = extent.covered_source_sequence;
                previous_batch = extent.last_batch;
            }
            if (total > checkpoint.wal_committed_bytes) return error.InvalidPostingCheckpoint;
        }
        return checkpoint;
    }
};

test "posting WAL validates a committed suffix against its retained boundary" {
    const alloc = std.testing.allocator;
    var writer = Writer.initAfterCommitted(alloc, 10, 100);
    defer writer.deinit();
    try writer.append(.mutation, 11, 7, 101, "new");
    try writer.commit(11, 101);

    const bytes = writer.bytes();
    var suffix = try Replay.parseCommittedSuffix(alloc, bytes, 10, 100);
    defer suffix.deinit();
    try std.testing.expectEqual(@as(?u64, 11), suffix.last_committed_batch);
    try std.testing.expectEqual(@as(u64, 101), suffix.covered_source_sequence);
    try std.testing.expectEqual(@as(usize, 1), suffix.records.items.len);
    try std.testing.expectError(error.OutOfOrderPostingWalBatch, Replay.parseCommittedSuffix(alloc, bytes, 11, 100));
    try std.testing.expectError(error.OutOfOrderPostingWalSequence, Replay.parseCommittedSuffix(alloc, bytes, 10, 102));
    try std.testing.expectError(error.PostingWalUncommittedTail, Replay.parseCommittedSuffix(alloc, bytes[0 .. bytes.len - 1], 10, 100));
}

test "sealed WAL replay respects each extent and only discards active tails" {
    const alloc = std.testing.allocator;
    var writer = Writer.init(alloc);
    defer writer.deinit();
    try writer.append(.base, 1, 9, 100, "first");
    try writer.commit(1, 100);
    const a = writer.bytes().len;
    try writer.append(.base_tombstone, 2, 9, 100, "");
    try writer.append(.base, 2, 3, 100, "second");
    try writer.commit(2, 100);
    const b = writer.bytes().len;
    try writer.append(.base, 3, 9, 101, "active");
    try writer.commit(3, 101);
    const bytes = writer.bytes();
    const sealed = [_]Checkpoint.SealedWal{
        .{ .generation = 10, .committed_bytes = a, .last_batch = 1, .covered_source_sequence = 100 },
        .{ .generation = 11, .committed_bytes = b - a, .last_batch = 2, .covered_source_sequence = 100 },
    };
    for (b..bytes.len + 1) |n| {
        var replay = try Replay.parseWithSealedPrefix(alloc, bytes[0..n], &sealed);
        defer replay.deinit();
        var control = try Replay.parse(alloc, bytes[0..n]);
        defer control.deinit();
        try std.testing.expectEqual(control.valid_bytes, replay.valid_bytes);
        try std.testing.expectEqual(control.committed_bytes, replay.committed_bytes);
        try std.testing.expectEqual(control.last_committed_batch, replay.last_committed_batch);
        try std.testing.expectEqual(control.covered_source_sequence, replay.covered_source_sequence);
        try std.testing.expectEqualDeep(control.records.items, replay.records.items);
        try std.testing.expectEqualDeep(control.posting_order.items, replay.posting_order.items);
        try std.testing.expectEqualDeep(control.resolve(9, .base), replay.resolve(9, .base));
    }
    // The combined bytes still decode if the first boundary moves inside
    // a frame. Every such prefix must fail independent of the suffix.
    for (0..a) |cut| {
        var invalid = sealed;
        invalid[0].committed_bytes = cut;
        invalid[1].committed_bytes = b - cut;
        try std.testing.expectError(error.InvalidPostingWalBoundary, Replay.parseWithSealedPrefix(alloc, bytes, &invalid));
    }
    for (0..2) |i| {
        var invalid = sealed;
        invalid[i].last_batch += 1;
        try std.testing.expectError(error.InvalidPostingWalBoundary, Replay.parseWithSealedPrefix(alloc, bytes, &invalid));
        invalid = sealed;
        invalid[i].covered_source_sequence += 1;
        try std.testing.expectError(error.InvalidPostingWalBoundary, Replay.parseWithSealedPrefix(alloc, bytes, &invalid));
        invalid = sealed;
        invalid[i].committed_bytes = std.math.maxInt(u64);
        try std.testing.expectError(error.InvalidPostingWalBoundary, Replay.parseWithSealedPrefix(alloc, bytes, &invalid));
    }
    const damaged = try alloc.dupe(u8, bytes);
    defer alloc.free(damaged);
    damaged[a + checksum_body_offset] ^= 1;
    try std.testing.expectError(error.PostingWalChecksumMismatch, Replay.parseWithSealedPrefix(alloc, damaged, &sealed));
    damaged[a + checksum_body_offset] ^= 1;
    @memcpy(damaged[b..][0..a], bytes[0..a]);
    try std.testing.expectError(error.OutOfOrderPostingWalBatch, Replay.parseWithSealedPrefix(alloc, damaged[0 .. b + a], &sealed));
}

pub fn testCommittedBatchesReplayInOrder() !void {
    const alloc = std.testing.allocator;
    var writer = Writer.init(alloc);
    defer writer.deinit();
    try writer.append(.mutation, 10, 7, 100, "insert:1");
    try writer.append(.quantized_checkpoint, 10, 7, 100, "quant-v1");
    try writer.commit(10, 100);
    try writer.append(.mutation, 11, 7, 101, "delete:2");
    try writer.commit(11, 101);

    var replay = try Replay.parse(alloc, writer.bytes());
    defer replay.deinit();
    try std.testing.expectEqual(@as(usize, 3), replay.records.items.len);
    try std.testing.expectEqual(@as(?u64, 11), replay.last_committed_batch);
    try std.testing.expectEqual(@as(u64, 101), replay.covered_source_sequence);
    try std.testing.expectEqual(writer.bytes().len, replay.committed_bytes);
    try std.testing.expectEqualSlices(u8, "delete:2", replay.latest(7, .mutation).?.payload);
    var posting_records = replay.recordsFor(7);
    try std.testing.expectEqualSlices(u8, "insert:1", posting_records.next().?.payload);
    try std.testing.expectEqualSlices(u8, "quant-v1", posting_records.next().?.payload);
    try std.testing.expectEqualSlices(u8, "delete:2", posting_records.next().?.payload);
    try std.testing.expect(posting_records.next() == null);
}

test "posting WAL writer can continue after a durable prefix" {
    const alloc = std.testing.allocator;
    var writer = Writer.initAfterCommitted(alloc, 9, 99);
    defer writer.deinit();

    try writer.append(.base, 10, 7, 100, "base-v2");
    try writer.commit(10, 100);
    try std.testing.expectError(error.OutOfOrderPostingWalBatch, writer.append(.base, 10, 7, 101, "bad"));

    var replay = try Replay.parse(alloc, writer.bytes());
    defer replay.deinit();
    try std.testing.expectEqual(@as(?u64, 10), replay.last_committed_batch);
    try std.testing.expectEqual(@as(u64, 100), replay.covered_source_sequence);
}

pub fn testIgnoresUncommittedAndPartialTails() !void {
    const alloc = std.testing.allocator;
    var writer = Writer.init(alloc);
    defer writer.deinit();
    try writer.append(.base, 1, 3, 10, "base-v1");
    try writer.commit(1, 10);
    const committed_len = writer.bytes().len;
    try writer.append(.mutation, 2, 3, 11, "uncommitted");

    var complete_tail = try Replay.parse(alloc, writer.bytes());
    defer complete_tail.deinit();
    try std.testing.expectEqual(@as(usize, 1), complete_tail.records.items.len);
    try std.testing.expectEqual(@as(usize, 1), complete_tail.posting_order.items.len);
    try std.testing.expectEqual(committed_len, complete_tail.committed_bytes);
    try std.testing.expect(complete_tail.valid_bytes > complete_tail.committed_bytes);

    const truncated = writer.bytes()[0 .. writer.bytes().len - 3];
    var partial_tail = try Replay.parse(alloc, truncated);
    defer partial_tail.deinit();
    try std.testing.expectEqual(@as(usize, 1), partial_tail.records.items.len);
    try std.testing.expectEqual(committed_len, partial_tail.committed_bytes);
    try std.testing.expectEqual(committed_len, partial_tail.valid_bytes);
}

pub fn testRejectsChecksumAndOrderingErrors() !void {
    const alloc = std.testing.allocator;
    var writer = Writer.init(alloc);
    defer writer.deinit();
    try writer.append(.base, 1, 3, 10, "base-v1");
    try writer.commit(1, 10);

    const unsupported_frame = try alloc.dupe(u8, writer.bytes());
    defer alloc.free(unsupported_frame);
    for ([_]u16{ 0, 1, 2, 3, 4, version + 1 }) |unsupported| {
        std.mem.writeInt(u16, unsupported_frame[4..6], unsupported, .big);
        try std.testing.expectError(error.UnsupportedPostingWalVersion, Replay.parse(alloc, unsupported_frame));
    }

    var corrupt = try alloc.dupe(u8, writer.bytes());
    defer alloc.free(corrupt);
    corrupt[frame_header_len] ^= 1;
    try std.testing.expectError(error.PostingWalChecksumMismatch, Replay.parse(alloc, corrupt));

    var unordered = Writer.init(alloc);
    defer unordered.deinit();
    try unordered.append(.mutation, 2, 3, 11, "newer");
    try std.testing.expectError(error.OutOfOrderPostingWalSequence, unordered.append(.mutation, 2, 3, 10, "older"));
}

pub fn testCheckpointRoundTripAndChecksum() !void {
    const expected: Checkpoint = .{
        .segment_generation = 8,
        .segment_checksum = 0x12345678,
        .segment_admission_checksum = 0x87654321,
        .wal_generation = 9,
        .wal_committed_bytes = 4096,
        .covered_source_sequence = 1234,
        .delta_segment_count = 2,
        .delta_segments = .{
            .{ .generation = 9, .checksum = 1, .admission_checksum = 2 },
            .{ .generation = 11, .checksum = 3, .admission_checksum = 4 },
            .{},
            .{},
            .{},
            .{},
            .{},
            .{},
        },
    };
    var encoded = expected.encode();
    const decoded = try Checkpoint.decode(&encoded);
    try std.testing.expectEqualDeep(expected, decoded);

    var sealed = expected;
    sealed.sealed_wal_count = 2;
    sealed.sealed_wals[0] = .{ .generation = 6, .committed_bytes = 1024, .covered_source_sequence = 1234, .last_batch = 10 };
    sealed.sealed_wals[1] = .{ .generation = 7, .committed_bytes = 2048, .covered_source_sequence = 1235, .last_batch = 11 };
    try std.testing.expectEqualDeep(sealed, try Checkpoint.decode(&sealed.encode()));
    try std.testing.expectEqual(@as(u64, 3072), sealed.sealedWalBytes());
    sealed.sealed_wals[1].generation = 6;
    try std.testing.expectError(error.InvalidPostingCheckpoint, Checkpoint.decode(&sealed.encode()));
    sealed.sealed_wals[1].generation = 7;
    sealed.wal_committed_bytes = 1024;
    try std.testing.expectError(error.InvalidPostingCheckpoint, Checkpoint.decode(&sealed.encode()));

    for ([_]u16{ 0, 1, 2, 3, Checkpoint.checkpoint_version + 1 }) |unsupported| {
        var obsolete = expected.encode();
        std.mem.writeInt(u16, obsolete[4..6], unsupported, .big);
        try std.testing.expectError(error.UnsupportedPostingCheckpointVersion, Checkpoint.decode(&obsolete));
    }

    var unordered_delta = expected.encode();
    std.mem.writeInt(u64, unordered_delta[68..76], 8, .big);
    std.mem.writeInt(u32, unordered_delta[Checkpoint.encoded_len - 4 ..][0..4], Crc32.hash(unordered_delta[0 .. Checkpoint.encoded_len - 4]), .big);
    try std.testing.expectError(error.InvalidPostingCheckpoint, Checkpoint.decode(&unordered_delta));

    var dirty_unused_delta = expected.encode();
    std.mem.writeInt(u64, dirty_unused_delta[84..92], 12, .big);
    std.mem.writeInt(u32, dirty_unused_delta[Checkpoint.encoded_len - 4 ..][0..4], Crc32.hash(dirty_unused_delta[0 .. Checkpoint.encoded_len - 4]), .big);
    try std.testing.expectError(error.InvalidPostingCheckpoint, Checkpoint.decode(&dirty_unused_delta));

    encoded[10] ^= 1;
    try std.testing.expectError(error.PostingCheckpointChecksumMismatch, Checkpoint.decode(&encoded));
}

pub fn testSegmentCheckpointAndWalTailCompose() !void {
    const alloc = std.testing.allocator;
    var segment_writer = posting_segment.Writer.init(alloc);
    defer segment_writer.deinit();
    try segment_writer.appendBase(7, "base-v1");
    try segment_writer.appendQuantizedCheckpoint(7, "quant-v1");
    const segment_bytes = try segment_writer.build();
    defer alloc.free(segment_bytes);
    const segment = try posting_segment.Reader.init(segment_bytes);

    var wal_writer = Writer.init(alloc);
    defer wal_writer.deinit();
    try wal_writer.append(.base, 1, 7, 101, "base-v2");
    try wal_writer.append(.quantized_checkpoint, 1, 7, 101, "quant-v2");
    try wal_writer.commit(1, 101);
    var replay = try Replay.parse(alloc, wal_writer.bytes());
    defer replay.deinit();

    try std.testing.expectEqualSlices(u8, "base-v1", (try segment.getBase(7)).?);
    try std.testing.expectEqualSlices(u8, "base-v2", replay.latest(7, .base).?.payload);
    try std.testing.expectEqualSlices(u8, "quant-v2", replay.latest(7, .quantized_checkpoint).?.payload);
}

test "posting wal replays committed batches in order" {
    try testCommittedBatchesReplayInOrder();
}

test "posting wal ignores uncommitted and partial tails" {
    try testIgnoresUncommittedAndPartialTails();
}

test "posting wal rejects checksum and ordering errors" {
    try testRejectsChecksumAndOrderingErrors();
}

test "posting checkpoint round trips with checksum" {
    try testCheckpointRoundTripAndChecksum();
}

test "posting segment checkpoint and wal tail compose" {
    try testSegmentCheckpointAndWalTailCompose();
}

test "posting WAL distinguishes tombstones from missing overrides" {
    const alloc = std.testing.allocator;
    var writer = Writer.init(alloc);
    defer writer.deinit();
    try writer.append(.posting_state, 1, 7, 100, "state-v1");
    try writer.commit(1, 100);
    try writer.append(.tombstone, 2, 8, 101, &.{});
    try writer.commit(2, 101);

    var replay = try Replay.parse(alloc, writer.bytes());
    defer replay.deinit();
    try std.testing.expectEqualStrings("state-v1", replay.resolve(7, .posting_state).value.payload);
    try std.testing.expect(replay.resolve(8, .posting_state) == .tombstone);
    try std.testing.expect(replay.resolve(9, .posting_state) == .missing);
}

test "posting WAL kind tombstones mask only their target" {
    const alloc = std.testing.allocator;
    var writer = Writer.init(alloc);
    defer writer.deinit();
    try writer.append(.base, 1, 7, 100, "base-v2");
    try writer.append(.quantized_checkpoint_tombstone, 1, 7, 100, &.{});
    try writer.commit(1, 100);

    var replay = try Replay.parse(alloc, writer.bytes());
    defer replay.deinit();
    try std.testing.expectEqualStrings("base-v2", replay.resolve(7, .base).value.payload);
    try std.testing.expect(replay.resolve(7, .quantized_checkpoint) == .tombstone);
    try std.testing.expect(replay.resolve(7, .posting_state) == .missing);
}

test "posting WAL resolves compact HBC derived values and tombstones" {
    const alloc = std.testing.allocator;
    var writer = Writer.init(alloc);
    defer writer.deinit();
    try writer.append(.vector_metadata, 1, 42, 100, "doc:42");
    try writer.append(.vector_leaf, 1, 42, 100, "leaf:7");
    try writer.commit(1, 100);
    try writer.append(.vector_metadata_tombstone, 2, 42, 101, &.{});
    try writer.commit(2, 101);

    var replay = try Replay.parse(alloc, writer.bytes());
    defer replay.deinit();
    try std.testing.expect(replay.resolve(42, .vector_metadata) == .tombstone);
    try std.testing.expectEqualStrings("leaf:7", replay.resolve(42, .vector_leaf).value.payload);
}

test "posting WAL replacement patches round trip and reject the wrong base" {
    const alloc = std.testing.allocator;
    const base = "a long stable posting prefix: old-middle :and-stable-suffix";
    const replacement = "a long stable posting prefix: NEW :and-stable-suffix";
    const patch = try encodeReplacementPatchAlloc(alloc, .base, base, replacement);
    defer alloc.free(patch);

    const decoded = try applyReplacementPatchAlloc(alloc, patch, base);
    defer alloc.free(decoded.replacement);
    try std.testing.expectEqual(RecordKind.base, decoded.target);
    try std.testing.expectEqualStrings(replacement, decoded.replacement);
    try std.testing.expectError(error.PostingPatchBaseMismatch, applyReplacementPatchAlloc(alloc, patch, "wrong"));
}

test "posting WAL replacement patches preserve shifted binary runs" {
    const alloc = std.testing.allocator;
    var base: [4096]u8 = undefined;
    for (&base, 0..) |*byte, i| byte.* = @truncate(i *% 131 +% i / 7);
    var replacement: [4096]u8 = undefined;
    @memcpy(replacement[0..173], base[0..173]);
    @memset(replacement[173..189], 0xa5);
    @memcpy(replacement[189..], base[173 .. base.len - 16]);

    const patch = try encodeReplacementPatchAlloc(alloc, .quantized_checkpoint, &base, &replacement);
    defer alloc.free(patch);
    try std.testing.expect(patch.len < replacement.len / 8);
    const decoded = try applyReplacementPatchAlloc(alloc, patch, &base);
    defer alloc.free(decoded.replacement);
    try std.testing.expectEqualSlices(u8, &replacement, decoded.replacement);
}

test "posting WAL replacement patches preserve fragmented unaligned long runs" {
    const alloc = std.testing.allocator;
    var base: [32768]u8 = undefined;
    var random = std.Random.DefaultPrng.init(593);
    random.random().bytes(&base);
    for ([_]usize{ 0, 1, 7, 8, 15, 17 }) |shift| {
        var replacement: [32768]u8 = undefined;
        @memset(replacement[0..shift], 0xa5);
        @memcpy(replacement[shift..], base[0 .. base.len - shift]);
        var offset: usize = 517;
        while (offset < replacement.len) : (offset += 1021) replacement[offset] ^= 0xff;
        const patch = try encodeReplacementPatchAlloc(alloc, .quantized_checkpoint, &base, &replacement);
        defer alloc.free(patch);
        try std.testing.expect(patch.len < replacement.len / 8);
        const decoded = try applyReplacementPatchAlloc(alloc, patch, &base);
        defer alloc.free(decoded.replacement);
        try std.testing.expectEqualSlices(u8, &replacement, decoded.replacement);
    }
}

test "posting WAL anchor filter preserves exact patch bytes through collisions and shifts" {
    const alloc = std.testing.allocator;
    const base = try alloc.alloc(u8, 96 * 1024);
    defer alloc.free(base);
    const next = try alloc.alloc(u8, base.len);
    defer alloc.free(next);
    var random = std.Random.DefaultPrng.init(414);
    random.random().bytes(base);
    // Distinct aligned anchors sharing a bit must retain separate offsets.
    const first = std.mem.readInt(u64, base[0..8], .little);
    var collision = first +% 1;
    while (anchorBit(collision) != anchorBit(first)) collision +%= 1;
    std.mem.writeInt(u64, base[32..40], collision, .little);
    for ([_]usize{ 4096, 4097, 16385, base.len }) |len| {
        random.random().bytes(next);
        @memcpy(next[13..77], base[0..64]);
        @memcpy(next[len / 2 ..][0 .. len / 4], base[128..][0 .. len / 4]);
        const original = try encodeReplacementPatchAlloc(alloc, .quantized_checkpoint, base[0..len], next[0..len]);
        defer alloc.free(original);
        const filtered = try encodeFilteredReplacementPatchAlloc(alloc, .quantized_checkpoint, base[0..len], next[0..len]);
        defer alloc.free(filtered);
        try std.testing.expectEqualSlices(u8, original, filtered);
        const decoded = try applyReplacementPatchAlloc(alloc, filtered, base[0..len]);
        defer alloc.free(decoded.replacement);
        try std.testing.expectEqualSlices(u8, next[0..len], decoded.replacement);
    }
}

test "posting WAL replacement patches fast path a point insertion" {
    const alloc = std.testing.allocator;
    var base: [4096]u8 = undefined;
    for (&base, 0..) |*byte, i| byte.* = @truncate(i *% 193 +% i / 11);
    var replacement: [4112]u8 = undefined;
    @memcpy(replacement[0..2048], base[0..2048]);
    @memset(replacement[2048..2064], 0x5a);
    @memcpy(replacement[2064..], base[2048..]);

    const patch = try encodeReplacementPatchAlloc(alloc, .base, &base, &replacement);
    defer alloc.free(patch);
    // Header, prefix copy, insertion literal, and suffix copy.
    try std.testing.expectEqual(@as(usize, 32 + 9 + 5 + 16 + 9), patch.len);
    try std.testing.expectEqual(@as(u32, 3), std.mem.readInt(u32, patch[16..20], .big));
    const decoded = try applyReplacementPatchAlloc(alloc, patch, &base);
    defer alloc.free(decoded.replacement);
    try std.testing.expectEqualSlices(u8, &replacement, decoded.replacement);
}

test "posting WAL coverage records advance a committed source sequence" {
    const alloc = std.testing.allocator;
    var writer = Writer.init(alloc);
    defer writer.deinit();
    try writer.append(.coverage, 1, 0, 42, &.{});
    try writer.commit(1, 42);

    var replay = try Replay.parse(alloc, writer.bytes());
    defer replay.deinit();
    try std.testing.expectEqual(@as(u64, 42), replay.covered_source_sequence);
    try std.testing.expectEqual(@as(usize, 1), replay.records.items.len);
    try std.testing.expectEqual(@as(usize, 0), replay.posting_order.items.len);
}

/// Benchmark only. Compose committed replacement operations in memory without
/// consulting the immutable base. Only the ordinary decoder can verify that
/// base. Always decode against it and compare the complete result after timing.
pub const CheckpointPatchExperiment = if (!@import("builtin").is_test) void else struct {
    /// For patch construction only. Never use this partial index to recover a store.
    pub fn indexSealed(alloc: Allocator, bytes: []const u8) !Replay {
        var replay = try Replay.parseFromBoundary(alloc, bytes, null, 0, true);
        errdefer replay.deinit();
        if (replay.committed_bytes != bytes.len) return error.PostingWalUncommittedTail;
        return replay;
    }

    const Span = struct { end: usize, source: union(enum) { base: usize, literal: []const u8 } };
    const Spans = std.ArrayListUnmanaged(Span);

    fn copy(alloc: Allocator, spans: []const Span, out: *Spans, from: usize, len: usize, at: usize) !void {
        var i: usize = 0;
        var hi = spans.len;
        while (i < hi) {
            const m = i + (hi - i) / 2;
            if (spans[m].end <= from) i = m + 1 else hi = m;
        }
        var pos = from;
        while (pos < from + len) : (i += 1) {
            if (out.items.len >= 4096) return error.FragmentBudget;
            const delta = pos - (if (i == 0) 0 else spans[i - 1].end);
            const stop = @min(from + len, spans[i].end);
            try out.append(alloc, .{ .end = at + (stop - from), .source = switch (spans[i].source) {
                .base => |b| .{ .base = b + delta },
                .literal => |l| .{ .literal = l[delta..][0 .. stop - pos] },
            } });
            pos = stop;
        }
    }

    pub fn compose(alloc: Allocator, replay: *const Replay, id: PostingId, kind: RecordKind, current: []const u8) !?[]u8 {
        if (kind != .base and kind != .quantized_checkpoint) return null;
        var prev = Spans.empty;
        defer prev.deinit(alloc);
        var next = Spans.empty;
        defer next.deinit(alloc);
        var first: ?[]const u8 = null;
        var crc: u32 = 0;
        var size: usize = 0;
        var depth: usize = 0;
        var it = replay.recordsFor(id);
        while (it.next()) |rec| {
            if (rec.kind == kind or rec.kind == .tombstone or
                (rec.kind == .base_tombstone and kind == .base) or
                (rec.kind == .quantized_checkpoint_tombstone and kind == .quantized_checkpoint)) return null;
            if (rec.kind != .mutation) continue;
            const p = rec.payload;
            if (p.len < replacement_patch_header_len or !std.mem.eql(u8, p[0..4], &replacement_patch_magic) or
                p[4] != replacement_patch_version or std.mem.readInt(u16, p[6..8], .big) != 0 or
                std.mem.readInt(u32, p[20..24], .big) != 0) return error.CorruptedPostingPatch;
            if (p[5] != @backingInt(kind)) continue;
            depth += 1;
            if (depth > 64) return null;
            const base_size = std.mem.readInt(u32, p[8..12], .big);
            const base_crc = std.mem.readInt(u32, p[24..28], .big);
            if (first == null) {
                first = p[0..replacement_patch_header_len];
                try prev.append(alloc, .{ .end = base_size, .source = .{ .base = 0 } });
            } else if (size != base_size or crc != base_crc) return error.PostingPatchBaseMismatch;
            size = std.mem.readInt(u32, p[12..16], .big);
            crc = std.mem.readInt(u32, p[28..32], .big);
            next.clearRetainingCapacity();
            var rest = p[replacement_patch_header_len..];
            var at: usize = 0;
            for (0..std.mem.readInt(u32, p[16..20], .big)) |_| {
                if (rest.len < 5) return error.CorruptedPostingPatch;
                if (next.items.len >= 4096) return null;
                const arg: usize = std.mem.readInt(u32, rest[1..5], .big);
                switch (rest[0]) {
                    replacement_patch_copy_op => {
                        if (rest.len < 9) return error.CorruptedPostingPatch;
                        const n: usize = std.mem.readInt(u32, rest[5..9], .big);
                        if (arg > base_size or n > base_size - arg or n > size - at) return error.CorruptedPostingPatch;
                        copy(alloc, prev.items, &next, arg, n, at) catch |err| switch (err) {
                            error.FragmentBudget => return null,
                            else => return err,
                        };
                        at += n;
                        rest = rest[9..];
                    },
                    replacement_patch_literal_op => {
                        if (arg > rest.len - 5 or arg > size - at) return error.CorruptedPostingPatch;
                        at += arg;
                        if (arg != 0) try next.append(alloc, .{ .end = at, .source = .{ .literal = rest[5..][0..arg] } });
                        rest = rest[5 + arg ..];
                    },
                    else => return error.CorruptedPostingPatch,
                }
            }
            if (rest.len != 0 or at != size) return error.CorruptedPostingPatch;
            std.mem.swap(Spans, &prev, &next);
        }
        const header = first orelse return null;
        if (size != current.len or crc != Crc32.hash(current)) return error.PostingPatchResultMismatch;
        var out = std.ArrayListUnmanaged(u8).empty;
        defer out.deinit(alloc);
        try out.appendSlice(alloc, header);
        var at: usize = 0;
        var ops: u32 = 0;
        var i: usize = 0;
        while (i < prev.items.len) {
            const start = at;
            const source = prev.items[i].source;
            // One copy can span many old operation boundaries. Adjacent
            // literals can use one header after checking their final bytes.
            while (i < prev.items.len) : (i += 1) {
                const span = prev.items[i];
                switch (span.source) {
                    .base => |b| if (source != .base or b != source.base + (at - start)) break,
                    .literal => |l| {
                        if (source != .literal) break;
                        if (!std.mem.eql(u8, l, current[at..span.end])) return error.PostingPatchResultMismatch;
                    },
                }
                at = span.end;
            }
            switch (source) {
                .base => |b| try appendReplacementPatchCopy(alloc, &out, b, at - start),
                .literal => try appendReplacementPatchLiteral(alloc, &out, current[start..at]),
            }
            ops += 1;
            if (out.items.len >= size) return null;
        }
        std.mem.writeInt(u32, out.items[12..16], @intCast(size), .big);
        std.mem.writeInt(u32, out.items[16..20], ops, .big);
        std.mem.writeInt(u32, out.items[28..32], crc, .big);
        return try out.toOwnedSlice(alloc);
    }
};

test "composed checkpoint applies committed shifted copies and respects resets" {
    const a = std.testing.allocator;
    const exp = CheckpointPatchExperiment;
    const x = "xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx";
    const y = "yyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyyy";
    const original = x ++ y;
    const middle = x ++ "replace me" ++ y;
    const final = x ++ "replaced" ++ y;
    var w = Writer.init(a);
    defer w.deinit();
    const patch1 = try encodeReplacementPatchAlloc(a, .quantized_checkpoint, original, middle);
    defer a.free(patch1);
    const patch2 = try encodeReplacementPatchAlloc(a, .quantized_checkpoint, middle, final);
    defer a.free(patch2);
    try w.append(.mutation, 1, 7, 1, patch1);
    try w.commit(1, 1);
    try w.append(.base, 2, 7, 2, "independent");
    try w.append(.mutation, 2, 7, 2, patch2);
    try w.commit(2, 2);
    {
        var replay = try Replay.parse(a, w.bytes());
        defer replay.deinit();
        const patch = (try exp.compose(a, &replay, 7, .quantized_checkpoint, final)).?;
        defer a.free(patch);
        const result = try applyReplacementPatchAlloc(a, patch, original);
        defer a.free(result.replacement);
        try std.testing.expectEqualSlices(u8, final, result.replacement);
        try std.testing.expectError(error.PostingPatchBaseMismatch, applyReplacementPatchAlloc(a, patch, y ++ x));
        try std.testing.expectError(error.PostingPatchResultMismatch, exp.compose(a, &replay, 7, .quantized_checkpoint, middle));
        try std.testing.expect(try exp.compose(a, &replay, 7, .base, final) == null);
    }
    try w.append(.quantized_checkpoint_tombstone, 3, 7, 3, &.{});
    try w.commit(3, 3);
    var replay = try Replay.parse(a, w.bytes());
    defer replay.deinit();
    try std.testing.expect(try exp.compose(a, &replay, 7, .quantized_checkpoint, final) == null);
}

test "composed checkpoint compares fragmented WAL chains with direct encoding" {
    const a = std.testing.allocator;
    var rng = std.Random.DefaultPrng.init(473);
    var original: [128 * 1024]u8 = undefined;
    rng.random().bytes(&original);
    var live = original;
    var w = Writer.init(a);
    defer w.deinit();
    var total_composed: usize = 0;
    var total_direct: usize = 0;
    for (1..66) |step| {
        const before = live;
        // Swap distant ranges, overwrite an earlier literal and move bytes
        // across both operation types. Preserve the overall length.
        const pos = (step * 719) % 64000;
        @memcpy(live[pos..][0..256], before[pos + 65536 ..][0..256]);
        @memcpy(live[pos + 65536 ..][0..256], before[pos..][0..256]);
        @memmove(live[17..125], live[16..124]);
        live[16] = @intCast(step);
        const patch = try encodeReplacementPatchAlloc(a, .base, &before, &live);
        defer a.free(patch);
        try w.append(.mutation, step, 5, step, patch);
        try w.commit(step, step);
        if (!std.math.isPowerOfTwo(step) and step != 65) continue;
        var replay = try Replay.parse(a, w.bytes());
        defer replay.deinit();
        const maybe = try CheckpointPatchExperiment.compose(a, &replay, 5, .base, &live);
        if (step == 65) {
            try std.testing.expect(maybe == null);
            break;
        }
        const composed = maybe orelse return error.UnexpectedFallback;
        defer a.free(composed);
        const direct = try encodeReplacementPatchAlloc(a, .base, &original, &live);
        defer a.free(direct);
        total_composed += composed.len;
        total_direct += direct.len;
        for ([_][]const u8{ direct, composed }) |payload| {
            const result = try applyReplacementPatchAlloc(a, payload, &original);
            defer a.free(result.replacement);
            try std.testing.expectEqualSlices(u8, &live, result.replacement);
        }
    }
    // This chain used to generate an extra literal header for each edit.
    try std.testing.expect(total_composed <= total_direct);
}

test "composed checkpoint refuses a missing intermediate update" {
    const a = std.testing.allocator;
    var w = Writer.init(a);
    defer w.deinit();
    const first = try encodeReplacementPatchAlloc(a, .base, "first", "value");
    defer a.free(first);
    const last = try encodeReplacementPatchAlloc(a, .base, "other", "final");
    defer a.free(last);
    try w.append(.mutation, 1, 9, 1, first);
    try w.commit(1, 1);
    try w.append(.mutation, 2, 9, 2, last);
    try w.commit(2, 2);
    var replay = try Replay.parse(a, w.bytes());
    defer replay.deinit();
    try std.testing.expectError(error.PostingPatchBaseMismatch, CheckpointPatchExperiment.compose(a, &replay, 9, .base, "final"));
}

test "composed checkpoint indexes only posting history but authenticates skipped records" {
    const alloc = std.testing.allocator;
    var w = Writer.init(alloc);
    defer w.deinit();
    for (0..4096) |i| try w.append(.vector_metadata, 1, i + 1, 1, "meta");
    try w.commit(1, 1);
    const history_start = w.bytes().len;
    try w.append(.base, 2, 9, 1, "before");
    try w.append(.quantized_checkpoint, 2, 9, 1, "codes");
    try w.commit(2, 1);
    try w.append(.base_tombstone, 3, 9, 1, &.{});
    try w.commit(3, 1);
    var scratch: [8192]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&scratch);
    try std.testing.expectError(error.OutOfMemory, Replay.parse(fixed.allocator(), w.bytes()));
    fixed.reset();
    var indexed = try CheckpointPatchExperiment.indexSealed(fixed.allocator(), w.bytes());
    defer indexed.deinit();
    try std.testing.expectEqual(@as(usize, 3), indexed.records.items.len);
    try std.testing.expectEqual(w.bytes().len, indexed.committed_bytes);
    try std.testing.expect(indexed.resolve(9, .base) == .tombstone);
    try std.testing.expectEqualSlices(u8, "codes", indexed.latest(9, .quantized_checkpoint).?.payload);
    try std.testing.expectError(error.PostingWalUncommittedTail, CheckpointPatchExperiment.indexSealed(alloc, w.bytes()[0 .. history_start + frame_header_len + 6]));
    const damaged = try alloc.dupe(u8, w.bytes());
    defer alloc.free(damaged);
    damaged[frame_header_len] ^= 1;
    try std.testing.expectError(error.PostingWalChecksumMismatch, CheckpointPatchExperiment.indexSealed(alloc, damaged));
}

test "smaller posting patches preserve exact encoding and skip unprofitable literals" {
    const a = std.testing.allocator;
    var base: [8192]u8 = undefined;
    var random = std.Random.DefaultPrng.init(83);
    random.random().bytes(&base);
    var next: [8192]u8 = undefined;
    for ([_]usize{ 0, 16, 41, 42, 46, 47, 128, 4096, 8192 }) |len| {
        for ([_]usize{ 0, 16, 41, 46, 47, len / 2, len }) |common| {
            random.random().bytes(&next);
            const copied = @min(common, len);
            @memcpy(next[0..copied], base[0..copied]);
            for ([_]bool{ false, true }) |filter| {
                const expected = try encodeReplacementPatchAlloc(a, .base, base[0..len], next[0..len]);
                defer a.free(expected);
                const patch = try smallerReplacementPatchAlloc(a, .base, base[0..len], next[0..len], filter);
                defer if (patch) |bytes| a.free(bytes);
                try std.testing.expectEqual(expected.len < len, patch != null);
                if (patch) |bytes| try std.testing.expectEqualSlices(u8, expected, bytes);
            }
        }
    }
    // Force literal-only output and prevent in-place growth so a discarded
    // payload would be visible in the total allocation count.
    @memset(&next, 0);
    var full = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
    var trimmed = std.testing.FailingAllocator.init(a, .{ .resize_fail_index = 0 });
    const literal = try encodeReplacementPatchAlloc(full.allocator(), .base, &base, &next);
    defer full.allocator().free(literal);
    try std.testing.expect(literal.len > next.len);
    try std.testing.expect(try smallerReplacementPatchAlloc(trimmed.allocator(), .base, &base, &next, false) == null);
    try std.testing.expect(full.allocated_bytes >= trimmed.allocated_bytes + next.len);
    var deny = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    try std.testing.expect(try smallerReplacementPatchAlloc(deny.allocator(), .base, &base, next[0..41], false) == null);
    try std.testing.expectError(error.InvalidPostingPatchTarget, smallerReplacementPatchAlloc(deny.allocator(), .commit, "", "", false));
}

test "posting patch encoders reject immutable row chunks before allocation" {
    var deny = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    const a = deny.allocator();
    const bytes: [4096]u8 = @splat(1);
    try std.testing.expectError(error.InvalidPostingPatchTarget, encodeReplacementPatchAlloc(a, .row_chunk, &bytes, &bytes));
    try std.testing.expectError(error.InvalidPostingPatchTarget, encodeFilteredReplacementPatchAlloc(a, .row_chunk, &bytes, &bytes));
    try std.testing.expectError(error.InvalidPostingPatchTarget, smallerReplacementPatchAlloc(a, .row_chunk, &bytes, &bytes, true));
}

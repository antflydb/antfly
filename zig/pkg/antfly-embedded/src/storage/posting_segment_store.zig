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

//! Durable publication for immutable vector posting segments plus a bounded
//! committed WAL tail.
//!
//! Publication order is segment -> empty next-generation WAL -> CURRENT. A
//! crash before CURRENT leaves only unreferenced artifacts; a crash after it
//! leaves a complete recoverable generation. Old artifacts are removed only
//! after CURRENT is durably replaced.

const std = @import("std");
const builtin = @import("builtin");
const Allocator = std.mem.Allocator;
const lsm_backend = @import("lsm_backend/mod.zig");
const generation_publication = @import("generation_publication.zig");
const vectorindex = @import("antfly_vectorindex");
const posting_segment = vectorindex.posting_segment;
const posting_wal = vectorindex.posting_wal;

const protected = @import("protected_posting_segment.zig");
const frames = @import("protected_vector_wal.zig");
const frame_magic = frames.posting_frame_magic;
pub const DirectoryScope = protected.Scope;
const current_name = "CURRENT";
pub const authority_name = "AUTHORITY";
pub const authority_value = "antfly-hbc-native-v1\n";
pub const AuthorityReceipt = struct {
    data: [32]u8,
    length: usize,

    pub fn bytes(self: *const AuthorityReceipt) []const u8 {
        return self.data[0..self.length];
    }
};

fn authorityForOwner(owner: ?*const lsm_backend.WalProtection) AuthorityReceipt {
    if (owner) |scope| return .{ .data = scope.controlTag("antfly/directory/hbc-native-authority/v1", authority_value), .length = 32 };
    var receipt: AuthorityReceipt = .{ .data = @splat(0), .length = authority_value.len };
    @memcpy(receipt.data[0..authority_value.len], authority_value);
    return receipt;
}

pub fn authorityReceipt(directory: ?DirectoryScope) AuthorityReceipt {
    var key = if (directory) |scope| scope.walOwner() else null;
    defer if (key) |*owner| owner.deinit();
    return authorityForOwner(if (key) |*owner| owner else null);
}
const max_control_bytes = posting_wal.Checkpoint.encoded_len;
pub const max_wal_bytes: usize = 512 * 1024 * 1024;
const max_segment_bytes: usize = if (@sizeOf(usize) >= 8) 4 * 1024 * 1024 * 1024 else std.math.maxInt(usize);

pub fn checkpointCurrentPathAlloc(alloc: Allocator, root_dir: []const u8) ![]u8 {
    return try std.fs.path.join(alloc, &.{ root_dir, current_name });
}

pub fn checkpointSegmentPathAlloc(alloc: Allocator, root_dir: []const u8, generation: u64) ![]u8 {
    const name = try std.fmt.allocPrint(alloc, "segment-{d}.afps", .{generation});
    defer alloc.free(name);
    return try std.fs.path.join(alloc, &.{ root_dir, name });
}

pub fn checkpointWalPathAlloc(alloc: Allocator, root_dir: []const u8, generation: u64) ![]u8 {
    const name = try std.fmt.allocPrint(alloc, "wal-{d}.afpw", .{generation});
    defer alloc.free(name);
    return try std.fs.path.join(alloc, &.{ root_dir, name });
}

pub const RetainedSegment = union(enum) {
    paged: *protected.Segment,
    /// Nested containers (quantized and centroid directories) require u64
    /// alignment, so heap payloads keep the alignment a mapping would have.
    heap: []align(8) u8,
    mapped: @import("../segment_source.zig").MappedArtifact,
    shared: *Shared,

    const Shared = struct {
        alloc: Allocator,
        refs: std.atomic.Value(usize) = .init(1),
        namespace: []u8,
        descriptor: posting_wal.Checkpoint.Segment,
        payload: RetainedSegment,
        reader: ?posting_segment.Reader,
        verified_reader: std.atomic.Value(?*posting_segment.VerifiedReader) = .init(null),
        retirement_storage: ?lsm_backend.Storage.Lease = null,
        retired: std.atomic.Value(bool) = .init(false),
    };

    /// Ownership of payload transfers only on success. Namespace and complete
    /// immutable descriptor identity are required before a mapping is reused.
    fn share(alloc: Allocator, payload: RetainedSegment, namespace: []const u8, descriptor: posting_wal.Checkpoint.Segment, reader: ?posting_segment.Reader) !RetainedSegment {
        const shared = try alloc.create(Shared);
        errdefer alloc.destroy(shared);
        shared.* = .{ .alloc = alloc, .payload = payload, .reader = reader, .namespace = try alloc.dupe(u8, namespace), .descriptor = descriptor };
        return .{ .shared = shared };
    }

    pub fn validatedReader(self: RetainedSegment) !posting_segment.Reader {
        if (self == .shared) if (self.shared.reader) |reader| return reader;
        return posting_segment.Reader.init(self.bytes());
    }

    /// The caller keeps this retained segment alive for the returned view.
    pub fn verifiedReader(self: RetainedSegment, alloc: Allocator) !posting_segment.VerifiedReader {
        if (self != .shared) return posting_segment.VerifiedReader.initFromReader(alloc, try self.validatedReader());
        const shared = self.shared;
        if (shared.verified_reader.load(.acquire)) |reader| return reader.borrow();
        const candidate = try shared.alloc.create(posting_segment.VerifiedReader);
        errdefer shared.alloc.destroy(candidate);
        candidate.* = try posting_segment.VerifiedReader.initFromReader(shared.alloc, try self.validatedReader());
        if (shared.verified_reader.cmpxchgStrong(null, candidate, .acq_rel, .acquire)) |winner| {
            candidate.deinit();
            shared.alloc.destroy(candidate);
            return winner.?.borrow();
        }
        return candidate.borrow();
    }

    pub fn matchesIdentity(self: RetainedSegment, namespace: []const u8, descriptor: posting_wal.Checkpoint.Segment) bool {
        return self == .shared and std.mem.eql(u8, self.shared.namespace, namespace) and
            std.meta.eql(self.shared.descriptor, descriptor);
    }

    fn retainMatching(self: RetainedSegment, namespace: []const u8, descriptor: posting_wal.Checkpoint.Segment) ?RetainedSegment {
        if (!self.matchesIdentity(namespace, descriptor)) return null;
        const previous = self.shared.refs.fetchAdd(1, .monotonic);
        std.debug.assert(previous > 0 and previous < std.math.maxInt(usize));
        return self;
    }

    /// Called by the serialized publication owner only after CURRENT is
    /// durable and no longer references this immutable identity. The caller
    /// holds a reference throughout; release of the last query lease performs
    /// deletion after unmapping, including on platforms that forbid unlinking
    /// a mapped file. Allocation/I/O failure leaves recoverable startup debt.
    fn retireMatching(self: RetainedSegment, storage: lsm_backend.Storage, namespace: []const u8, descriptor: posting_wal.Checkpoint.Segment) bool {
        if (self != .shared or !std.mem.eql(u8, self.shared.namespace, namespace) or
            !std.meta.eql(self.shared.descriptor, descriptor)) return false;
        if (!self.shared.retired.load(.acquire)) {
            // Failure leaves an orphan for owner-only startup reclamation;
            // it must not fall through to immediate deletion of a leased file.
            self.shared.retirement_storage = storage.acquireLease() catch null;
            self.shared.retired.store(true, .release);
        }
        return true;
    }

    pub fn bytes(self: RetainedSegment) []const u8 {
        return switch (self) {
            .heap => |data| data,
            .mapped => |artifact| artifact.bytes,
            .shared => |value| value.payload.bytes(),
            .paged => unreachable, // Contiguous plaintext exists only for ordinary owners.
        };
    }

    pub fn len(self: RetainedSegment) usize {
        return switch (self) {
            .paged => |segment| @intCast(segment.source.len()),
            .shared => |shared| shared.payload.len(),
            else => self.bytes().len,
        };
    }

    pub fn vectorDirectory(self: RetainedSegment) ?@import("antfly_vectorindex").hbc_vector_directory.Reader {
        return switch (self) {
            .paged => |segment| if (segment.vector_directory) |directory| directory.borrow() else null,
            .shared => |shared| shared.payload.vectorDirectory(),
            else => null,
        };
    }

    pub fn quantizedDirectory(self: RetainedSegment) ?@import("antfly_vectorindex").quantized_directory.VerifiedReader {
        return switch (self) {
            .paged => |segment| if (segment.nested) |nested| nested.borrow() else null,
            .shared => |shared| shared.payload.quantizedDirectory(),
            else => null,
        };
    }

    fn retainedBytes(self: RetainedSegment) usize {
        return switch (self) {
            .paged => |segment| segment.retained_bytes,
            .shared => |shared| shared.payload.retainedBytes(),
            else => self.len(),
        };
    }

    fn matchesProtection(self: RetainedSegment, key: ?protected.Protection) bool {
        return switch (self) {
            .paged => |segment| if (key) |*scope| segment.matches(scope) else false,
            .shared => |shared| shared.payload.matchesProtection(key),
            else => key == null,
        };
    }

    /// A sub-object (for example an immutable row chunk) may outlive its
    /// parent generation after off-writer rebasing. Retain the actual backing,
    /// not the parent generation, which would create a reference cycle.
    pub fn retain(self: RetainedSegment, alloc: Allocator) !RetainedSegment {
        if (self == .shared) {
            const previous = self.shared.refs.fetchAdd(1, .monotonic);
            std.debug.assert(previous > 0 and previous < std.math.maxInt(usize));
            return self;
        }
        return .{ .heap = try alignedHeapCopy(alloc, self.bytes()) };
    }

    pub fn alignedHeapCopy(alloc: Allocator, source: []const u8) ![]align(8) u8 {
        const owned = try alloc.alignedAlloc(u8, .@"8", source.len);
        @memcpy(owned, source);
        return owned;
    }

    pub fn isMapped(self: RetainedSegment) bool {
        return if (self == .shared) self.shared.payload.isMapped() else self == .mapped;
    }

    /// Borrows the artifact while the caller pins this generation.
    pub fn borrowMapping(self: RetainedSegment) ?@import("../segment_source.zig").MappedArtifact {
        return switch (self) {
            .mapped => |m| m,
            .shared => |v| v.payload.borrowMapping(),
            .heap, .paged => null,
        };
    }

    pub fn mappedBytes(self: RetainedSegment) ?[]align(std.heap.page_size_min) u8 {
        return switch (self) {
            .mapped => |artifact| artifact.bytes,
            .heap, .paged => null,
            .shared => |value| value.payload.mappedBytes(),
        };
    }

    pub fn deinit(self: *RetainedSegment, alloc: Allocator) void {
        switch (self.*) {
            .shared => |value| {
                if (value.refs.fetchSub(1, .acq_rel) == 1) {
                    const owner = value.alloc;
                    if (value.verified_reader.load(.acquire)) |reader| {
                        reader.deinit();
                        owner.destroy(reader);
                    }
                    value.payload.deinit(owner);
                    if (value.retired.load(.acquire)) if (value.retirement_storage) |*lease| {
                        defer lease.deinit();
                        if (checkpointSegmentPathAlloc(owner, value.namespace, value.descriptor.generation)) |path| {
                            defer owner.free(path);
                            lease.view.deleteFileAbsolute(path) catch {};
                        } else |_| {}
                    };
                    owner.free(value.namespace);
                    owner.destroy(value);
                }
            },
            .heap => |data| alloc.free(data),
            .mapped => |*artifact| artifact.deinit(),
            .paged => |segment| segment.deinit(),
        }
        self.* = undefined;
    }
};

pub const BatchRecord = posting_wal.BatchRecord;

fn testSharedSegmentOwnership(alloc: Allocator) !void {
    var payload = RetainedSegment{ .heap = try RetainedSegment.alignedHeapCopy(alloc, "immutable segment") };
    var payload_owned = true;
    defer if (payload_owned) payload.deinit(alloc);
    const descriptor = posting_wal.Checkpoint.Segment{ .generation = 3, .checksum = 17, .admission_checksum = 23 };
    var original = try RetainedSegment.share(alloc, payload, "/index-a", descriptor, null);
    payload_owned = false;
    var original_owned = true;
    defer if (original_owned) original.deinit(alloc);
    try std.testing.expect(original.retainMatching("/index-b", descriptor) == null);
    var changed = descriptor;
    changed.admission_checksum += 1;
    try std.testing.expect(original.retainMatching("/index-a", changed) == null);
    var retained = original.retainMatching("/index-a", descriptor) orelse return error.TestUnexpectedResult;
    defer retained.deinit(alloc);
    try std.testing.expectEqual(original.bytes().ptr, retained.bytes().ptr);
    original.deinit(alloc);
    original_owned = false;
    try std.testing.expectEqualStrings("immutable segment", retained.bytes());
    try std.testing.expect(!retained.isMapped());
    try std.testing.expect(retained.mappedBytes() == null);
}

test "storage.posting shared immutable segments retain namespace-bound payload ownership" {
    try testSharedSegmentOwnership(std.testing.allocator);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, testSharedSegmentOwnership, .{});
}

test "storage.posting retired segment owns deletion storage past provider shutdown" {
    if (builtin.os.tag != .macos and builtin.os.tag != .linux) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer alloc.free(root);
    const path = try checkpointSegmentPathAlloc(alloc, root, 1);
    defer alloc.free(path);
    var native = try lsm_backend.NativeStorage.init(alloc, .threaded);
    var native_owned = true;
    defer if (native_owned) native.deinit();
    try native.storage().writeFileAbsolute(path, "leased payload");
    var payload = RetainedSegment{ .heap = try RetainedSegment.alignedHeapCopy(alloc, "leased payload") };
    var payload_owned = true;
    defer if (payload_owned) payload.deinit(alloc);
    const descriptor = posting_wal.Checkpoint.Segment{ .generation = 1 };
    var segment = try RetainedSegment.share(alloc, payload, root, descriptor, null);
    payload_owned = false;
    var segment_owned = true;
    defer if (segment_owned) segment.deinit(alloc);
    try std.testing.expect(segment.retireMatching(native.storage(), root, descriptor));
    _ = try native.storage().fileSize(path);
    native.deinit();
    native_owned = false;
    try std.testing.expectEqualStrings("leased payload", segment.bytes());
    segment.deinit(alloc);
    segment_owned = false;
    var verifier = try lsm_backend.NativeStorage.init(alloc, .threaded);
    defer verifier.deinit();
    try std.testing.expectError(error.FileNotFound, verifier.storage().fileSize(path));
}

pub const AppendOptions = struct {
    sync: bool = true,
    // Synchronous, non-reentrant dependency of this append. The writer
    // exclusively owns the WAL from admission through commit. No other
    // append can consume the capacity just checked.
    on_admitted: ?struct {
        ctx: *anyopaque,
        run: *const fn (*anyopaque) anyerror!void,
    } = null,
};

pub const ReclaimStats = struct {
    observed_debt: usize = 0,
    removed: usize = 0,
    remaining_debt: usize = 0,
};

pub const CheckpointPolicy = struct {
    min_wal_bytes: u64 = 1 * 1024 * 1024,
    max_wal_bytes: u64 = 64 * 1024 * 1024,
    wal_to_segment_percent: u8 = 50,
};

/// A suffix merge depends on the exact input chain, including the removed
/// segments. WAL rotation and new tail batches do not change this identity.
pub const RetainedPrefix = struct {
    count: u8,
    bytes: u64,
    source_count: u8,
    source: [posting_wal.Checkpoint.max_delta_segments + 1]posting_wal.Checkpoint.Segment,

    pub fn capture(checkpoint: posting_wal.Checkpoint, segments: []const RetainedSegment, namespace: []const u8, count: u8) ?RetainedPrefix {
        if (count == 0 or count >= checkpoint.delta_segment_count or segments.len != checkpoint.segmentCount()) return null;
        var result: RetainedPrefix = .{ .count = count, .bytes = 0, .source_count = checkpoint.delta_segment_count, .source = undefined };
        for (segments, 0..) |segment, i| {
            const identity = checkpoint.segment(i);
            if (!segment.matchesIdentity(namespace, identity)) return null;
            result.source[i] = identity;
            if (i <= count) result.bytes += segment.bytes().len;
        }
        return result;
    }

    fn validate(self: *const RetainedPrefix, current: posting_wal.Checkpoint, mode: Store.PublicationMode) !void {
        if (mode != .compact_deltas or self.count == 0 or self.count >= self.source_count or
            self.source_count != current.delta_segment_count or self.bytes == 0) return error.InvalidStagedPostingSegment;
        for (0..current.segmentCount()) |i| {
            if (!std.meta.eql(current.segment(i), self.source[i])) return error.InvalidStagedPostingSegment;
        }
    }
};

/// Proof produced only after an immutable checkpoint segment has been parsed,
/// checksummed, and durably staged. Publication may trust these content
/// fingerprints because the generation file is immutable and private to the
/// store; it still verifies generation and file size before replacing CURRENT.
pub const StagedCheckpointSegment = struct {
    generation: u64,
    bytes: u64,
    checksum: u32,
    admission_checksum: u32,
    prefix: ?RetainedPrefix = null,
};

// Reader staging immediately consumes a small, freshly published segment.
// Keep this below the smallest native writeback window (16 MiB) so a
// qualifying stream has no earlier drains. Pages remain freely reclaimable.
fn keepSmallPostingOutput(bytes: u64, enabled: bool) bool {
    return enabled and bytes != 0 and bytes <= 8 * 1024 * 1024;
}

test "posting output cache advice is opt-in and bounded by completed size" {
    const cap = 8 * 1024 * 1024;
    try std.testing.expect(!keepSmallPostingOutput(1, false));
    try std.testing.expect(!keepSmallPostingOutput(0, true));
    try std.testing.expect(keepSmallPostingOutput(cap, true));
    try std.testing.expect(!keepSmallPostingOutput(cap + 1, true));
}

/// Crash-safe file-backed checkpoint construction. The temporary sibling is
/// invisible until `finish`, and the finished generation remains an orphan
/// until CURRENT is published. `deinit` aborts any unfinished write.
pub const StagedCheckpointWriter = struct {
    alloc: Allocator,
    storage: lsm_backend.Storage,
    generation: u64,
    path: []u8,
    output_sink: ?lsm_backend.storage_io.AtomicWriteSink,
    sealed: bool = false,
    max_bytes: usize = protected.max_generation_bytes,

    pub fn output(self: *StagedCheckpointWriter) *lsm_backend.storage_io.AtomicWriteSink {
        return &self.output_sink.?;
    }

    pub fn finish(self: *StagedCheckpointWriter, admission_checksum: u32) !StagedCheckpointSegment {
        var sink = self.output_sink orelse return error.CheckpointWriterFinished;
        const bytes: u64 = @intCast(sink.len());
        if (self.sealed and bytes > self.max_bytes) return error.ProtectedPostingGenerationTooLarge;
        const checksum = if (admission_checksum == 0)
            try sink.crc32Prefix(sink.len())
        else
            0;
        // Decide only once the actual encoded size is known. The usual
        // fsync, rename, parent sync and publication fences still apply.
        if (builtin.os.tag == .linux and keepSmallPostingOutput(bytes, @import("dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_KEEP_SMALL_POSTINGS")))
            sink.setCacheIntent(.cached_sequential);
        sink.finish() catch |err| {
            self.output_sink = null;
            return err;
        };
        self.output_sink = null;
        if (try self.storage.fileSize(self.path) != (if (self.sealed) try protected.physicalSize(bytes) else bytes)) return error.MissingPostingSegment;
        return .{
            .generation = self.generation,
            .bytes = bytes,
            .checksum = checksum,
            .admission_checksum = admission_checksum,
        };
    }

    pub fn deinit(self: *StagedCheckpointWriter) void {
        if (self.output_sink) |*sink| sink.abort();
        self.alloc.free(self.path);
        self.* = undefined;
    }
};

pub const RecoveredWal = struct {
    alloc: Allocator,
    bytes: []u8,
    replay: posting_wal.Replay,
    sealed: bool = false,

    /// Replay records borrow from bytes. Shrinking in place preserves those
    /// pointers. If the allocator cannot shrink, rebuild from the same prefix.
    fn retainCommittedPrefix(self: *RecoveredWal) !void {
        const len = self.replay.committed_bytes;
        if (self.sealed) std.crypto.secureZero(u8, self.bytes[len..]);
        if (self.alloc.resize(self.bytes, len)) {
            self.bytes = if (len == 0) &.{} else self.bytes[0..len];
            self.replay.valid_bytes = len;
            return;
        }
        self.replay.deinit();
        self.replay = .{ .alloc = self.alloc };
        const bytes = try self.alloc.dupe(u8, self.bytes[0..len]);
        if (self.sealed) std.crypto.secureZero(u8, self.bytes);
        self.alloc.free(self.bytes);
        self.bytes = bytes;
        self.replay = try posting_wal.Replay.parse(self.alloc, bytes);
    }

    pub fn deinit(self: *RecoveredWal) void {
        self.replay.deinit();
        if (self.sealed) std.crypto.secureZero(u8, self.bytes);
        self.alloc.free(self.bytes);
        self.* = undefined;
    }
};

/// Capture only the new active WAL bytes from a caller-pinned Lite cut.
/// A changed CURRENT requires loading the replacement posting generation.
pub fn readCommittedWalSuffixAtLiteCheckpoint(
    alloc: Allocator,
    file: *@import("lite/native.zig").NativeFile,
    cut: @import("lite/native.zig").CheckpointSlot,
    root_dir: []const u8,
    previous: posting_wal.Checkpoint,
    committed_bytes: u64,
    last_batch: ?u64,
    covered_sequence: u64,
) !?RecoveredWal {
    const current_path = try checkpointCurrentPathAlloc(alloc, root_dir);
    defer alloc.free(current_path);
    const current = (try file.getIndexCatalogRecordLimitedAtCheckpointAlloc(alloc, current_path, max_control_bytes, cut)) orelse return error.MissingPostingCheckpoint;
    defer alloc.free(current);
    const checkpoint = try posting_wal.Checkpoint.decode(current);
    if (!std.mem.eql(u8, &previous.encode(), current)) return null;

    const sealed_bytes = checkpoint.sealedWalBytes();
    if (committed_bytes < @max(sealed_bytes, checkpoint.wal_committed_bytes) or committed_bytes > max_wal_bytes)
        return error.InvalidPostingWalBoundary;
    const offset = committed_bytes - sealed_bytes;
    const path = try checkpointWalPathAlloc(alloc, root_dir, checkpoint.wal_generation);
    defer alloc.free(path);
    const size = (try file.getIndexCatalogRecordSizeAtCheckpoint(path, cut)) orelse
        if (offset == 0) 0 else return error.MissingPostingWal;
    if (size < offset) return error.PostingWalShorterThanCheckpoint;
    if (size > max_wal_bytes - sealed_bytes) return error.PostingWalTooLarge;
    if (offset != 0) {
        const frame_len = posting_wal.Replay.commit_frame_len;
        if (offset < frame_len) return error.InvalidPostingWalBoundary;
        const batch = last_batch orelse return error.InvalidPostingWalBoundary;
        const frame = (try file.getIndexCatalogRecordRangeAtCheckpointAlloc(
            alloc,
            path,
            offset - frame_len,
            frame_len,
            cut,
        )) orelse return error.MissingPostingWal;
        defer alloc.free(frame);
        try posting_wal.Replay.verifyCommitBoundary(frame, batch, covered_sequence);
    }
    const len: usize = @intCast(size - offset);
    const bytes = if (len == 0)
        try alloc.alloc(u8, 0)
    else
        (try file.getIndexCatalogRecordRangeAtCheckpointAlloc(alloc, path, offset, len, cut)) orelse return error.MissingPostingWal;
    errdefer alloc.free(bytes);
    return .{
        .alloc = alloc,
        .bytes = bytes,
        .replay = try posting_wal.Replay.parseCommittedSuffix(alloc, bytes, last_batch, covered_sequence),
    };
}

/// Load a replacement posting generation without consulting the live
/// pathname. The returned immutable bytes belong to the generation.
pub fn openAtLiteCheckpoint(
    alloc: Allocator,
    storage: lsm_backend.Storage,
    file: *@import("lite/native.zig").NativeFile,
    cut: @import("lite/native.zig").CheckpointSlot,
    root_dir: []const u8,
) !OpenedWithSegment {
    const Reader = struct {
        file: *@import("lite/native.zig").NativeFile,
        cut: @import("lite/native.zig").CheckpointSlot,

        fn get(raw: *anyopaque) *@This() {
            return @ptrCast(@alignCast(raw));
        }

        fn read(raw: *anyopaque, a: Allocator, path: []const u8, max: usize) anyerror![]u8 {
            const self = get(raw);
            return (try self.file.getIndexCatalogRecordLimitedAtCheckpointAlloc(a, path, max, self.cut)) orelse error.FileNotFound;
        }

        fn readRange(raw: *anyopaque, a: Allocator, path: []const u8, offset: u64, len: usize) anyerror![]u8 {
            const self = get(raw);
            return (try self.file.getIndexCatalogRecordRangeAtCheckpointAlloc(a, path, offset, len, self.cut)) orelse error.FileNotFound;
        }

        fn size(raw: *anyopaque, path: []const u8) anyerror!u64 {
            const self = get(raw);
            return (try self.file.getIndexCatalogRecordSizeAtCheckpoint(path, self.cut)) orelse error.FileNotFound;
        }

        fn rejectPath(_: *anyopaque, _: []const u8) anyerror!void {
            return error.ReadOnly;
        }

        fn rejectPaths(_: *anyopaque, _: []const u8, _: []const u8) anyerror!void {
            return error.ReadOnly;
        }

        fn now(_: *anyopaque) u64 {
            return 0;
        }

        const vtable: lsm_backend.Storage.VTable = .{
            .read_file_alloc = read,
            .read_file_range_alloc = readRange,
            .file_size = size,
            .create_dir_path = rejectPath,
            .write_file_absolute = rejectPaths,
            .rename_absolute = rejectPaths,
            .delete_file_absolute = rejectPath,
            .delete_tree = rejectPath,
            .now_ns = now,
        };
    };
    var reader: Reader = .{ .file = file, .cut = cut };
    var opened = try Store.openReadOnlyWithSegmentAlloc(alloc, .{ .ptr = &reader, .vtable = &Reader.vtable }, root_dir);
    // The loader used the stack capability synchronously and owns its bytes.
    opened.store.storage = storage;
    return opened;
}

test "Lite posting suffix reads its pinned catalog and detects checkpoint replacement" {
    const native = @import("lite/native.zig");
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/posting-suffix.aflite", .{tmp.sub_path});
    defer alloc.free(path);
    var file = try native.NativeFile.createWithIo(alloc, std.testing.io, path, .{});
    defer file.close();

    const root_dir = "/dense/posting-segments";
    var checkpoint: posting_wal.Checkpoint = .{
        .segment_generation = 1,
        .segment_checksum = 42,
        .wal_generation = 1,
        .wal_committed_bytes = 0,
        .covered_source_sequence = 5,
    };
    const current_path = try checkpointCurrentPathAlloc(alloc, root_dir);
    defer alloc.free(current_path);
    const wal_path = try checkpointWalPathAlloc(alloc, root_dir, 1);
    defer alloc.free(wal_path);
    var writer = posting_wal.Writer.init(alloc);
    defer writer.deinit();
    try writer.append(.mutation, 1, 8, 6, "old");
    try writer.commit(1, 6);
    const boundary = writer.bytes().len;
    try writer.append(.mutation, 2, 8, 7, "new");
    try writer.commit(2, 7);
    try file.putIndexCatalogRecord(current_path, &checkpoint.encode());
    try file.putIndexCatalogRecord(wal_path, writer.bytes());

    var suffix = (try readCommittedWalSuffixAtLiteCheckpoint(alloc, &file, file.activeCheckpoint(), root_dir, checkpoint, boundary, 1, 6)).?;
    defer suffix.deinit();
    try std.testing.expectEqual(writer.bytes().len - boundary, suffix.bytes.len);
    try std.testing.expectEqual(@as(usize, 1), suffix.replay.records.items.len);
    try std.testing.expectEqualStrings("new", suffix.replay.records.items[0].payload);

    try std.testing.expectError(error.InvalidPostingWalCommit, readCommittedWalSuffixAtLiteCheckpoint(
        alloc,
        &file,
        file.activeCheckpoint(),
        root_dir,
        checkpoint,
        boundary,
        2,
        6,
    ));

    const previous = checkpoint;
    checkpoint.segment_generation = 2;
    try file.putIndexCatalogRecord(current_path, &checkpoint.encode());
    try std.testing.expect((try readCommittedWalSuffixAtLiteCheckpoint(alloc, &file, file.activeCheckpoint(), root_dir, previous, boundary, 1, 6)) == null);
}

fn replayHasStateRecords(replay: *const posting_wal.Replay) bool {
    for (replay.records.items) |record| {
        if (record.kind != .coverage) return true;
    }
    return false;
}

pub const Store = struct {
    base_retained_bytes: u64 = 0,
    generation_retained_bytes: u64 = 0,
    protection: ?protected.Protection = null,
    wal_protection: ?lsm_backend.WalProtection = null,
    read_only: bool = false,
    backup_seal_allowed: bool = false,
    alloc: Allocator,
    storage: lsm_backend.Storage,
    root_dir: []u8,
    checkpoint: ?posting_wal.Checkpoint,
    wal_generation: u64,
    wal_committed_bytes: u64,
    wal_has_state_records: bool,
    last_committed_batch: ?u64,
    covered_source_sequence: u64,
    segment_bytes: u64,
    poisoned: bool,
    // Volatile admission estimate only. Reopening starts without a sample.
    last_state_batch_bytes: u64 = 0,
    idle_observed_bytes: u64 = 0,
    idle_wal_owner: bool = false,
    // Exercise the actual pre-append rejection and retry without forging
    // committed offsets or allocating a format-sized WAL in each test.
    test_wal_capacity: if (builtin.is_test) u64 else void = if (builtin.is_test) max_wal_bytes else {},

    fn walCapacity(self: *const Store) u64 {
        return if (builtin.is_test) @min(self.test_wal_capacity, max_wal_bytes) else max_wal_bytes;
    }

    pub fn replayNeedsHeadroom(self: *const Store) bool {
        // Leave room for two similar windows, capped at an eighth of the
        // format limit so a single bulk write cannot throttle a fresh tail.
        const capacity = self.walCapacity();
        const reserve = @min(self.last_state_batch_bytes *| 2, capacity / 8);
        return reserve > capacity -| self.wal_committed_bytes;
    }

    pub fn open(alloc: Allocator, storage: lsm_backend.Storage, root_dir: []const u8) !Store {
        return try openInternal(alloc, storage, root_dir, null, .writer, null);
    }
    pub fn openReadOnly(alloc: Allocator, storage: lsm_backend.Storage, root_dir: []const u8) !Store {
        return try openInternal(alloc, storage, root_dir, null, .read_only, null);
    }

    /// Opens and validates the store while retaining the already-read segment
    /// bytes for a read-serving caller. The caller owns both returned fields.
    /// This avoids reading and checksumming a large immutable segment twice on
    /// process startup.
    pub fn openWithSegmentAlloc(alloc: Allocator, storage: lsm_backend.Storage, root_dir: []const u8) !OpenedWithSegment {
        return openRetainingSegments(alloc, storage, root_dir, .read_serving, null);
    }

    pub fn openReadOnlyWithSegmentAlloc(alloc: Allocator, storage: lsm_backend.Storage, root_dir: []const u8) !OpenedWithSegment {
        return openRetainingSegments(alloc, storage, root_dir, .read_only, null);
    }

    /// Fence the recovered WAL before its coverage can drive source replay.
    /// Read-only activation may sync a complete WAL but cannot repair a tail.
    pub fn openAuthoritativeWithSegmentAlloc(alloc: Allocator, storage: lsm_backend.Storage, root_dir: []const u8, read_only: bool) !OpenedWithSegment {
        return openRetainingSegments(alloc, storage, root_dir, if (read_only) .authoritative_read_only else .writer, null);
    }

    const OpenMode = enum { writer, read_serving, read_only, authoritative_read_only };

    pub fn openScoped(alloc: Allocator, storage: lsm_backend.Storage, root_dir: []const u8, read_only: bool, scope: ?DirectoryScope) !Store {
        return openInternal(alloc, storage, root_dir, null, if (read_only) .read_only else .writer, scope);
    }

    /// A cold capture authenticates and fences the existing prefix without
    /// creating files, repairing tails or advancing CURRENT. The mounted
    /// owner may delegate only rotation while holding its writer lane.
    pub fn openScopedForBackup(alloc: Allocator, storage: lsm_backend.Storage, root_dir: []const u8, scope: ?DirectoryScope, allow_seal: bool) !Store {
        var store = try openInternal(alloc, storage, root_dir, null, .authoritative_read_only, scope);
        store.backup_seal_allowed = allow_seal;
        return store;
    }

    pub fn openScopedWithSegments(alloc: Allocator, storage: lsm_backend.Storage, root_dir: []const u8, read_only: bool, authoritative: bool, scope: ?DirectoryScope) !OpenedWithSegment {
        const mode: OpenMode = if (authoritative) (if (read_only) .authoritative_read_only else .writer) else (if (read_only) .read_only else .read_serving);
        return openRetainingSegments(alloc, storage, root_dir, mode, scope);
    }

    fn openRetainingSegments(alloc: Allocator, storage: lsm_backend.Storage, root_dir: []const u8, mode: OpenMode, scope: ?DirectoryScope) !OpenedWithSegment {
        var retained: ?RetainedOpen = null;
        var store = try openInternal(alloc, storage, root_dir, &retained, mode, scope);
        errdefer store.deinit();
        const snapshot = retained orelse return error.MissingPostingCheckpoint;
        return .{ .store = store, .segments = snapshot.segments, .wal = snapshot.wal };
    }

    const RetainedOpen = struct {
        segments: []RetainedSegment,
        wal: RecoveredWal,
    };

    fn openInternal(
        alloc: Allocator,
        storage: lsm_backend.Storage,
        root_dir: []const u8,
        retained_open: ?*?RetainedOpen,
        mode: OpenMode,
        scope: ?DirectoryScope,
    ) !Store {
        if (scope) |key| try key.parent.requireIndexMetadata();
        if (scope != null and !storage.supportsHostPathGenerationPublication()) return error.Unsupported;
        const read_only = mode == .read_only or mode == .authoritative_read_only;
        const owned_root = try alloc.dupe(u8, root_dir);
        if (!read_only) storage.createDirPath(owned_root) catch |err| {
            alloc.free(owned_root);
            return err;
        };

        var store: Store = .{
            .read_only = read_only,
            .idle_wal_owner = mode == .writer,
            .protection = if (scope) |key| key.derive() else null,
            .wal_protection = if (scope) |key| key.walOwner() else null,
            .alloc = alloc,
            .storage = storage,
            .root_dir = owned_root,
            .checkpoint = null,
            .wal_generation = 1,
            .wal_committed_bytes = 0,
            .wal_has_state_records = false,
            .last_committed_batch = null,
            .covered_source_sequence = 0,
            .segment_bytes = 0,
            .poisoned = false,
        };
        errdefer store.deinit();

        const current_path = try store.currentPathAlloc();
        defer alloc.free(current_path);
        // std.Io's limited read treats reaching the limit as StreamTooLong;
        // reserve one byte beyond the accepted payload so an exactly sized
        // file can reach EOF and still be admitted by the codec below.
        const current = storage.readFileAlloc(alloc, current_path, max_control_bytes + 1 + @as(usize, if (store.wal_protection != null) frames.manifest_overhead else 0)) catch |err| switch (err) {
            error.FileNotFound => {
                if (read_only) return err;
                if (store.wal_protection != null and
                    try generation_publication.needsRecoveryWithoutCurrent(alloc, storage, store.root_dir, parseWalGeneration, authority_name))
                {
                    return error.MissingPostingCheckpoint;
                }
                try store.replaceWal(&.{});
                return store;
            },
            else => return err,
        };
        defer {
            if (store.wal_protection != null) std.crypto.secureZero(u8, current);
            alloc.free(current);
        }
        const plain = if (store.wal_protection) |*owner| stored: {
            var key = frames.postingControlScope(owner);
            defer key.deinit();
            break :stored try frames.openControl(&key, current, frames.posting_manifest_magic);
        } else current;
        const checkpoint = try posting_wal.Checkpoint.decode(plain);
        store.checkpoint = checkpoint;
        store.wal_generation = checkpoint.wal_generation;
        store.covered_source_sequence = checkpoint.covered_source_sequence;

        const retained = try alloc.alloc(RetainedSegment, checkpoint.segmentCount());
        var retained_count: usize = 0;
        errdefer {
            for (retained[0..retained_count]) |*segment| segment.deinit(alloc);
            alloc.free(retained);
        }
        for (0..checkpoint.segmentCount()) |index| {
            retained[index] = try store.readSegmentLimit(checkpoint.segment(index), protected.max_generation_bytes -| store.generation_retained_bytes, index == 0);
            retained_count += 1;
            store.segment_bytes = std.math.add(u64, store.segment_bytes, retained[index].len()) catch
                return error.PostingSegmentTooLarge;
            if (store.protection != null) {
                const charged = retained[index].retainedBytes();
                if (index == 0) store.base_retained_bytes = charged;
                store.generation_retained_bytes += charged;
            }
        }
        var recovered = try store.recoverWal();
        var recovered_owned = true;
        defer if (recovered_owned) recovered.deinit();
        if (recovered.replay.committed_bytes < checkpoint.wal_committed_bytes) {
            return error.PostingWalShorterThanCheckpoint;
        }
        for (recovered.replay.records.items) |record| {
            if (record.source_sequence < checkpoint.covered_source_sequence) {
                return error.PostingWalOverlapsCheckpoint;
            }
        }

        // Never append after an incomplete or uncommitted tail: later frames
        // would remain permanently hidden behind the first ignored bytes.
        if (recovered.bytes.len != recovered.replay.committed_bytes) {
            if (read_only) return error.PostingWalUncommittedTail;
            try store.replaceWal(recovered.bytes[0..recovered.replay.committed_bytes]);
            if (retained_open != null) try recovered.retainCommittedPrefix();
        } else if ((mode == .writer or mode == .authoritative_read_only) and
            recovered.replay.committed_bytes > checkpoint.sealedWalBytes())
        {
            // A complete commit frame may still be in the page cache after
            // an append's failed fsync. Establish durability before making
            // recovered coverage available to acknowledge or advance it.
            const wal_path = try store.walPathAlloc(store.wal_generation);
            defer alloc.free(wal_path);
            try storage.syncFileContentsAbsolute(wal_path);
        }
        // CURRENT can name the active generation before the first append.
        // Only writer recovery has both validated the commit records and
        // fenced the WAL (or atomically replaced an incomplete tail).
        // Keep the segment floor and the sealed extents unchanged.
        if (mode == .writer and store.wal_protection != null and
            recovered.replay.committed_bytes > checkpoint.wal_committed_bytes)
        {
            var durable = checkpoint;
            durable.wal_committed_bytes = recovered.replay.committed_bytes;
            try store.publishCurrent(current_path, &durable.encode());
            store.checkpoint = durable;
        }
        store.wal_committed_bytes = recovered.replay.committed_bytes;
        store.wal_has_state_records = replayHasStateRecords(&recovered.replay);
        store.last_committed_batch = recovered.replay.last_committed_batch;
        store.covered_source_sequence = @max(
            checkpoint.covered_source_sequence,
            recovered.replay.covered_source_sequence,
        );
        if (retained_open) |out| {
            out.* = .{ .segments = retained, .wal = recovered };
            recovered_owned = false;
            retained_count = 0;
        } else {
            for (retained) |*segment| segment.deinit(alloc);
            alloc.free(retained);
            retained_count = 0;
        }
        return store;
    }

    pub fn deinit(self: *Store) void {
        if (self.protection) |*scope| scope.deinit();
        if (self.wal_protection) |*scope| scope.deinit();
        self.alloc.free(self.root_dir);
        self.* = undefined;
    }

    pub fn latestSegmentGeneration(self: *const Store) ?u64 {
        return if (self.checkpoint) |checkpoint| checkpoint.latestSegmentGeneration() else null;
    }

    /// Opens the complete base through a maintenance-private descriptor. It
    /// deliberately does not reuse the foreground mmap/FD cache: long-running
    /// flattening can then stream cold payloads without making query residency
    /// proportional to the corpus. The returned reader pins its own storage
    /// descriptor and remains valid across CURRENT publication.
    pub fn beginBaseColdSequentialRead(self: *const Store, allocator: Allocator) !lsm_backend.storage_io.ColdSequentialReader {
        const checkpoint = self.checkpoint orelse return error.MissingPostingCheckpoint;
        const path = try self.segmentPathAlloc(checkpoint.segment_generation);
        defer self.alloc.free(path);
        return try self.storage.beginColdSequentialRead(allocator, path);
    }

    pub fn deltaSegmentCount(self: *const Store) usize {
        return if (self.checkpoint) |checkpoint| checkpoint.delta_segment_count else 0;
    }

    /// Rotate only at a committed batch boundary. CURRENT first makes the
    /// immutable extent recoverable together with the new append target;
    /// checkpoint preparation can subsequently drop covered extents by name.
    /// The caller owns the writer lane. An ambiguous CURRENT write poisons it.
    pub fn encodeCheckpoint(self: *const Store, alloc: Allocator, checkpoint: posting_wal.Checkpoint) ![]u8 {
        const plain = checkpoint.encode();
        if (self.wal_protection) |*scope| {
            var key = frames.postingControlScope(scope);
            defer key.deinit();
            return frames.sealControl(alloc, &key, &plain, frames.posting_manifest_magic);
        }
        return alloc.dupe(u8, &plain);
    }

    fn publishCurrent(self: *Store, path: []const u8, plain: []const u8) !void {
        if (self.wal_protection) |*scope| {
            var key = frames.postingControlScope(scope);
            defer key.deinit();
            const encoded = try frames.sealControl(self.alloc, &key, plain, frames.posting_manifest_magic);
            defer self.alloc.free(encoded);
            return generation_publication.publishControlFile(self.alloc, self.storage, path, encoded);
        }
        return generation_publication.publishControlFile(self.alloc, self.storage, path, plain);
    }

    pub fn activeWireBytes(self: *const Store, committed: u64) !u64 {
        const owner = if (self.wal_protection) |*scope| scope else return committed;
        const path = try self.walPathAlloc(self.wal_generation);
        defer self.alloc.free(path);
        const result = try frames.readScoped(self.alloc, owner, path, self.wal_generation, .{ .prefix = @intCast(committed) }, false, frame_magic);
        defer self.alloc.free(result.bytes);
        return result.wire_bytes;
    }

    fn writeWal(self: *Store, path: []const u8, generation: u64, contents: []const u8) !void {
        if (self.wal_protection) |*scope| return frames.replaceScoped(self.alloc, self.storage, path, scope, generation, contents, frame_magic, posting_wal.committedTransactionLen);
        return atomicReplace(self.alloc, self.storage, path, contents);
    }

    fn readWal(self: *const Store, path: []const u8, generation: u64, mode: frames.ReadMode) ![]u8 {
        if (self.wal_protection) |*scope| return (try frames.readScoped(self.alloc, scope, path, generation, mode, true, frame_magic)).bytes;
        const limit = switch (mode) {
            inline else => |n| n,
        };
        return self.storage.readFileAlloc(self.alloc, path, limit + 1);
    }

    fn freeWal(self: *const Store, bytes: []u8) void {
        if (self.wal_protection != null) std.crypto.secureZero(u8, bytes);
        self.alloc.free(bytes);
    }

    fn idleWalTip(self: *const Store) ?frames.IdleWal.Tip {
        const base = self.checkpoint orelse return null;
        if (!self.idle_wal_owner or self.read_only or self.poisoned or self.wal_protection == null or
            self.wal_generation != base.wal_generation or self.wal_committed_bytes <= base.wal_committed_bytes) return null;
        return .{
            .base = base.latestSegmentGeneration(),
            .generation = self.wal_generation,
            .published = base.wal_committed_bytes,
            .committed = self.wal_committed_bytes,
            .sealed = base.sealedWalBytes(),
            .covered = self.covered_source_sequence,
            .last_batch = self.last_committed_batch orelse return null,
        };
    }

    /// One unchanged interval avoids scanning, syncing or rewriting CURRENT
    /// for an index that is still receiving coverage or mutation batches.
    pub fn captureIdleWal(self: *Store) !?frames.IdleWal {
        return self.captureWalBoundary(.idle);
    }

    pub const WalBoundary = enum { idle, hidden_restore, drained };

    /// A private restore or drained writer can omit the idle interval.
    /// Both must authenticate and fence the exact active writer extent.
    pub fn captureWalBoundary(self: *Store, boundary: WalBoundary) !?frames.IdleWal {
        if (boundary == .hidden_restore and self.poisoned) return error.PostingStoreRequiresReopen;
        const tip = self.idleWalTip() orelse {
            if (boundary == .hidden_restore and self.wal_protection != null) {
                const floor = if (self.checkpoint) |base| base.wal_committed_bytes else 0;
                if (self.wal_committed_bytes > floor) return error.InvalidPostingWalBoundary;
            }
            return null;
        };
        if (tip.committed > max_wal_bytes) return error.PostingWalTooLarge;
        if (boundary == .idle and self.idle_observed_bytes != tip.committed) {
            self.idle_observed_bytes = tip.committed;
            return null;
        }
        return .{
            .alloc = self.alloc,
            .path = try self.walPathAlloc(tip.generation),
            .scope = self.wal_protection.?,
            .tip = tip,
        };
    }

    pub fn publishIdleWal(self: *Store, pending: *const frames.IdleWal, verification: anyerror!void) !bool {
        const tip = self.idleWalTip() orelse return false;
        const path = try self.walPathAlloc(tip.generation);
        defer self.alloc.free(path);
        if (!pending.matches(tip, path, &self.wal_protection.?)) return false;
        try verification;
        var durable = self.checkpoint.?;
        durable.wal_committed_bytes = tip.committed;
        const current = try self.currentPathAlloc();
        defer self.alloc.free(current);
        const control = try self.storage.readFileAlloc(self.alloc, current, max_control_bytes + frames.manifest_overhead + 1);
        defer self.freeWal(control);
        var key = frames.postingControlScope(&self.wal_protection.?);
        defer key.deinit();
        const plain = try frames.openControl(&key, control, frames.posting_manifest_magic);
        if (!std.mem.eql(u8, plain, &self.checkpoint.?.encode())) return error.InvalidPostingWalBoundary;
        try pending.fence(self.storage);
        self.publishCurrent(current, &durable.encode()) catch |err| {
            self.poisoned = err == error.GenerationPublicationDurabilityUncertain;
            return err;
        };
        self.checkpoint = durable;
        return true;
    }

    pub fn sealWalForCheckpoint(self: *Store) !bool {
        return self.sealWalForCheckpointMeasured(null);
    }

    pub const SealTimings = struct {
        sync_ns: u64 = 0,
        next_ns: u64 = 0,
        current_ns: u64 = 0,
    };

    pub fn sealWalForBackup(self: *Store) !bool {
        if (self.read_only and !self.backup_seal_allowed) return false;
        return self.sealCommittedWal(null);
    }

    pub fn sealWalForCheckpointMeasured(self: *Store, timings: ?*SealTimings) !bool {
        if (timings) |t| t.* = .{};
        if (self.read_only) return error.ReadOnly;
        return self.sealCommittedWal(timings);
    }

    fn sealCommittedWal(self: *Store, timings: ?*SealTimings) !bool {
        const clock = @import("antfly_platform").time;
        if (self.poisoned) return error.PostingStoreRequiresReopen;
        var checkpoint = self.checkpoint orelse return error.MissingPostingCheckpoint;
        const sealed_bytes = checkpoint.sealedWalBytes();
        if (self.wal_committed_bytes == sealed_bytes) return false;
        if (checkpoint.sealed_wal_count == posting_wal.Checkpoint.max_sealed_wals) return false;
        const next_generation = std.math.add(u64, self.wal_generation, 1) catch return error.PostingWalGenerationOverflow;
        const old_path = try self.walPathAlloc(self.wal_generation);
        defer self.alloc.free(old_path);
        const next_path = try self.walPathAlloc(next_generation);
        defer self.alloc.free(next_path);
        const current_path = try self.currentPathAlloc();
        defer self.alloc.free(current_path);
        if (self.wal_protection != null and try self.activeWireBytes(self.wal_committed_bytes - sealed_bytes) != try self.storage.fileSize(old_path))
            return error.InvalidPostingWalBoundary;
        const syncing = if (timings != null) clock.monotonicNs() else 0;
        try self.storage.syncFileContentsAbsolute(old_path);
        const synced = if (timings != null) clock.monotonicNs() else 0;
        if (timings) |t| t.sync_ns = synced -| syncing;
        try self.writeWal(next_path, next_generation, &.{});
        if (timings) |t| t.next_ns = clock.monotonicNs() -| synced;
        checkpoint.sealed_wals[checkpoint.sealed_wal_count] = .{
            .generation = self.wal_generation,
            .committed_bytes = self.wal_committed_bytes - sealed_bytes,
            .covered_source_sequence = self.covered_source_sequence,
            .last_batch = self.last_committed_batch orelse return error.InvalidPostingWalBoundary,
        };
        checkpoint.sealed_wal_count += 1;
        checkpoint.wal_generation = next_generation;
        checkpoint.wal_committed_bytes = self.wal_committed_bytes;
        const encoded = checkpoint.encode();
        const publishing = if (timings != null) clock.monotonicNs() else 0;
        self.publishCurrent(current_path, &encoded) catch |err| {
            self.poisoned = true;
            return err;
        };
        if (timings) |t| t.current_ns = clock.monotonicNs() -| publishing;
        self.checkpoint = checkpoint;
        self.wal_generation = next_generation;
        self.idle_observed_bytes = 0;
        return true;
    }

    pub fn markAuthoritative(self: *Store) !void {
        if (self.read_only) return error.ReadOnly;
        if (self.poisoned) return error.PostingStoreRequiresReopen;
        const path = try std.fs.path.join(self.alloc, &.{ self.root_dir, authority_name });
        defer self.alloc.free(path);
        const receipt = authorityForOwner(if (self.wal_protection) |*scope| scope else null);
        generation_publication.publishControlFile(self.alloc, self.storage, path, receipt.bytes()) catch |err| {
            self.poisoned = true;
            return err;
        };
    }

    pub fn appendBatch(self: *Store, batch_id: u64, records: []const BatchRecord, covered_source_sequence: u64) !void {
        return try self.appendBatchWithOptions(batch_id, records, covered_source_sequence, .{});
    }

    /// Returns the next monotonically ordered derived batch id in the current
    /// WAL generation. Batch order is deliberately independent from source
    /// sequence order: maintenance may commit multiple posting mutations at
    /// the same authoritative source sequence.
    pub fn nextBatchId(self: *const Store) !u64 {
        return std.math.add(u64, self.last_committed_batch orelse 0, 1) catch
            error.PostingWalBatchOverflow;
    }

    pub fn appendBatchWithOptions(
        self: *Store,
        batch_id: u64,
        records: []const BatchRecord,
        covered_source_sequence: u64,
        options: AppendOptions,
    ) !void {
        if (self.read_only) return error.ReadOnly;
        const trace = @import("dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_CAPTURE_STAGES");
        const started = if (trace) @import("antfly_platform").time.monotonicNs() else 0;
        if (self.poisoned) return error.PostingStoreRequiresReopen;
        if (self.checkpoint == null) return error.MissingPostingCheckpoint;
        const encoded = try posting_wal.encodeBatchAlloc(
            self.alloc,
            self.last_committed_batch,
            self.covered_source_sequence,
            batch_id,
            records,
            covered_source_sequence,
            self.walCapacity() -| self.wal_committed_bytes,
        );
        defer self.freeWal(encoded);
        const next_committed_bytes = self.wal_committed_bytes + encoded.len;

        const wal_path = try self.walPathAlloc(self.wal_generation);
        defer self.alloc.free(wal_path);
        const encoded_at = if (trace) @import("antfly_platform").time.monotonicNs() else 0;
        if (options.on_admitted) |action| try action.run(action.ctx);
        const admitted_at = if (trace and options.on_admitted != null) @import("antfly_platform").time.monotonicNs() else encoded_at;
        var may_have_appended: bool = undefined;
        const written = if (self.wal_protection) |*scope|
            frames.appendScoped(self.alloc, self.storage, wal_path, scope, self.wal_generation, self.wal_committed_bytes - self.checkpoint.?.sealedWalBytes(), encoded, options.sync, &may_have_appended, frame_magic)
        else
            self.storage.appendFileAbsoluteChecked(self.alloc, wal_path, encoded, options.sync, &may_have_appended);
        written catch |err| {
            // An uncertain append must be reconciled against the durable WAL.
            self.poisoned = may_have_appended;
            return err;
        };
        self.wal_committed_bytes = next_committed_bytes;
        for (records) |record| {
            if (record.kind != .coverage) {
                self.wal_has_state_records = true;
                self.last_state_batch_bytes = encoded.len;
                break;
            }
        }
        self.last_committed_batch = batch_id;
        self.covered_source_sequence = covered_source_sequence;
        if (trace) std.log.info("dense WAL stages batch={} sequence={} records={} bytes={} encode_ns={} append_sync_ns={} sync={}", .{
            batch_id,              covered_source_sequence,                                      records.len,  encoded.len,
            encoded_at -| started, @import("antfly_platform").time.monotonicNs() -| admitted_at, options.sync,
        });
    }

    pub fn appendCoverage(self: *Store, batch_id: u64, covered_source_sequence: u64, options: AppendOptions) !void {
        if (self.read_only) return error.ReadOnly;
        if (self.poisoned) return error.PostingStoreRequiresReopen;
        if (self.checkpoint == null) return error.MissingPostingCheckpoint;
        if (covered_source_sequence < self.covered_source_sequence) return error.PostingWalOverlapsCheckpoint;
        // Coverage is a watermark, not a transaction identity. Re-emitting the
        // current watermark after a long-running checkpoint only creates a
        // non-empty WAL tail and can provoke an otherwise identical full
        // rewrite at the next readiness fence.
        if (covered_source_sequence == self.covered_source_sequence) {
            // An equal watermark may have come from an earlier unsynced append.
            // Preserve the caller-visible durability meaning of `sync=true`
            // without manufacturing another logical WAL transaction.
            if (options.sync and self.wal_committed_bytes != 0) {
                const wal_path = try self.walPathAlloc(self.wal_generation);
                defer self.alloc.free(wal_path);
                self.storage.syncFileContentsAbsolute(wal_path) catch |err| {
                    // As with append+fsync, the durability outcome can be
                    // ambiguous. Reopen before permitting another write.
                    self.poisoned = true;
                    return err;
                };
            }
            return;
        }
        return try self.appendBatchWithOptions(batch_id, &.{.{
            .kind = .coverage,
            .posting_id = 0,
            .source_sequence = covered_source_sequence,
            .payload = &.{},
        }}, covered_source_sequence, options);
    }

    pub fn shouldCheckpoint(self: *const Store, policy: CheckpointPolicy) bool {
        if (self.checkpoint == null or self.wal_committed_bytes == 0) return false;
        const proportional = std.math.mul(u64, self.segment_bytes, policy.wal_to_segment_percent) catch
            std.math.maxInt(u64);
        const ratio_threshold = proportional / 100;
        const threshold = @min(policy.max_wal_bytes, @max(policy.min_wal_bytes, ratio_threshold));
        return self.wal_committed_bytes >= threshold;
    }

    pub fn publishCheckpoint(
        self: *Store,
        segment_generation: u64,
        covered_source_sequence: u64,
        segment_bytes: []const u8,
    ) !void {
        return try self.publishCheckpointInternal(
            segment_generation,
            covered_source_sequence,
            segment_bytes,
            null,
            null,
        );
    }

    /// Durably writes an unreferenced immutable segment. Until a later CURRENT
    /// publication names it, a crash leaves only a harmless orphan. This lets
    /// checkpoint construction and its large file write run off the foreground
    /// replay path.
    pub fn stageCheckpointSegment(
        self: *Store,
        segment_generation: u64,
        segment_bytes: []const u8,
    ) !StagedCheckpointSegment {
        if (self.read_only) return error.ReadOnly;
        if (self.poisoned) return error.PostingStoreRequiresReopen;
        if (self.checkpoint) |current| {
            if (segment_generation <= current.latestSegmentGeneration()) return error.OutOfOrderPostingSegmentGeneration;
        }
        const reader = try posting_segment.Reader.init(segment_bytes);
        const admission_checksum = reader.admissionChecksum();
        const receipt: StagedCheckpointSegment = .{
            .generation = segment_generation,
            .bytes = @intCast(segment_bytes.len),
            // New generations use the eagerly verified index/footer checksum
            // plus each entry's lazy payload checksum. A second full-file CRC
            // would fault every payload page and duplicate that integrity
            // coverage on every checkpoint.
            // Zero means "not present" in older checkpoint formats. Preserve
            // an unambiguous fallback if the index CRC happens to be zero.
            .checksum = if (admission_checksum == 0) @import("antfly_hash").Crc32.hash(segment_bytes) else 0,
            .admission_checksum = admission_checksum,
        };
        const segment_path = try self.segmentPathAlloc(segment_generation);
        defer self.alloc.free(segment_path);
        try self.writeSegment(segment_path, segment_generation, segment_bytes);
        return receipt;
    }

    fn writeSegment(self: *Store, path: []const u8, generation: u64, bytes: []const u8) !void {
        if (self.protection) |*scope| return protected.publish(self.alloc, self.storage, path, scope, generation, bytes, max_segment_bytes);
        return generation_publication.replaceColdImmutable(self.alloc, self.storage, path, bytes);
    }

    /// Begins a bounded-memory immutable segment build. Production native
    /// storage writes directly to a temporary file; compatibility backends may
    /// use their buffered atomic sink without changing publication semantics.
    pub fn beginStagedCheckpointSegment(
        self: *Store,
        segment_generation: u64,
    ) !StagedCheckpointWriter {
        if (self.read_only) return error.ReadOnly;
        if (self.poisoned) return error.PostingStoreRequiresReopen;
        if (self.checkpoint) |current| {
            if (segment_generation <= current.latestSegmentGeneration()) return error.OutOfOrderPostingSegmentGeneration;
        }
        const path = try self.segmentPathAlloc(segment_generation);
        errdefer self.alloc.free(path);
        var output_sink = if (self.protection) |*scope| try protected.begin(self.alloc, self.alloc, self.storage, path, scope, segment_generation) else try self.storage.beginAtomicWrite(self.alloc, path);
        // Only the unpublished posting stream participates. WAL and verified
        // vector builders retain their own durability and readback policies.
        const small = @import("builtin").os.tag == .linux and
            @import("dense_perf_experiments.zig").enabled("ANTFLY_EXPERIMENT_SMALL_POSTING_WRITEBACK");
        output_sink.setCacheIntent(if (small) .cold_sequential_small else .cold_sequential);
        return .{
            .alloc = self.alloc,
            .storage = self.storage,
            .generation = segment_generation,
            .path = path,
            .output_sink = output_sink,
            .sealed = self.protection != null,
            .max_bytes = max_segment_bytes,
        };
    }

    /// Publishes a segment materialized from the committed WAL prefix ending
    /// at `flattened_wal_bytes`, and carries every subsequently committed
    /// batch into the next WAL generation. The byte boundary is intentional:
    /// maintenance may commit more than one ordered batch at the same source
    /// sequence, so filtering the tail by sequence could silently lose work.
    pub fn publishCheckpointPreservingWalTail(
        self: *Store,
        segment_generation: u64,
        covered_source_sequence: u64,
        segment_bytes: []const u8,
        flattened_wal_bytes: u64,
    ) !void {
        return try self.publishCheckpointInternal(
            segment_generation,
            covered_source_sequence,
            segment_bytes,
            flattened_wal_bytes,
            null,
        );
    }

    /// Publishes a segment already made durable by `stageCheckpointSegment`
    /// while carrying forward the committed WAL suffix.
    pub fn publishStagedCheckpointPreservingWalTail(
        self: *Store,
        segment_generation: u64,
        covered_source_sequence: u64,
        segment_bytes: []const u8,
        flattened_wal_bytes: u64,
        staged: StagedCheckpointSegment,
    ) !void {
        return try self.publishCheckpointInternal(
            segment_generation,
            covered_source_sequence,
            segment_bytes,
            flattened_wal_bytes,
            staged,
        );
    }

    /// Publishes an already validated streaming checkpoint without retaining
    /// its complete contents in heap merely to repeat the staged receipt.
    pub fn publishStagedCheckpointReceiptPreservingWalTail(
        self: *Store,
        segment_generation: u64,
        covered_source_sequence: u64,
        flattened_wal_bytes: u64,
        staged: StagedCheckpointSegment,
    ) !void {
        return try self.publishCheckpointInternal(
            segment_generation,
            covered_source_sequence,
            null,
            flattened_wal_bytes,
            staged,
        );
    }

    /// Publishes a small immutable replacement delta over the current base
    /// generation. CURRENT names the complete ordered chain atomically; the
    /// old base and deltas remain live and mmap-safe until a later full
    /// checkpoint compacts the chain.
    pub fn publishStagedDeltaPreservingWalTail(
        self: *Store,
        segment_generation: u64,
        covered_source_sequence: u64,
        segment_bytes: []const u8,
        flattened_wal_bytes: u64,
        staged: StagedCheckpointSegment,
    ) !void {
        return try self.publishCheckpointInternalMode(
            segment_generation,
            covered_source_sequence,
            segment_bytes,
            flattened_wal_bytes,
            staged,
            .delta,
        );
    }

    /// Streaming deltas carry the same durable receipt as full checkpoints;
    /// publication must not require a second, corpus-sized heap copy.
    pub fn publishStagedDeltaReceiptPreservingWalTail(
        self: *Store,
        segment_generation: u64,
        covered_source_sequence: u64,
        flattened_wal_bytes: u64,
        staged: StagedCheckpointSegment,
    ) !void {
        return try self.publishCheckpointInternalMode(
            segment_generation,
            covered_source_sequence,
            null,
            flattened_wal_bytes,
            staged,
            .delta,
        );
    }

    fn publishCheckpointInternal(
        self: *Store,
        segment_generation: u64,
        covered_source_sequence: u64,
        segment_bytes: ?[]const u8,
        flattened_wal_bytes: ?u64,
        staged: ?StagedCheckpointSegment,
    ) !void {
        return try self.publishCheckpointInternalMode(
            segment_generation,
            covered_source_sequence,
            segment_bytes,
            flattened_wal_bytes,
            staged,
            .full,
        );
    }

    pub const PublicationMode = enum { full, delta, compact_deltas };

    /// Open only the immutable part of a staged checkpoint. This must not
    /// prepare/rotate a WAL or write CURRENT: the real writer may already be
    /// appending a newer tail. The publication owner later validates every
    /// descriptor against its independently prepared durable transaction.
    pub fn openStagedReadersReusing(
        self: *const Store,
        alloc: Allocator,
        staged: StagedCheckpointSegment,
        sequence: u64,
        mode: PublicationMode,
        previous: []const RetainedSegment,
    ) !OpenedWithSegment {
        const current = self.checkpoint orelse return error.MissingPostingCheckpoint;
        if (staged.generation <= current.latestSegmentGeneration()) return error.OutOfOrderPostingSegmentGeneration;
        if (staged.prefix) |*prefix| try prefix.validate(current, mode);
        if (sequence < current.covered_source_sequence) return error.OutOfOrderPostingCheckpointSequence;
        const descriptor: posting_wal.Checkpoint.Segment = .{
            .generation = staged.generation,
            .checksum = staged.checksum,
            .admission_checksum = staged.admission_checksum,
        };
        var checkpoint = current;
        checkpoint.covered_source_sequence = sequence;
        switch (mode) {
            .full => {
                checkpoint.segment_generation = descriptor.generation;
                checkpoint.segment_checksum = descriptor.checksum;
                checkpoint.segment_admission_checksum = descriptor.admission_checksum;
                checkpoint.delta_segment_count = 0;
            },
            .delta, .compact_deltas => {
                if (mode == .compact_deltas) {
                    if (current.delta_segment_count == 0) return error.MissingPostingDeltaSegments;
                    checkpoint.delta_segment_count = if (staged.prefix) |p| p.count else 0;
                }
                if (checkpoint.delta_segment_count >= posting_wal.Checkpoint.max_delta_segments)
                    return error.TooManyPostingDeltaSegments;
                checkpoint.delta_segments[checkpoint.delta_segment_count] = descriptor;
                checkpoint.delta_segment_count += 1;
            },
        }
        var next = self.*;
        next.alloc = alloc;
        next.root_dir = try alloc.dupe(u8, self.root_dir);
        errdefer next.deinit();
        next.checkpoint = checkpoint;
        next.covered_source_sequence = sequence;
        const segments = try alloc.alloc(RetainedSegment, checkpoint.segmentCount());
        var count: usize = 0;
        errdefer {
            for (segments[0..count]) |*segment| segment.deinit(alloc);
            alloc.free(segments);
        }
        var remaining: u64 = protected.max_generation_bytes;
        for (segments, 0..) |*segment, index| {
            const wanted = checkpoint.segment(index);
            segment.* = reuse: {
                for (previous) |retained| if (retained.matchesProtection(next.protection)) if (retained.retainMatching(next.root_dir, wanted)) |shared|
                    break :reuse shared;
                break :reuse try next.readSegmentLimit(wanted, remaining, index == 0);
            };
            count += 1;
            if (next.protection != null) {
                const charged = segment.retainedBytes();
                if (charged > remaining) return error.ProtectedPostingGenerationTooLarge;
                remaining -= charged;
            }
        }
        return .{ .store = next, .segments = segments };
    }

    /// A durable candidate which is not authoritative until commitPrepared.
    /// Reader construction/admission must happen before CURRENT changes. On
    /// failure the old WAL and generation remain writable and recoverable.
    pub const PreparedPublication = struct {
        next: Store,
        encoded: [posting_wal.Checkpoint.encoded_len]u8,
        current_path: []u8,
        previous_checkpoint: ?posting_wal.Checkpoint,
        previous_wal_generation: u64,
        previous_wal_bytes: u64,
        previous_sequence: u64,
        previous_batch: ?u64,
        mode: PublicationMode,
        committed: bool = false,
        published_checkpoint: posting_wal.Checkpoint,

        pub fn deinit(self: *PreparedPublication) void {
            self.next.alloc.free(self.current_path);
            self.next.deinit();
        }

        pub fn openReaders(self: *const PreparedPublication) !OpenedWithSegment {
            return self.openReadersReusing(&.{});
        }

        pub fn openReadersReusing(self: *const PreparedPublication, previous: []const RetainedSegment) !OpenedWithSegment {
            if (self.committed) return error.PostingPublicationAlreadyCommitted;
            var next = self.next;
            next.root_dir = try next.alloc.dupe(u8, next.root_dir);
            errdefer next.deinit();
            const checkpoint = next.checkpoint.?;
            const segments = try next.alloc.alloc(RetainedSegment, checkpoint.segmentCount());
            var count: usize = 0;
            errdefer {
                for (segments[0..count]) |*segment| segment.deinit(next.alloc);
                next.alloc.free(segments);
            }
            for (segments, 0..) |*segment, index| {
                const descriptor = checkpoint.segment(index);
                segment.* = reuse: {
                    for (previous) |retained| if (retained.matchesProtection(next.protection)) if (retained.retainMatching(next.root_dir, descriptor)) |shared|
                        break :reuse shared;
                    break :reuse try next.readSegmentRetainedFor(descriptor);
                };
                count += 1;
            }
            return .{ .store = next, .segments = segments };
        }

        /// Reclaim only names made obsolete by this transaction, never a
        /// directory sweep which could race the next unpublished build.
        pub fn reclaimObsolete(self: *const PreparedPublication) void {
            self.reclaimObsoleteWithLeases(&.{});
        }

        pub fn reclaimObsoleteWithLeases(self: *const PreparedPublication, previous: []const RetainedSegment) void {
            if (!self.committed) return;
            const old = &self.next; // commit swaps the old store into next.
            if (old.checkpoint) |checkpoint| {
                for (0..checkpoint.segmentCount()) |index| {
                    const descriptor = checkpoint.segment(index);
                    var retained = false;
                    for (0..self.published_checkpoint.segmentCount()) |next_index| {
                        if (std.meta.eql(descriptor, self.published_checkpoint.segment(next_index))) {
                            retained = true;
                            break;
                        }
                    }
                    if (retained) continue;
                    for (previous) |segment| {
                        if (segment.retireMatching(old.storage, old.root_dir, descriptor)) {
                            retained = true;
                            break;
                        }
                    }
                    if (retained) continue;
                    const path = old.segmentPathAlloc(descriptor.generation) catch continue;
                    defer old.alloc.free(path);
                    old.storage.deleteFileAbsolute(path) catch {};
                }
            }
            if (old.checkpoint) |checkpoint| {
                for (checkpoint.sealed_wals[0..checkpoint.sealed_wal_count]) |extent| {
                    if (self.published_checkpoint.retainsWal(extent.generation)) continue;
                    const path = old.walPathAlloc(extent.generation) catch continue;
                    defer old.alloc.free(path);
                    old.storage.deleteFileAbsolute(path) catch {};
                }
            }
            if (!self.published_checkpoint.retainsWal(old.wal_generation)) {
                const path = old.walPathAlloc(old.wal_generation) catch return;
                defer old.alloc.free(path);
                old.storage.deleteFileAbsolute(path) catch {};
            }
        }
    };

    pub fn prepareStagedReceiptPreservingWalTail(
        self: *Store,
        segment_generation: u64,
        covered_source_sequence: u64,
        flattened_wal_bytes: u64,
        staged: StagedCheckpointSegment,
        mode: PublicationMode,
    ) !PreparedPublication {
        if (self.read_only) return error.ReadOnly;
        return self.prepareCheckpointInternalMode(segment_generation, covered_source_sequence, null, flattened_wal_bytes, staged, mode);
    }

    /// Bootstraps a complete immutable generation from a durable streaming
    /// receipt. CURRENT remains unchanged until commitPrepared succeeds.
    pub fn prepareStagedCheckpoint(
        self: *Store,
        segment_generation: u64,
        covered_source_sequence: u64,
        staged: StagedCheckpointSegment,
    ) !PreparedPublication {
        if (self.read_only) return error.ReadOnly;
        return self.prepareCheckpointInternalMode(segment_generation, covered_source_sequence, null, null, staged, .full);
    }

    pub fn prepareCheckpoint(self: *Store, segment_generation: u64, covered_source_sequence: u64, segment_bytes: []const u8) !PreparedPublication {
        if (self.read_only) return error.ReadOnly;
        return self.prepareCheckpointInternalMode(segment_generation, covered_source_sequence, segment_bytes, null, null, .full);
    }

    pub fn commitPrepared(self: *Store, prepared: *PreparedPublication) !void {
        if (self.read_only) return error.ReadOnly;
        if (self.poisoned) return error.PostingStoreRequiresReopen;
        if (prepared.committed) return error.PostingPublicationAlreadyCommitted;
        if (!std.meta.eql(self.checkpoint, prepared.previous_checkpoint) or
            self.wal_generation != prepared.previous_wal_generation or
            self.wal_committed_bytes != prepared.previous_wal_bytes or
            self.covered_source_sequence != prepared.previous_sequence or
            self.last_committed_batch != prepared.previous_batch)
            return error.InvalidPostingWalBoundary;
        self.publishCurrent(prepared.current_path, &prepared.encoded) catch |err| {
            self.poisoned = true;
            return err;
        };
        std.mem.swap(Store, self, &prepared.next);
        prepared.committed = true;
    }

    fn publishCheckpointInternalMode(
        self: *Store,
        segment_generation: u64,
        covered_source_sequence: u64,
        segment_bytes: ?[]const u8,
        flattened_wal_bytes: ?u64,
        staged: ?StagedCheckpointSegment,
        mode: PublicationMode,
    ) !void {
        var prepared = try self.prepareCheckpointInternalMode(segment_generation, covered_source_sequence, segment_bytes, flattened_wal_bytes, staged, mode);
        defer prepared.deinit();
        try self.commitPrepared(&prepared);
        prepared.reclaimObsolete();
    }

    fn prepareCheckpointInternalMode(
        self: *Store,
        segment_generation: u64,
        covered_source_sequence: u64,
        segment_bytes: ?[]const u8,
        flattened_wal_bytes: ?u64,
        staged: ?StagedCheckpointSegment,
        mode: PublicationMode,
    ) !PreparedPublication {
        if (self.poisoned) return error.PostingStoreRequiresReopen;
        if (self.checkpoint) |current| {
            if (segment_generation <= current.latestSegmentGeneration()) return error.OutOfOrderPostingSegmentGeneration;
        }
        if (mode == .delta) {
            const current = self.checkpoint orelse return error.MissingPostingCheckpoint;
            if (current.delta_segment_count >= posting_wal.Checkpoint.max_delta_segments) {
                return error.TooManyPostingDeltaSegments;
            }
        }
        if (mode == .compact_deltas) {
            const current = self.checkpoint orelse return error.MissingPostingCheckpoint;
            if (current.delta_segment_count == 0) return error.MissingPostingDeltaSegments;
        }
        const retained_prefix = if (staged) |receipt| receipt.prefix else null;
        if (retained_prefix) |*prefix| try prefix.validate(self.checkpoint orelse return error.MissingPostingCheckpoint, mode);
        if (staged == null) _ = try posting_segment.Reader.init(segment_bytes orelse return error.MissingPostingCheckpoint);

        var retained_wal: ?RecoveredWal = null;
        defer if (retained_wal) |*wal| wal.deinit();
        var tail: []const u8 = &.{};
        var tail_last_committed_batch: ?u64 = null;
        var tail_covered_source_sequence = covered_source_sequence;
        var tail_has_state_records = false;
        // A sealed-prefix receipt is an exact byte/sequence boundary, even
        // when later maintenance batches have the same source sequence.
        var reused_wals: ?posting_wal.Checkpoint = null;
        if (flattened_wal_bytes) |prefix_bytes| if (self.checkpoint) |current| {
            var bytes: u64 = 0;
            for (current.sealed_wals[0..current.sealed_wal_count], 0..) |extent, i| {
                bytes += extent.committed_bytes;
                if (bytes != prefix_bytes or extent.covered_source_sequence != covered_source_sequence) continue;
                var remaining = current;
                remaining.sealed_wals = @as([posting_wal.Checkpoint.max_sealed_wals]posting_wal.Checkpoint.SealedWal, @splat(.{}));
                remaining.sealed_wal_count = @intCast(current.sealed_wal_count - i - 1);
                @memcpy(remaining.sealed_wals[0..remaining.sealed_wal_count], current.sealed_wals[i + 1 .. current.sealed_wal_count]);
                reused_wals = remaining;
                tail_last_committed_batch = if (self.wal_committed_bytes > prefix_bytes) self.last_committed_batch else null;
                tail_covered_source_sequence = self.covered_source_sequence;
                // Conservative debt accounting avoids reading payloads here.
                tail_has_state_records = self.wal_has_state_records and self.wal_committed_bytes > prefix_bytes;
                break;
            }
        };
        if (flattened_wal_bytes != null and reused_wals == null) {
            const prefix_bytes_u64 = flattened_wal_bytes.?;
            const prefix_bytes = std.math.cast(usize, prefix_bytes_u64) orelse return error.InvalidPostingWalBoundary;
            retained_wal = try self.recoverWal();
            const wal = &retained_wal.?;
            if (@as(u64, @intCast(wal.replay.committed_bytes)) != self.wal_committed_bytes or
                prefix_bytes > wal.replay.committed_bytes)
            {
                return error.InvalidPostingWalBoundary;
            }
            var prefix_replay = try posting_wal.Replay.parse(self.alloc, wal.bytes[0..prefix_bytes]);
            defer prefix_replay.deinit();
            const prefix_covered_source_sequence = if (prefix_bytes == 0)
                (self.checkpoint orelse return error.MissingPostingCheckpoint).covered_source_sequence
            else
                prefix_replay.covered_source_sequence;
            if (prefix_replay.committed_bytes != prefix_bytes or
                prefix_covered_source_sequence != covered_source_sequence)
            {
                return error.InvalidPostingWalBoundary;
            }
            tail = wal.bytes[prefix_bytes..wal.replay.committed_bytes];
            if (tail.len > 0) {
                var tail_replay = try posting_wal.Replay.parse(self.alloc, tail);
                defer tail_replay.deinit();
                if (tail_replay.committed_bytes != tail.len) return error.InvalidPostingWalBoundary;
                for (tail_replay.records.items) |record| {
                    if (record.source_sequence < covered_source_sequence) return error.PostingWalOverlapsCheckpoint;
                }
                tail_has_state_records = replayHasStateRecords(&tail_replay);
                tail_last_committed_batch = tail_replay.last_committed_batch;
                tail_covered_source_sequence = @max(covered_source_sequence, tail_replay.covered_source_sequence);
            }
            if (tail.len == 0) {
                if (covered_source_sequence != self.covered_source_sequence) return error.InvalidPostingWalBoundary;
            } else if (tail_covered_source_sequence != self.covered_source_sequence or
                tail_last_committed_batch != self.last_committed_batch)
            {
                return error.InvalidPostingWalBoundary;
            }
        } else if (flattened_wal_bytes == null and covered_source_sequence < self.covered_source_sequence) {
            return error.OutOfOrderPostingCheckpointSequence;
        }

        const next_wal_generation = if (reused_wals != null) self.wal_generation else std.math.add(u64, self.wal_generation, 1) catch return error.PostingWalGenerationOverflow;
        const next_wal_bytes = if (reused_wals != null) self.wal_committed_bytes - flattened_wal_bytes.? else tail.len;
        const segment_path = try self.segmentPathAlloc(segment_generation);
        defer self.alloc.free(segment_path);
        const segment_checksum: u32 = if (staged) |receipt| blk: {
            if (receipt.generation != segment_generation or
                (segment_bytes != null and receipt.bytes != segment_bytes.?.len))
            {
                return error.InvalidStagedPostingSegment;
            }
            if (try self.storage.fileSize(segment_path) != (if (self.protection != null) try protected.physicalSize(receipt.bytes) else receipt.bytes)) return error.MissingPostingSegment;
            break :blk receipt.checksum;
        } else 0;
        const segment_admission_checksum = if (staged) |receipt|
            receipt.admission_checksum
        else
            try posting_segment.admissionChecksum(segment_bytes.?);
        const effective_segment_checksum = if (staged != null or segment_admission_checksum != 0)
            segment_checksum
        else blk: {
            // A zero admission CRC is valid but indistinguishable from the
            // legacy "field absent" encoding. Only that one-in-2^32 case pays
            // for the old full-file checksum.
            break :blk @import("antfly_hash").Crc32.hash(segment_bytes.?);
        };
        if (staged == null) {
            try self.writeSegment(segment_path, segment_generation, segment_bytes.?);
        }

        if (reused_wals == null) {
            const next_wal_path = try self.walPathAlloc(next_wal_generation);
            defer self.alloc.free(next_wal_path);
            try self.writeWal(next_wal_path, next_wal_generation, tail);
        }

        var next_checkpoint: posting_wal.Checkpoint = .{
            .segment_generation = segment_generation,
            .segment_checksum = effective_segment_checksum,
            .segment_admission_checksum = segment_admission_checksum,
            .wal_generation = next_wal_generation,
            .wal_committed_bytes = next_wal_bytes,
            .covered_source_sequence = covered_source_sequence,
        };
        if (reused_wals) |remaining| {
            next_checkpoint.sealed_wal_count = remaining.sealed_wal_count;
            next_checkpoint.sealed_wals = remaining.sealed_wals;
        }
        if (mode == .delta or mode == .compact_deltas) {
            const current = self.checkpoint.?;
            next_checkpoint.segment_generation = current.segment_generation;
            next_checkpoint.segment_checksum = current.segment_checksum;
            next_checkpoint.segment_admission_checksum = current.segment_admission_checksum;
            const retained_deltas: u8 = if (mode == .delta) current.delta_segment_count else if (retained_prefix) |p| p.count else 0;
            next_checkpoint.delta_segment_count = retained_deltas + 1;
            @memcpy(next_checkpoint.delta_segments[0..retained_deltas], current.delta_segments[0..retained_deltas]);
            next_checkpoint.delta_segments[retained_deltas] = .{
                .generation = segment_generation,
                .checksum = effective_segment_checksum,
                .admission_checksum = segment_admission_checksum,
            };
        }
        const published_segment_bytes: u64 = if (staged) |receipt| receipt.bytes else @intCast(segment_bytes.?.len);
        const retained_segment_bytes: u64 = switch (mode) {
            .full => 0,
            .delta => self.segment_bytes,
            .compact_deltas => blk: {
                if (retained_prefix) |p| break :blk p.bytes;
                const base_path = try self.segmentPathAlloc(self.checkpoint.?.segment_generation);
                defer self.alloc.free(base_path);
                if (self.protection) |*scope| {
                    var source = try @import("protected_text_segment.zig").open(self.alloc, self.storage, base_path, scope, self.checkpoint.?.segment_generation);
                    defer source.close();
                    break :blk source.len();
                }
                break :blk try self.storage.fileSize(base_path);
            },
        };
        const next_segment_bytes: u64 =
            std.math.add(u64, retained_segment_bytes, published_segment_bytes) catch
                return error.PostingSegmentTooLarge;
        var base_cost = self.base_retained_bytes;
        var total_cost: u64 = 0;
        if (self.protection != null) {
            const retained = switch (mode) {
                .full => 0,
                .delta => self.generation_retained_bytes,
                .compact_deltas => base_cost,
            };
            const remaining = protected.max_generation_bytes -| retained;
            const cost = cost: {
                const descriptor = next_checkpoint.segment(next_checkpoint.segmentCount() - 1);
                var candidate = try self.readSegmentLimit(descriptor, remaining, mode == .full);
                defer candidate.deinit(self.alloc);
                break :cost candidate.retainedBytes();
            };
            if (cost > remaining) return error.ProtectedPostingGenerationTooLarge;
            if (mode == .full) base_cost = cost;
            total_cost = retained + cost;
        }
        const encoded = next_checkpoint.encode();
        const current_path = try self.currentPathAlloc();
        errdefer self.alloc.free(current_path);
        var next = self.*;
        next.root_dir = try self.alloc.dupe(u8, self.root_dir);
        next.checkpoint = next_checkpoint;
        next.wal_generation = next_wal_generation;
        next.wal_committed_bytes = next_wal_bytes;
        next.idle_observed_bytes = 0;
        next.wal_has_state_records = tail_has_state_records;
        next.last_committed_batch = tail_last_committed_batch;
        next.covered_source_sequence = tail_covered_source_sequence;
        next.segment_bytes = next_segment_bytes;
        next.base_retained_bytes = base_cost;
        next.generation_retained_bytes = total_cost;
        return .{
            .next = next,
            .encoded = encoded,
            .current_path = current_path,
            .previous_checkpoint = self.checkpoint,
            .previous_wal_generation = self.wal_generation,
            .previous_wal_bytes = self.wal_committed_bytes,
            .previous_sequence = self.covered_source_sequence,
            .previous_batch = self.last_committed_batch,
            .mode = mode,
            .published_checkpoint = next_checkpoint,
        };
    }

    pub fn recoverWal(self: *Store) !RecoveredWal {
        const wal_path = try self.walPathAlloc(self.wal_generation);
        defer self.alloc.free(wal_path);
        const active = self.readWal(wal_path, self.wal_generation, .{ .recover = max_wal_bytes }) catch |err| switch (err) {
            error.FileNotFound => if (self.wal_committed_bytes == 0)
                try self.alloc.alloc(u8, 0)
            else
                return error.MissingPostingWal,
            else => return err,
        };
        if (self.checkpoint == null or self.checkpoint.?.sealed_wal_count == 0) {
            errdefer self.freeWal(active);
            if (active.len > max_wal_bytes) return error.PostingWalTooLarge;
            return .{ .alloc = self.alloc, .bytes = active, .replay = try posting_wal.Replay.parse(self.alloc, active), .sealed = self.wal_protection != null };
        }
        const checkpoint = self.checkpoint.?;
        const sealed = checkpoint.sealed_wals[0..checkpoint.sealed_wal_count];
        const sealed_bytes = checkpoint.sealedWalBytes();
        const bytes = blk: {
            defer self.freeWal(active);
            if (sealed_bytes > max_wal_bytes or active.len > max_wal_bytes - sealed_bytes) return error.PostingWalTooLarge;
            const joined = try self.alloc.alloc(u8, @intCast(sealed_bytes + active.len));
            @memcpy(joined[@intCast(sealed_bytes)..], active);
            break :blk joined;
        };
        errdefer self.freeWal(bytes);
        var offset: usize = 0;
        for (sealed) |extent| {
            const path = try self.walPathAlloc(extent.generation);
            defer self.alloc.free(path);
            if (self.wal_protection != null) {
                const plaintext = self.readWal(path, extent.generation, .{ .exact = @intCast(extent.committed_bytes) }) catch |err| switch (err) {
                    error.FileNotFound => return error.MissingPostingWal,
                    else => return err,
                };
                defer self.freeWal(plaintext);
                if (plaintext.len != extent.committed_bytes) return error.InvalidPostingWalBoundary;
                @memcpy(bytes[offset..][0..plaintext.len], plaintext);
                offset += plaintext.len;
                continue;
            }
            const size = self.storage.fileSize(path) catch |err| return switch (err) {
                error.FileNotFound => error.MissingPostingWal,
                else => err,
            };
            if (size != extent.committed_bytes) return error.InvalidPostingWalBoundary;
            const dest = bytes[offset..][0..@intCast(size)];
            // Immutable after rotation. Read straight into replay-owned
            // memory and bound temporary storage on emulated range reads.
            const chunk = if (self.storage.vtable.read_file_range_into != null) dest.len else 1024 * 1024;
            var pos: usize = 0;
            while (pos < dest.len) {
                const end = pos + @min(chunk, dest.len - pos);
                self.storage.readFileRangeInto(self.alloc, path, pos, dest[pos..end]) catch |err| return switch (err) {
                    error.FileNotFound => error.MissingPostingWal,
                    error.EndOfStream => error.InvalidPostingWalBoundary,
                    else => err,
                };
                pos = end;
            }
            offset += dest.len;
        }
        return .{
            .alloc = self.alloc,
            .bytes = bytes,
            .replay = try posting_wal.Replay.parseWithSealedPrefix(self.alloc, bytes, sealed),
            .sealed = self.wal_protection != null,
        };
    }

    /// Reconciles the flat generation directory against CURRENT. A crash at
    /// any point around publication can leave an unreferenced staged segment,
    /// while Windows may defer unlink until old mmap leases close. Retrying on
    /// startup and publication reconciliation make both cases bounded without
    /// ever
    /// deriving liveness from mutable in-memory state.
    /// The caller must own startup/publication exclusion from unpublished
    /// checkpoint builders; observational Store.open calls never invoke this.
    pub fn reclaimUnreferencedFiles(self: *const Store) !ReclaimStats {
        return self.reclaimFiles(false);
    }

    /// Called by the startup writer before any off-lock builder can have
    /// an atomic sibling in flight. Published generations follow CURRENT.
    pub fn reclaimStartupFiles(self: *const Store) !ReclaimStats {
        return self.reclaimFiles(true);
    }

    fn reclaimFiles(self: *const Store, startup: bool) !ReclaimStats {
        if (self.read_only) return error.ReadOnly;
        const names = try self.storage.listFileNamesAlloc(self.alloc, self.root_dir);
        defer lsm_backend.Storage.freeFileNames(self.alloc, names);
        var stats: ReclaimStats = .{};
        for (names) |name| {
            const temporary = startup and isTemporaryArtifactName(name);
            if (!temporary and (!isManagedArtifactName(name) or self.artifactNameIsLive(name))) continue;
            stats.observed_debt += 1;
            const path = try std.fs.path.join(self.alloc, &.{ self.root_dir, name });
            defer self.alloc.free(path);
            self.storage.deleteFileAbsolute(path) catch |err| switch (err) {
                error.FileNotFound => {},
                else => |cause| {
                    if (temporary) return cause;
                    stats.remaining_debt += 1;
                    continue;
                },
            };
            stats.removed += 1;
        }
        return stats;
    }

    fn reclaimUnreferencedFilesBestEffort(self: *const Store) void {
        const stats = self.reclaimUnreferencedFiles() catch |err| {
            std.log.warn("posting generation cleanup deferred root={s} err={s}", .{ self.root_dir, @errorName(err) });
            return;
        };
        if (stats.remaining_debt != 0)
            std.log.warn("posting generation cleanup retained root={s} observed={} removed={} remaining={}", .{
                self.root_dir,
                stats.observed_debt,
                stats.removed,
                stats.remaining_debt,
            });
    }

    fn artifactNameIsLive(self: *const Store, name: []const u8) bool {
        if (parseWalGeneration(name)) |generation|
            return if (self.checkpoint) |checkpoint| checkpoint.retainsWal(generation) else generation == self.wal_generation;
        if (generation_publication.fileGeneration(name, "segment-", ".afps", 0)) |generation| {
            const checkpoint = self.checkpoint orelse return false;
            for (0..checkpoint.segmentCount()) |index| {
                if (checkpoint.segment(index).generation == generation) return true;
            }
        }
        return false;
    }

    pub fn readSegmentAlloc(self: *Store) ![]align(8) u8 {
        const checkpoint = self.checkpoint orelse return error.MissingPostingCheckpoint;
        return try self.readSegmentAllocFor(checkpoint.segment(0));
    }

    fn readSegmentAllocFor(self: *Store, descriptor: posting_wal.Checkpoint.Segment) ![]align(8) u8 {
        const path = try self.segmentPathAlloc(descriptor.generation);
        defer self.alloc.free(path);
        const bytes = if (self.protection) |*scope|
            try protected.readOwned(self.alloc, self.storage, path, scope, descriptor.generation)
        else
            try self.readSegmentBytes(path);
        errdefer self.alloc.free(bytes);
        _ = try validateSegment(bytes, descriptor);
        return bytes;
    }

    /// Read into u64-aligned memory: nested directory readers require it,
    /// and a byte-aligned allocation would place them arbitrarily.
    fn readSegmentBytes(self: *Store, path: []const u8) ![]align(8) u8 {
        const size = self.storage.fileSize(path) catch |err| return switch (err) {
            error.FileNotFound => error.MissingPostingSegment,
            else => err,
        };
        if (size > max_segment_bytes) return error.PostingSegmentTooLarge;
        const owned = try self.alloc.alignedAlloc(u8, .@"8", @intCast(size));
        errdefer self.alloc.free(owned);
        // Storage without a direct range reader allocates a temporary buffer
        // for each read. Cap that buffer independently of the segment size.
        const read_size = if (self.storage.vtable.read_file_range_into != null) owned.len else 1024 * 1024;
        var offset: usize = 0;
        while (offset < owned.len) {
            const end = offset + @min(read_size, owned.len - offset);
            self.storage.readFileRangeInto(self.alloc, path, offset, owned[offset..end]) catch |err| return switch (err) {
                error.FileNotFound => error.MissingPostingSegment,
                else => err,
            };
            offset = end;
        }
        return owned;
    }

    fn validateSegment(bytes: []const u8, descriptor: posting_wal.Checkpoint.Segment) !posting_segment.Reader {
        return validateSegmentBytes(bytes, descriptor, false);
    }

    fn validateMappedSegment(bytes: []const u8, descriptor: posting_wal.Checkpoint.Segment) !posting_segment.Reader {
        return validateSegmentBytes(bytes, descriptor, true);
    }

    fn validateSegmentBytes(bytes: []const u8, descriptor: posting_wal.Checkpoint.Segment, mapped: bool) !posting_segment.Reader {
        if (bytes.len > max_segment_bytes) return error.PostingSegmentTooLarge;
        const reader = try posting_segment.Reader.initWithMappedChecksums(bytes, mapped);
        const checksum = if (descriptor.admission_checksum != 0)
            reader.admissionChecksum()
        else
            @import("antfly_hash").Crc32.hash(bytes);
        const expected = if (descriptor.admission_checksum != 0) descriptor.admission_checksum else descriptor.checksum;
        if (checksum != expected) return error.PostingSegmentChecksumMismatch;
        return reader;
    }

    fn readSegmentRetainedFor(self: *Store, descriptor: posting_wal.Checkpoint.Segment) !RetainedSegment {
        return self.readSegmentLimit(descriptor, protected.max_generation_bytes, if (self.checkpoint) |cp| cp.segment_generation == descriptor.generation else false);
    }

    fn readSegmentLimit(self: *Store, descriptor: posting_wal.Checkpoint.Segment, max_bytes: u64, is_base: bool) !RetainedSegment {
        const path = try self.segmentPathAlloc(descriptor.generation);
        defer self.alloc.free(path);
        if (self.protection) |*scope| {
            const segment = try protected.Segment.open(self.alloc, self.storage, path, scope, descriptor.generation, max_bytes, is_base, max_segment_bytes);
            errdefer segment.deinit();
            if (descriptor.admission_checksum != 0) {
                if (segment.reader.admissionChecksum() != descriptor.admission_checksum) return error.PostingSegmentChecksumMismatch;
            } else {
                if (try segment.checksum() != descriptor.checksum) return error.PostingSegmentChecksumMismatch;
            }
            return RetainedSegment.share(self.alloc, .{ .paged = segment }, self.root_dir, descriptor, segment.reader);
        }
        const mapped = self.storage.mapValidatedImmutableArtifact(self.alloc, path, true, descriptor, posting_segment.Reader, validateMappedSegment) catch |err| switch (err) {
            error.FileNotFound => return error.MissingPostingSegment,
            error.EmptySegment => return error.CorruptedPostingSegment,
            else => return err,
        };
        if (mapped) |validated| {
            var payload = RetainedSegment{ .mapped = validated.artifact };
            errdefer payload.deinit(self.alloc);
            return RetainedSegment.share(self.alloc, payload, self.root_dir, descriptor, validated.reader);
        }
        var payload = RetainedSegment{ .heap = try self.readSegmentBytes(path) };
        errdefer payload.deinit(self.alloc);
        const reader = try validateSegment(payload.bytes(), descriptor);
        return RetainedSegment.share(self.alloc, payload, self.root_dir, descriptor, reader);
    }

    fn replaceWal(self: *Store, contents: []const u8) !void {
        if (self.read_only) return error.ReadOnly;
        const path = try self.walPathAlloc(self.wal_generation);
        defer self.alloc.free(path);
        const sealed_bytes: usize = @intCast(if (self.checkpoint) |checkpoint| checkpoint.sealedWalBytes() else 0);
        if (contents.len < sealed_bytes) return error.InvalidPostingWalBoundary;
        try self.writeWal(path, self.wal_generation, contents[sealed_bytes..]);
        self.wal_committed_bytes = @intCast(contents.len);
    }

    /// Removes the publication pointer before an uncovered authoritative
    /// mutation can commit. Segment and WAL generations are intentionally left
    /// behind as harmless orphans; a later checkpoint replaces them.
    pub fn invalidate(self: *Store) !void {
        if (self.read_only) return error.ReadOnly;
        const current_path = try self.currentPathAlloc();
        defer self.alloc.free(current_path);
        self.storage.deleteFileAbsolute(current_path) catch |err| switch (err) {
            error.FileNotFound => {},
            else => return err,
        };
        try self.storage.syncParentAbsolute(current_path);
        self.checkpoint = null;
        self.covered_source_sequence = 0;
        self.segment_bytes = 0;
        self.generation_retained_bytes = 0;
        self.base_retained_bytes = 0;
    }

    fn currentPathAlloc(self: *const Store) ![]u8 {
        return try checkpointCurrentPathAlloc(self.alloc, self.root_dir);
    }

    fn segmentPathAlloc(self: *const Store, generation: u64) ![]u8 {
        return try checkpointSegmentPathAlloc(self.alloc, self.root_dir, generation);
    }

    fn walPathAlloc(self: *const Store, generation: u64) ![]u8 {
        return try checkpointWalPathAlloc(self.alloc, self.root_dir, generation);
    }
};

pub const OpenedWithSegment = struct {
    store: Store,
    /// Ordered oldest-to-newest: one complete base followed by replacement
    /// deltas. The slice and every retained mmap/heap buffer are owned here.
    segments: []RetainedSegment,
    wal: ?RecoveredWal = null,

    /// Startup uses the replay validated alongside these segments. Prepared
    /// checkpoint readers recover their WAL on demand.
    pub fn takeWal(self: *OpenedWithSegment) !RecoveredWal {
        const wal = self.wal orelse return self.store.recoverWal();
        self.wal = null;
        return wal;
    }

    pub fn deinit(self: *OpenedWithSegment) void {
        const alloc = self.store.alloc;
        if (self.wal) |*wal| wal.deinit();
        self.store.deinit();
        for (self.segments) |*segment| segment.deinit(alloc);
        alloc.free(self.segments);
        self.* = undefined;
    }
};

fn atomicReplace(alloc: Allocator, storage: lsm_backend.Storage, path: []const u8, contents: []const u8) !void {
    try generation_publication.replaceImmutable(alloc, storage, path, contents);
}

fn parseWalGeneration(name: []const u8) ?u64 {
    return generation_publication.fileGeneration(name, "wal-", ".afpw", 1);
}

fn isManagedArtifactName(name: []const u8) bool {
    return parseWalGeneration(name) != null or
        generation_publication.fileGeneration(name, "segment-", ".afps", 0) != null;
}

fn isTemporaryArtifactName(name: []const u8) bool {
    const base = lsm_backend.storage_io.atomicSiblingTarget(name) orelse return false;
    return std.mem.eql(u8, base, current_name) or std.mem.eql(u8, base, authority_name) or isManagedArtifactName(base);
}

test "storage.posting startup preserves live controls and removes only unpublished siblings" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const storage = memory.storage();
    var store = try Store.open(alloc, storage, "/posting-startup");
    defer store.deinit();
    const abandoned = [_][]const u8{ "CURRENT.tmp-0", "AUTHORITY.tmp-7", "segment-0.afps.tmp-9", "wal-1.afpw.tmp-2" };
    const preserved = [_][]const u8{ "AUTHORITY", "AUTHORITY.tmp-007", "wal-0.afpw.tmp-1", "segment-01.afps.tmp-9", "notes.tmp-1" };
    for (abandoned ++ preserved) |name| {
        const path = try std.fs.path.join(alloc, &.{ store.root_dir, name });
        defer alloc.free(path);
        try storage.writeFileAbsolute(path, "fixture");
    }
    _ = try store.reclaimUnreferencedFiles();
    const stats = try store.reclaimStartupFiles();
    try std.testing.expectEqual(abandoned.len, stats.removed);
    for (abandoned) |name| {
        const path = try std.fs.path.join(alloc, &.{ store.root_dir, name });
        defer alloc.free(path);
        try std.testing.expectError(error.FileNotFound, storage.fileSize(path));
    }
    for (preserved) |name| {
        const path = try std.fs.path.join(alloc, &.{ store.root_dir, name });
        defer alloc.free(path);
        try std.testing.expectEqual(@as(u64, 7), try storage.fileSize(path));
    }
}

test "storage.posting segment store reclaims crash orphans from CURRENT" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const storage = memory.storage();
    try storage.writeFileAbsolute("/posting-gc/segment-99.afps", "orphan");
    try storage.writeFileAbsolute("/posting-gc/wal-99.afpw", "orphan");
    try storage.writeFileAbsolute("/posting-gc/unmanaged", "keep");

    var store = try Store.open(alloc, storage, "/posting-gc");
    defer store.deinit();
    // Ordinary opens may race an off-lock checkpoint build and are therefore
    // observational. Only the startup/publication owner reconciles orphans.
    try std.testing.expectEqual(@as(u64, "orphan".len), try storage.fileSize("/posting-gc/segment-99.afps"));
    _ = try store.reclaimUnreferencedFiles();
    try std.testing.expectError(error.FileNotFound, storage.fileSize("/posting-gc/segment-99.afps"));
    try std.testing.expectError(error.FileNotFound, storage.fileSize("/posting-gc/wal-99.afpw"));
    try std.testing.expectEqual(@as(u64, 0), try storage.fileSize("/posting-gc/wal-1.afpw"));
    try std.testing.expectEqual(@as(u64, "keep".len), try storage.fileSize("/posting-gc/unmanaged"));
}

test "storage.posting sealed batch checks capacity before allocating and preserves frame bytes" {
    const alloc = std.testing.allocator;
    const payload: [4096]u8 = @splat(0xab);
    var records: [128]BatchRecord = undefined;
    var reference_alloc = std.testing.FailingAllocator.init(alloc, .{ .resize_fail_index = 0 });
    var reference = posting_wal.Writer.initAfterCommitted(reference_alloc.allocator(), 7, 10);
    defer reference.deinit();
    for (&records, 0..) |*record, i| {
        record.* = .{ .kind = .mutation, .posting_id = i + 1, .source_sequence = 11, .payload = &payload };
    }
    records[125].kind = .base;
    records[126] = .{ .kind = .tombstone, .posting_id = 12, .source_sequence = 12, .payload = "" };
    records[127] = .{ .kind = .coverage, .posting_id = 0, .source_sequence = 13, .payload = "" };
    for (records) |r| try reference.append(r.kind, 8, r.posting_id, r.source_sequence, r.payload);
    try reference.commit(8, 14);
    const needed = reference.bytes().len;
    var counter = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 1, .resize_fail_index = 0 });
    const limited = counter.allocator();
    try std.testing.expectError(error.PostingWalTooLarge, posting_wal.encodeBatchAlloc(limited, 7, 10, 8, &records, 14, needed - 1));
    try std.testing.expectError(error.OutOfOrderPostingWalBatch, posting_wal.encodeBatchAlloc(limited, 8, 10, 8, &records, 14, 0));
    try std.testing.expectError(error.PostingWalOverlapsCheckpoint, posting_wal.encodeBatchAlloc(limited, 7, 12, 8, &records, 14, 0));
    try std.testing.expectError(error.InvalidPostingWalCommit, posting_wal.encodeBatchAlloc(limited, 7, 10, 8, &records, 12, 0));
    try std.testing.expectError(error.OutOfOrderPostingWalSequence, posting_wal.encodeBatchAlloc(limited, 7, 10, 8, &.{ records[126], records[0] }, 14, 0));
    var malformed = records[127];
    malformed.posting_id = 1;
    try std.testing.expectError(error.InvalidPostingWalRecord, posting_wal.encodeBatchAlloc(limited, 7, 10, 8, &.{malformed}, 14, 0));
    try std.testing.expectEqual(0, counter.alloc_index);
    const encoded = try posting_wal.encodeBatchAlloc(limited, 7, 10, 8, &records, 14, needed);
    defer limited.free(encoded);
    try std.testing.expectEqualSlices(u8, reference.bytes(), encoded);
    try std.testing.expectEqual(1, counter.alloc_index);
    try std.testing.expectEqual(needed, counter.allocated_bytes);
    try std.testing.expect(reference_alloc.alloc_index > 1);
    std.debug.print("posting_wal_batch bytes={} incremental_allocations={} incremental_bytes={} batch_allocations={} batch_bytes={}\n", .{ needed, reference_alloc.alloc_index, reference_alloc.allocated_bytes, counter.alloc_index, counter.allocated_bytes });
}

test "storage.posting segment store publishes checkpoint and committed WAL generations" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();

    var store = try Store.open(alloc, memory.storage(), "/posting-store");
    defer store.deinit();
    try std.testing.expectError(error.MissingPostingCheckpoint, store.appendBatch(1, &.{.{
        .kind = .base,
        .posting_id = 7,
        .source_sequence = 10,
        .payload = "base-v1",
    }}, 10));

    var segment_writer = posting_segment.Writer.init(alloc);
    defer segment_writer.deinit();
    try segment_writer.appendBaseAt(7, 10, "base-v1");
    try segment_writer.appendQuantizedCheckpointAt(7, 10, "quant-v1");
    const segment = try segment_writer.build();
    defer alloc.free(segment);
    try store.publishCheckpoint(1, 10, segment);
    try std.testing.expectError(error.FileNotFound, memory.storage().fileSize("/posting-store/wal-1.afpw"));

    try store.appendBatch(1, &.{.{
        .kind = .quantized_checkpoint,
        .posting_id = 7,
        .source_sequence = 11,
        .payload = "quant-v2",
    }}, 11);
    store.deinit();

    store = try Store.open(alloc, memory.storage(), "/posting-store");
    const loaded_segment = try store.readSegmentAlloc();
    defer alloc.free(loaded_segment);
    const reader = try posting_segment.Reader.init(loaded_segment);
    try std.testing.expectEqualStrings("base-v1", (try reader.getBase(7)).?);
    var replay = try store.recoverWal();
    defer replay.deinit();
    try std.testing.expectEqualStrings("quant-v2", replay.replay.latest(7, .quantized_checkpoint).?.payload);
}

test "storage.posting WAL retries a pre-write descriptor error and fences an ambiguous append" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const Fault = struct {
        fn reject(_: *anyopaque, _: []const u8, _: []const u8, _: bool, may_have_appended: *bool) !void {
            may_have_appended.* = false;
            return error.ProcessFdQuotaExceeded;
        }

        fn appendThenFail(ptr: *anyopaque, path: []const u8, bytes: []const u8, sync: bool, may_have_appended: *bool) !void {
            may_have_appended.* = true;
            const memory_storage: *lsm_backend.MemoryStorage = @ptrCast(@alignCast(ptr));
            try memory_storage.storage().vtable.append_file_absolute.?(ptr, path, bytes, sync);
            return error.InputOutput;
        }
    };

    var store = try Store.open(alloc, memory.storage(), "/posting-retry");
    defer store.deinit();
    var writer = posting_segment.Writer.init(alloc);
    defer writer.deinit();
    try writer.appendBaseAt(7, 10, "base");
    const segment = try writer.build();
    defer alloc.free(segment);
    try store.publishCheckpoint(1, 10, segment);

    var fault_vtable = memory.storage().vtable.*;
    store.storage.vtable = &fault_vtable;
    const batch = &.{BatchRecord{ .kind = .base, .posting_id = 7, .source_sequence = 11, .payload = "update" }};
    fault_vtable.append_file_absolute_checked = Fault.reject;
    try std.testing.expectError(error.ProcessFdQuotaExceeded, store.appendBatch(1, batch, 11));
    try std.testing.expect(!store.poisoned);
    try std.testing.expectEqual(@as(u64, 0), store.wal_committed_bytes);
    try std.testing.expectEqual(@as(u64, 1), try store.nextBatchId());

    fault_vtable.append_file_absolute_checked = null;
    try store.appendBatch(1, batch, 11);
    try std.testing.expectEqual(@as(u64, 2), try store.nextBatchId());

    const next = &.{BatchRecord{ .kind = .base, .posting_id = 7, .source_sequence = 12, .payload = "second update" }};
    fault_vtable.append_file_absolute_checked = Fault.appendThenFail;
    try std.testing.expectError(error.InputOutput, store.appendBatch(2, next, 12));
    try std.testing.expectError(error.PostingStoreRequiresReopen, store.appendBatch(2, next, 12));

    // Parsing a complete frame after failed sync is not a durability proof.
    // Repeated writer opens must keep failing until the barrier succeeds.
    const Sync = struct {
        fn fail(_: *anyopaque, _: []const u8) !void {
            return error.InputOutput;
        }
    };
    fault_vtable.sync_contents_absolute = Sync.fail;
    {
        var reader = try Store.openWithSegmentAlloc(alloc, store.storage, "/posting-retry");
        defer reader.deinit();
        try std.testing.expectEqual(@as(?u64, 2), reader.store.last_committed_batch);
    }
    for (0..2) |_| {
        try std.testing.expectError(error.InputOutput, Store.open(alloc, store.storage, "/posting-retry"));
        for ([_]bool{ false, true }) |read_only| {
            try std.testing.expectError(error.InputOutput, Store.openAuthoritativeWithSegmentAlloc(alloc, store.storage, "/posting-retry", read_only));
        }
    }

    const syncs_before = memory.sync_contents_calls;
    var reopened = try Store.open(alloc, memory.storage(), "/posting-retry");
    defer reopened.deinit();
    try std.testing.expectEqual(syncs_before + 1, memory.sync_contents_calls);
    try std.testing.expectEqual(@as(u64, 2), reopened.last_committed_batch);
    var replay = try reopened.recoverWal();
    defer replay.deinit();
    try std.testing.expectEqualStrings("second update", replay.replay.latest(7, .base).?.payload);

    var startup = try Store.openAuthoritativeWithSegmentAlloc(alloc, memory.storage(), "/posting-retry", true);
    defer startup.deinit();
    try reopened.appendBatch(3, &.{.{ .kind = .coverage, .posting_id = 0, .source_sequence = 13, .payload = &.{} }}, 13);
    var snapshot = try startup.takeWal();
    defer snapshot.deinit();
    try std.testing.expectEqual(@as(u64, 12), startup.store.covered_source_sequence);
    try std.testing.expectEqual(@as(u64, 12), snapshot.replay.covered_source_sequence);
}

test "storage.posting segment store poisons ambiguous CURRENT publication" {
    @import("antfly_test_error_logs").expectErrorLogs(1);
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();

    var store = try Store.open(alloc, memory.storage(), "/posting-ambiguous-current");
    var writer = posting_segment.Writer.init(alloc);
    defer writer.deinit();
    try writer.appendBaseAt(1, 7, "base");
    const segment = try writer.build();
    defer alloc.free(segment);

    generation_publication.injectPostPublishFailuresForTest(2);
    try std.testing.expectError(
        error.GenerationPublicationDurabilityUncertain,
        store.publishCheckpoint(1, 7, segment),
    );
    try std.testing.expect(store.poisoned);
    try std.testing.expectError(error.PostingStoreRequiresReopen, store.appendCoverage(1, 8, .{}));
    try std.testing.expectError(error.PostingStoreRequiresReopen, store.markAuthoritative());
    store.deinit();

    store = try Store.open(alloc, memory.storage(), "/posting-ambiguous-current");
    defer store.deinit();
    try std.testing.expectEqual(@as(u64, 1), store.checkpoint.?.segment_generation);
    try std.testing.expectEqual(@as(u64, 7), store.covered_source_sequence);
}

test "storage.posting segment store truncates incomplete WAL tail before append" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();

    var store = try Store.open(alloc, memory.storage(), "/posting-tail");
    var segment_writer = posting_segment.Writer.init(alloc);
    defer segment_writer.deinit();
    try segment_writer.appendBaseAt(3, 0, "zero");
    const segment = try segment_writer.build();
    defer alloc.free(segment);
    try store.publishCheckpoint(1, 0, segment);
    try store.appendBatch(1, &.{.{
        .kind = .base,
        .posting_id = 3,
        .source_sequence = 1,
        .payload = "one",
    }}, 1);
    const committed_bytes = store.wal_committed_bytes;
    var tail = posting_wal.Writer.initAfterCommitted(alloc, 1, 1);
    defer tail.deinit();
    try tail.append(.base, 2, 3, 2, "uncommitted");
    try memory.storage().appendFileAbsolute(alloc, "/posting-tail/wal-2.afpw", tail.bytes(), false);
    try memory.storage().appendFileAbsolute(alloc, "/posting-tail/wal-2.afpw", "partial", false);
    store.deinit();

    var opened = try Store.openAuthoritativeWithSegmentAlloc(alloc, memory.storage(), "/posting-tail", false);
    defer opened.deinit();
    try std.testing.expectEqual(committed_bytes, try memory.storage().fileSize("/posting-tail/wal-2.afpw"));
    var snapshot = try opened.takeWal();
    defer snapshot.deinit();
    try std.testing.expectEqual(committed_bytes, snapshot.bytes.len);
    try std.testing.expectEqual(committed_bytes, snapshot.replay.valid_bytes);
    try std.testing.expectEqualStrings("one", snapshot.replay.latest(3, .base).?.payload);
    try opened.store.appendBatch(2, &.{.{
        .kind = .base,
        .posting_id = 3,
        .source_sequence = 2,
        .payload = "two",
    }}, 2);
    var replay = try opened.store.recoverWal();
    defer replay.deinit();
    try std.testing.expectEqualStrings("two", replay.replay.latest(3, .base).?.payload);
}

test "storage.posting WAL committed prefix copy unwinds allocation failures" {
    const Fixture = struct {
        fn run(backing: Allocator) !void {
            const alloc = std.testing.allocator;
            var writer = posting_wal.Writer.init(alloc);
            defer writer.deinit();
            try writer.append(.base, 1, 3, 1, "committed");
            try writer.commit(1, 1);
            const committed_len = writer.bytes().len;
            try writer.append(.base, 2, 3, 2, "uncommitted");

            var no_resize = std.testing.FailingAllocator.init(backing, .{ .resize_fail_index = 0 });
            const recovery_alloc = no_resize.allocator();
            const bytes = try recovery_alloc.dupe(u8, writer.bytes());
            const replay = posting_wal.Replay.parse(recovery_alloc, bytes) catch |err| {
                recovery_alloc.free(bytes);
                return err;
            };
            var recovered: RecoveredWal = .{ .alloc = recovery_alloc, .bytes = bytes, .replay = replay };
            defer recovered.deinit();
            try recovered.retainCommittedPrefix();
            try std.testing.expectEqual(committed_len, recovered.bytes.len);
            try std.testing.expectEqual(committed_len, recovered.replay.valid_bytes);
            try std.testing.expectEqualStrings("committed", recovered.replay.latest(3, .base).?.payload);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "storage.posting admission remaps a stale descriptor from another storage view" {
    if (builtin.os.tag != .linux and (builtin.os.tag != .macos or !builtin.link_libc)) return error.SkipZigTest;
    const alloc = std.testing.allocator;
    var directory = try @import("../common/test_directory.zig").TestDirectory.init("posting-remap");
    defer directory.cleanup();
    const root = directory.path();
    var reader_storage = try lsm_backend.NativeStorage.init(alloc, .threaded);
    defer reader_storage.deinit();
    var writer_storage = try lsm_backend.NativeStorage.init(alloc, .threaded);
    defer writer_storage.deinit();

    var store = try Store.open(alloc, writer_storage.storage(), root);
    defer store.deinit();
    const path = try checkpointSegmentPathAlloc(alloc, root, 1);
    defer alloc.free(path);
    try writer_storage.storage().writeFileAbsolute(path, "stale");
    _ = try reader_storage.storage().fileSize(path);

    var segment_writer = posting_segment.Writer.init(alloc);
    defer segment_writer.deinit();
    try segment_writer.appendBaseAt(3, 1, "new segment");
    const segment = try segment_writer.build();
    defer alloc.free(segment);
    try store.publishCheckpoint(1, 1, segment);

    var opened = try Store.openWithSegmentAlloc(alloc, reader_storage.storage(), root);
    defer opened.deinit();
    try std.testing.expect(opened.segments[0].isMapped());
    const reader = try opened.segments[0].validatedReader();
    try std.testing.expectEqualStrings("new segment", (try reader.getBase(3)).?);
}

test "storage.posting retained generations share payload verification" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const root = "/posting-verification";
    var store = try Store.open(alloc, memory.storage(), root);
    defer store.deinit();
    var segment_writer = posting_segment.Writer.init(alloc);
    defer segment_writer.deinit();
    try segment_writer.appendBaseAt(3, 1, "shared segment");
    const segment = try segment_writer.build();
    defer alloc.free(segment);
    try store.publishCheckpoint(1, 1, segment);

    var opened = try Store.openWithSegmentAlloc(alloc, memory.storage(), root);
    defer opened.deinit();
    var successor = opened.segments[0].retainMatching(root, opened.store.checkpoint.?.segment(0)).?;
    defer successor.deinit(alloc);
    var original = try opened.segments[0].verifiedReader(alloc);
    defer original.deinit();
    try std.testing.expectEqualStrings("shared segment", (try original.getBase(3)).?);
    var reused = try successor.verifiedReader(alloc);
    defer reused.deinit();
    try std.testing.expectEqual(original.verification.ptr, reused.verification.ptr);
    try std.testing.expectEqualStrings("shared segment", (try reused.getBase(3)).?);
}

test "storage.posting mapping operational errors skip buffered fallback" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    var store = try Store.open(alloc, memory.storage(), "/posting-map-errors");
    defer store.deinit();
    const Fault = struct {
        fn read(_: *anyopaque, _: Allocator, _: []const u8, _: usize) ![]u8 {
            return error.UnexpectedBufferedRead;
        }
    };
    inline for (.{ error.ProcessFdQuotaExceeded, error.OutOfMemory, error.Canceled }) |injected| {
        const Mapper = struct {
            fn map(_: *anyopaque, _: Allocator, _: []const u8) !@import("../segment_source.zig").MappedArtifact {
                return injected;
            }
        };
        var vtable = memory.storage().vtable.*;
        vtable.direct_immutable_mapping = true;
        vtable.map_immutable_artifact = Mapper.map;
        vtable.read_file_alloc = Fault.read;
        store.storage.vtable = &vtable;
        try std.testing.expectError(injected, store.readSegmentRetainedFor(.{ .generation = 1 }));
    }
}

test "storage.posting validation skips materializing mappings" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    const Mapper = struct {
        fn map(_: *anyopaque, _: Allocator, _: []const u8) !@import("../segment_source.zig").MappedArtifact {
            @panic("posting validation requested a materializing mapping");
        }
    };
    var vtable = memory.storage().vtable.*;
    vtable.map_immutable_artifact = Mapper.map;
    var storage = memory.storage();
    storage.vtable = &vtable;
    {
        var store = try Store.open(alloc, storage, "/posting-materialized");
        defer store.deinit();
        var segment_writer = posting_segment.Writer.init(alloc);
        defer segment_writer.deinit();
        try segment_writer.appendBaseAt(3, 0, "zero");
        const segment = try segment_writer.build();
        defer alloc.free(segment);
        try store.publishCheckpoint(1, 0, segment);
    }

    var writer = try Store.open(alloc, storage, "/posting-materialized");
    defer writer.deinit();
    var reader = try Store.openWithSegmentAlloc(alloc, storage, "/posting-materialized");
    defer reader.deinit();
    try std.testing.expect(!reader.segments[0].isMapped());
}

test "storage.posting segment store orders maintenance batches independently from source coverage" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();

    var store = try Store.open(alloc, memory.storage(), "/posting-maintenance");
    defer store.deinit();
    var segment_writer = posting_segment.Writer.init(alloc);
    defer segment_writer.deinit();
    try segment_writer.appendBaseAt(3, 10, "initial");
    const segment = try segment_writer.build();
    defer alloc.free(segment);
    try store.publishCheckpoint(1, 10, segment);

    try store.appendBatch(try store.nextBatchId(), &.{.{
        .kind = .base,
        .posting_id = 3,
        .source_sequence = 10,
        .payload = "maintenance-one",
    }}, 10);
    try store.appendBatch(try store.nextBatchId(), &.{.{
        .kind = .base,
        .posting_id = 3,
        .source_sequence = 10,
        .payload = "maintenance-two",
    }}, 10);
    try std.testing.expectEqual(@as(u64, 10), store.covered_source_sequence);
    try std.testing.expectEqual(@as(?u64, 2), store.last_committed_batch);
    store.deinit();

    store = try Store.open(alloc, memory.storage(), "/posting-maintenance");
    try std.testing.expectEqual(@as(u64, 10), store.covered_source_sequence);
    try std.testing.expectEqual(@as(?u64, 2), store.last_committed_batch);
    var replay = try store.recoverWal();
    defer replay.deinit();
    try std.testing.expectEqualStrings("maintenance-two", replay.replay.latest(3, .base).?.payload);

    try store.appendCoverage(try store.nextBatchId(), 11, .{ .sync = false });
    try std.testing.expectEqual(@as(u64, 11), store.covered_source_sequence);
    try std.testing.expectEqual(@as(?u64, 3), store.last_committed_batch);
}

test "storage.posting segment store keeps coverage-only WAL tails out of state debt" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();

    var store = try Store.open(alloc, memory.storage(), "/posting-coverage-only-tail");
    var segment_writer = posting_segment.Writer.init(alloc);
    defer segment_writer.deinit();
    try segment_writer.appendBaseAt(3, 10, "initial");
    const segment = try segment_writer.build();
    defer alloc.free(segment);
    try store.publishCheckpoint(1, 10, segment);

    try store.appendCoverage(try store.nextBatchId(), 11, .{ .sync = false });
    try std.testing.expect(store.wal_committed_bytes > 0);
    try std.testing.expect(!store.wal_has_state_records);
    const coverage_wal_bytes = store.wal_committed_bytes;
    const coverage_batch = store.last_committed_batch;

    // Repeating the same watermark is a durable no-op, including when a
    // checkpoint finished concurrently with its caller.
    try store.appendCoverage(try store.nextBatchId(), 11, .{ .sync = false });
    try std.testing.expectEqual(coverage_wal_bytes, store.wal_committed_bytes);
    try std.testing.expectEqual(coverage_batch, store.last_committed_batch);

    const syncs_before = memory.sync_contents_calls;
    try store.appendCoverage(try store.nextBatchId(), 11, .{ .sync = true });
    try std.testing.expectEqual(syncs_before + 1, memory.sync_contents_calls);
    try std.testing.expectEqual(coverage_wal_bytes, store.wal_committed_bytes);
    try std.testing.expectEqual(coverage_batch, store.last_committed_batch);

    // A checkpoint may retain a coverage-only tail that arrived after its
    // zero-WAL source boundary. It advances recovery coverage without turning
    // into query-state debt.
    try store.publishCheckpointPreservingWalTail(2, 10, segment, 0);
    try std.testing.expectEqual(coverage_wal_bytes, store.wal_committed_bytes);
    try std.testing.expectEqual(@as(u64, 11), store.covered_source_sequence);
    try std.testing.expect(!store.wal_has_state_records);
    store.deinit();

    store = try Store.open(alloc, memory.storage(), "/posting-coverage-only-tail");
    defer store.deinit();
    try std.testing.expect(!store.wal_has_state_records);
    try store.appendBatch(try store.nextBatchId(), &.{.{
        .kind = .base,
        .posting_id = 3,
        .source_sequence = 11,
        .payload = "maintenance",
    }}, 11);
    try std.testing.expect(store.wal_has_state_records);
}

test "storage.posting segment coverage requires a published checkpoint" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();

    var store = try Store.open(alloc, memory.storage(), "/posting-coverage-missing-checkpoint");
    defer store.deinit();
    try std.testing.expectError(
        error.MissingPostingCheckpoint,
        store.appendCoverage(1, 0, .{}),
    );
}

test "storage.posting segment publication preserves the exact committed WAL tail" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();

    var store = try Store.open(alloc, memory.storage(), "/posting-preserved-tail");
    defer store.deinit();
    var initial_writer = posting_segment.Writer.init(alloc);
    defer initial_writer.deinit();
    try initial_writer.appendBaseAt(3, 10, "initial");
    const initial_segment = try initial_writer.build();
    defer alloc.free(initial_segment);
    try store.publishCheckpoint(1, 10, initial_segment);

    try store.appendBatch(try store.nextBatchId(), &.{.{
        .kind = .base,
        .posting_id = 3,
        .source_sequence = 11,
        .payload = "flattened",
    }}, 11);
    const flattened_wal_bytes = store.wal_committed_bytes;

    // This maintenance batch deliberately has the same source sequence as
    // the segment boundary. Sequence-based filtering would lose it.
    try store.appendBatch(try store.nextBatchId(), &.{.{
        .kind = .base,
        .posting_id = 3,
        .source_sequence = 11,
        .payload = "same-sequence-tail",
    }}, 11);
    try store.appendCoverage(try store.nextBatchId(), 12, .{ .sync = false });

    var next_writer = posting_segment.Writer.init(alloc);
    defer next_writer.deinit();
    try next_writer.appendBaseAt(3, 11, "flattened");
    const next_segment = try next_writer.build();
    defer alloc.free(next_segment);
    const staged = try store.stageCheckpointSegment(2, next_segment);
    var wrong_generation = staged;
    wrong_generation.generation += 1;
    try std.testing.expectError(
        error.InvalidStagedPostingSegment,
        store.publishStagedCheckpointPreservingWalTail(2, 11, next_segment, flattened_wal_bytes, wrong_generation),
    );
    try store.publishStagedCheckpointPreservingWalTail(2, 11, next_segment, flattened_wal_bytes, staged);
    try std.testing.expect(store.wal_committed_bytes > 0);
    try std.testing.expectEqual(@as(u64, 12), store.covered_source_sequence);
    try std.testing.expectEqual(@as(?u64, 3), store.last_committed_batch);

    store.deinit();
    store = try Store.open(alloc, memory.storage(), "/posting-preserved-tail");
    try std.testing.expectEqual(@as(u64, 11), store.checkpoint.?.covered_source_sequence);
    try std.testing.expectEqual(@as(u64, 12), store.covered_source_sequence);
    var replay = try store.recoverWal();
    defer replay.deinit();
    try std.testing.expectEqualStrings("same-sequence-tail", replay.replay.latest(3, .base).?.payload);
}

test "storage.posting sealed WAL handoff reuses the active file and recovers same-sequence tails" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    var store = try Store.open(alloc, memory.storage(), "/posting-sealed");
    defer store.deinit();
    var writer = posting_segment.Writer.init(alloc);
    defer writer.deinit();
    try writer.appendBaseAt(3, 10, "base");
    const initial = try writer.build();
    defer alloc.free(initial);
    try store.publishCheckpoint(1, 10, initial);
    try store.appendBatch(try store.nextBatchId(), &.{.{ .kind = .base, .posting_id = 3, .source_sequence = 11, .payload = "sealed" }}, 11);
    const prefix_bytes = store.wal_committed_bytes;
    const sealed_generation = store.wal_generation;
    var timings: Store.SealTimings = .{};
    try std.testing.expect(try store.sealWalForCheckpointMeasured(&timings));
    timings.sync_ns = 10;
    try std.testing.expect(!try store.sealWalForCheckpointMeasured(&timings));
    try std.testing.expectEqualDeep(Store.SealTimings{}, timings);
    const active_generation = store.wal_generation;
    try std.testing.expectEqual(@as(u8, 1), store.checkpoint.?.sealed_wal_count);
    // Crash/reopen before checkpoint publication must retain the old base and
    // its entire sealed prefix, even though the append target is now empty.
    var before = try Store.open(alloc, memory.storage(), "/posting-sealed");
    defer before.deinit();
    try std.testing.expectEqual(@as(u64, 11), before.covered_source_sequence);
    try std.testing.expectEqual(prefix_bytes, before.wal_committed_bytes);
    try store.appendBatch(try store.nextBatchId(), &.{.{ .kind = .base, .posting_id = 3, .source_sequence = 11, .payload = "same-sequence-tail" }}, 11);
    const active_bytes = store.wal_committed_bytes - prefix_bytes;
    var next_writer = posting_segment.Writer.init(alloc);
    defer next_writer.deinit();
    try next_writer.appendBaseAt(3, 11, "sealed");
    const next = try next_writer.build();
    defer alloc.free(next);
    const staged = try store.stageCheckpointSegment(2, next);
    var prepared = try store.prepareStagedReceiptPreservingWalTail(2, 11, prefix_bytes, staged, .full);
    defer prepared.deinit();
    try std.testing.expectEqual(active_generation, prepared.next.wal_generation);
    try std.testing.expectEqual(active_bytes, prepared.next.wal_committed_bytes);
    try store.commitPrepared(&prepared);
    prepared.reclaimObsolete();
    try std.testing.expectEqual(active_generation, store.wal_generation);
    const sealed_path = try store.walPathAlloc(sealed_generation);
    defer alloc.free(sealed_path);
    try std.testing.expectError(error.FileNotFound, memory.storage().fileSize(sealed_path));
    var reopened = try Store.open(alloc, memory.storage(), "/posting-sealed");
    defer reopened.deinit();
    var replay = try reopened.recoverWal();
    defer replay.deinit();
    try std.testing.expectEqualStrings("same-sequence-tail", replay.replay.latest(3, .base).?.payload);
    try std.testing.expectEqual(@as(?u64, 2), reopened.last_committed_batch);
    try reopened.appendCoverage(try reopened.nextBatchId(), 12, .{ .sync = true });
}

test "storage.posting ambiguous WAL seal requires reopen and preserves the committed extent" {
    @import("antfly_test_error_logs").expectErrorLogs(1);
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    var store = try Store.open(alloc, memory.storage(), "/posting-seal-ambiguous");
    defer store.deinit();
    var writer = posting_segment.Writer.init(alloc);
    defer writer.deinit();
    try writer.appendBaseAt(1, 0, "base");
    const bytes = try writer.build();
    defer alloc.free(bytes);
    try store.publishCheckpoint(1, 0, bytes);
    try store.appendBatch(1, &.{.{ .kind = .base, .posting_id = 1, .source_sequence = 1, .payload = "committed" }}, 1);
    generation_publication.injectPostPublishFailuresForTest(2);
    defer generation_publication.injectPostPublishFailuresForTest(0);
    try std.testing.expectError(error.GenerationPublicationDurabilityUncertain, store.sealWalForCheckpoint());
    try std.testing.expectError(error.PostingStoreRequiresReopen, store.appendCoverage(2, 2, .{}));
    try std.testing.expectError(error.PostingStoreRequiresReopen, store.sealWalForCheckpoint());
    var recovered = try Store.open(alloc, memory.storage(), "/posting-seal-ambiguous");
    defer recovered.deinit();
    try std.testing.expectEqual(@as(u8, 1), recovered.checkpoint.?.sealed_wal_count);
    try std.testing.expectEqual(@as(u64, 1), recovered.covered_source_sequence);
    try recovered.appendCoverage(2, 2, .{});
    var replay = try recovered.recoverWal();
    defer replay.deinit();
    try std.testing.expectEqualStrings("committed", replay.replay.latest(1, .base).?.payload);
    try std.testing.expectEqual(@as(u64, 2), replay.replay.covered_source_sequence);
}

test "storage.posting sealed extents survive active-tail truncation and reject missing extents" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    var store = try Store.open(alloc, memory.storage(), "/posting-sealed-tail");
    defer store.deinit();
    var writer = posting_segment.Writer.init(alloc);
    defer writer.deinit();
    const initial = try writer.build();
    defer alloc.free(initial);
    try store.publishCheckpoint(1, 0, initial);
    try store.appendCoverage(try store.nextBatchId(), 1, .{ .sync = true });
    try std.testing.expect(try store.sealWalForCheckpoint());
    const sealed_generation = store.checkpoint.?.sealed_wals[0].generation;
    try store.appendCoverage(try store.nextBatchId(), 2, .{ .sync = true });
    const active_path = try store.walPathAlloc(store.wal_generation);
    defer alloc.free(active_path);
    const active_bytes = try memory.storage().fileSize(active_path);
    try memory.storage().appendFileAbsolute(alloc, active_path, "partial", false);
    var reopened = try Store.open(alloc, memory.storage(), "/posting-sealed-tail");
    defer reopened.deinit();
    try std.testing.expectEqual(@as(u64, 2), reopened.covered_source_sequence);
    try std.testing.expectEqual(active_bytes, try memory.storage().fileSize(active_path));
    const sealed_path = try store.walPathAlloc(sealed_generation);
    defer alloc.free(sealed_path);
    try memory.storage().deleteFileAbsolute(sealed_path);
    try std.testing.expectError(error.MissingPostingWal, Store.open(alloc, memory.storage(), "/posting-sealed-tail"));
}

test "storage.posting checkpoint retains newer sealed extents across prefix reclamation" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    var store = try Store.open(alloc, memory.storage(), "/posting-multiple-extents");
    defer store.deinit();
    var writer = posting_segment.Writer.init(alloc);
    defer writer.deinit();
    const segment = try writer.build();
    defer alloc.free(segment);
    try store.publishCheckpoint(1, 0, segment);
    var prefix: u64 = 0;
    for (1..4) |sequence| {
        try store.appendCoverage(try store.nextBatchId(), sequence, .{ .sync = true });
        if (sequence == 1) prefix = store.wal_committed_bytes;
        try std.testing.expect(try store.sealWalForCheckpoint());
    }
    const before = store.checkpoint.?;
    const staged = try store.stageCheckpointSegment(2, segment);
    var prepared = try store.prepareStagedReceiptPreservingWalTail(2, 1, prefix, staged, .full);
    defer prepared.deinit();
    try store.commitPrepared(&prepared);
    prepared.reclaimObsolete();
    try std.testing.expectEqual(@as(u8, 2), store.checkpoint.?.sealed_wal_count);
    try std.testing.expectEqual(before.wal_generation, store.wal_generation);
    _ = try store.reclaimUnreferencedFiles();
    for (before.sealed_wals[1..3]) |extent| {
        const path = try store.walPathAlloc(extent.generation);
        defer alloc.free(path);
        try std.testing.expectEqual(extent.committed_bytes, try memory.storage().fileSize(path));
    }
    var reopened = try Store.open(alloc, memory.storage(), "/posting-multiple-extents");
    defer reopened.deinit();
    try std.testing.expectEqual(@as(u64, 3), reopened.covered_source_sequence);
    try std.testing.expectEqual(@as(?u64, 3), reopened.last_committed_batch);
    try std.testing.expectEqual(store.wal_committed_bytes, reopened.wal_committed_bytes);
    try reopened.appendCoverage(try reopened.nextBatchId(), 4, .{ .sync = true });
}

test "storage.posting prepared checkpoint leaves CURRENT writable on reader failure and rejects stale tails" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    var store = try Store.open(alloc, memory.storage(), "/posting-prepared");
    defer store.deinit();
    var writer = posting_segment.Writer.init(alloc);
    defer writer.deinit();
    try writer.appendBaseAt(7, 10, "base");
    const bytes = try writer.build();
    defer alloc.free(bytes);
    try store.publishCheckpoint(1, 10, bytes);
    const staged = try store.stageCheckpointSegment(2, bytes);
    var prepared = try store.prepareStagedReceiptPreservingWalTail(2, 10, 0, staged, .full);
    defer prepared.deinit();

    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    prepared.next.alloc = failing.allocator();
    try std.testing.expectError(error.OutOfMemory, prepared.openReaders());
    prepared.next.alloc = alloc;
    var observed = try Store.open(alloc, memory.storage(), "/posting-prepared");
    defer observed.deinit();
    try std.testing.expectEqual(@as(?u64, 1), observed.latestSegmentGeneration());
    try std.testing.expect(!store.poisoned);

    // Same-sequence maintenance must invalidate the prepared byte boundary.
    try store.appendBatch(try store.nextBatchId(), &.{.{ .kind = .base, .posting_id = 7, .source_sequence = 10, .payload = "tail" }}, 10);
    try std.testing.expectError(error.InvalidPostingWalBoundary, store.commitPrepared(&prepared));
    var refreshed = try store.prepareStagedReceiptPreservingWalTail(2, 10, 0, staged, .full);
    defer refreshed.deinit();
    var readers = try refreshed.openReaders();
    defer {
        for (readers.segments) |*segment| segment.deinit(alloc);
        alloc.free(readers.segments);
        readers.store.deinit();
    }
    var replay = try readers.store.recoverWal();
    defer replay.deinit();
    try std.testing.expectEqualStrings("tail", replay.replay.latest(7, .base).?.payload);
    try store.commitPrepared(&refreshed);
    try std.testing.expectEqual(@as(?u64, 2), store.latestSegmentGeneration());
    try std.testing.expectError(error.PostingPublicationAlreadyCommitted, store.commitPrepared(&refreshed));
    refreshed.reclaimObsolete();
    var reopened = try Store.open(alloc, memory.storage(), "/posting-prepared");
    defer reopened.deinit();
    try std.testing.expectEqual(store.wal_committed_bytes, reopened.wal_committed_bytes);
    try std.testing.expectEqual(store.checkpoint, reopened.checkpoint);
}

test "storage.posting delta publication survives restart and full compaction" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();

    var store = try Store.open(alloc, memory.storage(), "/posting-delta-chain");
    defer store.deinit();
    var base_writer = posting_segment.Writer.init(alloc);
    defer base_writer.deinit();
    try base_writer.appendBaseAt(7, 10, "base-v1");
    try base_writer.appendValueAt(9, .vector_leaf, 10, "leaf-v1");
    const base = try base_writer.build();
    defer alloc.free(base);
    try store.publishCheckpoint(1, 10, base);

    try store.appendBatch(try store.nextBatchId(), &.{
        .{ .kind = .base, .posting_id = 7, .source_sequence = 11, .payload = "base-v2" },
        .{ .kind = .vector_leaf_tombstone, .posting_id = 9, .source_sequence = 11, .payload = &.{} },
    }, 11);
    const flattened_wal_bytes = store.wal_committed_bytes;
    var delta_writer = posting_segment.Writer.init(alloc);
    defer delta_writer.deinit();
    try delta_writer.appendBaseAt(7, 11, "base-v2");
    try delta_writer.appendValueAt(9, .vector_leaf_tombstone, 11, &.{});
    const delta = try delta_writer.build();
    defer alloc.free(delta);
    const staged = try store.stageCheckpointSegment(2, delta);
    try store.publishStagedDeltaPreservingWalTail(2, 11, delta, flattened_wal_bytes, staged);
    try std.testing.expectEqual(@as(u8, 1), store.checkpoint.?.delta_segment_count);
    try std.testing.expectEqual(@as(u64, 2), store.latestSegmentGeneration().?);
    _ = try memory.storage().fileSize("/posting-delta-chain/segment-1.afps");
    _ = try memory.storage().fileSize("/posting-delta-chain/segment-2.afps");

    store.deinit();
    var opened = try Store.openWithSegmentAlloc(alloc, memory.storage(), "/posting-delta-chain");
    try std.testing.expectEqual(@as(usize, 2), opened.segments.len);
    var base_reader = try posting_segment.VerifiedReader.init(alloc, opened.segments[0].bytes());
    defer base_reader.deinit();
    var delta_reader = try posting_segment.VerifiedReader.init(alloc, opened.segments[1].bytes());
    defer delta_reader.deinit();
    try std.testing.expectEqualStrings("base-v1", (try base_reader.getValue(7, .base)).?);
    try std.testing.expectEqualStrings("base-v2", (try delta_reader.getValue(7, .base)).?);
    try std.testing.expect((try delta_reader.getValue(9, .vector_leaf_tombstone)) != null);
    store = opened.store;
    for (opened.segments) |*segment| segment.deinit(alloc);
    alloc.free(opened.segments);

    var compacted_writer = posting_segment.Writer.init(alloc);
    defer compacted_writer.deinit();
    try compacted_writer.appendBaseAt(7, 11, "base-v2");
    const compacted = try compacted_writer.build();
    defer alloc.free(compacted);
    try store.publishCheckpoint(3, 11, compacted);
    try std.testing.expectEqual(@as(u8, 0), store.checkpoint.?.delta_segment_count);
    try std.testing.expectError(error.FileNotFound, memory.storage().fileSize("/posting-delta-chain/segment-1.afps"));
    try std.testing.expectError(error.FileNotFound, memory.storage().fileSize("/posting-delta-chain/segment-2.afps"));
    _ = try memory.storage().fileSize("/posting-delta-chain/segment-3.afps");
}

test "storage.posting suffix compaction retains base and delays retired files until leases release" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    var store = try Store.open(alloc, memory.storage(), "/posting-fold");
    defer store.deinit();
    var writer = posting_segment.Writer.init(alloc);
    defer writer.deinit();
    try writer.appendBaseAt(7, 1, "base");
    const bytes = try writer.build();
    defer alloc.free(bytes);
    try store.publishCheckpoint(1, 1, bytes);
    for (2..10) |generation| {
        const staged = try store.stageCheckpointSegment(generation, bytes);
        try store.publishStagedDeltaPreservingWalTail(generation, 1, bytes, 0, staged);
    }
    var old = try Store.openWithSegmentAlloc(alloc, memory.storage(), "/posting-fold");
    defer old.store.deinit();
    var old_owned = true;
    defer if (old_owned) {
        for (old.segments) |*segment| segment.deinit(alloc);
        alloc.free(old.segments);
    };
    const staged = try store.stageCheckpointSegment(10, bytes);
    var prepared = try store.prepareStagedReceiptPreservingWalTail(10, 1, 0, staged, .compact_deltas);
    defer prepared.deinit();
    var next = try prepared.openReadersReusing(old.segments);
    defer {
        for (next.segments) |*segment| segment.deinit(alloc);
        alloc.free(next.segments);
        next.store.deinit();
    }
    try std.testing.expectEqual(old.segments[0].bytes().ptr, next.segments[0].bytes().ptr);
    // Before CURRENT commits, neither live nor staged identities are removed.
    prepared.reclaimObsoleteWithLeases(old.segments);
    _ = try memory.storage().fileSize("/posting-fold/segment-2.afps");
    try store.commitPrepared(&prepared);
    prepared.reclaimObsoleteWithLeases(old.segments);
    try std.testing.expectEqual(@as(u8, 1), store.checkpoint.?.delta_segment_count);
    try std.testing.expectEqual(@as(u64, bytes.len * 2), store.segment_bytes);
    _ = try memory.storage().fileSize("/posting-fold/segment-2.afps");
    for (old.segments) |*segment| segment.deinit(alloc);
    alloc.free(old.segments);
    old_owned = false;
    // MemoryStorage has no owned lifetime lease. Unsupported retirement is
    // deliberately left as startup debt, never a borrowed callback.
    _ = try memory.storage().fileSize("/posting-fold/segment-2.afps");
    _ = try store.reclaimUnreferencedFiles();
    try std.testing.expectError(error.FileNotFound, memory.storage().fileSize("/posting-fold/segment-2.afps"));
    _ = try memory.storage().fileSize("/posting-fold/segment-1.afps");
    var reopened = try Store.open(alloc, memory.storage(), "/posting-fold");
    defer reopened.deinit();
    try std.testing.expectEqual(store.checkpoint, reopened.checkpoint);
    try std.testing.expectEqual(@as(u64, bytes.len * 2), reopened.segment_bytes);
}

test "storage.posting segment publication rejects a non-commit WAL boundary" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();

    var store = try Store.open(alloc, memory.storage(), "/posting-bad-boundary");
    defer store.deinit();
    var writer = posting_segment.Writer.init(alloc);
    defer writer.deinit();
    try writer.appendBaseAt(1, 1, "one");
    const segment = try writer.build();
    defer alloc.free(segment);
    try store.publishCheckpoint(1, 1, segment);
    try store.appendCoverage(1, 2, .{ .sync = false });
    try std.testing.expectError(
        error.InvalidPostingWalBoundary,
        store.publishCheckpointPreservingWalTail(2, 2, segment, store.wal_committed_bytes - 1),
    );
}

test "storage.posting reader staging neither changes CURRENT nor rewrites the live WAL" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    var store = try Store.open(alloc, memory.storage(), "/posting-read-stage");
    defer store.deinit();
    var writer = posting_segment.Writer.init(alloc);
    defer writer.deinit();
    try writer.appendBaseAt(7, 1, "base");
    const bytes = try writer.build();
    defer alloc.free(bytes);
    try store.publishCheckpoint(1, 1, bytes);
    const delta = try store.stageCheckpointSegment(2, bytes);
    try store.publishStagedDeltaPreservingWalTail(2, 1, bytes, 0, delta);
    var old = try Store.openWithSegmentAlloc(alloc, memory.storage(), "/posting-read-stage");
    defer old.deinit();
    const staged = try store.stageCheckpointSegment(3, bytes);
    try store.appendCoverage(1, 2, .{ .sync = true });
    const checkpoint_before = store.checkpoint;
    const wal_generation_before = store.wal_generation;
    var before = try store.recoverWal();
    defer before.deinit();
    for ([_]Store.PublicationMode{ .full, .delta, .compact_deltas }) |mode| {
        var readers = try store.openStagedReadersReusing(alloc, staged, 1, mode, old.segments);
        defer readers.deinit();
        const checkpoint = readers.store.checkpoint.?;
        try std.testing.expectEqual(@as(u64, 1), readers.store.covered_source_sequence);
        try std.testing.expectEqual(@as(u64, 3), checkpoint.latestSegmentGeneration());
        try std.testing.expectEqual(@as(usize, switch (mode) {
            .full => 1,
            .delta => 3,
            .compact_deltas => 2,
        }), readers.segments.len);
        if (mode != .full) try std.testing.expectEqual(old.segments[0].bytes().ptr, readers.segments[0].bytes().ptr);
        for (readers.segments, 0..) |segment, i|
            try std.testing.expect(segment.matchesIdentity(store.root_dir, checkpoint.segment(i)));
        try std.testing.expectEqual(checkpoint_before, store.checkpoint);
        try std.testing.expectEqual(wal_generation_before, store.wal_generation);
        var after = try store.recoverWal();
        defer after.deinit();
        try std.testing.expectEqualSlices(u8, before.bytes, after.bytes);
        var reopened = try Store.open(alloc, memory.storage(), "/posting-read-stage");
        defer reopened.deinit();
        try std.testing.expectEqual(checkpoint_before, reopened.checkpoint);
        try std.testing.expectEqual(@as(u64, 2), reopened.covered_source_sequence);
    }
}

fn testStagedReaderAllocationFailure(reader_alloc: Allocator) !void {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();
    var store = try Store.open(alloc, memory.storage(), "/posting-reader-allocation");
    defer store.deinit();
    var writer = posting_segment.Writer.init(alloc);
    defer writer.deinit();
    try writer.appendBaseAt(7, 1, "base");
    const bytes = try writer.build();
    defer alloc.free(bytes);
    try store.publishCheckpoint(1, 1, bytes);
    var old = try Store.openWithSegmentAlloc(alloc, memory.storage(), store.root_dir);
    defer old.deinit();
    const staged = try store.stageCheckpointSegment(2, bytes);
    // Fail only the new reader allocations, including a failure after an old
    // mapping has been retained. Every partial lease/array must unwind.
    var readers = try store.openStagedReadersReusing(reader_alloc, staged, 1, .delta, old.segments);
    defer readers.deinit();
    try std.testing.expectEqual(old.segments[0].bytes().ptr, readers.segments[0].bytes().ptr);
}

test "storage.posting staged readers unwind every allocation failure" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, testStagedReaderAllocationFailure, .{});
}

test "storage.posting segment store bounds WAL tails relative to the segment" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();

    var store = try Store.open(alloc, memory.storage(), "/posting-policy");
    defer store.deinit();
    var segment_writer = posting_segment.Writer.init(alloc);
    defer segment_writer.deinit();
    const base: [256]u8 = @splat('x');
    try segment_writer.appendBaseAt(1, 1, &base);
    const segment = try segment_writer.build();
    defer alloc.free(segment);
    try store.publishCheckpoint(1, 1, segment);
    try std.testing.expect(!store.shouldCheckpoint(.{ .min_wal_bytes = 1, .max_wal_bytes = 1024, .wal_to_segment_percent = 50 }));

    try store.appendCoverage(2, 2, .{ .sync = false });
    try std.testing.expect(store.shouldCheckpoint(.{ .min_wal_bytes = 1, .max_wal_bytes = 1024, .wal_to_segment_percent = 1 }));
}

test "storage.posting segment invalidation removes only the publication pointer" {
    const alloc = std.testing.allocator;
    var memory = lsm_backend.MemoryStorage.init(alloc);
    defer memory.deinit();

    var store = try Store.open(alloc, memory.storage(), "/posting-invalidate");
    var segment_writer = posting_segment.Writer.init(alloc);
    defer segment_writer.deinit();
    try segment_writer.appendBaseAt(1, 1, "base");
    const segment = try segment_writer.build();
    defer alloc.free(segment);
    try store.publishCheckpoint(1, 1, segment);
    try store.invalidate();
    store.deinit();

    try std.testing.expectError(error.FileNotFound, memory.storage().fileSize("/posting-invalidate/CURRENT"));
    try std.testing.expect((try memory.storage().fileSize("/posting-invalidate/segment-1.afps")) > 0);
    store = try Store.open(alloc, memory.storage(), "/posting-invalidate");
    defer store.deinit();
    try std.testing.expect(store.checkpoint == null);
}

test "enrolled HBC posting segments cold-load the directory and authenticate borrowed values" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var native = try lsm_backend.NativeStorage.init(a, .threaded);
    defer native.deinit();
    const storage = native.storage();
    var parent = lsm_backend.WalProtection.initForDirectory(io, &@splat(39), @splat(107));
    defer parent.deinit();
    try std.testing.expectError(error.LsmDirectoryIndexProtectionRequired, DirectoryScope.init(&parent, "profiles"));
    parent.index_format = .graph;
    try std.testing.expectError(error.InvalidArgument, DirectoryScope.init(&parent, ""));
    const scope = try DirectoryScope.init(&parent, "profiles");
    // A borrowed scope still needs a valid mount when the store opens.
    parent.index_format = .primary;
    try std.testing.expectError(error.LsmDirectoryIndexProtectionRequired, Store.openScoped(a, storage, root, false, scope));
    parent.index_format = .graph;
    const marker = "diagnosis-private-patient-posting";
    const value = try a.alloc(u8, 4 * 1024 * 1024);
    defer a.free(value);
    @memset(value, 19);
    @memcpy(value[120..][0..marker.len], marker);
    {
        var store = try Store.openScoped(a, storage, root, false, scope);
        defer store.deinit();
        var staged = try store.beginStagedCheckpointSegment(1);
        defer staged.deinit();
        var writer = posting_segment.StreamingWriter.init(a);
        defer writer.deinit();
        try writer.appendValueAt(staged.output(), 7, .base, 1, value);
        try writer.appendValueAt(staged.output(), 8, .base, 1, "small");
        const receipt = try writer.finish(staged.output());
        const segment = try staged.finish(receipt.admission_checksum);
        var prepared = try store.prepareStagedCheckpoint(1, 1, segment);
        defer prepared.deinit();
        try store.commitPrepared(&prepared);
        var too_big = try store.beginStagedCheckpointSegment(2);
        defer too_big.deinit();
        // Exercise the sealed writer limit without allocating a 4 GiB segment.
        try std.testing.expectEqual(max_segment_bytes, too_big.max_bytes);
        too_big.max_bytes = 8;
        try too_big.output().appendSlice(marker);
        try std.testing.expectError(error.ProtectedPostingGenerationTooLarge, too_big.finish(16));
        try std.testing.expectEqual(@as(u64, 1), store.checkpoint.?.segment_generation);
    }
    const path = try checkpointSegmentPathAlloc(a, root, 1);
    defer a.free(path);
    const wire = try storage.readFileAlloc(a, path, 8 * 1024 * 1024);
    defer a.free(wire);
    try std.testing.expect(std.mem.indexOf(u8, wire, marker) == null);
    try std.testing.expectError(error.AuthenticationFailed, Store.openScopedWithSegments(a, storage, root, true, true, try DirectoryScope.init(&parent, "other")));
    {
        var mounted = try Store.openScopedWithSegments(a, storage, root, true, true, scope);
        defer mounted.deinit();
        const segment = mounted.segments[0].shared.payload.paged;
        try std.testing.expect(segment.reader.data.len < 1024);
        try std.testing.expect(segment.values[0].address.load(.acquire) == null);
        var verified = try mounted.segments[0].verifiedReader(a);
        defer verified.deinit();
        try std.testing.expectEqualStrings("small", (try verified.getBase(8)).?);
        try std.testing.expect(segment.values[0].address.load(.acquire) == null);
        const cold = (try verified.getBase(7)).?;
        try std.testing.expectEqualSlices(u8, value, cold);
        try std.testing.expectEqual(cold.ptr, (try verified.getBase(7)).?.ptr);
    }
    wire[64 * 1024] ^= 1;
    try generation_publication.replaceColdImmutable(a, storage, path, wire);
    var damaged = try Store.openScopedWithSegments(a, storage, root, true, true, scope);
    defer damaged.deinit();
    var verified = try damaged.segments[0].verifiedReader(a);
    defer verified.deinit();
    try std.testing.expectEqualStrings("small", (try verified.getBase(8)).?);
    try std.testing.expectError(error.AuthenticationFailed, verified.getBase(7));
}

test "enrolled HBC posting suffix compaction protects retired leases and binds identical deltas to their generation" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var native = try lsm_backend.NativeStorage.init(a, .threaded);
    defer native.deinit();
    const storage = native.storage();
    var parent = lsm_backend.WalProtection.initForDirectory(io, &@splat(39), @splat(107));
    defer parent.deinit();
    parent.index_format = .graph;
    const scope = try DirectoryScope.init(&parent, "profiles");
    const marker = "private-retained-posting";
    var writer = posting_segment.Writer.init(a);
    defer writer.deinit();
    try writer.appendBaseAt(7, 1, marker);
    const bytes = try writer.build();
    defer a.free(bytes);
    const retired_path = try checkpointSegmentPathAlloc(a, root, 2);
    defer a.free(retired_path);
    const live_path = try checkpointSegmentPathAlloc(a, root, 4);
    defer a.free(live_path);
    const retired_wire = retired: {
        var store = try Store.openScoped(a, storage, root, false, scope);
        defer store.deinit();
        try store.publishCheckpoint(1, 1, bytes);
        for (2..4) |generation| {
            const staged = try store.stageCheckpointSegment(generation, bytes);
            try store.publishStagedDeltaPreservingWalTail(generation, 1, bytes, 0, staged);
        }
        var old = try Store.openScopedWithSegments(a, storage, root, true, true, scope);
        defer old.deinit();
        const staged = try store.stageCheckpointSegment(4, bytes);
        var prepared = try store.prepareStagedReceiptPreservingWalTail(4, 1, 0, staged, .compact_deltas);
        defer prepared.deinit();
        var next = try prepared.openReadersReusing(old.segments);
        defer next.deinit();
        try std.testing.expectEqual(old.segments[0].shared, next.segments[0].shared);
        try store.commitPrepared(&prepared);
        prepared.reclaimObsoleteWithLeases(old.segments);

        // A query pinned before publication can fault in a retired page for
        // the first time after CURRENT changes. Its file stays encrypted.
        try std.testing.expect(old.segments[1].shared.payload.paged.values[0].address.load(.acquire) == null);
        var reader = try old.segments[1].verifiedReader(a);
        defer reader.deinit();
        try std.testing.expectEqualStrings(marker, (try reader.getBase(7)).?);
        break :retired try storage.readFileAlloc(a, retired_path, 1024 * 1024);
    };
    defer a.free(retired_wire);
    try std.testing.expect(std.mem.indexOf(u8, retired_wire, marker) == null);
    try std.testing.expectError(error.FileNotFound, storage.fileSize(retired_path));
    {
        var cold = try Store.openScopedWithSegments(a, storage, root, true, true, scope);
        defer cold.deinit();
        try std.testing.expectEqual(2, cold.segments.len);
        var reader = try cold.segments[1].verifiedReader(a);
        defer reader.deinit();
        try std.testing.expectEqualStrings(marker, (try reader.getBase(7)).?);
    }
    // Both deltas have the same admission checksum and plaintext. Only the
    // generation binding distinguishes the retained copy from its successor.
    const live_wire = try storage.readFileAlloc(a, live_path, 1024 * 1024);
    defer a.free(live_wire);
    try std.testing.expect(std.mem.indexOf(u8, live_wire, marker) == null);
    try generation_publication.replaceColdImmutable(a, storage, live_path, retired_wire);
    try std.testing.expectError(error.AuthenticationFailed, Store.openScopedWithSegments(a, storage, root, true, true, scope));
}

test "enrolled HBC posting WAL authenticates sealed extents, active snapshot cuts and checkpoint controls" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var native = try lsm_backend.NativeStorage.init(a, .threaded);
    defer native.deinit();
    const storage = native.storage();
    var parent = lsm_backend.WalProtection.initForDirectory(io, &@splat(91), @splat(7));
    defer parent.deinit();
    parent.index_format = .graph;
    parent.write_suite = .aes256_gcm;
    const scope = try DirectoryScope.init(&parent, "profiles");
    const wrong = try DirectoryScope.init(&parent, "profiles-other");
    var store = try Store.openScoped(a, storage, root, false, scope);
    defer store.deinit();
    var writer = posting_segment.Writer.init(a);
    defer writer.deinit();
    try writer.appendBaseAt(7, 0, "base");
    const segment = try writer.build();
    defer a.free(segment);
    try store.publishCheckpoint(1, 0, segment);
    try store.markAuthoritative();
    const receipt = try tmp.dir.readFileAlloc(io, authority_name, a, .limited(128));
    defer a.free(receipt);
    try std.testing.expectEqualSlices(u8, authorityReceipt(scope).bytes(), receipt);
    try std.testing.expect(!std.mem.eql(u8, receipt, authorityReceipt(wrong).bytes()));
    const marker = "posting-patient-data-private";
    const payload = try a.alloc(u8, 80 * 1024);
    defer a.free(payload);
    @memset(payload, 19);
    @memcpy(payload[65 * 1024 ..][0..marker.len], marker);
    try store.appendBatch(1, &.{.{ .kind = .base, .posting_id = 7, .source_sequence = 1, .payload = payload }}, 1);
    const sealed_path = try store.walPathAlloc(store.wal_generation);
    defer a.free(sealed_path);
    try std.testing.expect(try store.sealWalForCheckpoint());
    const sealed = try storage.readFileAlloc(a, sealed_path, 100 * 1024);
    defer a.free(sealed);
    try std.testing.expect(std.mem.startsWith(u8, sealed, frame_magic));
    try std.testing.expect(std.mem.indexOf(u8, sealed, marker) == null);
    try store.appendBatch(2, &.{.{ .kind = .base, .posting_id = 8, .source_sequence = 2, .payload = marker }}, 2);
    var checkpoint = store.checkpoint.?;
    checkpoint.wal_committed_bytes = store.wal_committed_bytes;
    const cut_bytes = try store.activeWireBytes(checkpoint.wal_committed_bytes - checkpoint.sealedWalBytes());
    try store.appendBatch(3, &.{.{ .kind = .base, .posting_id = 9, .source_sequence = 3, .payload = "after snapshot" }}, 3);
    const active_path = try store.walPathAlloc(store.wal_generation);
    defer a.free(active_path);
    const active = try storage.readFileAlloc(a, active_path, 1024);
    defer a.free(active);
    try std.testing.expect(cut_bytes < active.len and std.mem.indexOf(u8, active, marker) == null);
    const current = try store.encodeCheckpoint(a, checkpoint);
    defer a.free(current);
    try std.testing.expect(std.mem.startsWith(u8, current, frames.posting_manifest_magic));
    var cut = try tmp.dir.createDirPathOpen(io, "cut", .{});
    defer cut.close(io);
    const cut_root = try cut.realPathFileAlloc(io, ".", a);
    defer a.free(cut_root);
    const base_path = try checkpointSegmentPathAlloc(a, root, checkpoint.segment_generation);
    defer a.free(base_path);
    const base = try storage.readFileAlloc(a, base_path, 4096);
    defer a.free(base);
    try cut.writeFile(io, .{ .sub_path = std.fs.path.basename(base_path), .data = base });
    try cut.writeFile(io, .{ .sub_path = std.fs.path.basename(sealed_path), .data = sealed });
    try cut.writeFile(io, .{ .sub_path = std.fs.path.basename(active_path), .data = active[0..@intCast(cut_bytes)] });
    try cut.writeFile(io, .{ .sub_path = authority_name, .data = receipt });
    try cut.writeFile(io, .{ .sub_path = current_name, .data = current });
    {
        var reopened = try Store.openScopedWithSegments(a, storage, cut_root, true, true, scope);
        defer reopened.deinit();
        const recovered = &reopened.wal.?.replay;
        try std.testing.expectEqualSlices(u8, payload, recovered.latest(7, .base).?.payload);
        try std.testing.expectEqualStrings(marker, recovered.latest(8, .base).?.payload);
        try std.testing.expect(recovered.latest(9, .base) == null);
    }
    try std.testing.expectError(error.AuthenticationFailed, Store.openScoped(a, storage, cut_root, true, wrong));
    {
        var readonly = try Store.openScopedForBackup(a, storage, cut_root, scope, false);
        defer readonly.deinit();
        try std.testing.expect(!try readonly.sealWalForBackup());
    }
    {
        var capture = try Store.openScopedForBackup(a, storage, cut_root, scope, true);
        defer capture.deinit();
        const observed = try cut.readFileAlloc(io, current_name, a, .limited(max_control_bytes + frames.manifest_overhead + 1));
        defer a.free(observed);
        try std.testing.expectEqualSlices(u8, current, observed);
        try std.testing.expectError(error.ReadOnly, capture.sealWalForCheckpoint());
        try std.testing.expectError(error.ReadOnly, capture.markAuthoritative());
        try std.testing.expect(try capture.sealWalForBackup());
        try std.testing.expect(!try capture.sealWalForBackup());
        var reopened = try Store.openScopedWithSegments(a, storage, cut_root, true, true, scope);
        defer reopened.deinit();
        try std.testing.expectEqual(@as(u8, 2), reopened.store.checkpoint.?.sealed_wal_count);
        try std.testing.expectEqualStrings(marker, reopened.wal.?.replay.latest(8, .base).?.payload);
        try std.testing.expect(reopened.wal.?.replay.latest(9, .base) == null);
        // Return this independent copy to its original cut for the missing-CURRENT checks.
        const rotated_path = try capture.walPathAlloc(capture.wal_generation);
        defer a.free(rotated_path);
        try cut.deleteFile(io, std.fs.path.basename(rotated_path));
        try cut.writeFile(io, .{ .sub_path = current_name, .data = current });
    }
    try storage.appendFileAbsolute(a, active_path, "AFP", false);
    try std.testing.expectError(error.PostingWalUncommittedTail, Store.openScopedForBackup(a, storage, root, scope, true));
    try std.testing.expectEqual(@as(u64, active.len + 3), try storage.fileSize(active_path));
    try std.testing.expectError(error.PostingWalUncommittedTail, Store.openScoped(a, storage, root, true, scope));
    {
        var repaired = try Store.openScoped(a, storage, root, false, scope);
        defer repaired.deinit();
        try std.testing.expectEqual(@as(?u64, 3), repaired.last_committed_batch);
        try std.testing.expectEqual(@as(u64, active.len), try storage.fileSize(active_path));
    }
    sealed[70 * 1024] ^= 1;
    try storage.writeFileAbsolute(sealed_path, sealed);
    try std.testing.expectError(error.AuthenticationFailed, Store.openScoped(a, storage, root, false, scope));
    try cut.deleteFile(io, current_name);
    // A retained WAL alone requires recovery, even without AUTHORITY.
    try cut.deleteFile(io, authority_name);
    try std.testing.expectError(error.MissingPostingCheckpoint, Store.openScoped(a, storage, cut_root, false, scope));
    try std.testing.expectError(error.FileNotFound, cut.access(io, "wal-1.afpw", .{}));
    const preserved = try cut.readFileAlloc(io, std.fs.path.basename(active_path), a, .limited(1024));
    defer a.free(preserved);
    try std.testing.expectEqualSlices(u8, active[0..@intCast(cut_bytes)], preserved);
    try cut.deleteFile(io, std.fs.path.basename(sealed_path));
    try cut.deleteFile(io, std.fs.path.basename(active_path));
    // Authority follows publication even when the new WAL is empty.
    try cut.writeFile(io, .{ .sub_path = authority_name, .data = receipt });
    try cut.writeFile(io, .{ .sub_path = std.fs.path.basename(active_path), .data = "" });
    try std.testing.expectError(error.MissingPostingCheckpoint, Store.openScopedWithSegments(a, storage, cut_root, false, true, scope));
    try std.testing.expectError(error.FileNotFound, cut.access(io, "wal-1.afpw", .{}));
    try cut.deleteFile(io, authority_name);
    try cut.writeFile(io, .{ .sub_path = "wal-1.afpw", .data = sealed });
    try std.testing.expectError(error.MissingPostingCheckpoint, Store.openScoped(a, storage, cut_root, false, scope));
    const untouched = try cut.readFileAlloc(io, "wal-1.afpw", a, .limited(100 * 1024));
    defer a.free(untouched);
    try std.testing.expectEqualSlices(u8, sealed, untouched);
}

test "enrolled HBC posting metadata reuses authenticated index pages" {
    const vectors = vectorindex.hbc_vector_directory;
    const clock = @import("antfly_platform").time;
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    const path = try checkpointSegmentPathAlloc(a, root, 1);
    defer a.free(path);
    var native = try lsm_backend.NativeStorage.init(a, .threaded);
    defer native.deinit();
    const storage = native.storage();
    var key = protected.Protection.initForStore(io, &@splat(51), @splat(17));
    defer key.deinit();
    var writer = try vectors.Writer.init(a);
    defer writer.deinit();
    const count = 16384;
    for (1..count + 1) |id| {
        var metadata: [16]u8 = @splat(43);
        std.mem.writeInt(u64, metadata[0..8], id, .little);
        try writer.appendRow(id, "leaf-001", &metadata);
    }
    const directory = try writer.build();
    defer a.free(directory);
    var outer = posting_segment.Writer.init(a);
    defer outer.deinit();
    try outer.appendValueBorrowedAt(0, .vector_directory, 1, directory);
    const bytes = try outer.build();
    defer a.free(bytes);
    try protected.publish(a, storage, path, &key, 1, bytes, max_segment_bytes);
    const segment = try protected.Segment.open(a, storage, path, &key, 1, protected.max_generation_bytes, true, max_segment_bytes);
    defer segment.deinit();
    const reader = segment.vector_directory.?;
    try std.testing.expect(reader.range.?.source.range.?.pages != null);
    const bench = std.c.getenv("ANTFLY_BENCH_PROTECTED_POSTING_PAGES") != null;
    const iterations: usize = if (bench) 128 else 1;
    const allocator = if (bench) std.heap.smp_allocator else a;
    for (0..@as(usize, if (bench) 6 else 1)) |round| {
        for (0..2) |mode| {
            const reuse = mode != round % 2;
            var view = reader.borrow();
            if (!reuse) view.range.?.source.range.?.pages = null;
            const start = clock.monotonicNs();
            for (0..iterations) |iteration| {
                var rows: vectors.QueryRows = .{};
                defer rows.deinit(allocator);
                for (0..64) |block| {
                    const id = block * 256 + iteration + 1;
                    const value = (try rows.get(allocator, view, .metadata, id, vectors.max_query_bytes)).?;
                    try std.testing.expectEqual(id, std.mem.readInt(u64, value[0..8], .little));
                }
                try std.testing.expect(rows.charge() < 32 * 1024);
            }
            const elapsed = clock.monotonicNs() - start;
            if (bench) std.debug.print("PROTECTED_POSTING_PAGES reuse={} round={d} probes={d} ns={d}\n", .{ reuse, round, iterations * 64, elapsed });
        }
    }

    // In block two the metadata begins on page two and ends on page
    // three alongside the index. Neither half can publish a partial row.
    const wire = try storage.readFileAlloc(a, path, protected.max_generation_bytes);
    defer a.free(wire);
    const pages = @import("../common/authenticated_pages.zig");
    const stride = pages.batch_bytes / pages.batch_blocks;
    for ([_]usize{ 2, 3 }) |page| {
        wire[page * stride] ^= 1;
        try generation_publication.replaceColdImmutable(a, storage, path, wire);
        wire[page * stride] ^= 1;
        const damaged = try protected.Segment.open(a, storage, path, &key, 1, protected.max_generation_bytes, true, max_segment_bytes);
        defer damaged.deinit();
        var rows: vectors.QueryRows = .{};
        defer rows.deinit(a);
        const view = damaged.vector_directory.?;
        try std.testing.expectError(error.AuthenticationFailed, rows.get(a, view, .metadata, 257, vectors.max_query_bytes));
        try std.testing.expectEqual(@as(usize, 0), rows.charge());
        const last = (try rows.get(a, view, .metadata, count, vectors.max_query_bytes)).?;
        try std.testing.expectEqual(count, std.mem.readInt(u64, last[0..8], .little));
    }
}

test "enrolled posting vector WAL idle publication coalesces coverage and rejects changed cuts" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var native = try lsm_backend.NativeStorage.init(a, .threaded);
    defer native.deinit();
    const storage = native.storage();
    var parent = lsm_backend.WalProtection.initForDirectory(io, &@splat(39), @splat(107));
    defer parent.deinit();
    parent.index_format = .graph;
    const scope = try DirectoryScope.init(&parent, "profiles");
    var writer = posting_segment.Writer.init(a);
    defer writer.deinit();
    try writer.appendBaseAt(7, 1, "private-posting");
    const bytes = try writer.build();
    defer a.free(bytes);
    const current = try checkpointCurrentPathAlloc(a, root);
    defer a.free(current);
    var store = try Store.openScoped(a, storage, root, false, scope);
    defer store.deinit();
    try store.publishCheckpoint(1, 1, bytes);
    try store.appendCoverage(1, 2, .{});
    try std.testing.expect(try store.sealWalForCheckpoint());
    try store.appendCoverage(2, 3, .{});
    const original = store.checkpoint.?;
    try std.testing.expect((try store.captureIdleWal()) == null);
    var stale = (try store.captureIdleWal()).?;
    defer stale.deinit();
    const checked = stale.verify(frame_magic);
    try store.appendCoverage(3, 4, .{ .sync = false });
    try std.testing.expect(!try store.publishIdleWal(&stale, checked));
    try std.testing.expect((try store.captureIdleWal()) == null);
    {
        var retained = try Store.openScoped(a, storage, root, true, scope);
        defer retained.deinit();
        try std.testing.expect((try retained.captureIdleWal()) == null);
        try std.testing.expect((try retained.captureWalBoundary(.drained)) == null);
        try std.testing.expectEqual(original.wal_committed_bytes, retained.checkpoint.?.wal_committed_bytes);
    }
    {
        var serving = try Store.openScopedWithSegments(a, storage, root, false, false, scope);
        defer serving.deinit();
        try std.testing.expect((try serving.store.captureIdleWal()) == null);
        try std.testing.expect((try serving.store.captureWalBoundary(.drained)) == null);
    }
    var pending = (try store.captureIdleWal()).?;
    defer pending.deinit();
    try std.testing.expect(try store.publishIdleWal(&pending, pending.verify(frame_magic)));
    try std.testing.expect((try store.captureIdleWal()) == null);
    try std.testing.expect((try store.captureWalBoundary(.drained)) == null);
    const pin = try storage.readFileAlloc(a, current, max_control_bytes + frames.manifest_overhead + 1);
    defer a.free(pin);
    {
        var reader = try Store.openScoped(a, storage, root, true, scope);
        defer reader.deinit();
        var expected = original;
        expected.wal_committed_bytes = store.wal_committed_bytes;
        try std.testing.expectEqualSlices(u8, &expected.encode(), &reader.checkpoint.?.encode());
        try std.testing.expectEqual(@as(u64, 4), reader.covered_source_sequence);
    }

    // Physical growth after verification must not be called committed.
    try store.appendCoverage(4, 5, .{});
    try std.testing.expect((try store.captureIdleWal()) == null);
    var changed = (try store.captureIdleWal()).?;
    defer changed.deinit();
    try changed.verify(frame_magic);
    try storage.appendFileAbsolute(a, changed.path, "AF", false);
    try std.testing.expectError(error.InvalidVectorWalExtent, store.publishIdleWal(&changed, {}));
    try std.testing.expectError(error.InvalidVectorWalExtent, changed.verify(frame_magic));
    const same = try storage.readFileAlloc(a, current, max_control_bytes + frames.manifest_overhead + 1);
    defer a.free(same);
    try std.testing.expectEqualSlices(u8, pin, same);
}

test "enrolled posting vector WAL recovery publishes only the durable replay boundary" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const root = try tmp.dir.realPathFileAlloc(io, ".", a);
    defer a.free(root);
    var native = try lsm_backend.NativeStorage.init(a, .threaded);
    defer native.deinit();
    const storage = native.storage();
    var parent = lsm_backend.WalProtection.initForDirectory(io, &@splat(39), @splat(107));
    defer parent.deinit();
    parent.index_format = .graph;
    const scope = try DirectoryScope.init(&parent, "profiles");
    var writer = posting_segment.Writer.init(a);
    defer writer.deinit();
    try writer.appendBaseAt(7, 1, "private-posting");
    const bytes = try writer.build();
    defer a.free(bytes);
    const current = try checkpointCurrentPathAlloc(a, root);
    defer a.free(current);
    var committed: u64 = 0;
    {
        var store = try Store.openScoped(a, storage, root, false, scope);
        defer store.deinit();
        try store.publishCheckpoint(1, 1, bytes);
        try store.appendCoverage(1, 2, .{});
        try std.testing.expect(try store.sealWalForCheckpoint());
        try store.appendCoverage(2, 3, .{});
        committed = store.wal_committed_bytes;
        try std.testing.expect(committed > store.checkpoint.?.wal_committed_bytes);
    }
    {
        var reader = try Store.openScoped(a, storage, root, true, scope);
        defer reader.deinit();
        try std.testing.expectEqual(committed, reader.wal_committed_bytes);
        try std.testing.expect(reader.checkpoint.?.wal_committed_bytes < committed);
    }
    {
        var recovered = try Store.openScoped(a, storage, root, false, scope);
        defer recovered.deinit();
        try std.testing.expectEqual(committed, recovered.checkpoint.?.wal_committed_bytes);
        try std.testing.expectEqual(@as(u64, 1), recovered.checkpoint.?.covered_source_sequence);
        try std.testing.expectEqual(@as(u64, 3), recovered.covered_source_sequence);
        try std.testing.expectEqual(1, recovered.checkpoint.?.sealed_wal_count);
    }
    const pin = try storage.readFileAlloc(a, current, max_control_bytes + frames.manifest_overhead + 1);
    defer a.free(pin);
    var again = try Store.openScoped(a, storage, root, false, scope);
    defer again.deinit();
    try std.testing.expectEqual(committed, again.checkpoint.?.wal_committed_bytes);
    const same = try storage.readFileAlloc(a, current, max_control_bytes + frames.manifest_overhead + 1);
    defer a.free(same);
    try std.testing.expectEqualSlices(u8, pin, same);
}

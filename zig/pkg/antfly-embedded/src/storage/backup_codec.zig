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
const Allocator = std.mem.Allocator;
const Crc32 = @import("antfly_hash").Crc32;
const Blake3 = std.crypto.hash.Blake3;
const ArrayList = std.ArrayList;

/// AFB file magic bytes: "ANTFLYB\n"
pub const magic = [8]u8{ 'A', 'N', 'T', 'F', 'L', 'Y', 'B', '\n' };

/// AFB1 remains readable. AFB2 is the common transport envelope for portable
/// logical streams and native physical generations, including self-describing
/// relational-row document entries.
/// Descriptor used by logical snapshots and replication seed transports.
pub const logical_snapshot_manifest_file_name = "SNAPSHOT.json";

pub const legacy_format_version: u32 = 1;
pub const format_version: u32 = 2;

/// Fixed size of the file header in bytes.
pub const header_size: usize = 64;

/// Block envelope overhead: type(1) + flags(1) + payload_len(4) + crc32(4).
pub const block_envelope_overhead: usize = 10;

/// Portable writers target 4 MiB blocks. Leave headroom for a large individual
/// record while bounding malformed lengths and compressed expansion before
/// they reach the importer allocator.
pub const max_block_payload_bytes: usize = 128 * 1024 * 1024;

// --- Block types ---

pub const BlockType = enum(u8) {
    cluster_manifest = 0x01,
    table_manifest = 0x02,
    shard_header = 0x03,
    /// Required first block in AFB2. It describes representation, full/delta
    /// semantics, parent identity, and codec/security metadata.
    bundle_manifest = 0x04,
    document_batch = 0x10,
    embedding_batch = 0x11,
    sparse_batch = 0x12,
    summary_batch = 0x13,
    chunk_batch = 0x14,
    edge_batch = 0x15,
    transaction_batch = 0x16,
    doc_identity_batch = 0x17,
    metadata_batch = 0x18,
    artifact_batch = 0x19,
    resolution_batch = 0x1A,
    /// Authenticated online source-copy only; ordinary restores rebuild their
    /// own claims and must reject this owner-bound shadow integrity stream.
    integrity_batch = 0x1B,
    /// Certified online source-copy only. Preserves physical artifact
    /// ownership and incarnation state; never accepted by ordinary restore.
    source_artifact_batch = 0x1C,
    /// Certified source-copy only. Inert producer proofs and a bitmap of
    /// source-cut output owners; receivers must issue their own adoption.
    source_proof_batch = 0x1D,
    /// Exact versioned relationship artifact keys and portable edge values.
    graph_relationship_batch = 0x1E,
    /// Logical seed inputs and bound derived vectors, never publication receipts.
    producer_input_batch = 0x1F,
    /// Output-bound lineage staged as evidence, without restoring a grant.
    artifact_lineage_batch = 0x23,
    blob_header = 0x20,
    blob_chunk = 0x21,
    footer_index = 0x22,
    shard_footer = 0xF0,
    file_footer = 0xFF,
    _,
};

pub const block_flag_compressed: u8 = 1 << 0;

/// Document value flags.
pub const doc_value_flag_compressed: u8 = 1 << 0;
pub const doc_value_flag_relational_row: u8 = 1 << 1;
/// Appends a signed 128-bit TTL source after the unsigned write version.
pub const doc_value_flag_ttl_source: u8 = 1 << 2;
pub const doc_value_known_flags: u8 = doc_value_flag_compressed | doc_value_flag_relational_row | doc_value_flag_ttl_source;

// --- File Header ---

pub const FileHeader = struct {
    format_version: u32,
    flags: u32,
    created_at_ns: i64,
    backup_id: [16]u8,
    table_count: u32,
    shard_count: u32,
};

// --- Entry types ---

pub const DocumentEntry = struct {
    key: []const u8,
    value_flags: u8,
    value: []const u8,
    timestamp_ns: u64,
    ttl_source_ns: ?i128 = null,
};

pub const EmbeddingEntry = struct {
    doc_key: []const u8,
    hash_id: u64,
    vector: []const f32,
};

pub const SparseEntry = struct {
    doc_key: []const u8,
    hash_id: u64,
    indices: []const u32,
    values: []const f32,
};

pub const EdgeEntry = struct {
    source_key: []const u8,
    target_key: []const u8,
    edge_type: []const u8,
    value: []const u8,
};

pub const KeyValueEntry = struct {
    key: []const u8,
    value: []const u8,
};

pub const ShardHeaderEntry = struct {
    table_name: []const u8,
    shard_id: u32,
    start_key: []const u8,
    end_key: []const u8,
};

pub const ShardFooterEntry = struct {
    shard_id: u32,
    document_count: u64,
    embedding_count: u64,
    edge_count: u64,
    transaction_count: u64,
};

pub const FileFooterEntry = struct {
    table_count: u32,
    shard_count: u32,
    total_documents: u64,
    total_bytes: u64,
};

pub const Block = struct {
    block_type: BlockType,
    payload: []const u8,
};

// --- Writer ---
// Appends AFB data to an ArrayList(u8). Zig writer always writes uncompressed
// (no zstd encoder in std).

pub fn writeHeader(buf: *ArrayList(u8), alloc: Allocator, h: FileHeader) !void {
    const dest = try buf.addManyAsArray(alloc, header_size);
    @memset(dest, 0);
    @memcpy(dest[0..8], &magic);
    std.mem.writeInt(u32, dest[8..12], h.format_version, .little);
    std.mem.writeInt(u32, dest[12..16], h.flags, .little);
    std.mem.writeInt(i64, dest[16..24], h.created_at_ns, .little);
    @memcpy(dest[24..40], &h.backup_id);
    std.mem.writeInt(u32, dest[40..44], h.table_count, .little);
    std.mem.writeInt(u32, dest[44..48], h.shard_count, .little);
    const crc = Crc32.hash(dest[0..48]);
    std.mem.writeInt(u32, dest[48..52], crc, .little);
}

pub fn writeBlock(buf: *ArrayList(u8), alloc: Allocator, block_type: BlockType, payload: []const u8) !void {
    if (payload.len > max_block_payload_bytes) return error.BackupBlockTooLarge;
    var env_header: [6]u8 = undefined;
    env_header[0] = @backingInt(block_type);
    env_header[1] = 0; // no compression
    std.mem.writeInt(u32, env_header[2..6], @intCast(payload.len), .little);

    var crc = Crc32.init();
    crc.update(&env_header);
    crc.update(payload);
    const crc_val = crc.final();

    try buf.appendSlice(alloc, &env_header);
    try buf.appendSlice(alloc, payload);

    var crc_buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &crc_buf, crc_val, .little);
    try buf.appendSlice(alloc, &crc_buf);
}

pub fn writeHeaderTo(writer: *std.Io.Writer, h: FileHeader) !void {
    var dest: [header_size]u8 = @splat(0);
    @memcpy(dest[0..8], &magic);
    std.mem.writeInt(u32, dest[8..12], h.format_version, .little);
    std.mem.writeInt(u32, dest[12..16], h.flags, .little);
    std.mem.writeInt(i64, dest[16..24], h.created_at_ns, .little);
    @memcpy(dest[24..40], &h.backup_id);
    std.mem.writeInt(u32, dest[40..44], h.table_count, .little);
    std.mem.writeInt(u32, dest[44..48], h.shard_count, .little);
    std.mem.writeInt(u32, dest[48..52], Crc32.hash(dest[0..48]), .little);
    try writer.writeAll(&dest);
}

pub fn writeBlockTo(writer: *std.Io.Writer, block_type: BlockType, payload: []const u8) !void {
    return try writeBlockPartsTo(writer, block_type, &.{payload});
}

/// Write one framed block from discontiguous borrowed parts. Large streaming
/// payloads use this to prepend compact metadata without allocating and copying
/// a second payload-sized buffer merely to calculate the common block CRC.
pub fn writeBlockPartsTo(writer: *std.Io.Writer, block_type: BlockType, parts: []const []const u8) !void {
    var payload_len: usize = 0;
    for (parts) |part| payload_len = std.math.add(usize, payload_len, part.len) catch
        return error.BackupBlockTooLarge;
    if (payload_len > max_block_payload_bytes or payload_len > std.math.maxInt(u32))
        return error.BackupBlockTooLarge;
    var env_header: [6]u8 = undefined;
    env_header[0] = @backingInt(block_type);
    env_header[1] = 0;
    std.mem.writeInt(u32, env_header[2..6], @intCast(payload_len), .little);
    var crc = Crc32.init();
    crc.update(&env_header);
    for (parts) |part| crc.update(part);
    var crc_buf: [4]u8 = undefined;
    std.mem.writeInt(u32, &crc_buf, crc.final(), .little);
    try writer.writeAll(&env_header);
    for (parts) |part| try writer.writeAll(part);
    try writer.writeAll(&crc_buf);
}

// --- Reader ---
// Reads AFB data from a byte slice using a position cursor.

pub const SliceReader = struct {
    data: []const u8,
    pos: usize,
    max_block_bytes: usize = max_block_payload_bytes,

    pub fn init(data: []const u8) SliceReader {
        return .{ .data = data, .pos = 0 };
    }

    pub fn reset(self: *SliceReader) void {
        self.pos = 0;
    }

    fn readExact(self: *SliceReader, n: usize) ![]const u8 {
        if (self.pos + n > self.data.len) return error.EndOfStream;
        const slice = self.data[self.pos..][0..n];
        self.pos += n;
        return slice;
    }

    pub fn readHeader(self: *SliceReader) !FileHeader {
        const buf = try self.readExact(header_size);

        if (!std.mem.eql(u8, buf[0..8], &magic)) {
            return error.InvalidMagic;
        }

        const stored_crc = std.mem.readInt(u32, buf[48..52], .little);
        const computed_crc = Crc32.hash(buf[0..48]);
        if (stored_crc != computed_crc) {
            return error.HeaderCrcMismatch;
        }

        const ver = std.mem.readInt(u32, buf[8..12], .little);
        if (ver < legacy_format_version or ver > format_version) {
            return error.UnsupportedVersion;
        }

        return .{
            .format_version = ver,
            .flags = std.mem.readInt(u32, buf[12..16], .little),
            .created_at_ns = std.mem.readInt(i64, buf[16..24], .little),
            .backup_id = buf[24..40].*,
            .table_count = std.mem.readInt(u32, buf[40..44], .little),
            .shard_count = std.mem.readInt(u32, buf[44..48], .little),
        };
    }

    pub fn readBlock(self: *SliceReader, alloc: Allocator) !Block {
        return self.readBlockLimited(alloc, self.max_block_bytes);
    }

    /// Bound logical output before allocating it; stored bytes retain the
    /// format's independent framing limit.
    pub fn readBlockLimited(self: *SliceReader, alloc: Allocator, max_bytes: usize) !Block {
        const limit = @min(max_bytes, self.max_block_bytes);
        const env = try self.readExact(6);
        const block_type: BlockType = @fromBackingInt(@intCast(env[0]));
        const flags = env[1];
        const payload_len = std.mem.readInt(u32, env[2..6], .little);
        if (payload_len > max_block_payload_bytes) return error.BackupBlockTooLarge;
        if (flags & block_flag_compressed == 0 and payload_len > limit) return error.BackupExpansionLimitExceeded;

        const payload = try self.readExact(payload_len);
        const crc_bytes = try self.readExact(4);
        const stored_crc = std.mem.readInt(u32, crc_bytes[0..4], .little);

        // Verify CRC over [env + payload]
        var crc = Crc32.init();
        crc.update(env);
        crc.update(payload);
        if (crc.final() != stored_crc) {
            return error.BlockCrcMismatch;
        }

        // Decompress if needed
        if (flags & block_flag_compressed != 0) {
            const decompressed = decompressZstdLimited(alloc, payload, limit) catch |err| switch (err) {
                error.StreamTooLong => if (limit < max_block_payload_bytes) return error.BackupExpansionLimitExceeded else return err,
                else => return err,
            };
            return .{ .block_type = block_type, .payload = decompressed };
        }

        // Return a copy so caller can free uniformly
        const owned = try alloc.dupe(u8, payload);
        return .{ .block_type = block_type, .payload = owned };
    }

    pub fn hasRemaining(self: *const SliceReader) bool {
        return self.pos < self.data.len;
    }
};

pub const ArchiveScratch = @import("antfly_platform").scratch.TemporaryFile(64 * 1024);

/// Positional portable reader for bounded-memory server restores. The file is
/// borrowed and may be shared by multiple sequential passes because reads do
/// not mutate its descriptor offset.
pub const FileReader = struct {
    pub const Fingerprint = [Blake3.digest_length]u8;
    pub const View = struct {
        context: *anyopaque,
        read: *const fn (*anyopaque, []u8, u64) anyerror!usize,
    };

    io: std.Io,
    file: std.Io.File,
    encrypted: ?*@import("encrypted_backup.zig").IndexedFile = null,
    view: ?View = null,
    /// Offset of the payload after the most recent verified uncompressed frame.
    plain_payload_offset: ?u64 = null,
    size: u64,
    pos: u64 = 0,
    hasher: Blake3 = Blake3.init(.{}),
    completed_pass_fingerprint: ?Fingerprint = null,
    generation_changed: bool = false,
    max_block_bytes: usize = max_block_payload_bytes,

    pub fn init(io: std.Io, file: std.Io.File, size: u64) FileReader {
        return .{ .io = io, .file = file, .size = size };
    }

    /// Borrow an immutable scratch generation for the entire inspection.
    pub fn initScratch(io: std.Io, source: *ArchiveScratch) FileReader {
        const Adapter = struct {
            fn read(ctx: *anyopaque, out: []u8, offset: u64) !usize {
                const scratch: *ArchiveScratch = @ptrCast(@alignCast(ctx));
                if (offset >= scratch.length) return 0;
                const pos: usize = @intCast(offset);
                const n = @min(out.len, scratch.length - pos);
                try scratch.read(pos, out[0..n]);
                return n;
            }
        };
        return .{
            .io = io,
            .file = source.backing.file,
            .size = source.length,
            .view = .{ .context = source, .read = Adapter.read },
        };
    }

    pub fn initEncrypted(source: *@import("encrypted_backup.zig").IndexedFile) FileReader {
        return .{ .io = source.io, .file = source.file, .size = source.size, .encrypted = source };
    }

    pub fn readAt(self: *const FileReader, out: []u8, offset: u64) !usize {
        if (self.view) |view| return view.read(view.context, out, offset);
        if (self.encrypted) |source| return source.readAt(out, offset);
        return self.file.readPositionalAll(self.io, out, offset);
    }

    pub fn reset(self: *FileReader) void {
        if (self.pos != self.size) {
            self.generation_changed = true;
        } else {
            const fingerprint = self.currentFingerprint();
            if (self.completed_pass_fingerprint) |expected| {
                if (!std.mem.eql(u8, &expected, &fingerprint)) self.generation_changed = true;
            } else {
                self.completed_pass_fingerprint = fingerprint;
            }
        }
        self.pos = 0;
        self.hasher = Blake3.init(.{});
    }

    fn readExact(self: *FileReader, out: []u8) !void {
        if (out.len > self.size -| self.pos) return error.EndOfStream;
        const n = try self.readAt(out, self.pos);
        if (n != out.len) return error.EndOfStream;
        self.pos += out.len;
        self.hasher.update(out);
    }

    fn currentFingerprint(self: *const FileReader) Fingerprint {
        var fingerprint: Fingerprint = undefined;
        self.hasher.final(&fingerprint);
        return fingerprint;
    }

    /// Returns the fingerprint for a complete pass, rejecting a different
    /// generation observed by any earlier pass through this reader.
    pub fn verifiedFingerprint(self: *const FileReader) !Fingerprint {
        if (self.pos != self.size) return error.EndOfStream;
        if (self.generation_changed) return error.SourceFileChanged;
        const fingerprint = self.currentFingerprint();
        if (self.completed_pass_fingerprint) |expected| {
            if (!std.mem.eql(u8, &expected, &fingerprint)) return error.SourceFileChanged;
            return expected;
        }
        return fingerprint;
    }

    /// Verifies that this complete pass read exactly the same file bytes as a
    /// prior reader, without another file scan or archive-sized allocation.
    pub fn verifyFingerprint(self: *const FileReader, expected: Fingerprint) !void {
        const actual = try self.verifiedFingerprint();
        if (!std.mem.eql(u8, &expected, &actual)) return error.SourceFileChanged;
    }

    pub fn readHeader(self: *FileReader) !FileHeader {
        var buf: [header_size]u8 = undefined;
        try self.readExact(&buf);
        if (!std.mem.eql(u8, buf[0..8], &magic)) return error.InvalidMagic;

        const stored_crc = std.mem.readInt(u32, buf[48..52], .little);
        if (stored_crc != Crc32.hash(buf[0..48])) return error.HeaderCrcMismatch;
        const ver = std.mem.readInt(u32, buf[8..12], .little);
        if (ver < legacy_format_version or ver > format_version) return error.UnsupportedVersion;
        return .{
            .format_version = ver,
            .flags = std.mem.readInt(u32, buf[12..16], .little),
            .created_at_ns = std.mem.readInt(i64, buf[16..24], .little),
            .backup_id = buf[24..40].*,
            .table_count = std.mem.readInt(u32, buf[40..44], .little),
            .shard_count = std.mem.readInt(u32, buf[44..48], .little),
        };
    }

    pub fn readBlock(self: *FileReader, alloc: Allocator) !Block {
        return self.readBlockLimited(alloc, self.max_block_bytes);
    }

    /// Bound logical output before allocating it; stored bytes retain the
    /// format's independent framing limit.
    pub fn readBlockLimited(self: *FileReader, alloc: Allocator, max_bytes: usize) !Block {
        return self.readFrame(alloc, max_bytes, null);
    }

    /// Native bundle frames are uncompressed. Check their framing before
    /// reserving a payload buffer or performing any payload I/O.
    pub fn readPlainBlock(self: *FileReader, alloc: Allocator, kind: BlockType, max_bytes: usize) !Block {
        return self.readFrame(alloc, max_bytes, kind);
    }

    /// Verify an exact-size plaintext frame while retaining only its prefix
    /// and a caller-selected payload region.
    pub fn readPlainBlockRegion(self: *FileReader, kind: BlockType, payload_size: usize, prefix: []u8, offset: usize, region: []u8) !void {
        if (prefix.len > offset or offset > payload_size or region.len > payload_size - offset)
            return error.InvalidBackupManifest;
        var env: [6]u8 = undefined;
        try self.readExact(&env);
        if (env[0] != @backingInt(kind) or env[1] != 0 or
            std.mem.readInt(u32, env[2..6], .little) != payload_size)
            return error.InvalidBackupManifest;
        if (payload_size > @min(max_block_payload_bytes, self.max_block_bytes)) return error.BackupBlockTooLarge;
        var crc = Crc32.init();
        crc.update(&env);
        try self.readExact(prefix);
        crc.update(prefix);
        try self.checksumPlainBytes(&crc, offset - prefix.len);
        try self.readExact(region);
        crc.update(region);
        try self.checksumPlainBytes(&crc, payload_size - offset - region.len);
        var encoded_crc: [4]u8 = undefined;
        try self.readExact(&encoded_crc);
        if (crc.final() != std.mem.readInt(u32, &encoded_crc, .little)) return error.BlockCrcMismatch;
    }

    fn checksumPlainBytes(self: *FileReader, crc: *Crc32, count: usize) !void {
        var buffer: [64 * 1024]u8 = undefined;
        var remaining = count;
        while (remaining != 0) {
            const chunk = buffer[0..@min(buffer.len, remaining)];
            try self.readExact(chunk);
            crc.update(chunk);
            remaining -= chunk.len;
        }
    }

    fn readFrame(self: *FileReader, alloc: Allocator, max_bytes: usize, plain_kind: ?BlockType) !Block {
        self.plain_payload_offset = null;
        const limit = @min(max_bytes, self.max_block_bytes);
        var env: [6]u8 = undefined;
        try self.readExact(&env);
        const block_type: BlockType = @fromBackingInt(@intCast(env[0]));
        const flags = env[1];
        if (plain_kind) |expected| {
            if (block_type != expected or flags != 0) return error.InvalidBackupManifest;
        }
        const payload_len = std.mem.readInt(u32, env[2..6], .little);
        if (payload_len > max_block_payload_bytes) return error.BackupBlockTooLarge;
        if (flags & block_flag_compressed == 0 and payload_len > limit) return error.BackupExpansionLimitExceeded;

        const payload = try alloc.alloc(u8, payload_len);
        errdefer alloc.free(payload);
        try self.readExact(payload);
        var crc_bytes: [4]u8 = undefined;
        try self.readExact(&crc_bytes);
        var crc = Crc32.init();
        crc.update(&env);
        crc.update(payload);
        if (crc.final() != std.mem.readInt(u32, &crc_bytes, .little)) return error.BlockCrcMismatch;

        if (flags & block_flag_compressed != 0) {
            const decompressed = decompressZstdLimited(alloc, payload, limit) catch |err| switch (err) {
                error.StreamTooLong => if (limit < max_block_payload_bytes) return error.BackupExpansionLimitExceeded else return err,
                else => return err,
            };
            alloc.free(payload);
            return .{ .block_type = block_type, .payload = decompressed };
        }
        self.plain_payload_offset = self.pos - @sizeOf(u32) - payload_len;
        return .{ .block_type = block_type, .payload = payload };
    }

    pub fn hasRemaining(self: *const FileReader) bool {
        return self.pos < self.size;
    }
};

fn readPart(reader: anytype, bytes: []u8) !void {
    if (@TypeOf(reader.*) == SliceReader) {
        @memcpy(bytes, try reader.readExact(bytes.len));
    } else try reader.readExact(bytes);
}

/// Read a framed prefix and a variable-length body into their final buffers.
/// The caller keeps both private until the frame and enclosing object verify.
/// Canonical frames need no allocation. Older compressed frames still use
/// the regular decoder with the same output limit.
pub fn readBlockPartsInto(reader: anytype, alloc: Allocator, kind: BlockType, prefix: []u8, out: []u8) !usize {
    var cursor = reader.*;
    var env: [6]u8 = undefined;
    try readPart(&cursor, &env);
    if (env[0] != @backingInt(kind)) return error.InvalidBackupManifest;
    const limit = @min(reader.max_block_bytes, prefix.len +| out.len);
    if (env[1] & block_flag_compressed != 0) {
        const block = try reader.readBlockLimited(alloc, limit);
        defer {
            std.crypto.secureZero(u8, @constCast(block.payload));
            alloc.free(block.payload);
        }
        if (block.block_type != kind or block.payload.len < prefix.len) return error.InvalidBackupManifest;
        const body = block.payload[prefix.len..];
        @memcpy(prefix, block.payload[0..prefix.len]);
        @memcpy(out[0..body.len], body);
        return body.len;
    }
    const size = std.mem.readInt(u32, env[2..6], .little);
    if (size > max_block_payload_bytes) return error.BackupBlockTooLarge;
    if (size > limit) return error.BackupExpansionLimitExceeded;
    if (size < prefix.len) return error.InvalidBackupManifest;
    const body = out[0 .. size - prefix.len];
    try readPart(&cursor, prefix);
    try readPart(&cursor, body);
    var checksum: [4]u8 = undefined;
    try readPart(&cursor, &checksum);
    var crc = Crc32.init();
    crc.update(&env);
    crc.update(prefix);
    crc.update(body);
    if (crc.final() != std.mem.readInt(u32, &checksum, .little)) return error.BlockCrcMismatch;
    if (@TypeOf(cursor) == FileReader) cursor.plain_payload_offset = reader.pos + env.len;
    reader.* = cursor;
    return body.len;
}

pub fn decompressZstd(alloc: Allocator, compressed: []const u8) ![]u8 {
    return decompressZstdLimited(alloc, compressed, max_block_payload_bytes);
}

pub fn decompressZstdLimited(alloc: Allocator, compressed: []const u8, max_bytes: usize) ![]u8 {
    const Reader = std.Io.Reader;
    var input = Reader.fixed(compressed);
    // The window is about 8 MiB, so keep it off the stack: embedded callers
    // run libantfly on threads whose stacks are only a few MiB.
    const window_buf = try alloc.alloc(u8, std.compress.zstd.default_window_len + std.compress.zstd.block_size_max);
    defer alloc.free(window_buf);
    var decomp = std.compress.zstd.Decompress.init(&input, window_buf, .{});
    return decomp.reader.allocRemaining(alloc, .limited(@min(max_bytes, max_block_payload_bytes)));
}

/// Count nested document expansion without retaining decoded output. Enforce the
/// caller's remaining budget even for frames without a declared content size.
pub fn zstdExpandedSizeLimited(alloc: Allocator, compressed: []const u8, max_bytes: usize) !usize {
    var input = std.Io.Reader.fixed(compressed);
    const window_buf = try alloc.alloc(u8, std.compress.zstd.default_window_len + std.compress.zstd.block_size_max);
    defer alloc.free(window_buf);
    var decomp = std.compress.zstd.Decompress.init(&input, window_buf, .{});
    const limit = @min(max_bytes, max_block_payload_bytes);
    const size = try decomp.reader.discardShort(limit);
    if (size < limit) return size;
    _ = decomp.reader.peekByte() catch |err| switch (err) {
        error.EndOfStream => return size,
        else => return err,
    };
    return error.StreamTooLong;
}

test "file reader detects same-size archive replacement between passes" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/generation.afb", .{tmp.sub_path});
    defer alloc.free(path);

    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var file = try std.Io.Dir.cwd().createFile(io, path, .{ .read = true, .truncate = true });
    defer file.close(io);
    try file.writePositionalAll(io, "generation-a", 0);

    var reader = FileReader.init(io, file, "generation-a".len);
    var first: ["generation-a".len]u8 = undefined;
    try reader.readExact(&first);
    reader.reset();

    // Preserve the length so metadata-only generation checks cannot provide
    // the content guarantee on filesystems with coarse timestamp resolution.
    try file.writePositionalAll(io, "generation-b", 0);
    var second: ["generation-b".len]u8 = undefined;
    try reader.readExact(&second);
    try std.testing.expectError(error.SourceFileChanged, reader.verifiedFingerprint());
}

// --- Batch Encoding helpers ---

fn appendU16LE(buf: *ArrayList(u8), alloc: Allocator, val: u16) !void {
    const dest = try buf.addManyAsArray(alloc, 2);
    std.mem.writeInt(u16, dest, val, .little);
}

fn appendU32LE(buf: *ArrayList(u8), alloc: Allocator, val: u32) !void {
    const dest = try buf.addManyAsArray(alloc, 4);
    std.mem.writeInt(u32, dest, val, .little);
}

fn appendU64LE(buf: *ArrayList(u8), alloc: Allocator, val: u64) !void {
    const dest = try buf.addManyAsArray(alloc, 8);
    std.mem.writeInt(u64, dest, val, .little);
}

// --- Batch Encoding ---

pub fn encodeDocumentBatch(alloc: Allocator, entries: []const DocumentEntry) ![]u8 {
    var buf: ArrayList(u8) = .empty;
    errdefer buf.deinit(alloc);

    try appendU32LE(&buf, alloc, @intCast(entries.len));
    for (entries) |e| {
        try appendU32LE(&buf, alloc, @intCast(e.key.len));
        try buf.appendSlice(alloc, e.key);
        if (e.value_flags & doc_value_flag_ttl_source != 0 and e.ttl_source_ns == null) return error.InvalidBackupRequest;
        try buf.append(alloc, e.value_flags | (if (e.ttl_source_ns != null) @as(u8, doc_value_flag_ttl_source) else 0));
        try appendU32LE(&buf, alloc, @intCast(e.value.len));
        try buf.appendSlice(alloc, e.value);
        try appendU64LE(&buf, alloc, e.timestamp_ns);
        if (e.ttl_source_ns) |source| {
            var encoded: [16]u8 = undefined;
            std.mem.writeInt(i128, &encoded, source, .little);
            try buf.appendSlice(alloc, &encoded);
        }
    }

    return buf.toOwnedSlice(alloc);
}

/// Accumulate an encoded block directly from borrowed cursor rows. No per-row
/// allocations, and a failed reserve leaves the previous batch intact.
pub const KeyValueBatchWriter = struct {
    bytes: ArrayList(u8) = .empty,
    count: u32 = 0,

    pub fn append(self: *@This(), alloc: Allocator, key: []const u8, value: []const u8) !void {
        const prefix: usize = if (self.count == 0) 4 else 0;
        const extra = prefix + 8 +| key.len +| value.len;
        if (extra > max_block_payload_bytes - self.bytes.items.len) return error.BackupBlockTooLarge;
        const row = (try self.bytes.addManyAsSlice(alloc, extra))[prefix..];
        std.mem.writeInt(u32, row[0..4], @intCast(key.len), .little);
        @memcpy(row[4..][0..key.len], key);
        std.mem.writeInt(u32, row[4 + key.len ..][0..4], @intCast(value.len), .little);
        @memcpy(row[8 + key.len ..], value);
        self.count += 1;
        std.mem.writeInt(u32, self.bytes.items[0..4], self.count, .little);
    }

    pub fn clearRetainingCapacity(self: *@This()) void {
        self.bytes.clearRetainingCapacity();
        self.count = 0;
    }
};

pub fn encodeKeyValueBatch(alloc: Allocator, entries: []const KeyValueEntry) ![]u8 {
    var size: usize = 4;
    for (entries) |entry| size +|= 8 +| entry.key.len +| entry.value.len;
    var buf = try ArrayList(u8).initCapacity(alloc, size);
    errdefer buf.deinit(alloc);

    try appendU32LE(&buf, alloc, @intCast(entries.len));
    for (entries) |e| {
        try appendU32LE(&buf, alloc, @intCast(e.key.len));
        try buf.appendSlice(alloc, e.key);
        try appendU32LE(&buf, alloc, @intCast(e.value.len));
        try buf.appendSlice(alloc, e.value);
    }

    return buf.toOwnedSlice(alloc);
}

/// Validated, allocation-free traversal of a key/value block. Entries borrow
/// immutable payload bytes; consumers must copy only values they retain.
pub const KeyValueBatchReader = struct {
    data: []const u8,
    offset: usize = 4,
    remaining: u32,

    pub fn init(data: []const u8) !@This() {
        if (data.len < 4) return error.BatchTooShort;
        const count = std.mem.readInt(u32, data[0..4], .little);
        if (count > (data.len - 4) / 8) return error.Truncated;
        const reader: @This() = .{ .data = data, .remaining = count };
        var validation = reader;
        while (try validation.next()) |_| {}
        return reader;
    }

    fn take(self: *@This(), len: usize) ![]const u8 {
        if (len > self.data.len - self.offset) return error.Truncated;
        const bytes = self.data[self.offset..][0..len];
        self.offset += len;
        return bytes;
    }

    fn length(self: *@This()) !u32 {
        return std.mem.readInt(u32, (try self.take(4))[0..4], .little);
    }

    pub fn next(self: *@This()) !?KeyValueEntry {
        if (self.remaining == 0) {
            if (self.offset != self.data.len) return error.TrailingBytes;
            return null;
        }
        const key = try self.take(try self.length());
        const value = try self.take(try self.length());
        self.remaining -= 1;
        return .{ .key = key, .value = value };
    }

    /// Validate every record before any schema/catalog allocation. Checking
    /// both names and values also bounds metadata-key parsing and retention.
    pub fn checkEntryLimit(self: @This(), max_bytes: usize) !void {
        var reader = self;
        while (try reader.next()) |entry| {
            if (entry.key.len > max_bytes or entry.value.len > max_bytes) return error.StreamTooLong;
        }
    }
};

pub fn decodeKeyValueBatch(alloc: Allocator, data: []const u8) ![]KeyValueEntry {
    var reader = try KeyValueBatchReader.init(data);
    var entries = try ArrayList(KeyValueEntry).initCapacity(alloc, reader.remaining);
    errdefer {
        for (entries.items) |entry| {
            alloc.free(entry.key);
            alloc.free(entry.value);
        }
        entries.deinit(alloc);
    }
    while (try reader.next()) |entry| {
        const key = try alloc.dupe(u8, entry.key);
        errdefer alloc.free(key);
        const value = try alloc.dupe(u8, entry.value);
        errdefer alloc.free(value);
        try entries.append(alloc, .{ .key = key, .value = value });
    }
    return entries.toOwnedSlice(alloc);
}

/// Borrow records from one immutable block. Preflight every boundary before
/// exposing the first record, including optional source timestamps.
pub const DocumentBatchReader = struct {
    data: []const u8,
    offset: usize = 4,
    remaining: u32,

    pub fn init(data: []const u8) !@This() {
        if (data.len < 4) return error.BatchTooShort;
        const count = std.mem.readInt(u32, data[0..4], .little);
        if (count > (data.len - 4) / 17) return error.Truncated;
        const reader: @This() = .{ .data = data, .remaining = count };
        var validation = reader;
        while (try validation.next()) |_| {}
        return reader;
    }

    fn take(self: *@This(), len: usize) ![]const u8 {
        if (len > self.data.len - self.offset) return error.Truncated;
        const bytes = self.data[self.offset..][0..len];
        self.offset += len;
        return bytes;
    }

    fn integer(self: *@This(), comptime T: type) !T {
        const size = @sizeOf(T);
        return std.mem.readInt(T, (try self.take(size))[0..size], .little);
    }

    pub fn next(self: *@This()) !?DocumentEntry {
        if (self.remaining == 0) {
            if (self.offset != self.data.len) return error.TrailingData;
            return null;
        }
        const key = try self.take(try self.integer(u32));
        const flags = try self.integer(u8);
        const value = try self.take(try self.integer(u32));
        const timestamp = try self.integer(u64);
        const source = if (flags & doc_value_flag_ttl_source != 0) try self.integer(i128) else null;
        self.remaining -= 1;
        return .{ .key = key, .value_flags = flags, .value = value, .timestamp_ns = timestamp, .ttl_source_ns = source };
    }

    /// Preserve the original row bytes. A single-page batch can be borrowed
    /// in full through the cache transaction, including an empty batch.
    pub fn takePage(self: *@This(), arena: Allocator, limit: u32) ![]const u8 {
        if (limit == 0) return error.InvalidBackupRequest;
        const start = self.offset;
        const count = @min(self.remaining, limit);
        if (start == 4 and count == self.remaining) {
            self.offset = self.data.len;
            self.remaining = 0;
            return self.data;
        }
        for (0..count) |_| _ = try self.next();
        const page = try arena.alloc(u8, 4 + (self.offset - start));
        std.mem.writeInt(u32, page[0..4], count, .little);
        @memcpy(page[4..], self.data[start..self.offset]);
        return page;
    }
};

pub fn decodeDocumentBatch(alloc: Allocator, data: []const u8) ![]DocumentEntry {
    var reader = try DocumentBatchReader.init(data);
    var entries = try ArrayList(DocumentEntry).initCapacity(alloc, reader.remaining);
    errdefer {
        for (entries.items) |entry| {
            alloc.free(entry.key);
            alloc.free(entry.value);
        }
        entries.deinit(alloc);
    }
    while (try reader.next()) |entry| {
        var copy = entry;
        copy.key = try alloc.dupe(u8, entry.key);
        errdefer alloc.free(copy.key);
        copy.value = try alloc.dupe(u8, entry.value);
        entries.appendAssumeCapacity(copy);
    }
    return entries.toOwnedSlice(alloc);
}

/// Materialize the directory only for callers needing random access.
pub fn decodeDocumentBatchBorrowed(alloc: Allocator, data: []const u8) ![]DocumentEntry {
    var reader = try DocumentBatchReader.init(data);
    const entries = try alloc.alloc(DocumentEntry, reader.remaining);
    errdefer alloc.free(entries);
    for (entries) |*entry| entry.* = (try reader.next()).?;
    return entries;
}

pub fn documentBatchEntryCount(data: []const u8) !u32 {
    return (try DocumentBatchReader.init(data)).remaining;
}

// Vector wire arrays are unaligned little-endian 32-bit words.
fn appendVectorWords(buf: *ArrayList(u8), alloc: Allocator, words: anytype) !void {
    if (@import("builtin").target.cpu.arch.endian() == .little) {
        try buf.appendSlice(alloc, std.mem.sliceAsBytes(words));
    } else {
        for (words) |word| try appendU32LE(buf, alloc, @bitCast(word));
    }
}

pub fn encodeEmbeddingBatch(alloc: Allocator, index_name: []const u8, dimension: u16, entries: []const EmbeddingEntry) ![]u8 {
    var buf: ArrayList(u8) = .empty;
    errdefer buf.deinit(alloc);

    try appendU32LE(&buf, alloc, @intCast(index_name.len));
    try buf.appendSlice(alloc, index_name);
    try appendU16LE(&buf, alloc, dimension);
    try appendU32LE(&buf, alloc, @intCast(entries.len));

    for (entries) |e| {
        if (e.vector.len != dimension) return error.InvalidVectorDimensions;
        try appendU32LE(&buf, alloc, @intCast(e.doc_key.len));
        try buf.appendSlice(alloc, e.doc_key);
        try appendU64LE(&buf, alloc, e.hash_id);
        try appendVectorWords(&buf, alloc, e.vector);
    }

    return buf.toOwnedSlice(alloc);
}

const ArtifactWire = struct {
    rest: []const u8,
    fn take(self: *@This(), len: usize) ![]const u8 {
        if (len > self.rest.len) return error.Truncated;
        const bytes = self.rest[0..len];
        self.rest = self.rest[len..];
        return bytes;
    }

    fn integer(self: *@This(), comptime T: type) !T {
        const size = @sizeOf(T);
        return std.mem.readInt(T, (try self.take(size))[0..size], .little);
    }

    fn field(self: *@This()) ![]const u8 {
        return self.take(try self.integer(u32));
    }
};

pub const EdgeBatchReader = struct {
    wire: ArtifactWire,
    index_name: []const u8,
    remaining: u32,

    pub fn init(data: []const u8) !@This() {
        if (data.len < 4) return error.BatchTooShort;
        var wire: ArtifactWire = .{ .rest = data };
        const name = try wire.field();
        const count = try wire.integer(u32);
        if (count > wire.rest.len / 16) return error.Truncated;
        const reader: @This() = .{ .wire = wire, .index_name = name, .remaining = count };
        var validation = reader;
        while (try validation.next()) |_| {}
        return reader;
    }

    pub fn next(self: *@This()) !?EdgeEntry {
        if (self.remaining == 0) {
            if (self.wire.rest.len != 0) return error.TrailingData;
            return null;
        }
        const source = try self.wire.field();
        const target = try self.wire.field();
        const edge_type = try self.wire.field();
        const value = try self.wire.field();
        self.remaining -= 1;
        return .{ .source_key = source, .target_key = target, .edge_type = edge_type, .value = value };
    }
};

/// Preflight the entire immutable block before exposing any vector. Values
/// and indices borrow unaligned little-endian words from the archive.
pub const VectorBatchReader = struct {
    wire: ArtifactWire,
    index_name: []const u8 = "",
    dimension: ?u16 = null,
    remaining: u32 = 0,

    pub const Entry = struct {
        doc_key: []const u8,
        hash_id: u64,
        indices: ?[]const u8,
        values: []const u8,

        pub fn copyValues(self: Entry, out: []f32) void {
            std.debug.assert(out.len == self.values.len / 4);
            for (out, 0..) |*v, i| v.* = @bitCast(std.mem.readInt(u32, self.values[i * 4 ..][0..4], .little));
        }
    };

    pub fn init(kind: BlockType, data: []const u8) !@This() {
        if (data.len < 4) return error.BatchTooShort;
        var reader: @This() = .{ .wire = .{ .rest = data } };
        reader.index_name = try reader.wire.field();
        switch (kind) {
            .embedding_batch => reader.dimension = try reader.wire.integer(u16),
            .sparse_batch => {},
            else => return error.InvalidBackupRequest,
        }
        reader.remaining = try reader.wire.integer(u32);
        if (reader.remaining > reader.wire.rest.len / 12) return error.Truncated;
        var validation = reader;
        while (try validation.next()) |_| {}
        return reader;
    }

    pub fn next(self: *@This()) !?Entry {
        if (self.remaining == 0) {
            if (self.wire.rest.len != 0) return error.TrailingData;
            return null;
        }
        const key = try self.wire.field();
        const hash = try self.wire.integer(u64);
        const count: usize = if (self.dimension) |d| d else try self.wire.integer(u32);
        if (count > self.wire.rest.len / 4) return error.Truncated;
        const indices = if (self.dimension == null) try self.wire.take(count * 4) else null;
        const values = try self.wire.take(count * 4);
        self.remaining -= 1;
        return .{ .doc_key = key, .hash_id = hash, .indices = indices, .values = values };
    }
};

fn ownedVectors(comptime T: type, alloc: Allocator, reader: *VectorBatchReader) ![]T {
    var entries = try ArrayList(T).initCapacity(alloc, reader.remaining);
    errdefer {
        for (entries.items) |entry| {
            alloc.free(entry.doc_key);
            if (T == SparseEntry) {
                alloc.free(entry.indices);
                alloc.free(entry.values);
            } else alloc.free(entry.vector);
        }
        entries.deinit(alloc);
    }
    while (try reader.next()) |entry| {
        const key = try alloc.dupe(u8, entry.doc_key);
        errdefer alloc.free(key);
        const values = try alloc.alloc(f32, entry.values.len / 4);
        errdefer alloc.free(values);
        entry.copyValues(values);
        if (T == SparseEntry) {
            const indices = try alloc.alloc(u32, values.len);
            for (indices, 0..) |*v, i| v.* = std.mem.readInt(u32, entry.indices.?[i * 4 ..][0..4], .little);
            entries.appendAssumeCapacity(.{ .doc_key = key, .hash_id = entry.hash_id, .indices = indices, .values = values });
        } else entries.appendAssumeCapacity(.{ .doc_key = key, .hash_id = entry.hash_id, .vector = values });
    }
    return entries.toOwnedSlice(alloc);
}

pub fn decodeEmbeddingBatch(alloc: Allocator, data: []const u8) !struct {
    index_name: []const u8,
    dimension: u16,
    entries: []EmbeddingEntry,
} {
    var reader = try VectorBatchReader.init(.embedding_batch, data);
    const name = try alloc.dupe(u8, reader.index_name);
    errdefer alloc.free(name);
    return .{ .index_name = name, .dimension = reader.dimension.?, .entries = try ownedVectors(EmbeddingEntry, alloc, &reader) };
}

pub fn encodeSparseBatch(alloc: Allocator, index_name: []const u8, entries: []const SparseEntry) ![]u8 {
    var buf: ArrayList(u8) = .empty;
    errdefer buf.deinit(alloc);

    try appendU32LE(&buf, alloc, @intCast(index_name.len));
    try buf.appendSlice(alloc, index_name);
    try appendU32LE(&buf, alloc, @intCast(entries.len));

    for (entries) |e| {
        if (e.indices.len != e.values.len) return error.InvalidSparseEmbedding;
        try appendU32LE(&buf, alloc, @intCast(e.doc_key.len));
        try buf.appendSlice(alloc, e.doc_key);
        try appendU64LE(&buf, alloc, e.hash_id);
        try appendU32LE(&buf, alloc, @intCast(e.indices.len));
        try appendVectorWords(&buf, alloc, e.indices);
        try appendVectorWords(&buf, alloc, e.values);
    }

    return buf.toOwnedSlice(alloc);
}

pub fn encodeEdgeBatch(alloc: Allocator, index_name: []const u8, entries: []const EdgeEntry) ![]u8 {
    var buf: ArrayList(u8) = .empty;
    errdefer buf.deinit(alloc);

    try appendU32LE(&buf, alloc, @intCast(index_name.len));
    try buf.appendSlice(alloc, index_name);
    try appendU32LE(&buf, alloc, @intCast(entries.len));

    for (entries) |e| {
        try appendU32LE(&buf, alloc, @intCast(e.source_key.len));
        try buf.appendSlice(alloc, e.source_key);
        try appendU32LE(&buf, alloc, @intCast(e.target_key.len));
        try buf.appendSlice(alloc, e.target_key);
        try appendU32LE(&buf, alloc, @intCast(e.edge_type.len));
        try buf.appendSlice(alloc, e.edge_type);
        try appendU32LE(&buf, alloc, @intCast(e.value.len));
        try buf.appendSlice(alloc, e.value);
    }

    return buf.toOwnedSlice(alloc);
}

pub fn decodeSparseBatch(alloc: Allocator, data: []const u8) !struct {
    index_name: []const u8,
    entries: []SparseEntry,
} {
    var reader = try VectorBatchReader.init(.sparse_batch, data);
    const name = try alloc.dupe(u8, reader.index_name);
    errdefer alloc.free(name);
    return .{ .index_name = name, .entries = try ownedVectors(SparseEntry, alloc, &reader) };
}

pub fn decodeShardHeader(alloc: Allocator, data: []const u8) !ShardHeaderEntry {
    if (data.len < 4) return error.BatchTooShort;
    var off: usize = 0;

    const name_len = std.mem.readInt(u32, data[off..][0..4], .little);
    off += 4;
    if (off + name_len > data.len) return error.Truncated;
    const table_name = try alloc.dupe(u8, data[off..][0..name_len]);
    off += name_len;

    if (off + 4 > data.len) return error.Truncated;
    const shard_id = std.mem.readInt(u32, data[off..][0..4], .little);
    off += 4;

    if (off + 4 > data.len) return error.Truncated;
    const sk_len = std.mem.readInt(u32, data[off..][0..4], .little);
    off += 4;
    if (off + sk_len > data.len) return error.Truncated;
    const start_key = try alloc.dupe(u8, data[off..][0..sk_len]);
    off += sk_len;

    if (off + 4 > data.len) return error.Truncated;
    const ek_len = std.mem.readInt(u32, data[off..][0..4], .little);
    off += 4;
    if (off + ek_len > data.len) return error.Truncated;
    const end_key = try alloc.dupe(u8, data[off..][0..ek_len]);

    return .{
        .table_name = table_name,
        .shard_id = shard_id,
        .start_key = start_key,
        .end_key = end_key,
    };
}

pub fn encodeShardHeader(alloc: Allocator, h: ShardHeaderEntry) ![]u8 {
    var buf: ArrayList(u8) = .empty;
    errdefer buf.deinit(alloc);

    try appendU32LE(&buf, alloc, @intCast(h.table_name.len));
    try buf.appendSlice(alloc, h.table_name);
    try appendU32LE(&buf, alloc, h.shard_id);
    try appendU32LE(&buf, alloc, @intCast(h.start_key.len));
    try buf.appendSlice(alloc, h.start_key);
    try appendU32LE(&buf, alloc, @intCast(h.end_key.len));
    try buf.appendSlice(alloc, h.end_key);

    return buf.toOwnedSlice(alloc);
}

pub fn encodeShardFooter(f: ShardFooterEntry) [36]u8 {
    var buf: [36]u8 = undefined;
    std.mem.writeInt(u32, buf[0..4], f.shard_id, .little);
    std.mem.writeInt(u64, buf[4..12], f.document_count, .little);
    std.mem.writeInt(u64, buf[12..20], f.embedding_count, .little);
    std.mem.writeInt(u64, buf[20..28], f.edge_count, .little);
    std.mem.writeInt(u64, buf[28..36], f.transaction_count, .little);
    return buf;
}

pub fn decodeShardFooter(data: []const u8) !ShardFooterEntry {
    if (data.len < 36) return error.BatchTooShort;
    return .{
        .shard_id = std.mem.readInt(u32, data[0..4], .little),
        .document_count = std.mem.readInt(u64, data[4..12], .little),
        .embedding_count = std.mem.readInt(u64, data[12..20], .little),
        .edge_count = std.mem.readInt(u64, data[20..28], .little),
        .transaction_count = std.mem.readInt(u64, data[28..36], .little),
    };
}

pub fn encodeFileFooter(f: FileFooterEntry) [24]u8 {
    var buf: [24]u8 = undefined;
    std.mem.writeInt(u32, buf[0..4], f.table_count, .little);
    std.mem.writeInt(u32, buf[4..8], f.shard_count, .little);
    std.mem.writeInt(u64, buf[8..16], f.total_documents, .little);
    std.mem.writeInt(u64, buf[16..24], f.total_bytes, .little);
    return buf;
}

pub fn decodeFileFooter(data: []const u8) !FileFooterEntry {
    if (data.len < 24) return error.BatchTooShort;
    return .{
        .table_count = std.mem.readInt(u32, data[0..4], .little),
        .shard_count = std.mem.readInt(u32, data[4..8], .little),
        .total_documents = std.mem.readInt(u64, data[8..16], .little),
        .total_bytes = std.mem.readInt(u64, data[16..24], .little),
    };
}

/// Returns true if the first 8 bytes match the AFB magic.
pub fn isAfbFormat(header: []const u8) bool {
    if (header.len < 8) return false;
    return std.mem.eql(u8, header[0..8], &magic);
}

// ---- Tests ----

test "header round-trip" {
    const alloc = std.testing.allocator;
    var buf: ArrayList(u8) = .empty;
    defer buf.deinit(alloc);

    const backup_id = [16]u8{ 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16 };
    try writeHeader(&buf, alloc, .{
        .format_version = format_version,
        .flags = 0,
        .created_at_ns = 1234567890,
        .backup_id = backup_id,
        .table_count = 2,
        .shard_count = 5,
    });

    var reader = SliceReader.init(buf.items);
    const h = try reader.readHeader();

    try std.testing.expectEqual(format_version, h.format_version);
    try std.testing.expectEqual(backup_id, h.backup_id);
    try std.testing.expectEqual(@as(u32, 2), h.table_count);
    try std.testing.expectEqual(@as(u32, 5), h.shard_count);
}

test "header CRC validation" {
    const alloc = std.testing.allocator;
    var buf: ArrayList(u8) = .empty;
    defer buf.deinit(alloc);

    try writeHeader(&buf, alloc, .{
        .format_version = format_version,
        .flags = 0,
        .created_at_ns = 0,
        .backup_id = @splat(0),
        .table_count = 1,
        .shard_count = 1,
    });

    // Corrupt a byte in the header
    buf.items[20] ^= 0xFF;

    var reader = SliceReader.init(buf.items);
    try std.testing.expectError(error.HeaderCrcMismatch, reader.readHeader());
}

test "block round-trip uncompressed" {
    const alloc = std.testing.allocator;
    var buf: ArrayList(u8) = .empty;
    defer buf.deinit(alloc);

    try writeHeader(&buf, alloc, .{
        .format_version = format_version,
        .flags = 0,
        .created_at_ns = 0,
        .backup_id = @splat(0),
        .table_count = 1,
        .shard_count = 1,
    });

    const payload = "{\"tables\":[\"t1\"]}";
    try writeBlock(&buf, alloc, .cluster_manifest, payload);

    var reader = SliceReader.init(buf.items);
    _ = try reader.readHeader();

    const block = try reader.readBlock(alloc);
    defer alloc.free(block.payload);

    try std.testing.expectEqual(BlockType.cluster_manifest, block.block_type);
    try std.testing.expectEqualStrings(payload, block.payload);
}

test "block CRC validation" {
    const alloc = std.testing.allocator;
    var buf: ArrayList(u8) = .empty;
    defer buf.deinit(alloc);

    try writeHeader(&buf, alloc, .{
        .format_version = format_version,
        .flags = 0,
        .created_at_ns = 0,
        .backup_id = @splat(0),
        .table_count = 1,
        .shard_count = 1,
    });
    try writeBlock(&buf, alloc, .cluster_manifest, "{}");

    // Corrupt the payload (first byte after 6-byte envelope header, after 64-byte file header)
    buf.items[header_size + 6] ^= 0xFF;

    var reader = SliceReader.init(buf.items);
    _ = try reader.readHeader();
    try std.testing.expectError(error.BlockCrcMismatch, reader.readBlock(alloc));
}

test "document batch round-trip" {
    const alloc = std.testing.allocator;

    const entries = [_]DocumentEntry{
        .{ .key = "doc1", .value_flags = 0, .value = "{\"title\":\"Hello\"}", .timestamp_ns = 0 },
        .{ .key = "doc2", .value_flags = doc_value_flag_compressed, .value = &.{ 0x28, 0xb5, 0x2f, 0xfd }, .timestamp_ns = 1234567890 },
        .{ .key = "row3", .value_flags = doc_value_flag_relational_row, .value = "AROW-payload", .timestamp_ns = 42 },
    };

    const encoded = try encodeDocumentBatch(alloc, &entries);
    defer alloc.free(encoded);

    const decoded = try decodeDocumentBatch(alloc, encoded);
    defer {
        for (decoded) |e| {
            alloc.free(e.key);
            alloc.free(e.value);
        }
        alloc.free(decoded);
    }

    try std.testing.expectEqual(@as(usize, 3), decoded.len);
    try std.testing.expectEqualStrings("doc1", decoded[0].key);
    try std.testing.expectEqual(@as(u8, 0), decoded[0].value_flags);
    try std.testing.expectEqualStrings("{\"title\":\"Hello\"}", decoded[0].value);
    try std.testing.expectEqual(@as(u64, 0), decoded[0].timestamp_ns);

    try std.testing.expectEqualStrings("doc2", decoded[1].key);
    try std.testing.expectEqual(doc_value_flag_compressed, decoded[1].value_flags);
    try std.testing.expectEqual(@as(u64, 1234567890), decoded[1].timestamp_ns);

    try std.testing.expectEqualStrings("row3", decoded[2].key);
    try std.testing.expectEqual(doc_value_flag_relational_row, decoded[2].value_flags);
    try std.testing.expectEqualStrings("AROW-payload", decoded[2].value);
    try std.testing.expectEqual(@as(u64, 42), decoded[2].timestamp_ns);

    const borrowed = try decodeDocumentBatchBorrowed(alloc, encoded);
    defer alloc.free(borrowed);
    try std.testing.expectEqual(@as(usize, 3), borrowed.len);
    try std.testing.expectEqualStrings("doc1", borrowed[0].key);
    try std.testing.expectEqualStrings("{\"title\":\"Hello\"}", borrowed[0].value);
    try std.testing.expectEqual(@as(u64, 1234567890), borrowed[1].timestamp_ns);
    try std.testing.expectEqualStrings("AROW-payload", borrowed[2].value);

    try std.testing.expectEqual(@as(u32, 3), try documentBatchEntryCount(encoded));
    try std.testing.expectError(error.Truncated, documentBatchEntryCount(encoded[0 .. encoded.len - 1]));
    const with_trailing = try alloc.alloc(u8, encoded.len + 1);
    defer alloc.free(with_trailing);
    @memcpy(with_trailing[0..encoded.len], encoded);
    with_trailing[encoded.len] = 0;
    try std.testing.expectError(error.TrailingData, documentBatchEntryCount(with_trailing));
    try std.testing.expectError(error.TrailingData, decodeDocumentBatchBorrowed(alloc, with_trailing));

    var impossible_count = @as([4]u8, @splat(0));
    std.mem.writeInt(u32, &impossible_count, std.math.maxInt(u32), .little);
    try std.testing.expectError(error.Truncated, decodeDocumentBatchBorrowed(alloc, &impossible_count));

    const AllocationRunner = struct {
        fn run(failing_alloc: Allocator, input: []const u8) !void {
            const values = try decodeDocumentBatch(failing_alloc, input);
            defer {
                for (values) |value| {
                    failing_alloc.free(value.key);
                    failing_alloc.free(value.value);
                }
                failing_alloc.free(values);
            }
        }
    };
    try std.testing.checkAllAllocationFailures(alloc, AllocationRunner.run, .{encoded});
}

test "embedding batch rejects inconsistent widths and owns partial decodes" {
    const a = std.testing.allocator;
    const entries = [_]EmbeddingEntry{
        .{ .doc_key = "a", .hash_id = 0, .vector = &.{ 1, 2 } },
        .{ .doc_key = "b", .hash_id = 1, .vector = &.{ 3, 4 } },
    };
    const wire = try encodeEmbeddingBatch(a, "index", 2, &entries);
    defer a.free(wire);
    // A previous writer could silently append a third coordinate to the
    // last vector without updating the batch's declared dimension.
    const extra = try std.mem.concat(a, u8, &.{ wire, &.{ 0, 0, 128, 63 } });
    defer a.free(extra);
    const Decode = struct {
        fn run(alloc: Allocator, bytes: []const u8) !void {
            const decoded = try decodeEmbeddingBatch(alloc, bytes);
            defer alloc.free(decoded.index_name);
            for (decoded.entries) |entry| {
                alloc.free(entry.doc_key);
                alloc.free(entry.vector);
            }
            alloc.free(decoded.entries);
        }
    };
    try std.testing.expectError(error.TrailingData, Decode.run(a, extra));
    try std.testing.expectError(error.Truncated, Decode.run(a, wire[0 .. wire.len - 1]));
    try std.testing.expectError(error.InvalidVectorDimensions, encodeEmbeddingBatch(a, "index", 1, &entries));
    try std.testing.checkAllAllocationFailures(a, Decode.run, .{wire});
    std.mem.writeInt(u32, wire[11..15], std.math.maxInt(u32), .little);
    var denied = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    try std.testing.expectError(error.Truncated, Decode.run(denied.allocator(), wire));
}

test "embedding batch round-trip" {
    const alloc = std.testing.allocator;

    const entries = [_]EmbeddingEntry{
        .{ .doc_key = "doc1", .hash_id = 42, .vector = &.{ 1.0, 2.0, 3.0, 4.0 } },
        .{ .doc_key = "doc2", .hash_id = 99, .vector = &.{ 0.5, -0.5, 0.0, 1.0 } },
    };

    const encoded = try encodeEmbeddingBatch(alloc, "my_index", 4, &entries);
    defer alloc.free(encoded);

    const result = try decodeEmbeddingBatch(alloc, encoded);
    defer {
        alloc.free(result.index_name);
        for (result.entries) |e| {
            alloc.free(e.doc_key);
            alloc.free(e.vector);
        }
        alloc.free(result.entries);
    }

    try std.testing.expectEqualStrings("my_index", result.index_name);
    try std.testing.expectEqual(@as(u16, 4), result.dimension);
    try std.testing.expectEqual(@as(usize, 2), result.entries.len);
    try std.testing.expectEqualStrings("doc1", result.entries[0].doc_key);
    try std.testing.expectEqual(@as(u64, 42), result.entries[0].hash_id);
    try std.testing.expectEqual(@as(f32, 1.0), result.entries[0].vector[0]);
    try std.testing.expectEqual(@as(f32, 2.0), result.entries[0].vector[1]);
}

test "shard footer round-trip" {
    const f = ShardFooterEntry{
        .shard_id = 3,
        .document_count = 1000,
        .embedding_count = 500,
        .edge_count = 200,
        .transaction_count = 0,
    };
    const encoded = encodeShardFooter(f);
    const decoded = try decodeShardFooter(&encoded);
    try std.testing.expectEqual(f, decoded);
}

test "file footer round-trip" {
    const f = FileFooterEntry{
        .table_count = 2,
        .shard_count = 4,
        .total_documents = 10000,
        .total_bytes = 5000000,
    };
    const encoded = encodeFileFooter(f);
    const decoded = try decodeFileFooter(&encoded);
    try std.testing.expectEqual(f, decoded);
}

test "isAfbFormat" {
    try std.testing.expect(isAfbFormat(&magic));
    try std.testing.expect(!isAfbFormat(&.{ 0x28, 0xb5, 0x2f, 0xfd, 0, 0, 0, 0 }));
    try std.testing.expect(!isAfbFormat("short"));
}

test "float32 LE cross-backend contract" {
    const cases = [_]struct { val: f32, bits: u32 }{
        .{ .val = 1.0, .bits = 0x3f800000 },
        .{ .val = -1.0, .bits = 0xbf800000 },
        .{ .val = 0.0, .bits = 0x00000000 },
        .{ .val = std.math.floatMax(f32), .bits = 0x7f7fffff },
    };

    for (cases) |tc| {
        const encoded: u32 = @bitCast(tc.val);
        try std.testing.expectEqual(tc.bits, encoded);

        const decoded: f32 = @bitCast(tc.bits);
        try std.testing.expectEqual(tc.val, decoded);
    }
}

test "sparse batch validates lengths before allocation and frees partial rows" {
    const a = std.testing.allocator;
    const entries = [_]SparseEntry{
        .{ .doc_key = "one", .hash_id = 1, .indices = &.{ 2, 3 }, .values = &.{ 1.5, 2 } },
        .{ .doc_key = "two", .hash_id = 2, .indices = &.{5}, .values = &.{7} },
    };
    const wire = try encodeSparseBatch(a, "vec", &entries);
    defer a.free(wire);
    const Decode = struct {
        fn run(alloc: Allocator, bytes: []const u8) !void {
            const decoded = try decodeSparseBatch(alloc, bytes);
            defer alloc.free(decoded.index_name);
            for (decoded.entries) |entry| {
                alloc.free(entry.doc_key);
                alloc.free(entry.indices);
                alloc.free(entry.values);
            }
            alloc.free(decoded.entries);
        }
    };
    const extra = try std.mem.concat(a, u8, &.{ wire, &.{1} });
    defer a.free(extra);
    try std.testing.expectError(error.TrailingData, Decode.run(a, extra));
    try std.testing.expectError(error.Truncated, Decode.run(a, wire[0 .. wire.len - 1]));
    try std.testing.expectError(error.InvalidSparseEmbedding, encodeSparseBatch(a, "vec", &.{
        .{ .doc_key = "bad", .hash_id = 1, .indices = &.{1}, .values = &.{} },
    }));
    try std.testing.checkAllAllocationFailures(a, Decode.run, .{wire});
    std.mem.writeInt(u32, wire[26..30], std.math.maxInt(u32), .little);
    try std.testing.expectError(error.Truncated, Decode.run(a, wire));
    std.mem.writeInt(u32, wire[7..11], std.math.maxInt(u32), .little);
    var denied = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    try std.testing.expectError(error.Truncated, Decode.run(denied.allocator(), wire));
}

test "sparse batch round-trip" {
    const alloc = std.testing.allocator;

    const entries = [_]SparseEntry{
        .{ .doc_key = "doc1", .hash_id = 100, .indices = &.{ 5, 20, 100 }, .values = &.{ 1.5, 2.0, 0.3 } },
        .{ .doc_key = "doc2", .hash_id = 200, .indices = &.{10}, .values = &.{3.14} },
    };

    const encoded = try encodeSparseBatch(alloc, "my_sparse", &entries);
    defer alloc.free(encoded);

    const result = try decodeSparseBatch(alloc, encoded);
    defer {
        alloc.free(result.index_name);
        for (result.entries) |e| {
            alloc.free(e.doc_key);
            alloc.free(e.indices);
            alloc.free(e.values);
        }
        alloc.free(result.entries);
    }

    try std.testing.expectEqualStrings("my_sparse", result.index_name);
    try std.testing.expectEqual(@as(usize, 2), result.entries.len);
    try std.testing.expectEqualStrings("doc1", result.entries[0].doc_key);
    try std.testing.expectEqual(@as(u64, 100), result.entries[0].hash_id);
    try std.testing.expectEqual(@as(usize, 3), result.entries[0].indices.len);
    try std.testing.expectEqual(@as(u32, 5), result.entries[0].indices[0]);
    try std.testing.expectApproxEqAbs(@as(f32, 1.5), result.entries[0].values[0], 1e-6);
}

test "shard header round-trip" {
    const alloc = std.testing.allocator;

    const encoded = try encodeShardHeader(alloc, .{
        .table_name = "wiki",
        .shard_id = 42,
        .start_key = "abc",
        .end_key = "xyz",
    });
    defer alloc.free(encoded);

    const decoded = try decodeShardHeader(alloc, encoded);
    defer {
        alloc.free(decoded.table_name);
        alloc.free(decoded.start_key);
        alloc.free(decoded.end_key);
    }

    try std.testing.expectEqualStrings("wiki", decoded.table_name);
    try std.testing.expectEqual(@as(u32, 42), decoded.shard_id);
    try std.testing.expectEqualStrings("abc", decoded.start_key);
    try std.testing.expectEqualStrings("xyz", decoded.end_key);
}

test "cross-backend AFB fixture from Go" {
    const alloc = std.testing.allocator;

    // Embed the fixture written by Go's TestAFBCrossBackendFixture
    const fixture = @embedFile("testdata/cross_backend_v1.afb");
    var reader = SliceReader.init(fixture);

    // -- File header --
    const hdr = try reader.readHeader();
    try std.testing.expectEqual(@as(u32, 1), hdr.format_version);
    try std.testing.expectEqual(@as(u32, 0), hdr.flags); // no compression
    try std.testing.expectEqual(@as(i64, 1700000000_000000000), hdr.created_at_ns);
    try std.testing.expectEqual(@as(u32, 1), hdr.table_count);
    try std.testing.expectEqual(@as(u32, 2), hdr.shard_count);

    // Expected backup ID: cafebabe-dead-beef-0123-456789abcdef
    const expected_uuid = [16]u8{ 0xca, 0xfe, 0xba, 0xbe, 0xde, 0xad, 0xbe, 0xef, 0x01, 0x23, 0x45, 0x67, 0x89, 0xab, 0xcd, 0xef };
    try std.testing.expectEqual(expected_uuid, hdr.backup_id);

    // -- Track counts across shards --
    var total_docs: usize = 0;
    var total_embeddings: usize = 0;
    var total_sparse: usize = 0;
    var total_edges: usize = 0;
    var shard_headers_seen: usize = 0;
    var shard_footers_seen: usize = 0;
    var got_cluster_manifest = false;
    var got_table_manifest = false;
    var got_file_footer = false;

    // Expected documents by key
    const ExpectedDoc = struct { title: []const u8, born: []const u8 };
    const expected_docs = [_]struct { key: []const u8, doc: ExpectedDoc }{
        .{ .key = "albert-einstein", .doc = .{ .title = "Albert Einstein", .born = "1879" } },
        .{ .key = "alan-turing", .doc = .{ .title = "Alan Turing", .born = "1912" } },
        .{ .key = "ada-lovelace", .doc = .{ .title = "Ada Lovelace", .born = "1815" } },
        .{ .key = "marie-curie", .doc = .{ .title = "Marie Curie", .born = "1867" } },
        .{ .key = "nikola-tesla", .doc = .{ .title = "Nikola Tesla", .born = "1856" } },
    };

    // Read all blocks
    while (reader.pos < reader.data.len) {
        const block = try reader.readBlock(alloc);
        defer alloc.free(block.payload);

        switch (block.block_type) {
            .cluster_manifest => {
                got_cluster_manifest = true;
                // Verify it contains expected fields
                try std.testing.expect(std.mem.indexOf(u8, block.payload, "cafebabe") != null);
                try std.testing.expect(std.mem.indexOf(u8, block.payload, "\"source_backend\":\"go\"") != null);
            },
            .table_manifest => {
                got_table_manifest = true;
                try std.testing.expect(std.mem.indexOf(u8, block.payload, "\"name\":\"wiki\"") != null);
            },
            .shard_header => {
                const sh = try decodeShardHeader(alloc, block.payload);
                defer {
                    alloc.free(sh.table_name);
                    alloc.free(sh.start_key);
                    alloc.free(sh.end_key);
                }
                try std.testing.expectEqualStrings("wiki", sh.table_name);

                if (shard_headers_seen == 0) {
                    try std.testing.expectEqual(@as(u32, 1), sh.shard_id);
                    try std.testing.expectEqualStrings("a", sh.start_key);
                    try std.testing.expectEqualStrings("m", sh.end_key);
                } else {
                    try std.testing.expectEqual(@as(u32, 2), sh.shard_id);
                    try std.testing.expectEqualStrings("m", sh.start_key);
                    try std.testing.expectEqualStrings("{", sh.end_key);
                }
                shard_headers_seen += 1;
            },
            .document_batch => {
                const docs = try decodeDocumentBatch(alloc, block.payload);
                defer {
                    for (docs) |e| {
                        alloc.free(e.key);
                        alloc.free(e.value);
                    }
                    alloc.free(docs);
                }

                for (docs) |doc| {
                    // Verify this key is expected and the value contains the expected title
                    var found = false;
                    for (expected_docs) |exp| {
                        if (std.mem.eql(u8, doc.key, exp.key)) {
                            found = true;
                            try std.testing.expect(std.mem.indexOf(u8, doc.value, exp.doc.title) != null);
                            try std.testing.expect(std.mem.indexOf(u8, doc.value, exp.doc.born) != null);
                            break;
                        }
                    }
                    try std.testing.expect(found);
                }
                total_docs += docs.len;
            },
            .embedding_batch => {
                const result = try decodeEmbeddingBatch(alloc, block.payload);
                defer {
                    alloc.free(result.index_name);
                    for (result.entries) |e| {
                        alloc.free(e.doc_key);
                        alloc.free(e.vector);
                    }
                    alloc.free(result.entries);
                }

                try std.testing.expectEqualStrings("emb_v0", result.index_name);
                try std.testing.expectEqual(@as(u16, 4), result.dimension);

                for (result.entries) |e| {
                    try std.testing.expectEqual(@as(usize, 4), e.vector.len);
                    // Verify hash_id is in expected range (1001-1005)
                    try std.testing.expect(e.hash_id >= 1001 and e.hash_id <= 1005);
                }
                total_embeddings += result.entries.len;
            },
            .sparse_batch => {
                const result = try decodeSparseBatch(alloc, block.payload);
                defer {
                    alloc.free(result.index_name);
                    for (result.entries) |e| {
                        alloc.free(e.doc_key);
                        alloc.free(e.indices);
                        alloc.free(e.values);
                    }
                    alloc.free(result.entries);
                }

                try std.testing.expectEqualStrings("sparse_v0", result.index_name);

                for (result.entries) |e| {
                    // Verify nnz matches between indices and values
                    try std.testing.expectEqual(e.indices.len, e.values.len);
                    try std.testing.expect(e.indices.len > 0);
                    // hash_id in expected range (2001-2005)
                    try std.testing.expect(e.hash_id >= 2001 and e.hash_id <= 2005);
                    // All entries include term index 10
                    try std.testing.expectEqual(@as(u32, 10), e.indices[0]);
                }
                total_sparse += result.entries.len;
            },
            .edge_batch => {
                var edges = try EdgeBatchReader.init(block.payload);
                try std.testing.expectEqualStrings("links", edges.index_name);
                total_edges += edges.remaining;
                while (try edges.next()) |e| {
                    // source and target should be non-empty
                    try std.testing.expect(e.source_key.len > 0);
                    try std.testing.expect(e.target_key.len > 0);
                    try std.testing.expect(e.edge_type.len > 0);
                }
            },
            .shard_footer => {
                shard_footers_seen += 1;
            },
            .file_footer => {
                got_file_footer = true;
            },
            else => {},
        }
    }

    // Verify totals match expected fixture content
    try std.testing.expectEqual(@as(usize, 5), total_docs);
    try std.testing.expectEqual(@as(usize, 5), total_embeddings);
    try std.testing.expectEqual(@as(usize, 5), total_sparse);
    try std.testing.expectEqual(@as(usize, 5), total_edges);
    try std.testing.expectEqual(@as(usize, 2), shard_headers_seen);
    try std.testing.expectEqual(@as(usize, 2), shard_footers_seen);
    try std.testing.expect(got_cluster_manifest);
    try std.testing.expect(got_table_manifest);
    try std.testing.expect(got_file_footer);
}

test "relationship key value decoding releases truncated and failed allocations" {
    const alloc = std.testing.allocator;
    const payload = try encodeKeyValueBatch(alloc, &.{.{ .key = "owner-scoped-key", .value = "relationship-value" }});
    defer alloc.free(payload);
    for (4..payload.len) |end| try std.testing.expectError(error.Truncated, decodeKeyValueBatch(alloc, payload[0..end]));
    const Case = struct {
        fn decode(a: Allocator, bytes: []const u8) !void {
            const entries = try decodeKeyValueBatch(a, bytes);
            defer a.free(entries);
            defer for (entries) |entry| {
                a.free(entry.key);
                a.free(entry.value);
            };
        }
    };
    try std.testing.checkAllAllocationFailures(alloc, Case.decode, .{payload});
}

test "bounded block readers reject stored payload before allocation and accept exact limits" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var data: ArrayList(u8) = .empty;
    defer data.deinit(a);
    try writeBlock(&data, a, .document_batch, "payload");
    var empty: [0]u8 = .{};
    var bounded = std.heap.FixedBufferAllocator.init(&empty);
    var slice = SliceReader.init(data.items);
    try std.testing.expectError(error.BackupExpansionLimitExceeded, slice.readBlockLimited(bounded.allocator(), 6));
    slice.reset();
    const exact = try slice.readBlockLimited(a, 7);
    defer a.free(exact.payload);
    try std.testing.expectEqualStrings("payload", exact.payload);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var file = try tmp.dir.createFile(io, "block", .{ .read = true });
    defer file.close(io);
    try file.writePositionalAll(io, data.items, 0);
    var reader = FileReader.init(io, file, data.items.len);
    reader.max_block_bytes = 6;
    try std.testing.expectError(error.BackupExpansionLimitExceeded, reader.readBlock(bounded.allocator()));
    reader = FileReader.init(io, file, data.items.len);
    reader.max_block_bytes = 7;
    const from_file = try reader.readBlock(a);
    defer a.free(from_file.payload);
    try std.testing.expectEqualStrings("payload", from_file.payload);
    const fingerprint = try reader.verifiedFingerprint();

    var prefix: [2]u8 = undefined;
    var body: [5]u8 = undefined;
    slice.reset();
    try std.testing.expectError(error.BackupExpansionLimitExceeded, readBlockPartsInto(&slice, bounded.allocator(), .document_batch, &prefix, body[0..4]));
    slice.reset();
    try std.testing.expectEqual(@as(usize, 5), try readBlockPartsInto(&slice, bounded.allocator(), .document_batch, &prefix, &body));
    try std.testing.expectEqualStrings("pa", &prefix);
    try std.testing.expectEqualStrings("yload", &body);
    reader = FileReader.init(io, file, data.items.len);
    try std.testing.expectEqual(@as(usize, 5), try readBlockPartsInto(&reader, bounded.allocator(), .document_batch, &prefix, &body));
    try std.testing.expectEqualStrings("pa", &prefix);
    try std.testing.expectEqualStrings("yload", &body);
    try reader.verifyFingerprint(fingerprint);

    var region: [2]u8 = undefined;
    reader = FileReader.init(io, file, data.items.len);
    try reader.readPlainBlockRegion(.document_batch, 7, &prefix, 3, &region);
    try std.testing.expectEqualStrings("pa", &prefix);
    try std.testing.expectEqualStrings("lo", &region);
    try std.testing.expectEqual(@as(u64, data.items.len), reader.pos);
    reader = FileReader.init(io, file, data.items.len);
    try std.testing.expectError(error.InvalidBackupManifest, reader.readPlainBlockRegion(.document_batch, 7, &prefix, 6, &region));
    try file.writePositionalAll(io, "X", 6 + 2);
    reader = FileReader.init(io, file, data.items.len);
    try std.testing.expectError(error.BlockCrcMismatch, reader.readPlainBlockRegion(.document_batch, 7, &prefix, 3, &region));

    // The input carries only the envelope. Reject it without trying to
    // allocate or read the claimed native metadata payload.
    var env: [6]u8 = .{ @backingInt(BlockType.blob_header), 0, 0, 0, 0, 0 };
    std.mem.writeInt(u32, env[2..6], 64 * 1024 * 1024, .little);
    try file.writePositionalAll(io, &env, 0);
    reader = FileReader.init(io, file, env.len);
    try std.testing.expectError(error.BackupExpansionLimitExceeded, reader.readPlainBlock(bounded.allocator(), .blob_header, 4096));
    try std.testing.expectEqual(@as(u64, env.len), reader.pos);
    reader = FileReader.init(io, file, env.len);
    try std.testing.expectError(error.InvalidBackupManifest, reader.readPlainBlock(bounded.allocator(), .blob_chunk, 4096));
    env[1] = block_flag_compressed;
    try file.writePositionalAll(io, &env, 0);
    reader = FileReader.init(io, file, env.len);
    try std.testing.expectError(error.InvalidBackupManifest, reader.readPlainBlock(bounded.allocator(), .blob_header, 4096));

    // A single raw zstd block containing "payload" exercises the bounded
    // decompression fallback used by noncanonical compressed AFB frames.
    data.clearRetainingCapacity();
    try writeBlock(&data, a, .document_batch, "\x28\xb5\x2f\xfd\x20\x07\x39\x00\x00payload");
    data.items[1] = block_flag_compressed;
    const end = data.items.len - 4;
    std.mem.writeInt(u32, data.items[end..][0..4], Crc32.hash(data.items[0..end]), .little);
    slice = SliceReader.init(data.items);
    try std.testing.expectEqual(@as(usize, 5), try readBlockPartsInto(&slice, a, .document_batch, &prefix, &body));
    try std.testing.expectEqualStrings("pa", &prefix);
    try std.testing.expectEqualStrings("yload", &body);
}

test "backup preflight borrowed key value reader validates complete batches without allocation" {
    const a = std.testing.allocator;
    const payload = try encodeKeyValueBatch(a, &.{ .{ .key = "catalog", .value = "value" }, .{ .key = "schema", .value = "row" } });
    defer a.free(payload);
    var writer: KeyValueBatchWriter = .{};
    defer writer.bytes.deinit(a);
    var denied = std.testing.FailingAllocator.init(a, .{ .fail_index = 0, .resize_fail_index = 0 });
    for (0..2) |_| {
        writer.clearRetainingCapacity();
        try writer.append(a, "catalog", "value");
        try writer.append(a, "schema", "row");
        try std.testing.expectEqualSlices(u8, payload, writer.bytes.items);
        try std.testing.expectError(error.OutOfMemory, writer.append(denied.allocator(), "big", &@as([1024]u8, @splat('x'))));
        try std.testing.expectEqual(2, writer.count);
        try std.testing.expectEqualSlices(u8, payload, writer.bytes.items);
    }
    for (0..payload.len) |end| {
        if (KeyValueBatchReader.init(payload[0..end])) |_| return error.TestUnexpectedResult else |_| {}
    }
    var reader = try KeyValueBatchReader.init(payload);
    try reader.checkEntryLimit(7);
    try std.testing.expectError(error.StreamTooLong, reader.checkEntryLimit(6));
    const first = (try reader.next()).?;
    try std.testing.expectEqualStrings("catalog", first.key);
    try std.testing.expectEqualStrings("value", first.value);
    try std.testing.expectEqual(@intFromPtr(payload.ptr) + 8, @intFromPtr(first.key.ptr));
    try std.testing.expectEqualStrings("schema", (try reader.next()).?.key);
    try std.testing.expect((try reader.next()) == null);
    const trailing = try a.alloc(u8, payload.len + 1);
    defer a.free(trailing);
    @memcpy(trailing[0..payload.len], payload);
    trailing[payload.len] = 0;
    try std.testing.expectError(error.TrailingBytes, KeyValueBatchReader.init(trailing));
    var empty = try KeyValueBatchReader.init(&.{ 0, 0, 0, 0 });
    try std.testing.expect((try empty.next()) == null);
}

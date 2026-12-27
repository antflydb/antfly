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
const builtin = @import("builtin");
const Allocator = std.mem.Allocator;
const native_endian = builtin.target.cpu.arch.endian();
const edge_weight = @import("../../../graph/edge_weight.zig");

pub const codec_version: u16 = 1;
pub const graph_edge_codec_version: u16 = 2;
pub const graph_edge_ttl_codec_version: u16 = 3;
pub const magic: [8]u8 = .{ 'A', 'F', 'E', 'N', 'R', 'C', 'H', 0 };
pub const header_len: usize = magic.len + @sizeOf(u16) + @sizeOf(u8) + @sizeOf(u8) + @sizeOf(u64) + @sizeOf(u32);

pub const Kind = enum(u8) {
    chunk_json = 1,
    dense_embedding = 2,
    sparse_embedding = 3,
    asset = 4,
    graph_edge = 5,
};

pub const Flags = packed struct(u8) {
    has_source_hash: bool = false,
    has_graph_generation: bool = false,
    portable_unbound_graph_generation: bool = false,
    /// Descriptive origin only, never a substitute for accepted provenance.
    authored: bool = false,
    /// Dense embedding whose vector was dropped after a LEANN graph covered
    /// it (`vector_storage: transient`). The payload keeps only the
    /// dimension count and a digest of the dropped vector; readers that need
    /// the vector get `error.VectorElided` and must re-embed the source.
    vector_elided: bool = false,
    /// Dense embedding the producer computed from text alone (a field, a
    /// text-only template, or a plain text chunk), so re-embedding the source
    /// reproduces it. LEANN `vector_storage: auto` drops only these. Unset on
    /// media-derived, authored, imported and older vectors, which stay stored.
    /// Requires the all-replica dense-artifact protocol barrier.
    text_input: bool = false,
    /// Elided stub that keeps an int8 copy of the vector (LEANN
    /// `media_vectors: int8`), read back instead of re-embedding.
    int8_payload: bool = false,
    /// Descriptive origin: the caller supplied this vector as an artifact seed
    /// for a producer-backed embedding (`artifact_seeds.zig`). It is bound to
    /// the producer's input identity like generated output, but re-embedding
    /// the source does not reproduce it, so it never carries `text_input`.
    /// Older readers ignore the bit and treat the vector as generated.
    seeded: bool = false,
};

pub const Header = struct {
    version: u16,
    kind: Kind,
    flags: Flags,
    source_hash: u64,
    payload_len: u32,
};

pub fn hashSource(source: []const u8) u64 {
    return std.hash.XxHash64.hash(0, source);
}

pub fn hashEmbeddingSource(source: []const u8, semantic_producer: []const u8) u64 {
    if (semantic_producer.len == 0) return hashSource(source);
    var hasher = std.hash.XxHash64.init(0);
    var length: [@sizeOf(u64)]u8 = undefined;
    std.mem.writeInt(u64, &length, @intCast(source.len), .little);
    hasher.update(&length);
    hasher.update(source);
    std.mem.writeInt(u64, &length, @intCast(semantic_producer.len), .little);
    hasher.update(&length);
    hasher.update(semantic_producer);
    return hasher.final();
}

pub fn hashEmbeddingSourceForGeneration(source: []const u8, semantic_producer: []const u8, generation: u64) u64 {
    return hashEmbeddingIdentityForGeneration(hashEmbeddingSource(source, semantic_producer), generation);
}

pub fn hashEmbeddingIdentityForGeneration(original: u64, generation: u64) u64 {
    if (generation == 0) return original;
    var bytes: [16]u8 = undefined;
    std.mem.writeInt(u64, bytes[0..8], original, .little);
    std.mem.writeInt(u64, bytes[8..16], generation, .little);
    return std.hash.XxHash64.hash(0, &bytes);
}

test "embedding reprocess generations preserve legacy hashes and isolate completed work" {
    const ordinary = hashEmbeddingSource("same text", "model");
    try std.testing.expectEqual(ordinary, hashEmbeddingSourceForGeneration("same text", "model", 0));
    const first = hashEmbeddingSourceForGeneration("same text", "model", 1);
    try std.testing.expect(first != ordinary);
    try std.testing.expect(first != hashEmbeddingSourceForGeneration("same text", "model", 2));
    try std.testing.expect(first != hashEmbeddingSourceForGeneration("same text", "replacement model", 1));
}

/// Portable vectors already contain little-endian words in artifact order.
/// Import never infers authored or seeded origin from an absent source hash.
pub fn encodeImportedVectorAlloc(alloc: Allocator, source_hash: ?u64, indices: ?[]const u8, values: []const u8) ![]u8 {
    if (values.len % 4 != 0 or (indices != null and indices.?.len != values.len)) return error.InvalidEmbedding;
    const index_bytes = indices orelse "";
    const limit = @min(std.math.maxInt(usize) - header_len, std.math.maxInt(u32));
    if (values.len > (limit - 4) / @as(usize, if (indices == null) 1 else 2)) return error.InvalidEmbedding;
    const payload_len = 4 + index_bytes.len + values.len;
    const out = try alloc.alloc(u8, header_len + payload_len);
    writeHeader(out[0..header_len], .{
        .version = codec_version,
        .kind = if (indices == null) .dense_embedding else .sparse_embedding,
        .flags = .{ .has_source_hash = source_hash != null },
        .source_hash = source_hash orelse 0,
        .payload_len = @intCast(payload_len),
    });
    std.mem.writeInt(u32, out[header_len..][0..4], @intCast(values.len / 4), .little);
    @memcpy(out[header_len + 4 ..][0..index_bytes.len], index_bytes);
    @memcpy(out[header_len + 4 + index_bytes.len ..], values);
    return out;
}

pub fn encodeDenseEmbeddingAlloc(alloc: Allocator, source_hash: ?u64, vector: []const f32) ![]u8 {
    return encodeDenseEmbeddingWithOriginAlloc(alloc, source_hash, false, false, vector);
}

/// A produced embedding, marked `text_input` when the producer embedded text
/// alone (see `Flags.text_input`).
pub fn encodeProducedDenseEmbeddingAlloc(alloc: Allocator, source_hash: ?u64, text_input: bool, vector: []const f32) ![]u8 {
    return encodeDenseEmbeddingWithOriginAlloc(alloc, source_hash, false, text_input, vector);
}

/// A caller-supplied seed accepted for a producer-backed embedding. It binds
/// to the producer input identity (`source_hash`) like generated output.
pub fn encodeSeededDenseEmbeddingAlloc(alloc: Allocator, source_hash: ?u64, vector: []const f32) ![]u8 {
    const out = try encodeDenseEmbeddingWithOriginAlloc(alloc, source_hash, false, false, vector);
    var header_flags: Flags = @bitCast(out[magic.len + @sizeOf(u16) + @sizeOf(u8)]);
    header_flags.seeded = true;
    out[magic.len + @sizeOf(u16) + @sizeOf(u8)] = @bitCast(header_flags);
    return out;
}

/// Only explicit user-vector ingress may set this origin. In particular, an
/// absent source hash in old or imported output does not establish authorship.
pub fn encodeAuthoredDenseEmbeddingAlloc(alloc: Allocator, vector: []const f32) ![]u8 {
    return encodeDenseEmbeddingWithOriginAlloc(alloc, null, true, false, vector);
}

pub fn denseHeaderBytes(source_hash: ?u64, authored: bool, text_input: bool, payload_len: u32) [header_len]u8 {
    var bytes: [header_len]u8 = undefined;
    writeHeader(&bytes, .{
        .version = codec_version,
        .kind = .dense_embedding,
        .flags = .{ .has_source_hash = source_hash != null, .authored = authored, .text_input = text_input },
        .source_hash = source_hash orelse 0,
        .payload_len = payload_len,
    });

    return bytes;
}

fn encodeDenseEmbeddingWithOriginAlloc(alloc: Allocator, source_hash: ?u64, authored: bool, text_input: bool, vector: []const f32) ![]u8 {
    const payload_len = @sizeOf(u32) + vector.len * @sizeOf(u32);
    const total_len = header_len + payload_len;
    const out = try alloc.alloc(u8, total_len);
    errdefer alloc.free(out);

    out[0..header_len].* = denseHeaderBytes(source_hash, authored, text_input, @intCast(payload_len));

    var pos: usize = header_len;
    std.mem.writeInt(u32, out[pos..][0..4], @intCast(vector.len), .little);
    pos += @sizeOf(u32);
    for (vector) |value| {
        std.mem.writeInt(u32, out[pos..][0..4], @as(u32, @bitCast(value)), .little);
        pos += @sizeOf(u32);
    }
    return out;
}

/// Elided stub payload: u32 dims, then the u64 digest of the dropped vector.
const elided_payload_len: usize = @sizeOf(u32) + @sizeOf(u64);

/// Replaces a stored dense embedding by a stub that keeps its header (source
/// hash and origin) but not the vector. `vector_digest` identifies the dropped
/// vector so a later write can tell whether the stub still describes it.
pub fn encodeElidedDenseEmbeddingAlloc(alloc: Allocator, header: Header, dims: u32, vector_digest: u64) ![]u8 {
    if (header.kind != .dense_embedding) return error.InvalidArtifactKind;
    const out = try alloc.alloc(u8, header_len + elided_payload_len);
    errdefer alloc.free(out);
    var flags = header.flags;
    flags.vector_elided = true;
    writeHeader(out[0..header_len], .{
        .version = codec_version,
        .kind = .dense_embedding,
        .flags = flags,
        .source_hash = header.source_hash,
        .payload_len = @intCast(elided_payload_len),
    });
    std.mem.writeInt(u32, out[header_len..][0..4], dims, .little);
    std.mem.writeInt(u64, out[header_len + 4 ..][0..8], vector_digest, .little);
    return out;
}

/// Turns an elided stub back into a full dense embedding holding `vector`,
/// keeping the stub's header (source hash and origin).
pub fn encodeRestoredDenseEmbeddingAlloc(alloc: Allocator, stub_header: Header, vector: []const f32) ![]u8 {
    if (stub_header.kind != .dense_embedding) return error.InvalidArtifactKind;
    const out = try encodeDenseEmbeddingWithOriginAlloc(alloc, if (stub_header.flags.has_source_hash) stub_header.source_hash else null, stub_header.flags.authored, stub_header.flags.text_input, vector);
    return out;
}

test "int8 elided stub keeps a close copy and still reads as a stub" {
    const alloc = std.testing.allocator;
    const vector = [_]f32{ 0.5, -1.25, 3.0, 0.0, -2.0 };
    const full = try encodeDenseEmbeddingAlloc(alloc, 7, &vector);
    defer alloc.free(full);
    const stub = try encodeInt8ElidedDenseEmbeddingAlloc(alloc, try decodeHeader(full), &vector, 99);
    defer alloc.free(stub);
    try std.testing.expect(stub.len < full.len);
    const elided = (try elidedDenseEmbedding(stub)).?;
    try std.testing.expectEqual(@as(u32, 5), elided.dims);
    try std.testing.expectEqual(@as(u64, 99), elided.vector_digest);
    try std.testing.expectError(error.VectorElided, decodeDenseEmbeddingAlloc(alloc, stub));
    const copy = (try int8ElidedDenseEmbeddingAlloc(alloc, stub)).?;
    defer alloc.free(copy);
    for (vector, copy) |x, y| try std.testing.expect(@abs(x - y) <= 3.0 / 127.0);
    // A plain stub has no copy.
    const plain = try encodeElidedDenseEmbeddingAlloc(alloc, try decodeHeader(full), 5, 99);
    defer alloc.free(plain);
    try std.testing.expect((try int8ElidedDenseEmbeddingAlloc(alloc, plain)) == null);
    // Restoring drops the stub flags.
    const restored = try encodeRestoredDenseEmbeddingAlloc(alloc, try decodeHeader(stub), &vector);
    defer alloc.free(restored);
    const restored_header = try decodeHeader(restored);
    try std.testing.expect(!restored_header.flags.vector_elided and !restored_header.flags.int8_payload);
}

test "int8 stub handles subnormal components and full decode rejects stubs before allocation" {
    const alloc = std.testing.allocator;
    const tiny: f32 = @bitCast(@as(u32, 1));
    const vector = [_]f32{ tiny, 0, -tiny };
    const full = try encodeDenseEmbeddingAlloc(alloc, 7, &vector);
    defer alloc.free(full);
    const stub = try encodeInt8ElidedDenseEmbeddingAlloc(alloc, try decodeHeader(full), &vector, 99);
    defer alloc.free(stub);
    try std.testing.expectError(error.VectorElided, decodeDenseEmbeddingAlloc(std.testing.failing_allocator, stub));
    const decoded = (try int8ElidedDenseEmbeddingAlloc(alloc, stub)).?;
    defer alloc.free(decoded);
    try std.testing.expectEqualSlices(f32, &vector, decoded);
    @memset(stub[header_len + elided_payload_len ..][0..4], 0);
    try std.testing.expectError(error.InvalidArtifactPayload, int8ElidedDenseEmbeddingAlloc(alloc, stub));
}

test "dense embedding text input flag survives stubbing and restore" {
    const alloc = std.testing.allocator;
    const vector = [_]f32{ 1, 2, 3 };
    const produced = try encodeProducedDenseEmbeddingAlloc(alloc, 7, true, &vector);
    defer alloc.free(produced);
    const header = try decodeHeader(produced);
    try std.testing.expect(header.flags.text_input);
    const stub = try encodeElidedDenseEmbeddingAlloc(alloc, header, 3, 99);
    defer alloc.free(stub);
    try std.testing.expect((try decodeHeader(stub)).flags.text_input);
    const restored = try encodeRestoredDenseEmbeddingAlloc(alloc, try decodeHeader(stub), &vector);
    defer alloc.free(restored);
    const restored_header = try decodeHeader(restored);
    try std.testing.expect(restored_header.flags.text_input and !restored_header.flags.vector_elided);
    // Media-derived and plain encodes leave it unset.
    const plain = try encodeDenseEmbeddingAlloc(alloc, 7, &vector);
    defer alloc.free(plain);
    try std.testing.expect(!(try decodeHeader(plain)).flags.text_input);
}

/// Like `encodeElidedDenseEmbeddingAlloc`, but keeps a symmetric int8 copy
/// of `vector` (one scale, one byte per dimension: about a quarter of the
/// float32 size), which readers dequantize instead of re-embedding.
pub fn encodeInt8ElidedDenseEmbeddingAlloc(alloc: Allocator, header: Header, vector: []const f32, vector_digest: u64) ![]u8 {
    if (header.kind != .dense_embedding) return error.InvalidArtifactKind;
    const payload_len = elided_payload_len + @sizeOf(f32) + vector.len;
    const out = try alloc.alloc(u8, header_len + payload_len);
    errdefer alloc.free(out);
    var flags = header.flags;
    flags.vector_elided = true;
    flags.int8_payload = true;
    writeHeader(out[0..header_len], .{
        .version = codec_version,
        .kind = .dense_embedding,
        .flags = flags,
        .source_hash = header.source_hash,
        .payload_len = @intCast(payload_len),
    });
    var max_abs: f32 = 0;
    for (vector) |x| {
        if (!std.math.isFinite(x)) return error.InvalidArtifactPayload;
        max_abs = @max(max_abs, @abs(x));
    }
    // A subnormal maximum can round down to zero when divided by 127.
    var scale: f32 = if (max_abs > 0) @max(max_abs / 127.0, std.math.floatTrueMin(f32)) else 1.0;
    // At the other end, rounding the scale up can overflow dequantization.
    if (!std.math.isFinite(scale * 127.0)) scale = std.math.nextAfter(f32, scale, 0);
    var pos: usize = header_len;
    std.mem.writeInt(u32, out[pos..][0..4], @intCast(vector.len), .little);
    pos += 4;
    std.mem.writeInt(u64, out[pos..][0..8], vector_digest, .little);
    pos += 8;
    std.mem.writeInt(u32, out[pos..][0..4], @bitCast(scale), .little);
    pos += 4;
    for (vector, out[pos..][0..vector.len]) |x, *b| {
        const q: i8 = @intFromFloat(std.math.clamp(@round(x / scale), -127, 127));
        b.* = @bitCast(q);
    }
    return out;
}

/// The dequantized int8 copy an elided stub keeps, or null for a plain stub
/// or a stored vector.
pub fn int8ElidedDenseEmbeddingAlloc(alloc: Allocator, data: []const u8) !?[]f32 {
    const header = try decodeHeader(data);
    if (header.kind != .dense_embedding or !header.flags.vector_elided or !header.flags.int8_payload) return null;
    const payload = try int8StubPayload(data[header_len..]);
    const out = try alloc.alloc(f32, payload.codes.len);
    for (out, payload.codes) |*o, b| o.* = @as(f32, @floatFromInt(@as(i8, @bitCast(b)))) * payload.scale;
    return out;
}

fn int8StubPayload(payload: []const u8) !struct { codes: []const u8, scale: f32 } {
    const prefix = elided_payload_len + @sizeOf(f32);
    if (payload.len < prefix) return error.InvalidArtifactPayload;
    const dims: usize = std.mem.readInt(u32, payload[0..4], .little);
    const codes = payload[prefix..];
    if (codes.len != dims) return error.InvalidArtifactPayload;
    const scale: f32 = @bitCast(std.mem.readInt(u32, payload[elided_payload_len..][0..4], .little));
    if (!std.math.isFinite(scale) or scale <= 0) return error.InvalidArtifactPayload;
    // Most scales prove every code finite without scanning the payload.
    if (!std.math.isFinite(scale * 128.0)) {
        for (codes) |code| {
            const value = @as(f32, @floatFromInt(@as(i8, @bitCast(code)))) * scale;
            if (!std.math.isFinite(value)) return error.InvalidArtifactPayload;
        }
    }
    return .{ .codes = codes, .scale = scale };
}

pub const ElidedDenseEmbedding = struct { dims: u32, vector_digest: u64 };

/// Returns the stub's contents, or null for a dense embedding that still
/// holds its vector.
pub fn elidedDenseEmbedding(data: []const u8) !?ElidedDenseEmbedding {
    const header = try decodeHeader(data);
    if (header.kind != .dense_embedding) return error.InvalidArtifactKind;
    if (!header.flags.vector_elided) return null;
    if (header.flags.int8_payload) {
        _ = try int8StubPayload(data[header_len..]);
    } else if (header.payload_len != elided_payload_len) return error.InvalidArtifactPayload;
    const payload = data[header_len..][0..elided_payload_len];
    return .{
        .dims = std.mem.readInt(u32, payload[0..4], .little),
        .vector_digest = std.mem.readInt(u64, payload[4..12], .little),
    };
}

pub fn decodeDenseEmbeddingAlloc(alloc: Allocator, data: []const u8) ![]f32 {
    const payload = try denseEmbeddingPayload(data);
    const dims = std.mem.readInt(u32, payload[0..4], .little);
    const vector = try alloc.alloc(f32, dims);
    errdefer alloc.free(vector);
    _ = try decodeDenseEmbeddingInto(data, vector);
    return vector;
}

/// Compare directly in the leased artifact, which may be unaligned. Preserve
/// floating-point equality (in particular, +0 and -0 compare equal).
fn encodedWordsEqual(comptime T: type, bytes: []const u8, expected: []const T) bool {
    if (bytes.len != std.mem.sliceAsBytes(expected).len) return false;
    if (T == u32 and native_endian == .little) return std.mem.eql(u8, bytes, std.mem.sliceAsBytes(expected));
    for (std.mem.bytesAsSlice(u32, bytes), expected) |word, value| {
        const stored: T = @bitCast(std.mem.littleToNative(u32, word));
        if (stored != value) return false;
    }
    return true;
}

pub fn denseEmbeddingEquals(data: []const u8, vector: []const f32) bool {
    const payload = denseEmbeddingPayload(data) catch return false;
    return encodedWordsEqual(f32, payload[@sizeOf(u32)..], vector);
}

pub fn denseEmbeddingVectorView(data: []const u8) !?[]const f32 {
    if (native_endian != .little) return null;
    const payload = try denseEmbeddingPayload(data);
    const dims = std.mem.readInt(u32, payload[0..4], .little);
    const vector_bytes = payload[@sizeOf(u32)..];
    if ((@intFromPtr(vector_bytes.ptr) % @alignOf(f32)) != 0) return null;
    const aligned: []align(@alignOf(f32)) const u8 = @alignCast(vector_bytes);
    return std.mem.bytesAsSlice(f32, aligned)[0..dims];
}

pub fn decodeDenseEmbeddingViewOrInto(data: []const u8, out: []f32) ![]const f32 {
    if (try denseEmbeddingVectorView(data)) |view| return view;
    return try decodeDenseEmbeddingInto(data, out);
}

pub fn decodeDenseEmbeddingInto(data: []const u8, out: []f32) ![]const f32 {
    const payload = try denseEmbeddingPayload(data);
    const dims = std.mem.readInt(u32, payload[0..4], .little);
    if (dims > out.len) return error.BufferTooSmall;

    var pos: usize = @sizeOf(u32);
    for (out[0..dims]) |*value| {
        value.* = @bitCast(std.mem.readInt(u32, payload[pos..][0..4], .little));
        pos += @sizeOf(u32);
    }
    return out[0..dims];
}

/// Dimension count of a stored dense embedding. Elided stubs keep theirs,
/// so dimension-only readers (counters, readiness) treat them as present.
pub fn decodeDenseEmbeddingDims(data: []const u8) !u32 {
    if (try elidedDenseEmbedding(data)) |stub| return stub.dims;
    const payload = try denseEmbeddingPayload(data);
    return std.mem.readInt(u32, payload[0..4], .little);
}

fn denseEmbeddingPayload(data: []const u8) ![]const u8 {
    const header = try decodeHeader(data);
    if (header.kind != .dense_embedding) return error.InvalidArtifactKind;
    if (header.flags.vector_elided) return error.VectorElided;
    if (header.payload_len < @sizeOf(u32)) return error.InvalidArtifactPayload;

    const payload = data[header_len..][0..header.payload_len];
    const dims = std.mem.readInt(u32, payload[0..4], .little);
    const vector_bytes = payload.len - @sizeOf(u32);
    if (vector_bytes != @as(usize, dims) * @sizeOf(u32)) return error.InvalidVectorDimensions;
    return payload;
}

pub fn decodeDenseEmbeddingJsonVectorAlloc(alloc: Allocator, data: []const u8) !std.json.Value {
    const vector = try decodeDenseEmbeddingAlloc(alloc, data);
    defer alloc.free(vector);

    var arr = std.json.Array.init(alloc);
    errdefer arr.deinit();
    for (vector) |value| {
        try arr.append(.{ .float = @floatCast(value) });
    }
    return .{ .array = arr };
}

pub const SparseEmbedding = struct {
    indices: []u32,
    values: []f32,

    pub fn deinit(self: *SparseEmbedding, alloc: Allocator) void {
        alloc.free(self.indices);
        alloc.free(self.values);
        self.* = undefined;
    }
};

pub const SparseEmbeddingView = struct {
    indices: []const u32,
    values: []const f32,
};

pub const GraphEdge = struct {
    generation: u64,
    weight: f64,
    created_at: u64,
    updated_at: u64,
    /// Server-assigned contribution creation time; zero denotes a legacy edge.
    ttl_created_ns: u64 = 0,
    metadata_json: []u8,

    pub fn deinit(self: *GraphEdge, alloc: Allocator) void {
        alloc.free(self.metadata_json);
        self.* = undefined;
    }
};

pub fn encodeSparseEmbeddingAlloc(alloc: Allocator, source_hash: ?u64, indices: []const u32, values: []const f32) ![]u8 {
    return encodeSparseEmbeddingWithOriginAlloc(alloc, source_hash, false, indices, values);
}

pub fn encodeAuthoredSparseEmbeddingAlloc(alloc: Allocator, indices: []const u32, values: []const f32) ![]u8 {
    return encodeSparseEmbeddingWithOriginAlloc(alloc, null, true, indices, values);
}

fn encodeSparseEmbeddingWithOriginAlloc(alloc: Allocator, source_hash: ?u64, authored: bool, indices: []const u32, values: []const f32) ![]u8 {
    if (indices.len != values.len) return error.InvalidSparseEmbedding;
    const payload_len = @sizeOf(u32) + indices.len * (@sizeOf(u32) + @sizeOf(u32));
    const total_len = header_len + payload_len;
    const out = try alloc.alloc(u8, total_len);
    errdefer alloc.free(out);

    writeHeader(out[0..header_len], .{
        .version = codec_version,
        .kind = .sparse_embedding,
        .flags = .{ .has_source_hash = source_hash != null, .authored = authored },
        .source_hash = source_hash orelse 0,
        .payload_len = @intCast(payload_len),
    });

    var pos: usize = header_len;
    std.mem.writeInt(u32, out[pos..][0..4], @intCast(indices.len), .little);
    pos += @sizeOf(u32);
    for (indices) |index| {
        std.mem.writeInt(u32, out[pos..][0..4], index, .little);
        pos += @sizeOf(u32);
    }
    for (values) |value| {
        std.mem.writeInt(u32, out[pos..][0..4], @as(u32, @bitCast(value)), .little);
        pos += @sizeOf(u32);
    }
    return out;
}

pub fn decodeSparseEmbeddingAlloc(alloc: Allocator, data: []const u8) !SparseEmbedding {
    const payload = try sparseEmbeddingPayload(data);
    const count = std.mem.readInt(u32, payload[0..4], .little);

    const indices = try alloc.alloc(u32, count);
    errdefer alloc.free(indices);
    const values = try alloc.alloc(f32, count);
    errdefer alloc.free(values);

    var pos: usize = @sizeOf(u32);
    for (indices) |*index| {
        index.* = std.mem.readInt(u32, payload[pos..][0..4], .little);
        pos += @sizeOf(u32);
    }
    for (values) |*value| {
        value.* = @bitCast(std.mem.readInt(u32, payload[pos..][0..4], .little));
        pos += @sizeOf(u32);
    }
    return .{ .indices = indices, .values = values };
}

pub fn sparseEmbeddingEquals(data: []const u8, indices: []const u32, values: []const f32) bool {
    const payload = sparseEmbeddingPayload(data) catch return false;
    const words = payload[@sizeOf(u32)..];
    const split = words.len / 2;
    return encodedWordsEqual(u32, words[0..split], indices) and encodedWordsEqual(f32, words[split..], values);
}

pub fn sparseEmbeddingVectorView(data: []const u8) !?SparseEmbeddingView {
    if (native_endian != .little) return null;
    const payload = try sparseEmbeddingPayload(data);
    const count = std.mem.readInt(u32, payload[0..4], .little);
    if (count == 0) return .{ .indices = &.{}, .values = &.{} };

    const indices_start = @sizeOf(u32);
    const indices_end = indices_start + @as(usize, count) * @sizeOf(u32);
    const values_end = indices_end + @as(usize, count) * @sizeOf(u32);
    const indices_bytes = payload[indices_start..indices_end];
    const values_bytes = payload[indices_end..values_end];
    if ((@intFromPtr(indices_bytes.ptr) % @alignOf(u32)) != 0) return null;
    if ((@intFromPtr(values_bytes.ptr) % @alignOf(f32)) != 0) return null;

    const aligned_indices: []align(@alignOf(u32)) const u8 = @alignCast(indices_bytes);
    const aligned_values: []align(@alignOf(f32)) const u8 = @alignCast(values_bytes);
    return .{
        .indices = std.mem.bytesAsSlice(u32, aligned_indices),
        .values = std.mem.bytesAsSlice(f32, aligned_values),
    };
}

fn sparseEmbeddingPayload(data: []const u8) ![]const u8 {
    const header = try decodeHeader(data);
    if (header.kind != .sparse_embedding) return error.InvalidArtifactKind;
    if (header.payload_len < @sizeOf(u32)) return error.InvalidArtifactPayload;

    const payload = data[header_len..][0..header.payload_len];
    const count = std.mem.readInt(u32, payload[0..4], .little);
    const pair_bytes = payload.len - @sizeOf(u32);
    if (pair_bytes != @as(usize, count) * (@sizeOf(u32) + @sizeOf(u32))) return error.InvalidSparseEmbedding;
    return payload;
}

pub fn encodeGraphEdgeAlloc(
    alloc: Allocator,
    source_hash: ?u64,
    generation: u64,
    weight: f64,
    created_at: u64,
    updated_at: u64,
    metadata_json: []const u8,
) ![]u8 {
    return encodeGraphEdgeWithTtlAlloc(alloc, source_hash, generation, weight, created_at, updated_at, 0, metadata_json);
}

pub fn encodeGraphEdgeWithTtlAlloc(
    alloc: Allocator,
    source_hash: ?u64,
    generation: u64,
    weight: f64,
    created_at: u64,
    updated_at: u64,
    ttl_created_ns: u64,
    metadata_json: []const u8,
) ![]u8 {
    try edge_weight.validateStored(weight);
    const payload_len = @sizeOf(u64) * (if (ttl_created_ns == 0) @as(usize, 4) else 5) + @sizeOf(u32) + metadata_json.len;
    const total_len = header_len + payload_len;
    const out = try alloc.alloc(u8, total_len);
    errdefer alloc.free(out);

    writeHeader(out[0..header_len], .{
        .version = if (ttl_created_ns == 0) graph_edge_codec_version else graph_edge_ttl_codec_version,
        .kind = .graph_edge,
        .flags = .{ .has_source_hash = source_hash != null, .has_graph_generation = true },
        .source_hash = source_hash orelse 0,
        .payload_len = @intCast(payload_len),
    });

    var pos: usize = header_len;
    std.mem.writeInt(u64, out[pos..][0..8], generation, .little);
    pos += @sizeOf(u64);
    std.mem.writeInt(u64, out[pos..][0..8], @as(u64, @bitCast(weight)), .little);
    pos += @sizeOf(u64);
    std.mem.writeInt(u64, out[pos..][0..8], created_at, .little);
    pos += @sizeOf(u64);
    std.mem.writeInt(u64, out[pos..][0..8], updated_at, .little);
    pos += @sizeOf(u64);
    if (ttl_created_ns != 0) {
        std.mem.writeInt(u64, out[pos..][0..8], ttl_created_ns, .little);
        pos += @sizeOf(u64);
    }
    std.mem.writeInt(u32, out[pos..][0..4], @intCast(metadata_json.len), .little);
    pos += @sizeOf(u32);
    @memcpy(out[pos .. pos + metadata_json.len], metadata_json);
    return out;
}

test "graph edge artifacts reject weights outside the durable domain" {
    try std.testing.expectError(
        error.InvalidGraphEdges,
        encodeGraphEdgeAlloc(std.testing.allocator, null, 1, -0.1, 0, 0, ""),
    );
    try std.testing.expectError(
        error.InvalidGraphEdges,
        encodeGraphEdgeAlloc(std.testing.allocator, null, 1, std.math.inf(f64), 0, 0, ""),
    );
}

pub fn encodePortableUnboundGraphEdgeAlloc(
    alloc: Allocator,
    weight: f64,
    created_at: u64,
    updated_at: u64,
    metadata_json: []const u8,
) ![]u8 {
    return encodePortableUnboundGraphEdgeWithTtlAlloc(alloc, weight, created_at, updated_at, 0, metadata_json);
}

pub fn encodePortableUnboundGraphEdgeWithTtlAlloc(
    alloc: Allocator,
    weight: f64,
    created_at: u64,
    updated_at: u64,
    ttl_created_ns: u64,
    metadata_json: []const u8,
) ![]u8 {
    const out = try encodeGraphEdgeWithTtlAlloc(alloc, null, 0, weight, created_at, updated_at, ttl_created_ns, metadata_json);
    var header = try decodeHeader(out);
    header.flags.portable_unbound_graph_generation = true;
    writeHeader(out[0..header_len], header);
    return out;
}

pub fn isPortableUnboundGraphEdge(data: []const u8) bool {
    const header = decodeHeader(data) catch return false;
    if (header.kind != .graph_edge or !header.flags.portable_unbound_graph_generation) return false;
    if (header.payload_len < @sizeOf(u64) or data.len < header_len + header.payload_len) return false;
    return std.mem.readInt(u64, data[header_len..][0..8], .little) == 0;
}

/// Generation-less v1 records predate incarnation fencing. Callers must not
/// bind them unless a generation-bearing owner manifest authenticates the
/// payload. Explicitly portable records may be bound by an active producer.
/// Version 2 makes new records self-describing and ensures an older binary
/// rejects them instead of interpreting the generation as weight.
pub fn needsGraphGenerationBinding(data: []const u8) bool {
    return isLegacyUnboundGraphEdge(data) or isPortableUnboundGraphEdge(data);
}

pub fn isLegacyUnboundGraphEdge(data: []const u8) bool {
    const header = decodeHeader(data) catch return false;
    if (header.kind != .graph_edge) return false;
    return header.version == codec_version;
}

pub fn bindGraphEdgeGenerationAlloc(alloc: Allocator, data: []const u8, generation: u64) ![]u8 {
    if (!needsGraphGenerationBinding(data)) return error.GraphGenerationAlreadyBound;

    const header = try decodeHeader(data);
    var decoded = try decodeGraphEdgeAlloc(alloc, data);
    defer decoded.deinit(alloc);
    return encodeGraphEdgeWithTtlAlloc(
        alloc,
        if (header.flags.has_source_hash) header.source_hash else null,
        generation,
        decoded.weight,
        decoded.created_at,
        decoded.updated_at,
        decoded.ttl_created_ns,
        decoded.metadata_json,
    );
}

/// Returns a generation-authenticated copy of a graph edge, or null when the
/// payload is malformed or belongs to a different index incarnation. A
/// current generation-bearing state manifest is sufficient authority to bind
/// legacy and explicitly portable payloads exactly once.
pub fn authenticateGraphEdgeGenerationAlloc(alloc: Allocator, data: []const u8, generation: u64) !?[]u8 {
    if (needsGraphGenerationBinding(data)) {
        return bindGraphEdgeGenerationAlloc(alloc, data, generation) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return null,
        };
    }
    var decoded = decodeGraphEdgeAlloc(alloc, data) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return null,
    };
    defer decoded.deinit(alloc);
    if (decoded.generation != generation) return null;
    return try alloc.dupe(u8, data);
}

pub const BorrowedGraphEdge = struct {
    generation: u64,
    weight: f64,
    created_at: u64,
    updated_at: u64,
    ttl_created_ns: u64,
    metadata_json: []const u8,
};

pub fn decodeGraphEdgeAlloc(alloc: Allocator, data: []const u8) !GraphEdge {
    const edge = try decodeGraphEdgeBorrowed(data);
    return .{ .generation = edge.generation, .weight = edge.weight, .created_at = edge.created_at, .updated_at = edge.updated_at, .ttl_created_ns = edge.ttl_created_ns, .metadata_json = try alloc.dupe(u8, edge.metadata_json) };
}

pub fn decodeGraphEdgeBorrowed(data: []const u8) !BorrowedGraphEdge {
    const header = try decodeHeader(data);
    if (header.kind != .graph_edge) return error.InvalidArtifactKind;

    const payload = data[header_len..][0..header.payload_len];
    var pos: usize = 0;
    const generation: u64 = if (header.version == graph_edge_codec_version or header.version == graph_edge_ttl_codec_version) blk: {
        if (!header.flags.has_graph_generation or header.payload_len < @sizeOf(u64) * 4 + @sizeOf(u32)) return error.InvalidArtifactPayload;
        const value = std.mem.readInt(u64, payload[pos..][0..8], .little);
        pos += @sizeOf(u64);
        break :blk value;
    } else blk: {
        if (header.flags.has_graph_generation or header.payload_len < @sizeOf(u64) * 3 + @sizeOf(u32)) return error.InvalidArtifactPayload;
        break :blk 0;
    };
    const weight = @as(f64, @bitCast(std.mem.readInt(u64, payload[pos..][0..8], .little)));
    if (!edge_weight.isStoredValid(weight)) return error.InvalidArtifactPayload;
    pos += @sizeOf(u64);
    const created_at = std.mem.readInt(u64, payload[pos..][0..8], .little);
    pos += @sizeOf(u64);
    const updated_at = std.mem.readInt(u64, payload[pos..][0..8], .little);
    pos += @sizeOf(u64);
    const ttl_created_ns: u64 = if (header.version == graph_edge_ttl_codec_version) blk: {
        if (payload.len - pos < @sizeOf(u64) + @sizeOf(u32)) return error.InvalidArtifactPayload;
        const value = std.mem.readInt(u64, payload[pos..][0..8], .little);
        pos += @sizeOf(u64);
        if (value == 0) return error.InvalidArtifactPayload;
        break :blk value;
    } else 0;
    const metadata_len = std.mem.readInt(u32, payload[pos..][0..4], .little);
    pos += @sizeOf(u32);
    if (payload.len != pos + metadata_len) return error.InvalidArtifactPayload;

    return .{
        .generation = generation,
        .weight = weight,
        .created_at = created_at,
        .updated_at = updated_at,
        .ttl_created_ns = ttl_created_ns,
        .metadata_json = payload[pos..],
    };
}

pub fn decodeHeader(data: []const u8) !Header {
    const header = try decodeHeaderPrefix(data);
    if (data.len != header_len + @as(usize, header.payload_len)) return error.InvalidArtifactPayload;
    return header;
}

/// Parse the envelope without requiring its payload. This does not validate
/// payload presence or contents; full artifact readers must use decodeHeader.
pub fn decodeHeaderPrefix(data: []const u8) !Header {
    if (data.len < header_len) return error.InvalidArtifactHeader;
    if (!std.mem.eql(u8, data[0..magic.len], &magic)) return error.InvalidArtifactMagic;

    var pos: usize = magic.len;
    const version = std.mem.readInt(u16, data[pos..][0..2], .little);
    pos += @sizeOf(u16);
    const kind_raw = data[pos];
    pos += @sizeOf(u8);
    const kind: Kind = switch (kind_raw) {
        @backingInt(Kind.chunk_json) => .chunk_json,
        @backingInt(Kind.dense_embedding) => .dense_embedding,
        @backingInt(Kind.sparse_embedding) => .sparse_embedding,
        @backingInt(Kind.asset) => .asset,
        @backingInt(Kind.graph_edge) => .graph_edge,
        else => return error.InvalidArtifactKind,
    };
    if (version != codec_version and !((version == graph_edge_codec_version or version == graph_edge_ttl_codec_version) and kind == .graph_edge)) {
        return error.UnsupportedArtifactCodecVersion;
    }

    const flags: Flags = @bitCast(data[pos]);
    pos += @sizeOf(u8);

    const source_hash = std.mem.readInt(u64, data[pos..][0..8], .little);
    pos += @sizeOf(u64);

    if (flags.authored and (flags.has_source_hash or source_hash != 0 or
        flags.has_graph_generation or flags.portable_unbound_graph_generation or
        (kind != .dense_embedding and kind != .sparse_embedding))) return error.InvalidArtifactHeader;
    if (flags.text_input and (flags.authored or kind != .dense_embedding)) return error.InvalidArtifactHeader;
    if (flags.seeded and (flags.authored or flags.text_input or kind != .dense_embedding)) return error.InvalidArtifactHeader;

    const payload_len = std.mem.readInt(u32, data[pos..][0..4], .little);
    pos += @sizeOf(u32);
    if (pos != header_len) return error.InvalidArtifactHeader;

    return .{
        .version = version,
        .kind = kind,
        .flags = flags,
        .source_hash = source_hash,
        .payload_len = payload_len,
    };
}

pub fn sourceHash(data: []const u8) !?u64 {
    const header = try decodeHeader(data);
    if (!header.flags.has_source_hash) return null;
    return header.source_hash;
}

test "ordered artifact inventory vector origin is explicit and preserves payloads" {
    const alloc = std.testing.allocator;
    const vector = [_]f32{ 0.25, -0.5 };
    const indices = [_]u32{ 3, 19 };
    const dense = try encodeAuthoredDenseEmbeddingAlloc(alloc, &vector);
    defer alloc.free(dense);
    const sparse = try encodeAuthoredSparseEmbeddingAlloc(alloc, &indices, &vector);
    defer alloc.free(sparse);
    const generated = try encodeDenseEmbeddingAlloc(alloc, 42, &vector);
    defer alloc.free(generated);
    const unhashed = try encodeDenseEmbeddingAlloc(alloc, null, &vector);
    defer alloc.free(unhashed);
    const sparse_unhashed = try encodeSparseEmbeddingAlloc(alloc, null, &indices, &vector);
    defer alloc.free(sparse_unhashed);
    try std.testing.expect((try decodeHeader(dense)).flags.authored);
    try std.testing.expect((try decodeHeader(sparse)).flags.authored);
    try std.testing.expect(!(try decodeHeader(generated)).flags.authored);
    try std.testing.expect(!(try decodeHeader(unhashed)).flags.authored);
    try std.testing.expect(!(try decodeHeader(sparse_unhashed)).flags.authored);
    try std.testing.expectEqual(@as(?u64, null), try sourceHash(dense));
    try std.testing.expectEqual(@as(?u64, 42), try sourceHash(generated));
    try std.testing.expectEqualSlices(u8, dense[header_len..], unhashed[header_len..]);
    try std.testing.expectEqualSlices(u8, sparse[header_len..], sparse_unhashed[header_len..]);
    const decoded = try decodeDenseEmbeddingAlloc(alloc, dense);
    defer alloc.free(decoded);
    try std.testing.expectEqualSlices(f32, &vector, decoded);
    var decoded_sparse = try decodeSparseEmbeddingAlloc(alloc, sparse);
    defer decoded_sparse.deinit(alloc);
    try std.testing.expectEqualSlices(u32, &indices, decoded_sparse.indices);
    try std.testing.expectEqualSlices(f32, &vector, decoded_sparse.values);
}

test "ordered artifact inventory rejects contradictory authored vector envelopes" {
    const alloc = std.testing.allocator;
    const raw = try encodeAuthoredDenseEmbeddingAlloc(alloc, &.{1});
    defer alloc.free(raw);
    const flags_offset = magic.len + @sizeOf(u16) + @sizeOf(u8);
    const valid_flags = raw[flags_offset];
    for ([_]u8{ 1, 2, 4 }) |contradiction| {
        raw[flags_offset] = valid_flags | contradiction;
        try std.testing.expectError(error.InvalidArtifactHeader, decodeHeader(raw));
    }
    raw[flags_offset] = valid_flags;
    raw[flags_offset + 1] = 1;
    try std.testing.expectError(error.InvalidArtifactHeader, decodeHeader(raw));
    raw[flags_offset + 1] = 0;
    raw[flags_offset - 1] = @backingInt(Kind.asset);
    try std.testing.expectError(error.InvalidArtifactHeader, decodeHeader(raw));
}

fn writeHeader(dst: []u8, header: Header) void {
    std.debug.assert(dst.len == header_len);
    @memcpy(dst[0..magic.len], &magic);
    var pos: usize = magic.len;
    std.mem.writeInt(u16, dst[pos..][0..2], header.version, .little);
    pos += @sizeOf(u16);
    dst[pos] = @backingInt(header.kind);
    pos += @sizeOf(u8);
    dst[pos] = @bitCast(header.flags);
    pos += @sizeOf(u8);
    std.mem.writeInt(u64, dst[pos..][0..8], header.source_hash, .little);
    pos += @sizeOf(u64);
    std.mem.writeInt(u32, dst[pos..][0..4], header.payload_len, .little);
}

test "artifact codec encodes dense embedding with version and source hash" {
    const alloc = std.testing.allocator;
    const hash = hashSource("hello world");
    const encoded = try encodeDenseEmbeddingAlloc(alloc, hash, &.{ 1.25, -2.5, 3.0 });
    defer alloc.free(encoded);

    const header = try decodeHeader(encoded);
    try std.testing.expectEqual(codec_version, header.version);
    try std.testing.expectEqual(Kind.dense_embedding, header.kind);
    try std.testing.expect(header.flags.has_source_hash);
    try std.testing.expectEqual(hash, header.source_hash);
    try std.testing.expectEqual(@as(?u64, hash), try sourceHash(encoded));

    const decoded = try decodeDenseEmbeddingAlloc(alloc, encoded);
    defer alloc.free(decoded);
    try std.testing.expectEqual(@as(usize, 3), decoded.len);
    try std.testing.expectEqual(@as(f32, 1.25), decoded[0]);
    try std.testing.expectEqual(@as(f32, -2.5), decoded[1]);
    try std.testing.expectEqual(@as(f32, 3.0), decoded[2]);

    if (try denseEmbeddingVectorView(encoded)) |view| {
        try std.testing.expectEqualSlices(f32, &.{ 1.25, -2.5, 3.0 }, view);
    } else {
        try std.testing.expect(native_endian != .little);
    }
}

test "embedding source hash binds semantic producer identity" {
    try std.testing.expectEqual(hashSource("same text"), hashEmbeddingSource("same text", ""));
    try std.testing.expectEqual(
        hashEmbeddingSource("same text", "{\"model\":\"embed-v1\"}"),
        hashEmbeddingSource("same text", "{\"model\":\"embed-v1\"}"),
    );
    try std.testing.expect(
        hashEmbeddingSource("same text", "{\"model\":\"embed-v1\"}") !=
            hashEmbeddingSource("same text", "{\"model\":\"embed-v2\"}"),
    );
    try std.testing.expect(hashEmbeddingSource("ab", "c") != hashEmbeddingSource("a", "bc"));
}

test "artifact codec falls back to scratch for unaligned dense embedding view" {
    const alloc = std.testing.allocator;
    const encoded = try encodeDenseEmbeddingAlloc(alloc, null, &.{ 4.0, 5.0, 6.0 });
    defer alloc.free(encoded);

    const unaligned_storage = try alloc.alloc(u8, encoded.len + 1);
    defer alloc.free(unaligned_storage);
    @memcpy(unaligned_storage[1..], encoded);
    const unaligned = unaligned_storage[1..];

    if (native_endian == .little and (@intFromPtr((unaligned[header_len + @sizeOf(u32) ..]).ptr) % @alignOf(f32)) != 0) {
        try std.testing.expectEqual(@as(?[]const f32, null), try denseEmbeddingVectorView(unaligned));
    }

    var scratch: [3]f32 = undefined;
    const decoded = try decodeDenseEmbeddingViewOrInto(unaligned, &scratch);
    try std.testing.expectEqualSlices(f32, &.{ 4.0, 5.0, 6.0 }, decoded);
    try std.testing.expectEqual(decoded.ptr, scratch[0..].ptr);
}

test "artifact codec rejects non-artifact bytes" {
    try std.testing.expectError(error.InvalidArtifactHeader, decodeHeader("short"));
    try std.testing.expectError(error.InvalidArtifactMagic, decodeHeader("notmagic-not-an-artifact"));
}

test "artifact codec encodes sparse embedding with version and source hash" {
    const alloc = std.testing.allocator;
    const hash = hashSource("sparse source");
    const encoded = try encodeSparseEmbeddingAlloc(alloc, hash, &.{ 3, 9 }, &.{ 0.25, 1.5 });
    defer alloc.free(encoded);

    const header = try decodeHeader(encoded);
    try std.testing.expectEqual(codec_version, header.version);
    try std.testing.expectEqual(Kind.sparse_embedding, header.kind);
    try std.testing.expect(header.flags.has_source_hash);
    try std.testing.expectEqual(hash, header.source_hash);
    try std.testing.expectEqual(@as(?u64, hash), try sourceHash(encoded));
    try std.testing.expectEqual(@as(u32, 2), std.mem.readInt(u32, encoded[header_len..][0..4], .little));
    try std.testing.expectEqual(@as(u32, 3), std.mem.readInt(u32, encoded[header_len + 4 ..][0..4], .little));
    try std.testing.expectEqual(@as(u32, 9), std.mem.readInt(u32, encoded[header_len + 8 ..][0..4], .little));
    try std.testing.expectEqual(@as(u32, @bitCast(@as(f32, 0.25))), std.mem.readInt(u32, encoded[header_len + 12 ..][0..4], .little));
    try std.testing.expectEqual(@as(u32, @bitCast(@as(f32, 1.5))), std.mem.readInt(u32, encoded[header_len + 16 ..][0..4], .little));

    var decoded = try decodeSparseEmbeddingAlloc(alloc, encoded);
    defer decoded.deinit(alloc);
    try std.testing.expectEqualSlices(u32, &.{ 3, 9 }, decoded.indices);
    try std.testing.expectEqual(@as(f32, 0.25), decoded.values[0]);
    try std.testing.expectEqual(@as(f32, 1.5), decoded.values[1]);

    if (try sparseEmbeddingVectorView(encoded)) |view| {
        try std.testing.expectEqualSlices(u32, &.{ 3, 9 }, view.indices);
        try std.testing.expectEqualSlices(f32, &.{ 0.25, 1.5 }, view.values);
    } else {
        try std.testing.expect(native_endian != .little);
    }
}

test "artifact codec sparse embedding view falls back when unaligned" {
    const alloc = std.testing.allocator;
    const encoded = try encodeSparseEmbeddingAlloc(alloc, null, &.{ 1, 2, 3 }, &.{ 0.5, 0.25, 0.125 });
    defer alloc.free(encoded);

    const unaligned_storage = try alloc.alloc(u8, encoded.len + 1);
    defer alloc.free(unaligned_storage);
    @memcpy(unaligned_storage[1..], encoded);
    const unaligned = unaligned_storage[1..];

    if (native_endian == .little and (@intFromPtr((unaligned[header_len + @sizeOf(u32) ..]).ptr) % @alignOf(u32)) != 0) {
        try std.testing.expectEqual(@as(?SparseEmbeddingView, null), try sparseEmbeddingVectorView(unaligned));
    }

    var decoded = try decodeSparseEmbeddingAlloc(alloc, unaligned);
    defer decoded.deinit(alloc);
    try std.testing.expectEqualSlices(u32, &.{ 1, 2, 3 }, decoded.indices);
    try std.testing.expectEqualSlices(f32, &.{ 0.5, 0.25, 0.125 }, decoded.values);
}

test "artifact codec encodes graph edge with version and source hash" {
    const alloc = std.testing.allocator;
    const hash = hashSource("graph source");
    const encoded = try encodeGraphEdgeAlloc(alloc, hash, 42, 1.5, 10, 20, "{\"k\":1}");
    defer alloc.free(encoded);

    const header = try decodeHeader(encoded);
    try std.testing.expectEqual(graph_edge_codec_version, header.version);
    try std.testing.expectEqual(Kind.graph_edge, header.kind);
    try std.testing.expect(header.flags.has_source_hash);
    try std.testing.expectEqual(hash, header.source_hash);

    var decoded = try decodeGraphEdgeAlloc(alloc, encoded);
    defer decoded.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 42), decoded.generation);
    try std.testing.expectEqual(@as(f64, 1.5), decoded.weight);
    try std.testing.expectEqual(@as(u64, 10), decoded.created_at);
    try std.testing.expectEqual(@as(u64, 20), decoded.updated_at);
    try std.testing.expectEqualStrings("{\"k\":1}", decoded.metadata_json);
}

test "graph edge ttl creation survives portable generation binding" {
    const alloc = std.testing.allocator;
    const portable = try encodePortableUnboundGraphEdgeWithTtlAlloc(alloc, 1.5, 10, 20, 123_456_789, "{}");
    defer alloc.free(portable);
    try std.testing.expectEqual(graph_edge_ttl_codec_version, (try decodeHeader(portable)).version);
    const bound = try bindGraphEdgeGenerationAlloc(alloc, portable, 42);
    defer alloc.free(bound);
    var decoded = try decodeGraphEdgeAlloc(alloc, bound);
    defer decoded.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 42), decoded.generation);
    try std.testing.expectEqual(@as(u64, 123_456_789), decoded.ttl_created_ns);
}

test "artifact codec rejects weights outside the durable domain" {
    const alloc = std.testing.allocator;
    for ([_]f64{ -0.1, std.math.nan(f64), std.math.inf(f64), -std.math.inf(f64) }) |weight| {
        try std.testing.expectError(
            error.InvalidGraphEdges,
            encodeGraphEdgeAlloc(alloc, null, 42, weight, 0, 0, "{}"),
        );
    }
}

test "artifact codec binds portable graph edge generation exactly once" {
    const alloc = std.testing.allocator;
    const portable = try encodePortableUnboundGraphEdgeAlloc(alloc, 1.5, 10, 20, "{\"k\":1}");
    defer alloc.free(portable);

    const bound = try bindGraphEdgeGenerationAlloc(alloc, portable, 42);
    defer alloc.free(bound);
    try std.testing.expect(!isPortableUnboundGraphEdge(bound));

    var decoded = try decodeGraphEdgeAlloc(alloc, bound);
    defer decoded.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 42), decoded.generation);
    try std.testing.expectEqualStrings("{\"k\":1}", decoded.metadata_json);
    try std.testing.expectError(error.GraphGenerationAlreadyBound, bindGraphEdgeGenerationAlloc(alloc, bound, 43));
}

test "artifact codec generation binding preserves source identity" {
    const alloc = std.testing.allocator;
    const source_hash = hashSource("graph source");
    const portable = try encodePortableUnboundGraphEdgeAlloc(alloc, 1.5, 10, 20, "{}");
    defer alloc.free(portable);
    var header = try decodeHeader(portable);
    header.flags.has_source_hash = true;
    header.source_hash = source_hash;
    writeHeader(portable[0..header_len], header);

    const bound = try bindGraphEdgeGenerationAlloc(alloc, portable, 42);
    defer alloc.free(bound);
    const bound_header = try decodeHeader(bound);
    try std.testing.expect(bound_header.flags.has_source_hash);
    try std.testing.expectEqual(source_hash, bound_header.source_hash);
}

test "artifact codec authenticates graph edge incarnation" {
    const alloc = std.testing.allocator;
    const current = try encodeGraphEdgeAlloc(alloc, null, 42, 1, 0, 0, "{}");
    defer alloc.free(current);
    const stale = try encodeGraphEdgeAlloc(alloc, null, 41, 1, 0, 0, "{}");
    defer alloc.free(stale);

    const authenticated = (try authenticateGraphEdgeGenerationAlloc(alloc, current, 42)).?;
    defer alloc.free(authenticated);
    try std.testing.expectEqualSlices(u8, current, authenticated);
    try std.testing.expect((try authenticateGraphEdgeGenerationAlloc(alloc, stale, 42)) == null);
    try std.testing.expect((try authenticateGraphEdgeGenerationAlloc(alloc, "corrupt", 42)) == null);
}

test "artifact codec reads and fences generation-less v1 graph edges" {
    const alloc = std.testing.allocator;
    const legacy =
        "AFENRCH\x00" ++
        "\x01\x00\x05\x00" ++
        "\x00\x00\x00\x00\x00\x00\x00\x00" ++
        "\x23\x00\x00\x00" ++
        "\x00\x00\x00\x00\x00\x00\xf8\x3f" ++
        "\x0a\x00\x00\x00\x00\x00\x00\x00" ++
        "\x14\x00\x00\x00\x00\x00\x00\x00" ++
        "\x07\x00\x00\x00{\"k\":1}";

    var decoded = try decodeGraphEdgeAlloc(alloc, legacy);
    defer decoded.deinit(alloc);
    try std.testing.expect(needsGraphGenerationBinding(legacy));
    try std.testing.expectEqual(@as(u64, 0), decoded.generation);
    try std.testing.expectEqual(@as(f64, 1.5), decoded.weight);
    try std.testing.expectEqualStrings("{\"k\":1}", decoded.metadata_json);

    const bound = try bindGraphEdgeGenerationAlloc(alloc, legacy, 42);
    defer alloc.free(bound);
    try std.testing.expect(!needsGraphGenerationBinding(bound));
    var rebound = try decodeGraphEdgeAlloc(alloc, bound);
    defer rebound.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 42), rebound.generation);
}

test "elided dense embeddings keep the header and refuse vector reads" {
    const alloc = std.testing.allocator;
    const full = try encodeDenseEmbeddingAlloc(alloc, 0xfeed, &.{ 1, 2, 3 });
    defer alloc.free(full);
    try std.testing.expectEqual(@as(?ElidedDenseEmbedding, null), try elidedDenseEmbedding(full));
    const stub = try encodeElidedDenseEmbeddingAlloc(alloc, try decodeHeader(full), 3, 0xabcdef);
    defer alloc.free(stub);
    try std.testing.expect(stub.len < full.len);
    const header = try decodeHeader(stub);
    try std.testing.expect(header.flags.has_source_hash);
    try std.testing.expect(header.flags.vector_elided);
    try std.testing.expectEqual(@as(u64, 0xfeed), header.source_hash);
    try std.testing.expectEqual(ElidedDenseEmbedding{ .dims = 3, .vector_digest = 0xabcdef }, (try elidedDenseEmbedding(stub)).?);
    try std.testing.expectError(error.VectorElided, decodeDenseEmbeddingAlloc(alloc, stub));
    try std.testing.expectEqual(@as(u32, 3), try decodeDenseEmbeddingDims(stub));
    var out: [3]f32 = undefined;
    try std.testing.expectError(error.VectorElided, decodeDenseEmbeddingViewOrInto(stub, &out));
}

test "seeded dense embeddings keep their input identity and origin" {
    const alloc = std.testing.allocator;
    const vector = [_]f32{ 0.5, -1 };
    const seeded = try encodeSeededDenseEmbeddingAlloc(alloc, 99, &vector);
    defer alloc.free(seeded);
    const header = try decodeHeader(seeded);
    try std.testing.expect(header.flags.seeded);
    try std.testing.expect(!header.flags.authored and !header.flags.text_input);
    try std.testing.expectEqual(@as(?u64, 99), try sourceHash(seeded));
    const decoded = try decodeDenseEmbeddingAlloc(alloc, seeded);
    defer alloc.free(decoded);
    try std.testing.expectEqualSlices(f32, &vector, decoded);
    const generated = try encodeDenseEmbeddingAlloc(alloc, 99, &vector);
    defer alloc.free(generated);
    try std.testing.expect(!(try decodeHeader(generated)).flags.seeded);
}

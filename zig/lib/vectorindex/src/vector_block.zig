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

//! Immutable, mmap-friendly vector projection blocks.
//!
//! Blocks are table-level projections keyed by the authoritative embedding
//! artifact key, rather than by an index-local vector id. A block may retain
//! multiple source revisions for a key so a query holding an older HBC
//! generation lease cannot accidentally rerank with a newer vector. Primary
//! document/artifact storage remains authoritative; a missing revision is a
//! signal to fall back to that store.

const std = @import("std");
const Crc32 = @import("antfly_hash").Crc32;
const builtin = @import("builtin");
const Allocator = std.mem.Allocator;
const checked_region = @import("checked_region.zig");
const mapped_read = @import("mapped_checksum_read.zig");

const magic: [8]u8 = .{ 'A', 'F', 'V', 'B', 'L', 'K', 0, 0 };
const version: u16 = 4;
const header_size: usize = 40;
const index_entry_size: usize = 88;
const footer_size: usize = 60;
const tombstone_flag: u32 = 1;

pub const Encoding = enum(u16) {
    float32 = 0,
    float16 = 1,
    /// Immutable source-payload SHA-256 identity; dimensions describe its target.
    artifact_reference = 2,

    pub fn componentBytes(self: Encoding) usize {
        return switch (self) {
            .artifact_reference => 0, // Not a component encoding; use encodedVectorBytesLen.
            .float32 => @sizeOf(f32),
            .float16 => @sizeOf(f16),
        };
    }

    fn alignment(self: Encoding) usize {
        return switch (self) {
            .artifact_reference => 1,
            .float32 => @alignOf(f32),
            .float16 => @alignOf(f16),
        };
    }
};

pub fn encodedVectorBytesLen(encoding: Encoding, dims: usize) !usize {
    if (dims == 0) return error.InvalidVectorDimensions;
    if (encoding == .artifact_reference) return 32;
    return std.math.mul(usize, dims, encoding.componentBytes()) catch error.VectorBlockTooLarge;
}

const residual_code_bits: usize = 13;
const residual_escape_code: u16 = (1 << residual_code_bits) - 1;
const residual_inline_max: u16 = residual_escape_code - 1;

fn residualPackedBytesLen(dims: usize) !usize {
    const bits = std.math.mul(usize, dims, residual_code_bits) catch return error.VectorBlockTooLarge;
    const rounded = std.math.add(usize, bits, 7) catch return error.VectorBlockTooLarge;
    return rounded / 8;
}

/// Maximum scratch space required by `encodeExactResidualInto`. Ordinary
/// normalized embeddings use only 13 bits/component plus the count word; the
/// remaining space is reserved for uncommon values whose IEEE-754 bit delta
/// cannot be represented inline.
pub fn exactResidualMaxBytes(dims: usize) !usize {
    const packed_bytes = try residualPackedBytesLen(dims);
    const exceptions = std.math.mul(usize, dims, 8) catch return error.VectorBlockTooLarge;
    return std.math.add(usize, std.math.add(usize, packed_bytes, 4) catch return error.VectorBlockTooLarge, exceptions) catch
        return error.VectorBlockTooLarge;
}

fn writeResidualCode(packed_bytes: []u8, index: usize, code: u16) void {
    const bit_offset = index * residual_code_bits;
    const byte_offset = bit_offset / 8;
    const shift: u5 = @intCast(bit_offset & 7);
    const wide: u32 = @as(u32, code) << shift;
    packed_bytes[byte_offset] |= @truncate(wide);
    if (byte_offset + 1 < packed_bytes.len) packed_bytes[byte_offset + 1] |= @truncate(wide >> 8);
    if (byte_offset + 2 < packed_bytes.len) packed_bytes[byte_offset + 2] |= @truncate(wide >> 16);
}

fn readResidualCode(packed_bytes: []const u8, index: usize) u16 {
    const bit_offset = index * residual_code_bits;
    const byte_offset = bit_offset / 8;
    const shift: u5 = @intCast(bit_offset & 7);
    var wide: u32 = packed_bytes[byte_offset];
    if (byte_offset + 1 < packed_bytes.len) wide |= @as(u32, packed_bytes[byte_offset + 1]) << 8;
    if (byte_offset + 2 < packed_bytes.len) wide |= @as(u32, packed_bytes[byte_offset + 2]) << 16;
    return @truncate((wide >> shift) & residual_escape_code);
}

fn zigZagEncode(value: i64) u64 {
    return if (value >= 0)
        @as(u64, @intCast(value)) * 2
    else
        @as(u64, @intCast(-value)) * 2 - 1;
}

fn zigZagDecode(value: u16) i64 {
    return if ((value & 1) == 0)
        @intCast(value / 2)
    else
        -@as(i64, @intCast(value / 2)) - 1;
}

fn decodedComponentBits(encoded: []const u8, index: usize, scale: f32) u32 {
    const offset = index * @sizeOf(f16);
    const component: f16 = @bitCast(std.mem.readInt(u16, encoded[offset..][0..2], .little));
    const decoded: f32 = @as(f32, @floatCast(component)) * scale;
    return @bitCast(decoded);
}

/// Encodes the exact difference between a float16 projection and its original
/// float32 vector. Decoding reconstructs every source IEEE-754 bit exactly.
pub fn encodeExactResidualInto(
    source: []const f32,
    encoded: []const u8,
    scale: f32,
    out: []u8,
) !usize {
    try validateEncodedVector(.float16, source.len, encoded, scale);
    const packed_len = try residualPackedBytesLen(source.len);
    const minimum = std.math.add(usize, packed_len, 4) catch return error.VectorBlockTooLarge;
    if (out.len < minimum) return error.BufferTooSmall;
    @memset(out[0..packed_len], 0);
    var exception_count: usize = 0;
    var exception_offset = minimum;
    for (source, 0..) |value, i| {
        if (!std.math.isFinite(value)) return error.InvalidVectorComponent;
        const source_bits: u32 = @bitCast(value);
        const decoded_bits = decodedComponentBits(encoded, i, scale);
        const delta = @as(i64, source_bits) - @as(i64, decoded_bits);
        const code = zigZagEncode(delta);
        if (code <= residual_inline_max) {
            writeResidualCode(out[0..packed_len], i, @intCast(code));
        } else {
            writeResidualCode(out[0..packed_len], i, residual_escape_code);
            if (out.len - exception_offset < 8) return error.BufferTooSmall;
            writeU32(out[exception_offset..][0..4], @intCast(i));
            writeU32(out[exception_offset + 4 ..][0..4], source_bits);
            exception_offset += 8;
            exception_count += 1;
        }
    }
    writeU32(out[packed_len..][0..4], std.math.cast(u32, exception_count) orelse return error.VectorBlockTooLarge);
    return exception_offset;
}

fn validateExactResidual(encoded: []const u8, dims: usize, scale: f32, residual: []const u8) !void {
    const packed_len = try residualPackedBytesLen(dims);
    if (residual.len < packed_len + 4) return error.InvalidExactVectorResidual;
    const exception_count = readU32(residual[packed_len..][0..4]);
    const expected = std.math.add(usize, packed_len + 4, std.math.mul(usize, exception_count, 8) catch
        return error.InvalidExactVectorResidual) catch return error.InvalidExactVectorResidual;
    if (residual.len != expected) return error.InvalidExactVectorResidual;
    var exception_index: usize = 0;
    for (0..dims) |i| {
        const code = readResidualCode(residual[0..packed_len], i);
        var source_bits: u32 = undefined;
        if (code == residual_escape_code) {
            if (exception_index >= exception_count) return error.InvalidExactVectorResidual;
            const offset = packed_len + 4 + exception_index * 8;
            if (readU32(residual[offset..][0..4]) != i) return error.InvalidExactVectorResidual;
            source_bits = readU32(residual[offset + 4 ..][0..4]);
            exception_index += 1;
        } else {
            const source_bits_signed = @as(i64, decodedComponentBits(encoded, i, scale)) + zigZagDecode(code);
            if (source_bits_signed < 0 or source_bits_signed > std.math.maxInt(u32)) return error.InvalidExactVectorResidual;
            source_bits = @intCast(source_bits_signed);
        }
        const value: f32 = @bitCast(source_bits);
        if (!std.math.isFinite(value)) return error.InvalidExactVectorResidual;
    }
    if (exception_index != exception_count) return error.InvalidExactVectorResidual;
}

pub fn decodeExactResidualInto(
    encoded: []const u8,
    dims: usize,
    scale: f32,
    residual: []const u8,
    out: []f32,
) ![]const f32 {
    if (out.len < dims) return error.BufferTooSmall;
    if (encoded.len != try encodedVectorBytesLen(.float16, dims)) return error.InvalidEncodedVectorLength;
    if (!std.math.isFinite(scale) or scale <= 0) return error.InvalidVectorScale;
    const packed_len = try residualPackedBytesLen(dims);
    if (residual.len < packed_len + 4) return error.InvalidExactVectorResidual;
    const exception_count = readU32(residual[packed_len..][0..4]);
    const expected = std.math.add(usize, packed_len + 4, std.math.mul(usize, exception_count, 8) catch
        return error.InvalidExactVectorResidual) catch return error.InvalidExactVectorResidual;
    if (residual.len != expected) return error.InvalidExactVectorResidual;
    var exception_index: usize = 0;
    for (out[0..dims], 0..) |*value, i| {
        const code = readResidualCode(residual[0..packed_len], i);
        const source_bits: u32 = if (code == residual_escape_code) blk: {
            if (exception_index >= exception_count) return error.InvalidExactVectorResidual;
            const offset = packed_len + 4 + exception_index * 8;
            if (readU32(residual[offset..][0..4]) != i) return error.InvalidExactVectorResidual;
            exception_index += 1;
            break :blk readU32(residual[offset + 4 ..][0..4]);
        } else blk: {
            const source_bits_signed = @as(i64, decodedComponentBits(encoded, i, scale)) + zigZagDecode(code);
            if (source_bits_signed < 0 or source_bits_signed > std.math.maxInt(u32)) return error.InvalidExactVectorResidual;
            break :blk @intCast(source_bits_signed);
        };
        value.* = @bitCast(source_bits);
        if (!std.math.isFinite(value.*)) return error.InvalidExactVectorResidual;
    }
    if (exception_index != exception_count) return error.InvalidExactVectorResidual;
    return out[0..dims];
}

/// Encodes one exact-vector payload in the same representation stored by a
/// block. The returned scale must be persisted beside `out`; float16 blocks
/// use it to retain vectors whose components exceed the native f16 range.
pub const QuantizationStats = struct {
    /// Conservative upper bound on ||source_f32 - decoded_projection||₂.
    error_norm: f32,
    /// Conservative lower bound on ||decoded_projection||₂.
    decoded_norm_lower_bound: f32,
};

pub const EncodedVectorStats = struct {
    scale: f32,
    quantization: QuantizationStats,
};

fn upperRoundedNorm(sum_squared: f64) f32 {
    const value: f32 = @floatCast(@sqrt(sum_squared));
    return value + 8.0 * std.math.floatEps(f32) * (value + 1.0);
}

fn lowerRoundedNorm(sum_squared: f64) f32 {
    const value: f32 = @floatCast(@sqrt(sum_squared));
    return @max(0, value - 8.0 * std.math.floatEps(f32) * (value + 1.0));
}

fn upperRoundedNormF32(sum_squared: f32, dims: usize) f32 {
    const value = @sqrt(sum_squared);
    // Each component contributes one rounded multiply and one rounded add.
    // Inflate beyond the standard positive-sum gamma bound, then take the
    // square root. Supported vector dimensions keep this well below 1.
    const relative_slop = @min(0.25, 16.0 * std.math.floatEps(f32) * @as(f32, @floatFromInt(dims)));
    return value * (1.0 + relative_slop);
}

fn lowerRoundedNormF32(sum_squared: f32, dims: usize) f32 {
    const value = @sqrt(sum_squared);
    const relative_slop = @min(0.25, 16.0 * std.math.floatEps(f32) * @as(f32, @floatFromInt(dims)));
    return value * (1.0 - relative_slop);
}

fn sourceNormSquaredF32(values: []const f32) f32 {
    const Simd = @Vector(8, f32);
    var sum0: Simd = @splat(0);
    var sum1: Simd = @splat(0);
    var sum2: Simd = @splat(0);
    var sum3: Simd = @splat(0);
    var i: usize = 0;
    while (i + 32 <= values.len) : (i += 32) {
        const v0: Simd = values[i..][0..8].*;
        const v1: Simd = values[i + 8 ..][0..8].*;
        const v2: Simd = values[i + 16 ..][0..8].*;
        const v3: Simd = values[i + 24 ..][0..8].*;
        sum0 += v0 * v0;
        sum1 += v1 * v1;
        sum2 += v2 * v2;
        sum3 += v3 * v3;
    }
    var sum = @reduce(.Add, sum0 + sum1 + sum2 + sum3);
    while (i < values.len) : (i += 1) sum += values[i] * values[i];
    return sum;
}

pub fn encodedQuantizationStats(
    encoding: Encoding,
    bytes: []const u8,
    dims: usize,
    scale: f32,
) !QuantizationStats {
    try validateEncodedVector(encoding, dims, bytes, scale);
    if (encoding == .artifact_reference) return .{ .error_norm = 0, .decoded_norm_lower_bound = 0 };
    var error_norm_squared: f64 = 0;
    var decoded_norm_squared: f64 = 0;
    var pos: usize = 0;
    for (0..dims) |_| switch (encoding) {
        .artifact_reference => return error.UnresolvedVectorReference,
        .float32 => {
            const decoded: f32 = @bitCast(std.mem.readInt(u32, bytes[pos..][0..4], .little));
            decoded_norm_squared += @as(f64, decoded) * decoded;
            pos += 4;
        },
        .float16 => {
            const component_f16: f16 = @bitCast(std.mem.readInt(u16, bytes[pos..][0..2], .little));
            const component: f32 = @floatCast(component_f16);
            const decoded = component * scale;
            // A full f16 ULP also covers the f32 divide/multiply round trips
            // used by the encoder. This path is used for pre-encoded
            // encoded input whose original f32 values are unavailable.
            const component_error = scale *
                (@abs(component) * (1.0 / 1024.0) + 1.0 / 8_388_608.0);
            error_norm_squared += @as(f64, component_error) * component_error;
            decoded_norm_squared += @as(f64, decoded) * decoded;
            pos += 2;
        },
    };
    return .{
        .error_norm = upperRoundedNorm(error_norm_squared),
        .decoded_norm_lower_bound = lowerRoundedNorm(decoded_norm_squared),
    };
}

pub fn encodeVectorIntoWithStats(encoding: Encoding, vector: []const f32, out: []u8) !EncodedVectorStats {
    const expected = try encodedVectorBytesLen(encoding, vector.len);
    if (out.len != expected) return error.InvalidEncodedVectorLength;

    var scale: f32 = 1;
    if (encoding == .float16) {
        var max_abs: f32 = 0;
        // Validate while computing the scale so float16 encoding needs only
        // two source traversals (scale and conversion), not three.
        for (vector) |value| {
            if (!std.math.isFinite(value)) return error.InvalidVectorComponent;
            max_abs = @max(max_abs, @abs(value));
        }
        // Leave conversion headroom below the largest finite f16 so f32
        // division rounding cannot turn the extremum into inf.
        if (max_abs > 65_000.0) scale = max_abs / 65_000.0;
    }
    var pos: usize = 0;
    for (vector) |value| switch (encoding) {
        .artifact_reference => return error.UnresolvedVectorReference,
        .float32 => {
            // float32 needs only this single validation/encoding traversal.
            if (!std.math.isFinite(value)) return error.InvalidVectorComponent;
            std.mem.writeInt(u32, out[pos..][0..4], @bitCast(value), .little);
            pos += 4;
        },
        .float16 => {
            const encoded: f16 = @floatCast(value / scale);
            std.mem.writeInt(u16, out[pos..][0..2], @bitCast(encoded), .little);
            pos += 2;
        },
    };
    const source_norm_squared = sourceNormSquaredF32(vector);
    const quantization: QuantizationStats = switch (encoding) {
        .artifact_reference => return error.UnresolvedVectorReference,
        .float32 => QuantizationStats{
            .error_norm = 0,
            .decoded_norm_lower_bound = if (std.math.isFinite(source_norm_squared))
                lowerRoundedNormF32(source_norm_squared, vector.len)
            else
                std.math.floatMax(f32),
        },
        .float16 => blk: {
            // Round-to-nearest f16 error is bounded from the source norm
            // without revisiting the encoded payload. The 1/1023 factor is
            // the conservative solution of e <= decoded/1024 + subnormal
            // allowance with decoded <= source + e.
            if (!std.math.isFinite(source_norm_squared))
                break :blk try encodedQuantizationStats(encoding, out, vector.len, scale);
            const source_norm_upper = upperRoundedNormF32(source_norm_squared, vector.len);
            const source_norm_lower = lowerRoundedNormF32(source_norm_squared, vector.len);
            const subnormal_error = @sqrt(@as(f32, @floatFromInt(vector.len))) * scale *
                (1024.0 / 1023.0) * (1.0 / 8_388_608.0);
            const error_norm = source_norm_upper / 1023.0 + subnormal_error;
            break :blk .{
                .error_norm = error_norm,
                .decoded_norm_lower_bound = @max(0, source_norm_lower - error_norm),
            };
        },
    };
    return .{
        .scale = scale,
        .quantization = quantization,
    };
}

pub fn encodeVectorInto(encoding: Encoding, vector: []const f32, out: []u8) !f32 {
    return (try encodeVectorIntoWithStats(encoding, vector, out)).scale;
}

fn validateEncodedVector(encoding: Encoding, dims: usize, bytes: []const u8, scale: f32) !void {
    if (bytes.len != try encodedVectorBytesLen(encoding, dims)) return error.InvalidEncodedVectorLength;
    if (!std.math.isFinite(scale) or scale <= 0) return error.InvalidVectorScale;
    if (encoding == .artifact_reference) return;
    var pos: usize = 0;
    for (0..dims) |_| switch (encoding) {
        .artifact_reference => return error.UnresolvedVectorReference,
        .float32 => {
            const value: f32 = @bitCast(std.mem.readInt(u32, bytes[pos..][0..4], .little));
            if (!std.math.isFinite(value)) return error.InvalidVectorComponent;
            pos += 4;
        },
        .float16 => {
            const value: f16 = @bitCast(std.mem.readInt(u16, bytes[pos..][0..2], .little));
            if (!std.math.isFinite(value)) return error.InvalidVectorComponent;
            pos += 2;
        },
    };
}

fn validateQuantizationStats(encoding: Encoding, stats: QuantizationStats) !void {
    if (!std.math.isFinite(stats.error_norm) or stats.error_norm < 0 or
        !std.math.isFinite(stats.decoded_norm_lower_bound) or stats.decoded_norm_lower_bound < 0)
        return error.InvalidVectorQuantizationStats;
    if (encoding == .float32 and stats.error_norm != 0)
        return error.InvalidVectorQuantizationStats;
}

pub fn keyHash(key: []const u8) u64 {
    return std.hash.XxHash64.hash(0, key);
}

pub fn shardForKey(key: []const u8, shard_count: u32) !u32 {
    if (!validShardCount(shard_count)) return error.InvalidVectorBlockShardCount;
    return @intCast(keyHash(key) & (@as(u64, shard_count) - 1));
}

/// Query-independent sparse random-hyperplane signature. This is a bounded
/// semantic co-access proxy, not training on benchmark queries or changing
/// ANN routing. Physical clustering across hash shards is a separate design.
fn projectionLocalityKey(encoding: Encoding, bytes: []const u8, dims: u32) u16 {
    var code: u16 = 0;
    for (0..16) |bit| {
        var projected: f64 = 0;
        for (0..8) |tap| {
            const axis = (bit * 131 + tap * 37 + 17) % @as(usize, dims);
            const value: f32 = if (encoding == .float16)
                @floatCast(@as(f16, @bitCast(readU16(bytes[axis * 2 ..][0..2]))))
            else
                @bitCast(readU32(bytes[axis * 4 ..][0..4]));
            projected += @as(f64, value) * (if (((bit * 13 + tap * 7) % 5) < 2) @as(f64, -1) else 1);
        }
        if (projected >= 0) code |= @as(u16, 1) << @intCast(bit);
    }
    return code;
}

pub const Writer = struct {
    /// Experimental physical layout only. Logical index order and identity
    /// stay unchanged; no vector payload or residual is duplicated on disk.
    cluster_projections: bool = false,
    alloc: Allocator,
    // Keep keys and vector payloads in separate physical regions. Reader
    // admission validates every key to prove hash-shard membership and total
    // ordering before binary search is allowed. Interleaving each key with a
    // multi-KiB vector made that compact validation fault nearly the entire
    // mmap into RSS. New blocks retain keys in `data` and stage vectors here;
    // build() fixes their relative offsets after publishing the aligned vector
    // arena. Readers locate each region through the index offsets.
    vector_data: std.ArrayListUnmanaged(u8) = .empty,
    residual_data: std.ArrayListUnmanaged(u8) = .empty,
    data: std.ArrayListUnmanaged(u8) = .empty,
    index: std.ArrayListUnmanaged(u8) = .empty,
    generation: u64,
    shard_id: u32,
    shard_count: u32,
    covered_source_sequence: u64,
    encoding: Encoding,
    count: u64 = 0,
    previous: ?OrderingKey = null,
    finished: bool = false,

    const OrderingKey = struct {
        hash: u64,
        key: []const u8,
        source_sequence: u64,
        revision: u64,
    };

    const VectorPayload = union(enum) {
        decoded: []const f32,
        encoded: struct {
            bytes: []const u8,
            scale: f32,
            quantization: ?QuantizationStats = null,
            exact_residual: ?[]const u8 = null,
        },
    };

    pub fn init(
        alloc: Allocator,
        generation: u64,
        shard_id: u32,
        shard_count: u32,
        covered_source_sequence: u64,
    ) !Writer {
        return try initWithEncoding(alloc, generation, shard_id, shard_count, covered_source_sequence, .float32);
    }

    pub fn initWithEncoding(
        alloc: Allocator,
        generation: u64,
        shard_id: u32,
        shard_count: u32,
        covered_source_sequence: u64,
        encoding: Encoding,
    ) !Writer {
        if (!validShardCount(shard_count)) return error.InvalidVectorBlockShardCount;
        if (shard_id >= shard_count) return error.InvalidVectorBlockShard;
        var self: Writer = .{
            .alloc = alloc,
            .generation = generation,
            .shard_id = shard_id,
            .shard_count = shard_count,
            .covered_source_sequence = covered_source_sequence,
            .encoding = encoding,
        };
        errdefer self.deinit();
        try self.data.resize(alloc, header_size);
        @memcpy(self.data.items[0..magic.len], &magic);
        writeU16(self.data.items[8..10], version);
        writeU16(self.data.items[10..12], @backingInt(encoding));
        writeU64(self.data.items[12..20], generation);
        writeU32(self.data.items[20..24], shard_id);
        writeU32(self.data.items[24..28], shard_count);
        writeU64(self.data.items[28..36], covered_source_sequence);
        writeU32(self.data.items[36..40], Crc32.hash(self.data.items[0..36]));
        return self;
    }

    pub fn deinit(self: *Writer) void {
        self.vector_data.deinit(self.alloc);
        self.residual_data.deinit(self.alloc);
        self.data.deinit(self.alloc);
        self.index.deinit(self.alloc);
        self.* = undefined;
    }

    pub fn appendVector(
        self: *Writer,
        key: []const u8,
        source_sequence: u64,
        revision: u64,
        vector: []const f32,
    ) !void {
        if (vector.len == 0) return error.InvalidVectorDimensions;
        for (vector) |value| if (!std.math.isFinite(value)) return error.InvalidVectorComponent;
        const dims = std.math.cast(u32, vector.len) orelse return error.VectorBlockTooLarge;
        try self.append(key, source_sequence, revision, dims, .{ .decoded = vector }, false);
    }

    /// Appends bytes produced by `encodeVectorInto` without decoding and
    /// encoding them again. This is used by bounded bulk builders that spool
    /// the target representation directly.
    pub fn appendEncodedVector(
        self: *Writer,
        key: []const u8,
        source_sequence: u64,
        revision: u64,
        dims: u32,
        bytes: []const u8,
        scale: f32,
    ) !void {
        try validateEncodedVector(self.encoding, dims, bytes, scale);
        try self.append(key, source_sequence, revision, dims, .{ .encoded = .{
            .bytes = bytes,
            .scale = scale,
            .quantization = null,
            .exact_residual = null,
        } }, false);
    }

    pub fn appendEncodedVectorWithStats(
        self: *Writer,
        key: []const u8,
        source_sequence: u64,
        revision: u64,
        dims: u32,
        bytes: []const u8,
        scale: f32,
        quantization: QuantizationStats,
    ) !void {
        try validateEncodedVector(self.encoding, dims, bytes, scale);
        try validateQuantizationStats(self.encoding, quantization);
        try self.append(key, source_sequence, revision, dims, .{ .encoded = .{
            .bytes = bytes,
            .scale = scale,
            .quantization = quantization,
            .exact_residual = null,
        } }, false);
    }

    pub fn appendEncodedVectorWithStatsAndResidual(
        self: *Writer,
        key: []const u8,
        source_sequence: u64,
        revision: u64,
        dims: u32,
        bytes: []const u8,
        scale: f32,
        quantization: QuantizationStats,
        exact_residual: []const u8,
    ) !void {
        try validateEncodedVector(self.encoding, dims, bytes, scale);
        try validateQuantizationStats(self.encoding, quantization);
        if (self.encoding != .float16) return error.UnexpectedExactVectorResidual;
        try validateExactResidual(bytes, dims, scale, exact_residual);
        try self.append(key, source_sequence, revision, dims, .{ .encoded = .{
            .bytes = bytes,
            .scale = scale,
            .quantization = quantization,
            .exact_residual = exact_residual,
        } }, false);
    }

    pub fn appendTombstone(self: *Writer, key: []const u8, source_sequence: u64, revision: u64) !void {
        try self.append(key, source_sequence, revision, 0, .{ .encoded = .{
            .bytes = &.{},
            .scale = 0,
            .quantization = null,
            .exact_residual = null,
        } }, true);
    }

    fn append(
        self: *Writer,
        key: []const u8,
        source_sequence: u64,
        revision: u64,
        dims: u32,
        payload: VectorPayload,
        tombstone: bool,
    ) !void {
        if (self.finished) return error.VectorBlockWriterFinished;
        if (key.len == 0) return error.InvalidVectorBlockKey;
        if (source_sequence > self.covered_source_sequence) return error.VectorBlockSequenceBeyondCoverage;
        const key_len = std.math.cast(u32, key.len) orelse return error.VectorBlockTooLarge;
        const hash = keyHash(key);
        if ((hash & (@as(u64, self.shard_count) - 1)) != self.shard_id) return error.WrongVectorBlockShard;
        const ordering: OrderingKey = .{
            .hash = hash,
            .key = key,
            .source_sequence = source_sequence,
            .revision = revision,
        };
        if (self.previous) |previous| {
            if (compareOrdering(previous, ordering) != .lt) return error.OutOfOrderVectorBlockEntry;
        }

        const key_offset = self.data.items.len;
        try self.data.appendSlice(self.alloc, key);
        var vector_offset: usize = 0;
        var vector_checksum: u32 = 0;
        var vector_scale: f32 = 1;
        var residual_offset: usize = 0;
        var residual_len: usize = 0;
        var residual_checksum: u32 = 0;
        var quantization: QuantizationStats = .{
            .error_norm = 0,
            .decoded_norm_lower_bound = 0,
        };
        if (!tombstone) {
            const padding = std.mem.alignForward(usize, self.vector_data.items.len, self.encoding.alignment()) - self.vector_data.items.len;
            try self.vector_data.appendNTimes(self.alloc, 0, padding);
            // This is relative to the vector arena until build() knows its
            // aligned absolute offset.
            vector_offset = self.vector_data.items.len;
            const vector_bytes = try encodedVectorBytesLen(self.encoding, dims);
            const old_len = self.vector_data.items.len;
            try self.vector_data.resize(self.alloc, std.math.add(usize, old_len, vector_bytes) catch return error.VectorBlockTooLarge);
            const destination = self.vector_data.items[old_len..][0..vector_bytes];
            switch (payload) {
                .decoded => |vector| {
                    const encoded = try encodeVectorIntoWithStats(self.encoding, vector, destination);
                    vector_scale = encoded.scale;
                    quantization = encoded.quantization;
                    if (self.encoding == .float16) {
                        residual_offset = self.residual_data.items.len;
                        const max_len = try exactResidualMaxBytes(dims);
                        try self.residual_data.resize(self.alloc, std.math.add(usize, residual_offset, max_len) catch return error.VectorBlockTooLarge);
                        residual_len = try encodeExactResidualInto(
                            vector,
                            destination,
                            vector_scale,
                            self.residual_data.items[residual_offset..][0..max_len],
                        );
                        self.residual_data.shrinkRetainingCapacity(residual_offset + residual_len);
                        residual_checksum = Crc32.hash(self.residual_data.items[residual_offset..][0..residual_len]);
                    }
                },
                .encoded => |encoded| {
                    try validateEncodedVector(self.encoding, dims, encoded.bytes, encoded.scale);
                    @memcpy(destination, encoded.bytes);
                    vector_scale = encoded.scale;
                    quantization = encoded.quantization orelse try encodedQuantizationStats(
                        self.encoding,
                        encoded.bytes,
                        dims,
                        encoded.scale,
                    );
                    if (encoded.exact_residual) |residual| {
                        if (self.encoding != .float16) return error.UnexpectedExactVectorResidual;
                        try validateExactResidual(destination, dims, vector_scale, residual);
                        residual_offset = self.residual_data.items.len;
                        try self.residual_data.appendSlice(self.alloc, residual);
                        residual_len = residual.len;
                        residual_checksum = Crc32.hash(residual);
                    }
                },
            }
            vector_checksum = Crc32.hash(destination);
        }

        try appendU64(self.alloc, &self.index, hash);
        try appendU64(self.alloc, &self.index, @intCast(key_offset));
        try appendU32(self.alloc, &self.index, key_len);
        try appendU32(self.alloc, &self.index, Crc32.hash(key));
        try appendU64(self.alloc, &self.index, source_sequence);
        try appendU64(self.alloc, &self.index, revision);
        try appendU64(self.alloc, &self.index, @intCast(vector_offset));
        try appendU32(self.alloc, &self.index, dims);
        try appendU32(self.alloc, &self.index, if (tombstone) tombstone_flag else 0);
        try appendU32(self.alloc, &self.index, vector_checksum);
        try appendU32(self.alloc, &self.index, if (tombstone) 0 else @bitCast(vector_scale));
        try appendU32(self.alloc, &self.index, if (tombstone) 0 else @bitCast(quantization.error_norm));
        try appendU32(self.alloc, &self.index, if (tombstone) 0 else @bitCast(quantization.decoded_norm_lower_bound));
        try appendU64(self.alloc, &self.index, @intCast(residual_offset));
        try appendU32(self.alloc, &self.index, @intCast(residual_len));
        try appendU32(self.alloc, &self.index, residual_checksum);
        self.previous = ordering;
        self.count += 1;
    }

    /// The checksum already appended for the last row of this open page.
    /// This is only a lookup hint. Equal checksums do not imply equal vectors.
    pub fn lastVectorChecksum(self: *const Writer) u32 {
        std.debug.assert(!self.finished and self.count != 0);
        const offset = self.index.items.len - index_entry_size;
        return readU32(self.index.items[offset + 56 ..][0..4]);
    }

    pub fn build(self: *Writer) ![]u8 {
        if (self.finished) return error.VectorBlockWriterFinished;
        self.finished = true;

        const vector_arena_offset = std.mem.alignForward(usize, self.data.items.len, self.encoding.alignment());
        try self.data.appendNTimes(self.alloc, 0, vector_arena_offset - self.data.items.len);
        if (self.cluster_projections and (self.encoding == .float16 or self.encoding == .float32) and self.count > 1 and self.count <= 8192) {
            // StreamingWriter bounds this permutation to its 1-MiB page;
            // the separate row cap bounds extra metadata to 64 KiB even for
            // tiny vectors or pages dominated by tombstones.
            // Write directly into the existing output arena: there is no
            // second temporary payload copy in addition to ordinary build().
            const order = try self.alloc.alloc(u64, @intCast(self.count));
            defer self.alloc.free(order);
            if (self.count >= (@as(u64, 1) << 48)) return error.VectorBlockTooLarge;
            for (order, 0..) |*key, row| {
                const entry = self.index.items[row * index_entry_size ..][0..index_entry_size];
                const dims = readU32(entry[48..52]);
                const offset: usize = @intCast(readU64(entry[40..48]));
                const signature: u16 = if (readU32(entry[52..56]) & tombstone_flag != 0) 0xffff else projectionLocalityKey(self.encoding, self.vector_data.items[offset..][0..try encodedVectorBytesLen(self.encoding, dims)], dims);
                key.* = (@as(u64, signature) << 48) | @as(u64, @intCast(row));
            }
            std.mem.sortUnstable(u64, order, {}, std.sort.asc(u64));
            for (order) |key| {
                const row: usize = @intCast(key & ((@as(u64, 1) << 48) - 1));
                const entry = self.index.items[row * index_entry_size ..][0..index_entry_size];
                if (readU32(entry[52..56]) & tombstone_flag != 0) continue;
                const offset: usize = @intCast(readU64(entry[40..48]));
                const length = try encodedVectorBytesLen(self.encoding, readU32(entry[48..52]));
                const relative = self.data.items.len - vector_arena_offset;
                try self.data.appendSlice(self.alloc, self.vector_data.items[offset..][0..length]);
                writeU64(entry[40..48], @intCast(relative));
            }
        } else try self.data.appendSlice(self.alloc, self.vector_data.items);

        const residual_arena_offset = self.data.items.len;
        try self.data.appendSlice(self.alloc, self.residual_data.items);

        // Index vector offsets were recorded relative to vector_data so keys
        // could remain contiguous. Convert only live entries; tombstones keep
        // the required all-zero vector tuple.
        var entry_offset: usize = 0;
        while (entry_offset < self.index.items.len) : (entry_offset += index_entry_size) {
            const flags = readU32(self.index.items[entry_offset + 52 ..][0..4]);
            if ((flags & tombstone_flag) != 0) continue;
            const relative = std.math.cast(usize, readU64(self.index.items[entry_offset + 40 ..][0..8])) orelse return error.VectorBlockTooLarge;
            const absolute = std.math.add(usize, vector_arena_offset, relative) catch return error.VectorBlockTooLarge;
            writeU64(self.index.items[entry_offset + 40 ..][0..8], absolute);
            const residual_len = readU32(self.index.items[entry_offset + 80 ..][0..4]);
            if (residual_len != 0) {
                const residual_relative = std.math.cast(usize, readU64(self.index.items[entry_offset + 72 ..][0..8])) orelse return error.VectorBlockTooLarge;
                const residual_absolute = std.math.add(usize, residual_arena_offset, residual_relative) catch return error.VectorBlockTooLarge;
                writeU64(self.index.items[entry_offset + 72 ..][0..8], residual_absolute);
            }
        }

        const index_offset = self.data.items.len;
        try self.data.appendSlice(self.alloc, self.index.items);
        const footer_start = self.data.items.len;
        try appendU64(self.alloc, &self.data, @intCast(index_offset));
        try appendU64(self.alloc, &self.data, self.count);
        try appendU64(self.alloc, &self.data, self.covered_source_sequence);
        try appendU64(self.alloc, &self.data, self.generation);
        try appendU32(self.alloc, &self.data, Crc32.hash(self.index.items));
        try appendU16(self.alloc, &self.data, version);
        try appendU16(self.alloc, &self.data, @backingInt(self.encoding));
        try appendU32(self.alloc, &self.data, self.shard_id);
        try appendU32(self.alloc, &self.data, self.shard_count);
        try appendU32(self.alloc, &self.data, Crc32.hash(self.data.items[footer_start..][0..48]));
        try self.data.appendSlice(self.alloc, &magic);
        self.vector_data.clearAndFree(self.alloc);
        self.residual_data.clearAndFree(self.alloc);
        self.index.clearAndFree(self.alloc);
        return try self.data.toOwnedSlice(self.alloc);
    }
};

/// Bounded payload pages with a final compact directory. The existing format
/// uses absolute locations, so pages can be streamed without a second whole-
/// shard payload allocation or a corpus-sized temporary file. Each page keeps
/// its projection and residual arenas contiguous for sequential maintenance.
pub const StreamingWriter = struct {
    file_hash: std.hash.XxHash64 = std.hash.XxHash64.init(0),
    cluster_projections: bool = false,
    align_exact_arena: bool = false,
    alloc: Allocator,
    page: Writer,
    index: std.ArrayListUnmanaged(u8) = .empty,
    last_key: []u8 = &.{},
    count: u64 = 0,
    header_checksum: u32,
    exact_residuals: bool = true,
    finished: bool = false,
    pub const page_bytes: usize = 1024 * 1024;
    pub const Finish = struct { bytes: usize, admission_checksum: u32, exact_residuals: bool };

    pub fn init(alloc: Allocator, sink: anytype, generation: u64, shard_id: u32, shard_count: u32, sequence: u64, encoding: Encoding) !StreamingWriter {
        if (sink.len() != 0) return error.InvalidVectorBlockBuildOutput;
        var page = try Writer.initWithEncoding(alloc, generation, shard_id, shard_count, sequence, encoding);
        errdefer page.deinit();
        var self: StreamingWriter = .{ .alloc = alloc, .page = page, .header_checksum = readU32(page.data.items[36..40]) };
        try self.emit(sink, page.data.items);
        return self;
    }

    fn emit(self: *StreamingWriter, sink: anytype, bytes: []const u8) !void {
        self.file_hash.update(bytes);
        try sink.appendSlice(bytes);
    }
    pub fn deinit(self: *StreamingWriter) void {
        self.page.deinit();
        self.index.deinit(self.alloc);
        self.alloc.free(self.last_key);
    }
    pub fn flushIfNeeded(self: *StreamingWriter, sink: anytype) !void {
        if (self.page.data.items.len + self.page.vector_data.items.len + self.page.residual_data.items.len >= page_bytes)
            try self.flush(sink);
    }
    fn flush(self: *StreamingWriter, sink: anytype) !void {
        if (self.finished) return error.VectorBlockWriterFinished;
        if (self.page.count == 0) return;
        const previous = self.page.previous.?;
        const last_key = try self.alloc.dupe(u8, previous.key);
        errdefer self.alloc.free(last_key);
        self.page.cluster_projections = self.cluster_projections;
        const aligned = std.mem.alignForward(usize, sink.len(), @alignOf(u64));
        // Align the *start* of each large packed float32 arena. A 3072-byte
        // stride starting at an arbitrary key boundary can straddle two 4 KiB
        // pages for three of four rows. An aligned start cuts that to two.
        // Pad after the keys, once per flush, never between vectors. Offset
        // fixups, per-row checksums and the existing reader remain unchanged.
        if (self.align_exact_arena and self.page.encoding == .float32 and
            self.page.vector_data.items.len >= page_bytes / 4)
        {
            const start = try std.math.add(usize, aligned - header_size, self.page.data.items.len);
            const padding = (0 -% start) & (4096 - 1);
            try self.page.data.appendNTimes(self.alloc, 0, padding);
        }
        const bytes = try self.page.build();
        defer self.alloc.free(bytes);
        const reader = try Reader.init(bytes);
        var zeros: [@alignOf(u64)]u8 = @splat(0);
        try self.emit(sink, zeros[0 .. aligned - sink.len()]);
        const bias = sink.len() - header_size;
        try self.index.ensureUnusedCapacity(self.alloc, @intCast(reader.count * index_entry_size));
        for (0..@intCast(reader.count)) |i| {
            _ = try reader.entryAt(i);
            var entry: [index_entry_size]u8 = bytes[reader.index_offset + i * index_entry_size ..][0..index_entry_size].*;
            writeU64(entry[8..16], try std.math.add(u64, readU64(entry[8..16]), bias));
            if (readU32(entry[52..56]) & tombstone_flag == 0) {
                writeU64(entry[40..48], try std.math.add(u64, readU64(entry[40..48]), bias));
                if (readU32(entry[80..84]) != 0)
                    writeU64(entry[72..80], try std.math.add(u64, readU64(entry[72..80]), bias));
            }
            self.index.appendSliceAssumeCapacity(&entry);
        }
        try self.emit(sink, bytes[header_size..reader.index_offset]);
        self.count += reader.count;
        self.exact_residuals = self.exact_residuals and reader.hasExactResiduals();
        var next = try Writer.initWithEncoding(self.alloc, self.page.generation, self.page.shard_id, self.page.shard_count, self.page.covered_source_sequence, self.page.encoding);
        next.previous = .{ .hash = previous.hash, .key = last_key, .source_sequence = previous.source_sequence, .revision = previous.revision };
        self.page.deinit();
        self.page = next;
        self.alloc.free(self.last_key);
        self.last_key = last_key;
    }
    pub fn finish(self: *StreamingWriter, sink: anytype) !Finish {
        try self.flush(sink);
        self.finished = true;
        const index_offset = sink.len();
        try self.emit(sink, self.index.items);
        var footer: [footer_size]u8 = @splat(0);
        writeU64(footer[0..8], @intCast(index_offset));
        writeU64(footer[8..16], self.count);
        writeU64(footer[16..24], self.page.covered_source_sequence);
        writeU64(footer[24..32], self.page.generation);
        const index_checksum = Crc32.hash(self.index.items);
        writeU32(footer[32..36], index_checksum);
        writeU16(footer[36..38], version);
        writeU16(footer[38..40], @backingInt(self.page.encoding));
        writeU32(footer[40..44], self.page.shard_id);
        writeU32(footer[44..48], self.page.shard_count);
        const footer_checksum = Crc32.hash(footer[0..48]);
        writeU32(footer[48..52], footer_checksum);
        @memcpy(footer[52..], &magic);
        try self.emit(sink, &footer);
        var identity: [12]u8 = undefined;
        writeU32(identity[0..4], self.header_checksum);
        writeU32(identity[4..8], index_checksum);
        writeU32(identity[8..12], footer_checksum);
        return .{ .bytes = sink.len(), .admission_checksum = Crc32.hash(&identity), .exact_residuals = self.exact_residuals };
    }
};

test "vector block streaming exact arena alignment preserves scores and bounds padding" {
    const Sink = struct {
        bytes: std.ArrayListUnmanaged(u8) = .empty,
        fn len(self: *@This()) usize {
            return self.bytes.items.len;
        }
        fn appendSlice(self: *@This(), bytes: []const u8) !void {
            try self.bytes.appendSlice(std.testing.allocator, bytes);
        }
    };
    const alloc = std.testing.allocator;
    const n = 1024;
    var sizes: [2]usize = undefined;
    var touches: [2]usize = @splat(0);
    for (0..2) |variant| {
        var sink: Sink = .{};
        defer sink.bytes.deinit(alloc);
        var writer = try StreamingWriter.init(alloc, &sink, 1, 0, 1, n, .float32);
        defer writer.deinit();
        writer.align_exact_arena = variant != 0;
        var chunks: usize = 1;
        for (0..n) |i| {
            const row: [768]f32 = @splat(@floatFromInt(i + 1));
            try writer.page.appendVector("same-key", i + 1, i + 1, &row);
            const count = writer.count;
            try writer.flushIfNeeded(&sink);
            if (writer.count != count) chunks += 1;
        }
        try std.testing.expect(chunks > 1);
        const finished = try writer.finish(&sink);
        sizes[variant] = sink.len();
        const reader = try Reader.init(sink.bytes.items);
        try std.testing.expectEqual(n, reader.count);
        try std.testing.expectEqual(finished.admission_checksum, reader.admissionChecksum());
        for (0..n) |i| {
            const row = (try reader.get("same-key", i + 1, i + 1)).vector;
            const exact = row.vectorView() orelse return error.ExpectedFloat32;
            try std.testing.expectEqual(768, exact.len);
            for (exact) |value| try std.testing.expectEqual(@as(f32, @floatFromInt(i + 1)), value);
            const off = @intFromPtr(row.bytes.ptr) - @intFromPtr(sink.bytes.items.ptr);
            touches[variant] += 1 + (off + row.bytes.len - 1) / 4096 - off / 4096;
        }
        if (variant != 0) try std.testing.expect(sizes[1] <= sizes[0] + 4096 * chunks);
    }
    try std.testing.expect(touches[1] < touches[0]);
    std.debug.print("packed arena bytes {d} -> {d}, logical 4K touches {d} -> {d}\n", .{ sizes[0], sizes[1], touches[0], touches[1] });
}

test "vector block streaming pages preserve exact values and global ordering" {
    const alloc = std.testing.allocator;
    const Sink = struct {
        bytes: std.ArrayListUnmanaged(u8) = .empty,
        fn len(self: *@This()) usize {
            return self.bytes.items.len;
        }
        fn appendSlice(self: *@This(), bytes: []const u8) !void {
            try self.bytes.appendSlice(std.testing.allocator, bytes);
        }
    };
    var sink: Sink = .{};
    defer sink.bytes.deinit(alloc);
    var writer = try StreamingWriter.init(alloc, &sink, 1, 0, 1, 2048, .float16);
    defer writer.deinit();
    var source: [512]f32 = undefined;
    for (0..2048) |i| {
        for (&source, 0..) |*v, d| v.* = @as(f32, @floatFromInt(i + d)) / 19.0;
        try writer.page.appendVector("same-key", i + 1, i + 1, &source);
        try writer.flushIfNeeded(&sink);
    }
    try std.testing.expect(writer.count > 0); // Multiple physical payload pages.
    try std.testing.expectError(error.OutOfOrderVectorBlockEntry, writer.page.appendVector("same-key", 1, 1, &source));
    const finished = try writer.finish(&sink);
    const reader = try Reader.init(sink.bytes.items);
    try std.testing.expectEqual(@as(u64, 2048), reader.count);
    try std.testing.expectEqual(finished.admission_checksum, reader.admissionChecksum());
    try std.testing.expect(finished.exact_residuals);
    var scratch: [512]f32 = undefined;
    for ([_]u64{ 1, 512, 1024, 2048 }) |sequence| {
        const value = (try reader.get("same-key", sequence, sequence)).vector;
        const exact = try value.decodeExactInto(&scratch);
        for (exact, 0..) |v, d| try std.testing.expectEqual(@as(f32, @floatFromInt(sequence - 1 + d)) / 19.0, v);
    }
}

pub const Value = struct {
    source_sequence: u64,
    revision: u64,
    dims: u32,
    bytes: []const u8,
    encoding: Encoding = .float32,
    scale: f32 = 1,
    quantization_error_norm: ?f32 = null,
    decoded_norm_lower_bound: ?f32 = null,
    exact_residual: ?[]const u8 = null,

    pub fn vectorView(self: Value) ?[]const f32 {
        if (self.encoding != .float32 or self.scale != 1) return null;
        if (builtin.target.cpu.arch.endian() != .little) return null;
        if (@intFromPtr(self.bytes.ptr) % @alignOf(f32) != 0) return null;
        const aligned: []align(@alignOf(f32)) const u8 = @alignCast(self.bytes);
        return std.mem.bytesAsSlice(f32, aligned);
    }

    pub fn decodeInto(self: Value, out: []f32) ![]const f32 {
        if (self.dims > out.len) return error.BufferTooSmall;
        if (self.vectorView()) |view| {
            @memcpy(out[0..self.dims], view);
            return out[0..self.dims];
        }
        var pos: usize = 0;
        for (out[0..self.dims]) |*value| {
            switch (self.encoding) {
                .artifact_reference => return error.UnresolvedVectorReference,
                .float32 => {
                    value.* = @bitCast(std.mem.readInt(u32, self.bytes[pos..][0..4], .little));
                    pos += 4;
                },
                .float16 => {
                    const encoded: f16 = @bitCast(std.mem.readInt(u16, self.bytes[pos..][0..2], .little));
                    value.* = @as(f32, @floatCast(encoded)) * self.scale;
                    pos += 2;
                },
            }
        }
        return out[0..self.dims];
    }

    /// Reconstructs the authoritative source float32 vector. Float32 blocks
    /// already contain that plane; float16 blocks require a complete lossless
    /// residual published in the same immutable generation.
    pub fn decodeExactInto(self: Value, out: []f32) ![]const f32 {
        if (self.encoding == .float32) return self.decodeInto(out);
        const residual = self.exact_residual orelse return error.ExactVectorResidualMissing;
        return decodeExactResidualInto(self.bytes, self.dims, self.scale, residual, out);
    }
};

/// Immutable coordinates and scoring metadata for one vector payload. This
/// lets storage owners binary-search mmap metadata while fetching the large
/// vector/residual planes with bounded positional I/O.
pub const ValueLocation = struct {
    /// Row in the retained immutable reader; never a durable address.
    index_row: usize = std.math.maxInt(usize),
    source_sequence: u64,
    revision: u64,
    dims: u32,
    encoding: Encoding,
    scale: f32,
    quantization_error_norm: ?f32,
    decoded_norm_lower_bound: ?f32,
    vector_offset: usize,
    vector_len: usize,
    vector_checksum: u32,
    residual_offset: usize,
    residual_len: usize,
    residual_checksum: u32,

    pub fn scratchBytes(self: ValueLocation) !usize {
        return std.math.add(usize, self.vector_len, self.residual_len) catch error.VectorBlockTooLarge;
    }

    /// Validates and exposes only the compact candidate plane. The exact
    /// residual deliberately remains unread so bounded scoring does not turn
    /// every RaBitQ boundary candidate into an exact-vector I/O operation.
    pub fn projectionValueFromPayload(self: ValueLocation, vector_bytes: []const u8) !Value {
        if (vector_bytes.len != self.vector_len) return error.CorruptedVectorBlock;
        if (Crc32.hash(vector_bytes) != self.vector_checksum)
            return error.VectorBlockPayloadChecksumMismatch;
        return self.projectionValueFromVerifiedPayload(vector_bytes, self.vector_checksum);
    }

    /// Exposes bytes authenticated by another immutable container. The
    /// caller supplies that container's persisted payload checksum; matching
    /// it to this authoritative location avoids hashing the same projection
    /// again on every exact-completion query.
    pub fn projectionValueFromVerifiedPayload(
        self: ValueLocation,
        vector_bytes: []const u8,
        verified_checksum: u32,
    ) !Value {
        if (vector_bytes.len != self.vector_len) return error.CorruptedVectorBlock;
        if (verified_checksum != self.vector_checksum) return error.VectorBlockPayloadChecksumMismatch;
        return .{
            .source_sequence = self.source_sequence,
            .revision = self.revision,
            .dims = self.dims,
            .bytes = vector_bytes,
            .encoding = self.encoding,
            .scale = self.scale,
            .quantization_error_norm = self.quantization_error_norm,
            .decoded_norm_lower_bound = self.decoded_norm_lower_bound,
            .exact_residual = null,
        };
    }

    pub fn valueFromPayload(self: ValueLocation, vector_bytes: []const u8, residual_bytes: []const u8) !Value {
        const value = try self.projectionValueFromPayload(vector_bytes);
        return try self.completeProjection(value, residual_bytes);
    }

    /// Attaches the lossless plane to a projection that this location already
    /// validated. Query rerank keeps the compact bytes generation-leased after
    /// candidate scoring, so exact boundary completion should validate and
    /// touch only the residual rather than hashing the projection twice.
    pub fn completeProjection(self: ValueLocation, projection: Value, residual_bytes: []const u8) !Value {
        if (projection.source_sequence != self.source_sequence or
            projection.revision != self.revision or
            projection.dims != self.dims or
            projection.encoding != self.encoding or
            @as(u32, @bitCast(projection.scale)) != @as(u32, @bitCast(self.scale)) or
            projection.quantization_error_norm != self.quantization_error_norm or
            projection.decoded_norm_lower_bound != self.decoded_norm_lower_bound or
            projection.bytes.len != self.vector_len or
            projection.exact_residual != null)
        {
            return error.VectorBlockProjectionLocationMismatch;
        }
        if (residual_bytes.len != self.residual_len) return error.CorruptedVectorBlock;
        if (self.residual_len != 0 and Crc32.hash(residual_bytes) != self.residual_checksum)
            return error.VectorBlockResidualChecksumMismatch;
        var value = projection;
        value.exact_residual = if (residual_bytes.len == 0) null else residual_bytes;
        return value;
    }
};

pub const Tombstone = struct {
    source_sequence: u64,
    revision: u64,
};

pub const Lookup = union(enum) {
    missing,
    tombstone: Tombstone,
    vector: Value,
};

pub const LocatedLookup = union(enum) {
    missing,
    tombstone: Tombstone,
    vector: ValueLocation,
};

/// Borrowed, checksum-verified view used by bounded generation compaction.
/// The key and vector bytes remain owned by the reader's mmap lease.
pub const EntryView = struct {
    key: []const u8,
    value: Lookup,
};

pub const Reader = struct {
    data: []const u8,
    // Empty for native readers. The compact view borrows both immutable
    // mappings. Payload locations always address the native block.
    compact: []const u8 = &.{},
    // Retain the identity with the immutable lease. Checkpoint publication
    // can reuse thousands of readers after their mapped pages are evicted.
    admitted_checksum: u32,
    /// Logical end of the payload arenas in the original immutable file.
    index_offset: usize,
    directory_offset: usize,
    range_backed: bool,
    count: usize,
    generation: u64,
    shard_id: u32,
    shard_count: u32,
    covered_source_sequence: u64,
    encoding: Encoding,
    /// Logical float32 bytes when every row has a distinct 32-byte key and
    /// is a live vector. Computed during immutable block admission.
    distinct_digest_vector_bytes: ?u64 = null,
    // Private to the lifetime of the admitted mapping. Never serialized.
    digest_rows: []align(1) const DigestRow = &.{},
    // Optional, immutable, generation-owned. Equal prefixes only narrow
    // the search. Key bytes and version history remain authoritative.
    hash_prefixes: []align(1) const u16 = &.{},
    // Optional side column in the prefix lease. Key bytes and the referenced
    // digest stay in the original immutable mapping.
    reference_column: []const u8 = &.{},

    const DigestRow = extern struct {
        hash: u64,
        key: [32]u8,
        sequence: u64,
        revision: u64,
        offset: u32,
        dims: u32,
        checksum: u32,
        norm: f32,
    };

    const Entry = struct {
        hash: u64,
        key_offset: usize,
        key_len: usize,
        key_checksum: u32,
        source_sequence: u64,
        revision: u64,
        vector_offset: usize,
        dims: u32,
        flags: u32,
        vector_checksum: u32,
        vector_scale: f32,
        quantization_error_norm: ?f32,
        decoded_norm_lower_bound: ?f32,
        residual_offset: usize,
        residual_len: usize,
        residual_checksum: u32,
    };

    pub const RangeSource = struct {
        context: *anyopaque,
        logical_len: usize,
        read_into: *const fn (*anyopaque, usize, []u8) anyerror!void,
    };

    pub const OwnedDirectory = struct {
        bytes: []u8,
        reader: Reader,

        pub fn deinit(self: *OwnedDirectory, alloc: Allocator) void {
            std.crypto.secureZero(u8, self.bytes);
            alloc.free(self.bytes);
            self.* = undefined;
        }
    };

    /// Admit an authenticated, randomly readable block without retaining its
    /// vector arenas. Keep the verified directory and keys contiguous for the
    /// same binary searches used by the mapped path. Vector offsets continue
    /// to address the original file.
    pub fn initRange(alloc: Allocator, source: RangeSource) !OwnedDirectory {
        if (source.logical_len < header_size + footer_size) return error.CorruptedVectorBlock;
        var footer: [footer_size]u8 = undefined;
        try source.read_into(source.context, source.logical_len - footer_size, &footer);
        if (readU32(footer[48..52]) != Crc32.hash(footer[0..48])) return error.VectorBlockFooterChecksumMismatch;
        const region = checked_region.exactTail(source.logical_len, footer_size, header_size, readU64(footer[0..8]), readU64(footer[8..16]), index_entry_size) catch return error.CorruptedVectorBlock;
        const index = try alloc.alloc(u8, region.len);
        defer {
            std.crypto.secureZero(u8, index);
            alloc.free(index);
        }
        try source.read_into(source.context, region.offset, index);
        if (readU32(footer[32..36]) != Crc32.hash(index)) return error.VectorBlockIndexChecksumMismatch;
        var key_bytes: usize = 0;
        for (0..index.len / index_entry_size) |i| {
            const raw = index[i * index_entry_size ..][0..index_entry_size];
            const key = checked_region.fromLength(region.offset, readU64(raw[8..16]), readU32(raw[16..20])) catch return error.CorruptedVectorBlock;
            if (key.offset < header_size or key.len > region.offset - header_size - key_bytes) return error.CorruptedVectorBlock;
            key_bytes += key.len;
        }
        const compact_index = header_size + key_bytes;
        const bytes = try alloc.alloc(u8, compact_index + index.len + footer_size);
        errdefer {
            std.crypto.secureZero(u8, bytes);
            alloc.free(bytes);
        }
        try source.read_into(source.context, 0, bytes[0..header_size]);
        var key_offset: usize = header_size;
        var cache: [4096]u8 = undefined;
        defer std.crypto.secureZero(u8, &cache);
        var cache_start = region.offset;
        var cache_end = region.offset;
        for (0..index.len / index_entry_size) |i| {
            const raw = index[i * index_entry_size ..][0..index_entry_size];
            const n: usize = readU32(raw[16..20]);
            const offset: usize = @intCast(readU64(raw[8..16]));
            const target = bytes[key_offset..][0..n];
            if (n > cache.len) {
                try source.read_into(source.context, offset, target);
            } else {
                if (offset < cache_start or offset + n > cache_end) {
                    cache_start = offset;
                    cache_end = offset + @min(cache.len, region.offset - offset);
                    try source.read_into(source.context, offset, cache[0 .. cache_end - offset]);
                }
                @memcpy(target, cache[offset - cache_start ..][0..n]);
            }
            writeU64(raw[8..16], key_offset);
            key_offset += n;
        }
        @memcpy(bytes[compact_index..][0..index.len], index);
        @memcpy(bytes[bytes.len - footer_size ..], &footer);
        return .{ .bytes = bytes, .reader = try initView(bytes, bytes, false, source.logical_len, false) };
    }

    /// Admission established fixed-width keys, so sizing needs no second
    /// walk and never touches the vector payload.
    pub fn digestMetadataSize(self: Reader) ?usize {
        if (self.count == 0 or self.encoding != .float32 or self.distinct_digest_vector_bytes == null) return null;
        if (self.index_offset > std.math.maxInt(u32)) return null;
        return self.count * @sizeOf(DigestRow);
    }

    pub fn residentDigestBytes(self: Reader) usize {
        return self.digest_rows.len * @sizeOf(DigestRow);
    }

    /// Only called after validateAndCount proved unique hashes, fixed keys
    /// and live rows. Keep the original bytes for integrity checks and export.
    pub fn withDigestMetadata(self: Reader, bytes: []u8) !Reader {
        if (bytes.len != (self.digestMetadataSize() orelse return error.InvalidMetadataSize)) return error.InvalidMetadataSize;
        const rows = std.mem.bytesAsSlice(DigestRow, bytes);
        for (rows, 0..) |*row, i| {
            const e = self.entryAssumeValidated(i);
            if (e.vector_scale != 1 or @as(u32, @bitCast(e.quantization_error_norm.?)) != 0) return error.UnsupportedDigestMetadata;
            row.* = .{
                .hash = e.hash,
                .key = self.metadata()[e.key_offset..][0..32].*,
                .sequence = e.source_sequence,
                .revision = e.revision,
                .offset = @intCast(e.vector_offset),
                .dims = e.dims,
                .checksum = e.vector_checksum,
                .norm = e.decoded_norm_lower_bound.?,
            };
        }
        var result = self;
        result.digest_rows = rows;
        return result;
    }

    fn digestIndex(self: Reader, key: []const u8, hash: u64) ?usize {
        var lo: usize = 0;
        var hi = self.digest_rows.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            if (self.digest_rows[mid].hash < hash) lo = mid + 1 else hi = mid;
        }
        if (lo == self.digest_rows.len or self.digest_rows[lo].hash != hash or
            !std.mem.eql(u8, &self.digest_rows[lo].key, key)) return null;
        return lo;
    }

    /// Append header, packed key offsets, keys and the unchanged native
    /// index/footer. The caller owns framing and publication of the image.
    pub fn appendMetadata(self: Reader, allocator: Allocator, out: *std.ArrayList(u8), limit: usize) !void {
        if (self.range_backed) return error.VectorPayloadRequiresScratch;
        const start = out.items.len;
        errdefer out.shrinkRetainingCapacity(start);
        if (start > limit) return error.MetadataTooLarge;
        const cap = @min(limit - start, std.math.maxInt(u32));
        // Native admission already proved count * index_entry_size fits.
        const base = header_size + self.count * 4;
        const tail = self.data.len - self.index_offset;
        if (base > cap or tail > cap - base) return error.MetadataTooLarge;
        const source = self.metadata();
        try out.appendSlice(allocator, source[0..header_size]);
        try out.appendNTimes(allocator, 0, self.count * 4);
        for (0..self.count) |row| {
            const key = self.sourceIdentityAt(row).key;
            const offset = out.items.len - start;
            if (key.len > cap - tail - offset) return error.MetadataTooLarge;
            writeU32(out.items[start + header_size + row * 4 ..][0..4], @intCast(offset));
            try out.appendSlice(allocator, key);
        }
        try out.appendSlice(allocator, source[source.len - tail ..]);
    }

    fn metadata(self: Reader) []const u8 {
        return if (self.compact.len == 0) self.data else self.compact;
    }

    fn indexBytes(self: Reader) []const u8 {
        const bytes = self.metadata();
        return bytes[self.directory_offset..];
    }

    fn keyOffset(self: Reader, row: usize, native: usize) usize {
        if (self.compact.len == 0) return native;
        return readU32(self.compact[header_size + row * 4 ..][0..4]);
    }

    pub fn init(data: []const u8) !Reader {
        return initView(data, data, false, null, false);
    }

    /// Only for a pinned, native file mapping with random-access advice.
    /// Key and index checksums still cover the same bytes as init().
    pub fn initMapped(data: []align(std.heap.page_size_min) const u8) !Reader {
        return initView(data, data, false, null, true);
    }

    /// Both slices must remain immutable and pinned together. The expected
    /// admission checksum comes from the selected native manifest descriptor.
    /// Payload CRCs are checked on demand, as for a native reader.
    pub fn initWithMetadata(payload: []const u8, image: []const u8, expected: u32) !Reader {
        const r = try initView(payload, image, true, null, false);
        if (r.admissionChecksum() != expected) return error.VectorBlockDescriptorMismatch;
        return r;
    }

    fn initView(payload: []const u8, data: []const u8, split: bool, range_len: ?usize, comptime mapped: bool) !Reader {
        if (data.len < header_size + footer_size) return error.CorruptedVectorBlock;
        if (!std.mem.eql(u8, data[0..8], &magic)) return error.CorruptedVectorBlock;
        const block_version = readU16(data[8..10]);
        if (block_version != version) return error.UnsupportedVectorBlockVersion;
        const encoding = std.enums.fromInt(Encoding, readU16(data[10..12])) orelse return error.UnsupportedVectorBlockEncoding;
        if (readU32(data[36..40]) != Crc32.hash(data[0..36])) return error.VectorBlockHeaderChecksumMismatch;

        const generation = readU64(data[12..20]);
        const shard_id = readU32(data[20..24]);
        const shard_count = readU32(data[24..28]);
        const covered_source_sequence = readU64(data[28..36]);
        if (!validShardCount(shard_count) or shard_id >= shard_count) return error.CorruptedVectorBlock;
        const footer = data[data.len - footer_size ..];
        if (!std.mem.eql(u8, footer[52..60], &magic)) return error.CorruptedVectorBlock;
        if (readU16(footer[36..38]) != block_version or readU16(footer[38..40]) != @backingInt(encoding)) return error.UnsupportedVectorBlockVersion;
        if (readU32(footer[48..52]) != Crc32.hash(footer[0..48])) return error.VectorBlockFooterChecksumMismatch;
        if (readU64(footer[24..32]) != generation) return error.CorruptedVectorBlock;
        if (readU32(footer[40..44]) != shard_id or readU32(footer[44..48]) != shard_count) return error.CorruptedVectorBlock;
        if (readU64(footer[16..24]) != covered_source_sequence) return error.CorruptedVectorBlock;
        const count_raw = readU64(footer[8..16]);
        const index_region = checked_region.exactTail(
            range_len orelse payload.len,
            footer_size,
            header_size,
            readU64(footer[0..8]),
            count_raw,
            index_entry_size,
        ) catch return error.CorruptedVectorBlock;
        const count = std.math.cast(usize, count_raw) orelse return error.CorruptedVectorBlock;
        if (index_region.len > data.len - footer_size - header_size) return error.CorruptedVectorBlock;
        const index_start = data.len - footer_size - index_region.len;
        if (split and (data.len > std.math.maxInt(u32) or count * 4 > index_start - header_size)) return error.CorruptedVectorBlock;
        if (range_len == null and readU32(footer[32..36]) != indexChecksum(data[index_start..][0..index_region.len], mapped)) return error.VectorBlockIndexChecksumMismatch;
        var reader: Reader = .{
            .data = payload,
            .compact = if (split) data else &.{},
            .admitted_checksum = admissionChecksumParts(data[0..header_size], footer),
            .index_offset = index_region.offset,
            .directory_offset = data.len - footer_size - index_region.len,
            .range_backed = range_len != null,
            .count = count,
            .generation = generation,
            .shard_id = shard_id,
            .shard_count = shard_count,
            .covered_source_sequence = covered_source_sequence,
            .encoding = encoding,
        };
        reader.distinct_digest_vector_bytes = try reader.validateAndCount(mapped);
        return reader;
    }

    /// Cheap identity checksum for a manifest descriptor. Entry payloads keep
    /// their own lazy checksums; this binds the validated header, footer, and
    /// index checksum without rereading the potentially multi-GiB vector data.
    pub fn admissionChecksum(self: Reader) u32 {
        return self.admitted_checksum;
    }

    fn admissionChecksumParts(header: []const u8, footer: []const u8) u32 {
        var identity: [12]u8 = undefined;
        @memcpy(identity[0..4], header[36..40]);
        @memcpy(identity[4..8], footer[32..36]);
        @memcpy(identity[8..12], footer[48..52]);
        return Crc32.hash(&identity);
    }

    /// Read the descriptor fingerprint from authenticated range storage.
    /// The caller validates the ciphertext pages independently.
    pub fn readAdmissionChecksum(source: anytype, generation: u64, shard: u32) !u32 {
        if (source.length < header_size + footer_size) return error.CorruptedVectorBlock;
        var header: [header_size]u8 = undefined;
        var footer: [footer_size]u8 = undefined;
        try source.readInto(0, &header);
        try source.readInto(source.length - footer_size, &footer);
        if (!std.mem.eql(u8, header[0..8], &magic) or !std.mem.eql(u8, footer[52..60], &magic)) return error.CorruptedVectorBlock;
        if (readU16(header[8..10]) != version or readU16(footer[36..38]) != version) return error.UnsupportedVectorBlockVersion;
        if (readU32(header[36..40]) != Crc32.hash(header[0..36])) return error.VectorBlockHeaderChecksumMismatch;
        if (readU32(footer[48..52]) != Crc32.hash(footer[0..48])) return error.VectorBlockFooterChecksumMismatch;
        if (readU64(header[12..20]) != generation or readU64(footer[24..32]) != generation or
            readU32(header[20..24]) != shard or readU32(footer[40..44]) != shard) return error.CorruptedVectorBlock;
        return admissionChecksumParts(&header, &footer);
    }

    pub fn borrowPayload(self: Reader, offset: usize, length: usize) ![]const u8 {
        if (offset > self.index_offset or length > self.index_offset - offset) return error.CorruptedVectorBlock;
        if (length == 0) return &.{};
        if (self.range_backed) return error.VectorPayloadRequiresScratch;
        return self.data[offset..][0..length];
    }

    pub fn get(self: Reader, key: []const u8, max_source_sequence: u64, expected_revision: ?u64) !Lookup {
        const hash = keyHash(key);
        return self.getHashed(key, hash, max_source_sequence, expected_revision);
    }

    /// Point lookup using a caller-provided hash. Reader admission has already
    /// verified the complete immutable index, every entry invariant, ordering,
    /// and every key checksum. Query lookups can therefore trust those regions
    /// for the lifetime of the mmap lease while payload CRCs remain lazy.
    pub fn getHashed(self: Reader, key: []const u8, hash: u64, max_source_sequence: u64, expected_revision: ?u64) !Lookup {
        return switch (try self.locateHashed(key, hash, max_source_sequence, expected_revision)) {
            .missing => .missing,
            .tombstone => |value| .{ .tombstone = value },
            .vector => |location| .{ .vector = try location.valueFromPayload(
                try self.borrowPayload(location.vector_offset, location.vector_len),
                if (location.residual_len == 0)
                    &.{}
                else
                    try self.borrowPayload(location.residual_offset, location.residual_len),
            ) },
        };
    }

    // A native reference block with fixed strides only needs a sequence
    // delta, full revision and payload CRC per row. This in-memory image is
    // never persisted. The ordinary validated directory remains authoritative.
    const reference_header = 24;
    const reference_stride = 14;

    pub fn referenceColumnSize(self: Reader) usize {
        if (self.encoding != .artifact_reference or self.compact.len != 0 or
            self.count == 0 or self.index_offset > std.math.maxInt(u32)) return 0;
        return reference_header + self.count * reference_stride;
    }

    pub fn withReferenceColumn(self: Reader, bytes: []u8) ?Reader {
        if (bytes.len == 0 or bytes.len != self.referenceColumnSize() or
            self.hash_prefixes.len != self.count) return null;
        const first = self.entryAssumeValidated(0);
        var base = first.source_sequence;
        for (1..self.count) |i| base = @min(base, self.entryAssumeValidated(i).source_sequence);
        writeU64(bytes[0..8], base);
        writeU32(bytes[8..12], @intCast(first.key_offset));
        writeU32(bytes[12..16], @intCast(first.key_len));
        writeU32(bytes[16..20], @intCast(first.vector_offset));
        writeU32(bytes[20..24], first.dims);
        var key_offset = first.key_offset;
        var vector_offset = first.vector_offset;
        for (0..self.count) |i| {
            const e = self.entryAssumeValidated(i);
            if (e.flags != 0 or e.dims != first.dims or e.key_len != first.key_len or
                e.key_offset != key_offset or e.vector_offset != vector_offset or
                e.source_sequence - base > std.math.maxInt(u16) or e.vector_scale != 1 or
                e.quantization_error_norm != 0 or e.decoded_norm_lower_bound != 0) return null;
            const row = bytes[reference_header + i * reference_stride ..];
            writeU16(row[0..2], @intCast(e.source_sequence - base));
            writeU64(row[2..10], e.revision);
            writeU32(row[10..14], e.vector_checksum);
            key_offset += e.key_len;
            vector_offset += 32;
        }
        var indexed = self;
        indexed.reference_column = bytes;
        return indexed;
    }

    fn locateReference(self: Reader, index: usize, key: []const u8, hash: u64, max_sequence: u64, revision: ?u64) !LocatedLookup {
        const image = self.reference_column;
        const width: usize = readU32(image[12..16]);
        const offset = readU32(image[8..12]) + index * width;
        if (key.len != width or keyHash(key) != hash or
            !std.mem.eql(u8, self.metadata()[offset..][0..width], key)) return .missing;
        const row = image[reference_header + index * reference_stride ..];
        const seq = readU64(image[0..8]) + readU16(row[0..2]);
        if (seq > max_sequence) return .missing;
        const rev = readU64(row[2..10]);
        if (revision) |expected| if (rev != expected) return error.VectorBlockRevisionMismatch;
        return .{ .vector = .{
            .index_row = index,
            .source_sequence = seq,
            .revision = rev,
            .dims = readU32(image[20..24]),
            .encoding = .artifact_reference,
            .scale = 1,
            .quantization_error_norm = 0,
            .decoded_norm_lower_bound = 0,
            .vector_offset = readU32(image[16..20]) + index * 32,
            .vector_len = 32,
            .vector_checksum = readU32(row[10..14]),
            .residual_offset = 0,
            .residual_len = 0,
            .residual_checksum = 0,
        } };
    }

    pub fn withHashPrefixes(self: Reader, bytes: []u8) !Reader {
        if (bytes.len != self.count * @sizeOf(u16)) return error.InvalidMetadataSize;
        const prefixes = std.mem.bytesAsSlice(u16, bytes);
        for (prefixes, 0..) |*p, i| p.* = @truncate(self.indexHashAt(i) >> 48);
        var indexed = self;
        indexed.hash_prefixes = prefixes;
        return indexed;
    }

    fn prefixRange(self: Reader, hash: u64) struct { start: usize, end: usize } {
        const prefixes = self.hash_prefixes;
        if (prefixes.len == 0) return .{ .start = 0, .end = self.count };
        const target: u16 = @truncate(hash >> 48);
        var lo: usize = 0;
        var hi = prefixes.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            if (prefixes[mid] < target) lo = mid + 1 else hi = mid;
        }
        const start = lo;
        if (start == prefixes.len or prefixes[start] != target) return .{ .start = start, .end = start };
        lo += 1;
        if (lo == prefixes.len or prefixes[lo] != target) return .{ .start = start, .end = lo };
        hi = prefixes.len;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            if (prefixes[mid] <= target) lo = mid + 1 else hi = mid;
        }
        return .{ .start = start, .end = lo };
    }

    /// Performs the complete checked key/revision lookup without touching the
    /// vector arena. Storage layers can use the returned offsets with pread.
    pub fn locateHashed(self: Reader, key: []const u8, hash: u64, max_source_sequence: u64, expected_revision: ?u64) !LocatedLookup {
        if ((hash & (@as(u64, self.shard_count) - 1)) != self.shard_id) return .missing;
        if (self.digest_rows.len != 0) {
            const index = self.digestIndex(key, hash) orelse return .missing;
            const row = &self.digest_rows[index];
            if (row.sequence > max_source_sequence) return .missing;
            if (expected_revision) |rev| if (row.revision != rev) return error.VectorBlockRevisionMismatch;
            return self.locationAt(index);
        }
        const range = self.prefixRange(hash);
        // A prefix collision includes all versions of a repeated key. Use
        // normal history resolution whenever more than one row is possible.
        if (self.reference_column.len != 0 and range.end - range.start == 1)
            return self.locateReference(range.start, key, hash, max_source_sequence, expected_revision);
        var lo = range.start;
        var hi = range.end;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            const found = self.entryAssumeValidated(mid);
            if (self.compareEntryKeyAssumeValidated(found, hash, key) == .lt) lo = mid + 1 else hi = mid;
        }

        var selected: ?usize = null;
        var pos = lo;
        while (pos < range.end) : (pos += 1) {
            const candidate = self.entryAssumeValidated(pos);
            if (self.compareEntryKeyAssumeValidated(candidate, hash, key) != .eq) break;
            if (candidate.source_sequence > max_source_sequence) break;
            selected = pos;
        }
        const index = selected orelse return .missing;
        const found = self.entryAssumeValidated(index);
        if (expected_revision) |expected| {
            if (found.revision != expected) return error.VectorBlockRevisionMismatch;
        }
        return self.locationAt(index);
    }

    /// O(1) metadata access under this reader's lease. Payload CRC validation
    /// still occurs at read time, exactly as for a checked key lookup.
    pub fn locationAt(self: Reader, index: usize) !LocatedLookup {
        if (index >= self.count) return error.CorruptedVectorBlock;
        if (self.digest_rows.len != 0) {
            const row = &self.digest_rows[index];
            return .{ .vector = .{
                .index_row = index,
                .source_sequence = row.sequence,
                .revision = row.revision,
                .dims = row.dims,
                .encoding = .float32,
                .scale = 1,
                .quantization_error_norm = 0,
                .decoded_norm_lower_bound = row.norm,
                .vector_offset = row.offset,
                .vector_len = @as(usize, row.dims) * 4,
                .vector_checksum = row.checksum,
                .residual_offset = 0,
                .residual_len = 0,
                .residual_checksum = 0,
            } };
        }
        const found = self.entryAssumeValidated(index);
        if ((found.flags & tombstone_flag) != 0) return .{ .tombstone = .{
            .source_sequence = found.source_sequence,
            .revision = found.revision,
        } };
        const vector_len = encodedVectorBytesLen(self.encoding, found.dims) catch
            return error.CorruptedVectorBlock;
        return .{ .vector = .{
            .index_row = index,
            .source_sequence = found.source_sequence,
            .revision = found.revision,
            .dims = found.dims,
            .encoding = self.encoding,
            .scale = found.vector_scale,
            .quantization_error_norm = found.quantization_error_norm,
            .decoded_norm_lower_bound = found.decoded_norm_lower_bound,
            .vector_offset = found.vector_offset,
            .vector_len = vector_len,
            .vector_checksum = found.vector_checksum,
            .residual_offset = found.residual_offset,
            .residual_len = found.residual_len,
            .residual_checksum = found.residual_checksum,
        } };
    }

    pub fn indexHashAt(self: Reader, row: usize) u64 {
        std.debug.assert(row < self.count);
        if (self.digest_rows.len != 0) return self.digest_rows[row].hash;
        return readU64(self.indexBytes()[row * index_entry_size ..][0..8]);
    }

    /// Metadata-only access for immutable source mark bitmaps. Admission has
    /// validated index ordering and keys; payload checksums remain required
    /// when verifying/copying a marked value.
    pub fn sourceIdentityAt(self: Reader, index: usize) struct { key: []const u8, hash: u64, source_sequence: u64, revision: u64, dims: u32, vector: bool } {
        if (self.digest_rows.len != 0) {
            const row = &self.digest_rows[index];
            return .{ .key = &row.key, .hash = row.hash, .source_sequence = row.sequence, .revision = row.revision, .dims = row.dims, .vector = true };
        }
        const found = self.entryAssumeValidated(index);
        return .{ .key = self.metadata()[found.key_offset..][0..found.key_len], .hash = found.hash, .source_sequence = found.source_sequence, .revision = found.revision, .dims = found.dims, .vector = (found.flags & tombstone_flag) == 0 };
    }

    pub fn sourceIndex(self: Reader, key: []const u8, hash: u64) ?usize {
        if ((hash & (@as(u64, self.shard_count) - 1)) != self.shard_id) return null;
        if (self.digest_rows.len != 0) return self.digestIndex(key, hash);
        const range = self.prefixRange(hash);
        var lo = range.start;
        var hi = range.end;
        while (lo < hi) {
            const mid = lo + (hi - lo) / 2;
            if (self.compareEntryKeyAssumeValidated(self.entryAssumeValidated(mid), hash, key) == .gt) hi = mid else lo = mid + 1;
        }
        if (lo == range.start) return null;
        const index = lo - 1;
        const found = self.entryAssumeValidated(index);
        if (self.compareEntryKeyAssumeValidated(found, hash, key) != .eq or (found.flags & tombstone_flag) != 0) return null;
        return index;
    }

    /// Returns one physical entry in block sort order. This deliberately does
    /// not expose the private index representation: callers receive the same
    /// lazy key/payload checksum guarantees as point lookup while retaining a
    /// zero-copy mmap view for merge compaction.
    pub fn entryAt(self: Reader, index: usize) !EntryView {
        const found = try self.entry(index);
        return .{
            .key = try self.entryKey(found),
            .value = try self.lookupFromEntry(found),
        };
    }

    fn lookupFromEntry(self: Reader, found: Entry) !Lookup {
        if ((found.flags & tombstone_flag) != 0) return .{ .tombstone = .{
            .source_sequence = found.source_sequence,
            .revision = found.revision,
        } };
        const byte_len = encodedVectorBytesLen(self.encoding, found.dims) catch return error.CorruptedVectorBlock;
        const bytes = try self.borrowPayload(found.vector_offset, byte_len);
        if (Crc32.hash(bytes) != found.vector_checksum) return error.VectorBlockPayloadChecksumMismatch;
        return .{ .vector = .{
            .source_sequence = found.source_sequence,
            .revision = found.revision,
            .dims = found.dims,
            .bytes = bytes,
            .encoding = self.encoding,
            .scale = found.vector_scale,
            .quantization_error_norm = found.quantization_error_norm,
            .decoded_norm_lower_bound = found.decoded_norm_lower_bound,
            .exact_residual = if (found.residual_len == 0)
                null
            else blk: {
                const residual = try self.borrowPayload(found.residual_offset, found.residual_len);
                if (Crc32.hash(residual) != found.residual_checksum)
                    return error.VectorBlockResidualChecksumMismatch;
                break :blk residual;
            },
        } };
    }

    fn entry(self: Reader, index: usize) !Entry {
        if (index >= self.count) return error.CorruptedVectorBlock;
        const raw = self.indexBytes()[index * index_entry_size ..][0..index_entry_size];
        var entry_value: Entry = .{
            .hash = readU64(raw[0..8]),
            .key_offset = std.math.cast(usize, readU64(raw[8..16])) orelse return error.CorruptedVectorBlock,
            .key_len = readU32(raw[16..20]),
            .key_checksum = readU32(raw[20..24]),
            .source_sequence = readU64(raw[24..32]),
            .revision = readU64(raw[32..40]),
            .vector_offset = std.math.cast(usize, readU64(raw[40..48])) orelse return error.CorruptedVectorBlock,
            .dims = readU32(raw[48..52]),
            .flags = readU32(raw[52..56]),
            .vector_checksum = readU32(raw[56..60]),
            .vector_scale = @bitCast(readU32(raw[60..64])),
            .quantization_error_norm = @bitCast(readU32(raw[64..68])),
            .decoded_norm_lower_bound = @bitCast(readU32(raw[68..72])),
            .residual_offset = std.math.cast(usize, readU64(raw[72..80])) orelse return error.CorruptedVectorBlock,
            .residual_len = readU32(raw[80..84]),
            .residual_checksum = readU32(raw[84..88]),
        };
        const key_limit = if (self.range_backed) self.directory_offset else self.index_offset;
        if (entry_value.key_offset < header_size or entry_value.key_offset > key_limit or entry_value.key_len > key_limit - entry_value.key_offset) return error.CorruptedVectorBlock;
        if (self.compact.len != 0) {
            const off = self.keyOffset(index, entry_value.key_offset);
            const end = self.directory_offset;
            if (off > end or entry_value.key_len > end - off) return error.CorruptedVectorBlock;
            entry_value.key_offset = off;
        }
        if (entry_value.source_sequence > self.covered_source_sequence) return error.CorruptedVectorBlock;
        if ((entry_value.flags & ~tombstone_flag) != 0) return error.CorruptedVectorBlock;
        const tombstone = (entry_value.flags & tombstone_flag) != 0;
        if (tombstone) {
            if (entry_value.vector_offset != 0 or entry_value.dims != 0 or entry_value.vector_checksum != 0 or entry_value.vector_scale != 0 or
                entry_value.quantization_error_norm != null and entry_value.quantization_error_norm.? != 0 or
                entry_value.decoded_norm_lower_bound != null and entry_value.decoded_norm_lower_bound.? != 0 or
                entry_value.residual_offset != 0 or entry_value.residual_len != 0 or entry_value.residual_checksum != 0)
                return error.CorruptedVectorBlock;
        } else {
            if (!std.math.isFinite(entry_value.vector_scale) or entry_value.vector_scale <= 0) return error.CorruptedVectorBlock;
            if (entry_value.quantization_error_norm) |error_norm| {
                const decoded_norm = entry_value.decoded_norm_lower_bound orelse return error.CorruptedVectorBlock;
                validateQuantizationStats(self.encoding, .{
                    .error_norm = error_norm,
                    .decoded_norm_lower_bound = decoded_norm,
                }) catch return error.CorruptedVectorBlock;
            } else if (entry_value.decoded_norm_lower_bound != null) return error.CorruptedVectorBlock;
            if (entry_value.dims == 0 or entry_value.vector_offset < header_size or entry_value.vector_offset % self.encoding.alignment() != 0) return error.CorruptedVectorBlock;
            const byte_len = encodedVectorBytesLen(self.encoding, entry_value.dims) catch return error.CorruptedVectorBlock;
            if (entry_value.vector_offset > self.index_offset or byte_len > self.index_offset - entry_value.vector_offset) return error.CorruptedVectorBlock;
            if (entry_value.residual_len == 0) {
                if (entry_value.residual_offset != 0 or entry_value.residual_checksum != 0) return error.CorruptedVectorBlock;
            } else {
                if (self.encoding != .float16 or entry_value.residual_offset < header_size or
                    entry_value.residual_offset > self.index_offset or entry_value.residual_len > self.index_offset - entry_value.residual_offset)
                    return error.CorruptedVectorBlock;
            }
        }
        return entry_value;
    }

    fn entryAssumeValidated(self: Reader, index: usize) Entry {
        std.debug.assert(index < self.count);
        const raw = self.indexBytes()[index * index_entry_size ..][0..index_entry_size];
        return .{
            .hash = readU64(raw[0..8]),
            .key_offset = self.keyOffset(index, @intCast(readU64(raw[8..16]))),
            .key_len = readU32(raw[16..20]),
            .key_checksum = readU32(raw[20..24]),
            .source_sequence = readU64(raw[24..32]),
            .revision = readU64(raw[32..40]),
            .vector_offset = @intCast(readU64(raw[40..48])),
            .dims = readU32(raw[48..52]),
            .flags = readU32(raw[52..56]),
            .vector_checksum = readU32(raw[56..60]),
            .vector_scale = @bitCast(readU32(raw[60..64])),
            .quantization_error_norm = @bitCast(readU32(raw[64..68])),
            .decoded_norm_lower_bound = @bitCast(readU32(raw[68..72])),
            .residual_offset = @intCast(readU64(raw[72..80])),
            .residual_len = readU32(raw[80..84]),
            .residual_checksum = readU32(raw[84..88]),
        };
    }

    fn entryKey(self: Reader, entry_value: Entry) ![]const u8 {
        const bytes = self.metadata()[entry_value.key_offset..][0..entry_value.key_len];
        if (Crc32.hash(bytes) != entry_value.key_checksum) return error.VectorBlockKeyChecksumMismatch;
        return bytes;
    }

    fn compareEntryKeyAssumeValidated(self: Reader, entry_value: Entry, hash: u64, key_value: []const u8) std.math.Order {
        if (entry_value.hash != hash) return std.math.order(entry_value.hash, hash);
        const key = self.metadata()[entry_value.key_offset..][0..entry_value.key_len];
        return std.mem.order(u8, key, key_value);
    }

    pub fn validate(self: Reader) !void {
        _ = try self.validateAndCount(false);
    }

    fn indexChecksum(bytes: []const u8, comptime mapped: bool) u32 {
        if (!mapped) return Crc32.hash(bytes);
        var crc = Crc32.init();
        var rest = bytes;
        while (rest.len != 0) {
            const window = rest[0..@min(rest.len, mapped_read.max_advice_bytes)];
            var hint = mapped_read.advise(window);
            defer hint.release();
            crc.update(window);
            rest = rest[window.len..];
        }
        return crc.final();
    }

    // Streaming writers interleave runs of keys with much larger vector
    // arenas. Look ahead only across adjacent keys in the CRC-checked
    // directory. Never trust a later offset or length for slicing. Each row
    // still passes through entry() and entryKey() in the original order.
    fn keyRunEnd(self: Reader, row: usize, first: Entry) usize {
        const start = first.key_offset;
        const limit = start + @min(self.index_offset - start, mapped_read.max_advice_bytes);
        var end = @min(limit, start + first.key_len);
        var i = row + 1;
        while (i < self.count and end < limit) : (i += 1) {
            const raw = self.indexBytes()[i * index_entry_size ..][0..index_entry_size];
            if (readU64(raw[8..16]) != end) break;
            const len = readU32(raw[16..20]);
            if (len == 0 or len > limit - end) break;
            end += len;
        }
        return end;
    }

    fn validateAndCount(self: Reader, comptime mapped: bool) !?u64 {
        var hint: mapped_read.Hint = .{};
        defer if (mapped) hint.release();
        var hinted_end: usize = 0;
        var key_cursor = header_size + self.count * 4;
        var unique_bytes: ?u64 = 0;
        var previous: ?Writer.OrderingKey = null;
        for (0..self.count) |i| {
            const current = try self.entry(i);
            if (self.compact.len != 0) {
                if (current.key_offset != key_cursor) return error.CorruptedVectorBlock;
                key_cursor += current.key_len;
            }
            if (mapped and current.key_offset >= hinted_end) {
                hint.release();
                hinted_end = self.keyRunEnd(i, current);
                hint = mapped_read.advise(self.data[current.key_offset..hinted_end]);
            }
            const current_key = try self.entryKey(current);
            if (keyHash(current_key) != current.hash) return error.CorruptedVectorBlock;
            if ((current.hash & (@as(u64, self.shard_count) - 1)) != self.shard_id) return error.CorruptedVectorBlock;
            const ordering: Writer.OrderingKey = .{
                .hash = current.hash,
                .key = current_key,
                .source_sequence = current.source_sequence,
                .revision = current.revision,
            };
            if (previous) |old| if (compareOrdering(old, ordering) != .lt) return error.CorruptedVectorBlock;
            if (unique_bytes) |bytes| {
                // Equal hashes (including distinct colliding keys) use the
                // source store's full-key merge, as do overlays and tombstones.
                unique_bytes = if (current_key.len == 32 and current.flags & tombstone_flag == 0 and
                    (previous == null or previous.?.hash != current.hash))
                    std.math.add(u64, bytes, @as(u64, current.dims) * 4) catch null
                else
                    null;
            }
            previous = ordering;
        }
        if (self.compact.len != 0 and key_cursor != self.directory_offset) return error.CorruptedVectorBlock;
        return unique_bytes;
    }

    /// True when every live float16 entry can reconstruct its authoritative
    /// float32 source without consulting primary artifact storage.
    pub fn hasExactResiduals(self: Reader) bool {
        if (self.encoding == .float32) return true;
        for (0..self.count) |i| {
            const current = self.entryAssumeValidated(i);
            if ((current.flags & tombstone_flag) == 0 and current.residual_len == 0) return false;
        }
        return true;
    }
};

test "clustered projection arena preserves lookup exact residuals and single-copy size" {
    const alloc = std.testing.allocator;
    const Row = struct {
        key: [8]u8,
        vector: [65]f32,
        ordinal: u64,
        fn less(_: void, a: @This(), b: @This()) bool {
            const ah = keyHash(&a.key);
            const bh = keyHash(&b.key);
            return if (ah == bh) std.mem.order(u8, &a.key, &b.key) == .lt else ah < bh;
        }
    };
    var rows: [37]Row = undefined;
    for (&rows, 0..) |*row, i| {
        row.ordinal = i;
        std.mem.writeInt(u64, &row.key, i, .little);
        for (&row.vector, 0..) |*value, d| value.* = (@as(f32, @floatFromInt((i * 11 + d * 7) % 31)) - 15) / 13;
    }
    std.mem.sort(Row, &rows, {}, Row.less);
    for ([_]Encoding{ .float16, .float32 }) |encoding| {
        var normal = try Writer.initWithEncoding(alloc, 1, 0, 1, 10, encoding);
        defer normal.deinit();
        var clustered = try Writer.initWithEncoding(alloc, 1, 0, 1, 10, encoding);
        defer clustered.deinit();
        clustered.cluster_projections = true;
        for (&rows) |*row| {
            if (row.ordinal % 7 == 0) {
                try normal.appendTombstone(&row.key, 10, row.ordinal);
                try clustered.appendTombstone(&row.key, 10, row.ordinal);
            } else {
                try normal.appendVector(&row.key, 10, row.ordinal, &row.vector);
                try clustered.appendVector(&row.key, 10, row.ordinal, &row.vector);
            }
        }
        const a = try normal.build();
        defer alloc.free(a);
        const b = try clustered.build();
        defer alloc.free(b);
        try std.testing.expectEqual(a.len, b.len);
        try std.testing.expect(!std.mem.eql(u8, a, b));
        for ([_][]const u8{ a, b }) |block| {
            const native = try Reader.init(block);
            var image: std.ArrayList(u8) = .empty;
            defer image.deinit(alloc);
            try native.appendMetadata(alloc, &image, block.len);
            const split = try Reader.initWithMetadata(block, image.items, native.admissionChecksum());
            try std.testing.expectEqual(native.distinct_digest_vector_bytes, split.distinct_digest_vector_bytes);
            for (0..native.count) |i| {
                const id = native.sourceIdentityAt(i);
                try std.testing.expectEqualSlices(u8, id.key, split.sourceIdentityAt(i).key);
                try std.testing.expectEqual(native.indexHashAt(i), split.indexHashAt(i));
                try std.testing.expectEqual(native.sourceIndex(id.key, id.hash), split.sourceIndex(id.key, id.hash));
                try std.testing.expectEqualDeep(try native.locationAt(i), try split.locationAt(i));
                try std.testing.expectEqualDeep(try native.entryAt(i), try split.entryAt(i));
            }
            for ([_]Reader{ native, split }) |reader| {
                for (&rows) |*row| {
                    const found = try reader.get(&row.key, 10, row.ordinal);
                    if (row.ordinal % 7 == 0) {
                        try std.testing.expect(found == .tombstone);
                    } else {
                        var decoded: [65]f32 = undefined;
                        try std.testing.expectEqualSlices(f32, &row.vector, try found.vector.decodeExactInto(&decoded));
                    }
                }
            }
        }
    }
}

fn validShardCount(shard_count: u32) bool {
    return shard_count != 0 and std.math.isPowerOfTwo(shard_count);
}

fn compareOrdering(lhs: Writer.OrderingKey, rhs: Writer.OrderingKey) std.math.Order {
    if (lhs.hash != rhs.hash) return std.math.order(lhs.hash, rhs.hash);
    const key_order = std.mem.order(u8, lhs.key, rhs.key);
    if (key_order != .eq) return key_order;
    if (lhs.source_sequence != rhs.source_sequence) return std.math.order(lhs.source_sequence, rhs.source_sequence);
    return std.math.order(lhs.revision, rhs.revision);
}

fn appendU16(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: u16) !void {
    var buf: [2]u8 = undefined;
    writeU16(&buf, value);
    try out.appendSlice(alloc, &buf);
}

fn appendU32(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: u32) !void {
    var buf: [4]u8 = undefined;
    writeU32(&buf, value);
    try out.appendSlice(alloc, &buf);
}

fn appendU64(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), value: u64) !void {
    var buf: [8]u8 = undefined;
    writeU64(&buf, value);
    try out.appendSlice(alloc, &buf);
}

fn writeU16(out: []u8, value: u16) void {
    std.mem.writeInt(u16, out[0..2], value, .big);
}
fn writeU32(out: []u8, value: u32) void {
    std.mem.writeInt(u32, out[0..4], value, .big);
}
fn writeU64(out: []u8, value: u64) void {
    std.mem.writeInt(u64, out[0..8], value, .big);
}
fn readU16(bytes: []const u8) u16 {
    return std.mem.readInt(u16, bytes[0..2], .big);
}
fn readU32(bytes: []const u8) u32 {
    return std.mem.readInt(u32, bytes[0..4], .big);
}
fn readU64(bytes: []const u8) u64 {
    return std.mem.readInt(u64, bytes[0..8], .big);
}

test "reference column preserves full key, sequence, revision, offsets and lazy CRC" {
    const a = std.testing.allocator;
    var writer = try Writer.initWithEncoding(a, 1, 0, 1, 70000, .artifact_reference);
    defer writer.deinit();
    var keys = [_]u32{ 12, 23, 37 };
    std.mem.sort(u32, &keys, {}, struct {
        fn less(_: void, lhs: u32, rhs: u32) bool {
            return keyHash(std.mem.asBytes(&lhs)) < keyHash(std.mem.asBytes(&rhs));
        }
    }.less);
    const sequences = [_]u64{ 70000, 4465, 16020 };
    const revision = std.math.maxInt(u64);
    const digest: [32]u8 = @splat(41);
    for (&keys, 0..) |*k, i| {
        try writer.appendEncodedVector(std.mem.asBytes(k), sequences[i], revision - i, 768, &digest, 1);
    }
    const bytes = try writer.build();
    defer a.free(bytes);
    const native = try Reader.init(bytes);
    var prefixes: [keys.len * 2]u8 = undefined;
    const narrowed = try native.withHashPrefixes(&prefixes);
    var image: [Reader.reference_header + keys.len * Reader.reference_stride]u8 = undefined;
    try std.testing.expect(native.withReferenceColumn(&image) == null);
    try std.testing.expect(narrowed.withReferenceColumn(image[1..]) == null);
    const indexed = narrowed.withReferenceColumn(&image).?;
    for (&keys, 0..) |*k, i| {
        const key = std.mem.asBytes(k);
        const hash = keyHash(key);
        const range = indexed.prefixRange(hash);
        try std.testing.expectEqual(1, range.end - range.start);
        try std.testing.expectEqualDeep(try native.locationAt(i), try indexed.locateHashed(key, hash, sequences[i], revision - i));
        try std.testing.expect((try indexed.get(key, sequences[i] - 1, null)) == .missing);
        try std.testing.expectError(error.VectorBlockRevisionMismatch, indexed.get(key, 70000, 7));
        try std.testing.expect((try indexed.locateHashed(key, hash ^ 1, 70000, null)) == .missing);
        try std.testing.expect((try indexed.locateHashed("fake", hash, 70000, null)) == .missing);
        const row = (try indexed.get(key, 70000, null)).vector;
        try std.testing.expectEqualSlices(u8, &digest, row.bytes);
    }
    bytes[(try native.locationAt(1)).vector.vector_offset] ^= 1;
    try std.testing.expectError(error.VectorBlockPayloadChecksumMismatch, indexed.get(std.mem.asBytes(&keys[1]), 70000, null));
}

test "reference column falls back for history, tombstones, heterogeneous rows and wide sequences" {
    const a = std.testing.allocator;
    const digest: [32]u8 = @splat(17);
    for (0..4) |i| {
        var writer = try Writer.initWithEncoding(a, 1, 0, 1, 70000, .artifact_reference);
        defer writer.deinit();
        try writer.appendEncodedVector("doc", 1, 12, 768, &digest, 1);
        switch (i) {
            0 => try writer.appendEncodedVector("doc", 2, 13, 768, &digest, 1),
            1 => try writer.appendTombstone("doc", 2, 13),
            2 => try writer.appendEncodedVector("doc", 2, 13, 384, &digest, 1),
            else => try writer.appendEncodedVector("doc", 65537, 13, 768, &digest, 1),
        }
        const bytes = try writer.build();
        defer a.free(bytes);
        const native = try Reader.init(bytes);
        var prefixes: [4]u8 = undefined;
        const narrowed = try native.withHashPrefixes(&prefixes);
        var image: [Reader.reference_header + 2 * Reader.reference_stride]u8 = undefined;
        const candidate = narrowed.withReferenceColumn(&image);
        try std.testing.expectEqual(i == 0, candidate != null);
        const indexed = candidate orelse narrowed;
        for ([_]u64{ 0, 1, 2, 70000 }) |seq|
            try std.testing.expectEqualDeep(try native.locateHashed("doc", keyHash("doc"), seq, null), try indexed.locateHashed("doc", keyHash("doc"), seq, null));
    }
}

test "vector block planned admission checks the full directory and bounded key runs" {
    const count = mapped_read.max_advice_bytes / index_entry_size + 2;
    var writer = try Writer.init(std.testing.allocator, 1, 0, 1, count);
    defer writer.deinit();
    const key = "01234567890123456789012345678901";
    for (0..count) |i| try writer.appendVector(key, i + 1, i + 1, &.{1});
    const encoded = try writer.build();
    defer std.testing.allocator.free(encoded);
    const data = try std.heap.page_allocator.alloc(u8, encoded.len);
    defer std.heap.page_allocator.free(data);
    @memcpy(data, encoded);
    const mapped = @as([]align(std.heap.page_size_min) u8, @alignCast(data));
    const reader = try Reader.initMapped(mapped);
    const native = try Reader.init(encoded);
    try std.testing.expectEqual(native.admissionChecksum(), reader.admissionChecksum());
    try std.testing.expectEqualDeep(try native.locationAt(count - 1), try reader.locationAt(count - 1));
    const first = try reader.entry(0);
    const last = try reader.entry(count - 1);
    try std.testing.expectEqual(last.key_offset + last.key_len, reader.keyRunEnd(0, first));
    // A corrupt or discontinuous later offset must never expand a hint.
    const next = data[reader.index_offset + index_entry_size + 8 ..][0..8];
    writeU64(next, std.math.maxInt(u64));
    try std.testing.expectEqual(first.key_offset + first.key_len, reader.keyRunEnd(0, first));
    @memcpy(data, encoded);
    data[data.len - footer_size - 1] ^= 1;
    try std.testing.expectError(error.VectorBlockIndexChecksumMismatch, Reader.initMapped(mapped));
    @memcpy(data, encoded);
    data[last.key_offset] ^= 1;
    try std.testing.expectError(error.VectorBlockKeyChecksumMismatch, Reader.initMapped(mapped));
    @memcpy(data, encoded);
    data[last.vector_offset] ^= 1;
    const damaged = try Reader.initMapped(mapped);
    try std.testing.expectError(error.VectorBlockPayloadChecksumMismatch, damaged.get(key, count, count));
}

test "vector block preserves generation revisions and tombstones" {
    const alloc = std.testing.allocator;
    const shard_count: u32 = 1;
    var writer = try Writer.init(alloc, 7, 0, shard_count, 30);
    defer writer.deinit();
    try writer.appendVector("artifact-a", 10, 1, &.{ 1.0, 2.0, 3.0 });
    try writer.appendVector("artifact-a", 20, 2, &.{ 4.0, 5.0, 6.0 });
    try writer.appendTombstone("artifact-a", 30, 3);
    const encoded = try writer.build();
    defer alloc.free(encoded);

    const reader = try Reader.init(encoded);
    try std.testing.expectEqual(@as(u64, 7), reader.generation);
    try std.testing.expectEqual(@as(u64, 30), reader.covered_source_sequence);
    const first_entry = try reader.entry(0);
    const second_entry = try reader.entry(1);
    const tombstone_entry = try reader.entry(2);
    // Admission walks every key. Keep that compact region wholly before the
    // aligned vector arena so validation cannot fault vector payload pages in.
    try std.testing.expect(first_entry.key_offset + first_entry.key_len <= second_entry.key_offset);
    try std.testing.expect(second_entry.key_offset + second_entry.key_len <= tombstone_entry.key_offset);
    try std.testing.expect(tombstone_entry.key_offset + tombstone_entry.key_len <= first_entry.vector_offset);
    try std.testing.expectEqual(first_entry.vector_offset + 3 * @sizeOf(f32), second_entry.vector_offset);
    try std.testing.expect(second_entry.vector_offset + 3 * @sizeOf(f32) <= reader.index_offset);
    const old = try reader.get("artifact-a", 15, 1);
    try std.testing.expectEqual(@as(u64, 10), old.vector.source_sequence);
    try std.testing.expectEqualSlices(f32, &.{ 1.0, 2.0, 3.0 }, old.vector.vectorView().?);
    const old_hashed = try reader.getHashed("artifact-a", keyHash("artifact-a"), 15, 1);
    try std.testing.expectEqual(@as(u64, 10), old_hashed.vector.source_sequence);
    try std.testing.expectEqualSlices(f32, &.{ 1.0, 2.0, 3.0 }, old_hashed.vector.vectorView().?);
    try std.testing.expectEqual(@as(u64, 2), (try reader.get("artifact-a", 25, null)).vector.revision);
    try std.testing.expectEqual(@as(u64, 3), (try reader.get("artifact-a", 30, null)).tombstone.revision);
    try std.testing.expectError(error.VectorBlockRevisionMismatch, reader.get("artifact-a", 25, 1));
    try std.testing.expect((try reader.get("missing", 30, null)) == .missing);
}

test "vector block rejects wrapped index regions before slicing" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc, 1, 0, 1, 1);
    defer writer.deinit();
    try writer.appendVector("artifact", 1, 1, &.{1});
    const encoded = try writer.build();
    defer alloc.free(encoded);

    const footer = encoded[encoded.len - footer_size ..];
    writeU64(footer[0..8], std.math.maxInt(u64) - 31);
    writeU64(footer[8..16], 1);
    writeU32(footer[48..52], Crc32.hash(footer[0..48]));
    try std.testing.expectError(error.CorruptedVectorBlock, Reader.init(encoded));
}

test "vector block float16 projection round trips through explicit encoding" {
    const alloc = std.testing.allocator;
    var writer = try Writer.initWithEncoding(alloc, 9, 0, 1, 1, .float16);
    defer writer.deinit();
    try writer.appendVector("artifact-a", 1, 7, &.{ 0.125, -0.33325, 4.5 });
    const encoded = try writer.build();
    defer alloc.free(encoded);

    const reader = try Reader.init(encoded);
    try std.testing.expectEqual(Encoding.float16, reader.encoding);
    const value = (try reader.get("artifact-a", 1, 7)).vector;
    try std.testing.expect(value.vectorView() == null);
    try std.testing.expectEqual(@as(usize, 3 * @sizeOf(f16)), value.bytes.len);
    var decoded: [3]f32 = undefined;
    const view = try value.decodeInto(&decoded);
    try std.testing.expectApproxEqAbs(@as(f32, 0.125), view[0], 0.0005);
    try std.testing.expectApproxEqAbs(@as(f32, -0.33325), view[1], 0.0005);
    try std.testing.expectApproxEqAbs(@as(f32, 4.5), view[2], 0.0005);
    const error_norm = value.quantization_error_norm orelse return error.TestExpectedQuantizationMetadata;
    const decoded_norm_lower = value.decoded_norm_lower_bound orelse return error.TestExpectedQuantizationMetadata;
    var actual_error_squared: f64 = 0;
    var actual_decoded_norm_squared: f64 = 0;
    for (view, [_]f32{ 0.125, -0.33325, 4.5 }) |decoded_value, source_value| {
        const component_error = source_value - decoded_value;
        actual_error_squared += @as(f64, component_error) * component_error;
        actual_decoded_norm_squared += @as(f64, decoded_value) * decoded_value;
    }
    try std.testing.expect(@sqrt(actual_error_squared) <= error_norm);
    try std.testing.expect(decoded_norm_lower <= @sqrt(actual_decoded_norm_squared));
    try std.testing.expect(reader.hasExactResiduals());
    var exact: [3]f32 = undefined;
    const exact_view = try value.decodeExactInto(&exact);
    for (exact_view, [_]f32{ 0.125, -0.33325, 4.5 }) |found, expected| {
        try std.testing.expectEqual(@as(u32, @bitCast(expected)), @as(u32, @bitCast(found)));
    }
}

test "vector block residual reconstructs adversarial float32 bits exactly" {
    const alloc = std.testing.allocator;
    const source = [_]f32{
        0.0,
        @bitCast(@as(u32, 0x80000000)),
        @bitCast(@as(u32, 1)),
        @bitCast(@as(u32, 0x80000001)),
        0.33333334,
        -12_345.678,
        100_000.0,
        -250_000.0,
        std.math.floatMax(f32),
    };
    var writer = try Writer.initWithEncoding(alloc, 1, 0, 1, 1, .float16);
    defer writer.deinit();
    try writer.appendVector("artifact-a", 1, 1, &source);
    const block = try writer.build();
    defer alloc.free(block);

    const reader = try Reader.init(block);
    try std.testing.expect(reader.hasExactResiduals());
    const value = (try reader.get("artifact-a", 1, 1)).vector;
    try std.testing.expect(value.exact_residual != null);
    var exact: [source.len]f32 = undefined;
    const decoded = try value.decodeExactInto(&exact);
    for (source, decoded) |expected, found| {
        try std.testing.expectEqual(@as(u32, @bitCast(expected)), @as(u32, @bitCast(found)));
    }
}

test "vector block keeps pre-encoded float16 bounded until residual is supplied" {
    const alloc = std.testing.allocator;
    const source = [_]f32{ 0.1, -0.2, 0.3 };
    var payload: [source.len * @sizeOf(f16)]u8 = undefined;
    const encoded = try encodeVectorIntoWithStats(.float16, &source, &payload);
    var writer = try Writer.initWithEncoding(alloc, 1, 0, 1, 1, .float16);
    defer writer.deinit();
    try writer.appendEncodedVectorWithStats("artifact-a", 1, 1, source.len, &payload, encoded.scale, encoded.quantization);
    const block = try writer.build();
    defer alloc.free(block);
    const reader = try Reader.init(block);
    try std.testing.expect(!reader.hasExactResiduals());
    var scratch: [source.len]f32 = undefined;
    try std.testing.expectError(
        error.ExactVectorResidualMissing,
        (try reader.get("artifact-a", 1, 1)).vector.decodeExactInto(&scratch),
    );
}

test "vector block reader rejects superseded and future formats" {
    const alloc = std.testing.allocator;
    var writer = try Writer.initWithEncoding(alloc, 9, 0, 1, 1, .float16);
    defer writer.deinit();
    try writer.appendVector("artifact-a", 1, 7, &.{ 0.125, -0.33325, 4.5 });
    const encoded = try writer.build();
    defer alloc.free(encoded);
    for ([_]u16{ 0, 1, 2, 3, version + 1 }) |unsupported| {
        writeU16(encoded[8..10], unsupported);
        try std.testing.expectError(error.UnsupportedVectorBlockVersion, Reader.init(encoded));
    }
}

test "vector block admission rejects invalid projection metadata" {
    const alloc = std.testing.allocator;
    var writer = try Writer.initWithEncoding(alloc, 1, 0, 1, 1, .float16);
    defer writer.deinit();
    try writer.appendVector("artifact-a", 1, 1, &.{ 1.0, 2.0 });
    const encoded = try writer.build();
    defer alloc.free(encoded);
    const reader = try Reader.init(encoded);
    writeU32(encoded[reader.index_offset + 64 ..][0..4], @bitCast(std.math.nan(f32)));
    const footer = encoded[encoded.len - footer_size ..];
    writeU32(footer[32..36], Crc32.hash(encoded[reader.index_offset .. encoded.len - footer_size]));
    writeU32(footer[48..52], Crc32.hash(footer[0..48]));
    try std.testing.expectError(error.CorruptedVectorBlock, Reader.init(encoded));
}

test "vector block float16 projection scales values outside its native finite domain" {
    const alloc = std.testing.allocator;
    var writer = try Writer.initWithEncoding(alloc, 1, 0, 1, 1, .float16);
    defer writer.deinit();
    try writer.appendVector("artifact-a", 1, 1, &.{ 100_000.0, -250_000.0 });
    const encoded = try writer.build();
    defer alloc.free(encoded);
    const reader = try Reader.init(encoded);
    const value = (try reader.get("artifact-a", 1, 1)).vector;
    try std.testing.expect(value.scale > 1);
    try std.testing.expect(value.quantization_error_norm != null);
    try std.testing.expect(value.decoded_norm_lower_bound != null);
    var decoded: [2]f32 = undefined;
    const view = try value.decodeInto(&decoded);
    try std.testing.expectApproxEqRel(@as(f32, 100_000.0), view[0], 0.001);
    try std.testing.expectApproxEqRel(@as(f32, -250_000.0), view[1], 0.001);
}

test "vector block accepts validated pre-encoded payload without changing representation" {
    const alloc = std.testing.allocator;
    const source = [_]f32{ 100_000.0, -250_000.0, 6.0 };
    var payload: [source.len * @sizeOf(f16)]u8 = undefined;
    const scale = try encodeVectorInto(.float16, &source, &payload);

    var writer = try Writer.initWithEncoding(alloc, 1, 0, 1, 1, .float16);
    defer writer.deinit();
    try writer.appendEncodedVector("artifact-a", 1, 1, source.len, &payload, scale);
    const block = try writer.build();
    defer alloc.free(block);

    const value = (try (try Reader.init(block)).get("artifact-a", 1, 1)).vector;
    try std.testing.expectEqual(scale, value.scale);
    try std.testing.expectEqualSlices(u8, &payload, value.bytes);
    try std.testing.expect(value.quantization_error_norm != null);
    try std.testing.expect(value.decoded_norm_lower_bound != null);
    var decoded: [source.len]f32 = undefined;
    const actual = try value.decodeInto(&decoded);
    for (source, actual) |expected, found| try std.testing.expectApproxEqRel(expected, found, 0.001);
}

test "vector block rejects malformed pre-encoded payload before writer mutation" {
    const alloc = std.testing.allocator;
    var writer = try Writer.initWithEncoding(alloc, 1, 0, 1, 1, .float16);
    defer writer.deinit();
    try std.testing.expectError(
        error.InvalidEncodedVectorLength,
        writer.appendEncodedVector("artifact-a", 1, 1, 2, &.{0}, 1),
    );
    var non_finite: [2]u8 = undefined;
    std.mem.writeInt(u16, &non_finite, @bitCast(std.math.inf(f16)), .little);
    try std.testing.expectError(
        error.InvalidVectorComponent,
        writer.appendEncodedVector("artifact-a", 1, 1, 1, &non_finite, 1),
    );
    try writer.appendVector("artifact-a", 1, 1, &.{1.0});
    const block = try writer.build();
    defer alloc.free(block);
    _ = try Reader.init(block);
}

test "vector block rejects non-finite components before mutating writer state" {
    const alloc = std.testing.allocator;
    var writer = try Writer.initWithEncoding(alloc, 1, 0, 1, 1, .float16);
    defer writer.deinit();
    try std.testing.expectError(error.InvalidVectorComponent, writer.appendVector("artifact-a", 1, 1, &.{std.math.nan(f32)}));
    try writer.appendVector("artifact-a", 1, 1, &.{1.0});
    const encoded = try writer.build();
    defer alloc.free(encoded);
    _ = try Reader.init(encoded);
}

test "vector block validates shards and entry ordering" {
    const alloc = std.testing.allocator;
    const key = "artifact-for-shard";
    const shard_count: u32 = 8;
    const shard_id = try shardForKey(key, shard_count);
    var writer = try Writer.init(alloc, 1, shard_id, shard_count, 5);
    defer writer.deinit();
    try writer.appendVector(key, 5, 1, &.{ 0.25, -0.5 });
    try std.testing.expectError(error.OutOfOrderVectorBlockEntry, writer.appendVector(key, 5, 1, &.{1.0}));
    try std.testing.expectError(error.VectorBlockSequenceBeyondCoverage, writer.appendVector(key, 6, 2, &.{1.0}));

    const wrong_shard = (shard_id + 1) % shard_count;
    var wrong = try Writer.init(alloc, 1, wrong_shard, shard_count, 5);
    defer wrong.deinit();
    try std.testing.expectError(error.WrongVectorBlockShard, wrong.appendVector(key, 5, 1, &.{1.0}));
}

test "vector block detects lazy vector corruption" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc, 1, 0, 1, 1);
    defer writer.deinit();
    try writer.appendVector("artifact-a", 1, 1, &.{ 1.0, 2.0 });
    const encoded = try writer.build();
    defer alloc.free(encoded);
    const pristine = try Reader.init(encoded);
    const value = (try pristine.get("artifact-a", 1, null)).vector;
    encoded[@intFromPtr(value.bytes.ptr) - @intFromPtr(encoded.ptr)] ^= 0xff;
    const reader = try Reader.init(encoded);
    try std.testing.expectError(error.VectorBlockPayloadChecksumMismatch, reader.get("artifact-a", 1, null));
}

test "vector block detects residual corruption lazily" {
    const alloc = std.testing.allocator;
    var writer = try Writer.initWithEncoding(alloc, 1, 0, 1, 1, .float16);
    defer writer.deinit();
    try writer.appendVector("artifact-a", 1, 1, &.{ 0.1, -0.2, 0.3 });
    const encoded = try writer.build();
    defer alloc.free(encoded);
    const pristine = try Reader.init(encoded);
    const residual = (try pristine.get("artifact-a", 1, null)).vector.exact_residual.?;
    encoded[@intFromPtr(residual.ptr) - @intFromPtr(encoded.ptr)] ^= 0xff;
    const reader = try Reader.init(encoded);
    try std.testing.expectError(error.VectorBlockResidualChecksumMismatch, reader.get("artifact-a", 1, null));
}

test "vector block admission identity survives eviction without consulting either mapping" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc, 5, 0, 1, 3);
    defer writer.deinit();
    try writer.appendVector("abc", 1, 7, &.{ 1, 2 });
    const raw = try writer.build();
    defer alloc.free(raw);
    const native = try Reader.init(raw);
    const expected = native.admissionChecksum();
    var image: std.ArrayList(u8) = .empty;
    defer image.deinit(alloc);
    try native.appendMetadata(alloc, &image, 1024);
    const compact = try Reader.initWithMetadata(raw, image.items, expected);

    // Poison only after admission to detect any later mapped header access.
    // A fresh open must still reject both corrupted images.
    raw[36] ^= 1;
    image.items[36] ^= 1;
    try std.testing.expectError(error.VectorBlockHeaderChecksumMismatch, Reader.init(raw));
    try std.testing.expectError(error.VectorBlockHeaderChecksumMismatch, Reader.initWithMetadata(raw, image.items, expected));
    try std.testing.expectEqual(expected, native.admissionChecksum());
    try std.testing.expectEqual(expected, compact.admissionChecksum());
}

test "compact vector metadata requires the exact descriptor and canonical key spans" {
    const alloc = std.testing.allocator;
    var writer = try Writer.init(alloc, 5, 0, 1, 3);
    defer writer.deinit();
    try writer.appendVector("abc", 1, 7, &.{ 1, 2 });
    try writer.appendTombstone("abc", 2, 8);
    const raw = try writer.build();
    defer alloc.free(raw);
    const reader = try Reader.init(raw);
    const crc = reader.admissionChecksum();
    var image: std.ArrayList(u8) = .empty;
    defer image.deinit(alloc);
    try reader.appendMetadata(alloc, &image, 1024);
    const size = image.items.len;
    try std.testing.expectError(error.MetadataTooLarge, reader.appendMetadata(alloc, &image, 2 * size - 1));
    try std.testing.expectEqual(size, image.items.len);
    const bytes = image.items;
    try std.testing.expectError(error.VectorBlockDescriptorMismatch, Reader.initWithMetadata(raw, bytes, crc ^ 1));
    try std.testing.expectError(error.CorruptedVectorBlock, Reader.initWithMetadata(raw[1..], bytes, crc));
    for (0..size) |n| {
        if (Reader.initWithMetadata(raw, bytes[0..n], crc)) |_| return error.AcceptedTruncation else |_| {}
    }
    const p = header_size + 4;
    const off = readU32(bytes[p..][0..4]);
    for ([_]u32{ 0, off - 3, std.math.maxInt(u32) }) |bad| {
        writeU32(bytes[p..][0..4], bad);
        try std.testing.expectError(error.CorruptedVectorBlock, Reader.initWithMetadata(raw, bytes, crc));
    }
    writeU32(bytes[p..][0..4], off);
    bytes[off] ^= 1;
    try std.testing.expectError(error.VectorBlockKeyChecksumMismatch, Reader.initWithMetadata(raw, bytes, crc));
    bytes[off] ^= 1;
    const split = try Reader.initWithMetadata(raw, bytes, crc);
    // Poison native metadata to catch accidental fallback in lookup paths.
    @memset(raw[reader.index_offset..], 0);
    @memset(raw[0..header_size], 0);
    try std.testing.expect((try split.get("abc", 1, 7)) == .vector);
    try std.testing.expect((try split.get("abc", 2, 8)) == .tombstone);
    try std.testing.expect((try split.get("abc", 0, null)) == .missing);
    try std.testing.expect((try split.get("xyz", 3, null)) == .missing);
    try std.testing.expectEqual(crc, split.admissionChecksum());
    try split.validate();
}

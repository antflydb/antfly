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

// Storage-agnostic tensor store abstraction.
//
// This is the next layer above WeightSource: model/session code can ask what
// kind of store backs a model directory, retrieve GGUF metadata if present,
// and obtain a WeightSource for eager dense backends when supported.

const std = @import("std");
const builtin = @import("builtin");
const compat = @import("../io/compat.zig");
const manifest_mod = @import("manifest.zig");
const weight_source_mod = @import("weight_source.zig");
const DType = @import("../backends/tensor.zig").DType;
const gguf_mod = @import("../gguf/root.zig");
const c_file = if (builtin.os.tag == .freestanding) struct {
    pub const MmapRegion = struct {
        data: []u8 = &.{},
        /// Never read: `init` always fails, so no region exists here.
        fd: std.posix.fd_t = undefined,

        pub fn init(_: std.mem.Allocator, _: []const u8) !MmapRegion {
            return error.UnsupportedOnFreestanding;
        }

        pub fn deinit(_: *MmapRegion) void {}

        pub fn adviseSequentialPrefix(_: *MmapRegion, _: usize) void {}

        pub fn discardFileRange(_: *MmapRegion, _: usize, _: usize) void {}

        pub fn preserveFileCacheOnDeinit(_: *MmapRegion) void {}
    };

    pub fn readRegion(_: std.mem.Allocator, _: []const u8, _: u64, _: usize) ![]u8 {
        return error.UnsupportedOnFreestanding;
    }
} else @import("../util/c_file.zig");

/// The mapped file's descriptor, for the native repack's `pread` of raw
/// blocks (`QuantizedStorage.raw_file_fd`). Null where there are no mappings
/// or descriptors (the browser), which keeps that path off.
fn rawFileFd(region: ?c_file.MmapRegion) ?std.posix.fd_t {
    if (comptime builtin.os.tag == .freestanding) return null else return if (region) |mapped| mapped.fd else null;
}

pub const StoreKind = enum {
    safetensors,
    gguf,
};

pub const LazyTensorRef = struct {
    name: []const u8,
    source_name: ?[]const u8 = null,
    byte_len: usize = 0,
    quantized: bool = false,
    packed_expert_index: ?u32 = null,
    packed_expert_count: u32 = 0,
    /// With `packed_expert_index`: load that expert as a standalone 2D
    /// quantized tensor (its own contiguous bytes, no packed view), for a
    /// backend whose linears take only plain matrices.
    expert_slice: bool = false,
    fused_gate_up: bool = false,
    /// For fused gate+up tensors: 0 = first half (w1/gate), 1 = second half (w3/up).
    fused_gate_up_index: u8 = 0,

    gguf_dense: ?struct { store: *const GgufStore, index: usize } = null,

    pub fn deinit(self: *LazyTensorRef, allocator: std.mem.Allocator) void {
        allocator.free(self.name);
        if (self.source_name) |source_name| allocator.free(source_name);
        self.* = .{
            .name = &.{},
            .source_name = null,
            .byte_len = 0,
            .quantized = false,
            .packed_expert_index = null,
            .packed_expert_count = 0,
        };
    }
};

pub const TensorRangeRef = struct {
    name: []const u8,
    path: []const u8,
    byte_offset: u64,
    byte_len: usize,
    dtype: DType,
    shape: []const i64,
    owned_path: ?[]u8 = null,

    pub fn deinit(self: *TensorRangeRef, allocator: std.mem.Allocator) void {
        if (self.owned_path) |path| allocator.free(path);
        self.* = .{
            .name = &.{},
            .path = &.{},
            .byte_offset = 0,
            .byte_len = 0,
            .dtype = .f32,
            .shape = &.{},
            .owned_path = null,
        };
    }
};

pub const StorageVisitor = @import("../execution/storage_inventory.zig").Visitor;
fn visitSafetensorsStorage(reader: *const @import("safetensors.zig").MMapReader, visitor: StorageVisitor) !void {
    try visitor.visit(reader.file_bytes, if (reader.mmap_region != null) .mapped_file else if (reader.file_storage_owned) .owned_heap else .borrowed_bytes);
}

pub const TensorStore = struct {
    ptr: *anyopaque,
    vtable: *const VTable,

    pub const VTable = struct {
        visitStorageSpans: ?*const fn (*anyopaque, StorageVisitor) anyerror!void = null,
        kind: *const fn (*anyopaque) StoreKind,
        weightSource: *const fn (*anyopaque) anyerror!?weight_source_mod.WeightSource,
        describeTensor: *const fn (*anyopaque, allocator: std.mem.Allocator, name: []const u8) anyerror!LazyTensorRef,
        describeTensorRange: *const fn (*anyopaque, allocator: std.mem.Allocator, name: []const u8) anyerror!?TensorRangeRef,
        loadTensorRef: *const fn (*anyopaque, tensor_ref: *const LazyTensorRef) anyerror!weight_source_mod.LoadedWeight,
        loadQuantizedStorageRef: *const fn (*anyopaque, tensor_ref: *const LazyTensorRef) anyerror!?weight_source_mod.QuantizedStorage,
        discardTensorFileCache: *const fn (*anyopaque, name: []const u8) void,
        preserveFileCacheOnDeinit: *const fn (*anyopaque) void,
        ggufFile: *const fn (*anyopaque) ?*const gguf_mod.format.File,
        deinit: *const fn (*anyopaque) void,
    };

    /// Exact canonical model mapping, owned until this store closes. Callers
    /// synchronize lazy shard publication; copied/custom tables grant no pin.
    pub fn ownsMappedStorageSpan(self: TensorStore, mapped: []const u8) bool {
        if (self.vtable != &SafetensorsStore.vtable and self.vtable != &ShardedSafetensorsStore.vtable and
            self.vtable != &GgufStore.vtable and self.vtable != &CompositeGlinerStore.vtable and
            self.vtable != &CompositeProjectorStore.vtable) return false;
        const Match = struct {
            target: []const u8,
            found: bool = false,
            fn visit(ctx: *anyopaque, bytes: []const u8, class: @import("../execution/storage_inventory.zig").Class) !void {
                const state: *@This() = @ptrCast(@alignCast(ctx));
                if (class == .mapped_file and bytes.ptr == state.target.ptr and bytes.len == state.target.len) state.found = true;
            }
        };
        var match = Match{ .target = mapped };
        _ = self.visitStorageSpans(.{ .ptr = &match, .visit_fn = Match.visit }) catch return false;
        return match.found;
    }
    /// Caller synchronizes with lazy shard opening. Custom stores report
    /// unsupported rather than exposing a logical-size estimate as ownership.
    pub fn visitStorageSpans(self: TensorStore, visitor: StorageVisitor) !bool {
        const visit = self.vtable.visitStorageSpans orelse return false;
        try visit(self.ptr, visitor);
        return true;
    }

    pub const Float32Footprint = struct {
        bytes: usize = 0,
        largest_tensor_bytes: usize = 0,
        mapped_f32_alias_bytes: usize = 0,

        fn addShape(self: *@This(), shape: anytype, encoded: usize) !void {
            var count: usize = 1;
            for (shape) |axis| count = std.math.mul(usize, count, std.math.cast(usize, axis) orelse return error.ResourceLimitExceeded) catch return error.ResourceLimitExceeded;
            const bytes = @max(encoded, std.math.mul(usize, count, 4) catch return error.ResourceLimitExceeded);
            self.bytes = std.math.add(usize, self.bytes, bytes) catch return error.ResourceLimitExceeded;
            self.largest_tensor_bytes = @max(self.largest_tensor_bytes, bytes);
        }
        fn merge(self: *@This(), other: @This()) !void {
            self.mapped_f32_alias_bytes = std.math.add(usize, self.mapped_f32_alias_bytes, other.mapped_f32_alias_bytes) catch return error.ResourceLimitExceeded;
            self.bytes = std.math.add(usize, self.bytes, other.bytes) catch return error.ResourceLimitExceeded;
            self.largest_tensor_bytes = @max(self.largest_tensor_bytes, other.largest_tensor_bytes);
        }
    };

    /// Representation bounds from the same opened inventory. Reads headers,
    /// including lazy shard headers, without decoding any tensor payload.
    pub fn float32Footprint(self: TensorStore, allocator: std.mem.Allocator) anyerror!Float32Footprint {
        var result = Float32Footprint{};
        if (self.vtable == &CompositeGlinerStore.vtable) {
            const owner: *CompositeGlinerStore = @ptrCast(@alignCast(self.ptr));
            try result.merge(try owner.encoder.tensorStore().float32Footprint(allocator));
            if (owner.head_safetensors) |head| try result.merge(try head.tensorStore().float32Footprint(allocator));
            if (owner.head_gguf) |head| try result.merge(try head.tensorStore().float32Footprint(allocator));
            return result;
        }
        if (self.vtable == &CompositeProjectorStore.vtable) {
            const owner: *CompositeProjectorStore = @ptrCast(@alignCast(self.ptr));
            try result.merge(try owner.primary.tensorStore().float32Footprint(allocator));
            try result.merge(try owner.projector.tensorStore().float32Footprint(allocator));
            return result;
        }
        if (self.ggufFile()) |file| {
            for (file.tensors) |tensor| {
                const encoded = gguf_mod.tensor_types.byteLen(tensor.tensor_type, tensor.dimensions) orelse return error.UnsupportedTensorType;
                try result.addShape(tensor.dimensions, std.math.cast(usize, encoded) orelse return error.ResourceLimitExceeded);
            }
            return result;
        }
        const source = (try self.weightSource()) orelse return error.UnsupportedTensorStore;
        const names = try source.listNames(allocator);
        defer allocator.free(names);
        for (names) |name| {
            var range = (try self.describeTensorRange(allocator, name)) orelse return error.UnsupportedTensorStore;
            defer range.deinit(allocator);
            try result.addShape(range.shape, range.byte_len);
            const aliased = if (self.vtable == &SafetensorsStore.vtable) alias: {
                const owner: *SafetensorsStore = @ptrCast(@alignCast(self.ptr));
                break :alias try owner.source.reader.mappedF32Bytes(name);
            } else if (self.vtable == &ShardedSafetensorsStore.vtable) alias: {
                const owner: *ShardedSafetensorsStore = @ptrCast(@alignCast(self.ptr));
                const resolved = try owner.source.reader.findTensorMeta(name);
                break :alias try resolved.reader.mappedF32Bytes(name);
            } else 0;
            result.mapped_f32_alias_bytes = std.math.add(usize, result.mapped_f32_alias_bytes, aliased) catch return error.ResourceLimitExceeded;
        }
        return result;
    }

    /// Optional auxiliary checkpoint inventory. The default weight source
    /// keeps its existing primary namespace; compiled media stages explicitly
    /// register these operands under the same source/storage lifetime.
    pub fn auxiliaryTensorNames(self: TensorStore, allocator: std.mem.Allocator) !?[][]const u8 {
        if (self.vtable != &CompositeProjectorStore.vtable) return null;
        const owner: *CompositeProjectorStore = @ptrCast(@alignCast(self.ptr));
        return try ggufListNames(owner.projector, allocator);
    }

    /// Borrowed companion metadata. Numerical operands still enter through
    /// the registered weight source and its ordinary acquisition controls.
    pub fn auxiliaryGgufStore(self: TensorStore) ?*GgufStore {
        if (self.vtable != &CompositeProjectorStore.vtable) return null;
        const owner: *CompositeProjectorStore = @ptrCast(@alignCast(self.ptr));
        return owner.projector;
    }

    pub fn resolvesAuxiliaryTensor(self: TensorStore, source: *const GgufStore, name: []const u8) bool {
        if (self.vtable != &CompositeProjectorStore.vtable) return false;
        const owner: *CompositeProjectorStore = @ptrCast(@alignCast(self.ptr));
        return owner.projector == source and owner.hasProjectorTensor(name);
    }

    pub const MappedGgufDense = struct {
        mapping: []const u8,
        payload: []const u8,
        dimensions: []const u64,
        dtype: DType,
        name: []const u8,

        pub fn matches(self: MappedGgufDense, actual: *const @import("../backends/tensor.zig").Tensor) bool {
            const mapping = actual.mmap_source_bytes orelse return false;
            if (actual.owns_data or actual.dtype != self.dtype or !std.mem.eql(u8, actual.name, self.name) or
                mapping.ptr != self.mapping.ptr or mapping.len != self.mapping.len or
                actual.data.ptr != self.payload.ptr or actual.data.len != self.payload.len or
                actual.shape.len != self.dimensions.len) return false;
            for (actual.shape, 0..) |axis, i| {
                if ((std.math.cast(u64, axis) orelse return false) != self.dimensions[actual.shape.len - 1 - i]) return false;
            }
            return true;
        }
    };

    /// Resolve one exact immutable GGUF extent without a catalog scan or
    /// payload materialization. The caller retains this store during use.
    pub fn mappedGgufDense(self: TensorStore, ref: *const LazyTensorRef) ?MappedGgufDense {
        if (ref.quantized or ref.packed_expert_index != null or ref.packed_expert_count != 0 or
            ref.fused_gate_up or ref.fused_gate_up_index != 0) return null;
        const name = ref.source_name orelse ref.name;
        if (!std.mem.eql(u8, name, ref.name)) return null;
        const descriptor = ref.gguf_dense orelse return null;
        const source = descriptor.store;
        if (self.vtable == &GgufStore.vtable) {
            if (self.ptr != @as(*const anyopaque, @ptrCast(source))) return null;
        } else if (self.vtable == &CompositeProjectorStore.vtable) {
            const composite: *const CompositeProjectorStore = @ptrCast(@alignCast(self.ptr));
            if (source != composite.primary and source != composite.projector) return null;
        } else return null;
        if (source.mmap_region == null or descriptor.index >= source.parsed.tensors.len) return null;
        const tensor = &source.parsed.tensors[descriptor.index];
        if (!std.mem.eql(u8, tensor.name, name)) return null;
        const dtype = ggufDenseTensorDType(tensor.tensor_type) orelse return null;
        const bytes = gguf_mod.tensor_types.byteLen(tensor.tensor_type, tensor.dimensions) orelse return null;
        if (ref.byte_len != bytes) return null;
        const offset = std.math.cast(usize, tensor.data_offset) orelse return null;
        const raw = source.rawData();
        if (offset > raw.len or ref.byte_len > raw.len - offset) return null;
        const payload = raw[offset..][0..ref.byte_len];
        if (@intFromPtr(payload.ptr) % dtype.byteSize() != 0) return null;
        return .{ .mapping = raw, .payload = payload, .dimensions = tensor.dimensions, .dtype = dtype, .name = tensor.name };
    }

    pub fn matchesMappedGgufF32(self: TensorStore, ref: *const LazyTensorRef, actual: *const @import("../backends/tensor.zig").Tensor) bool {
        if (actual.dtype != .f32) return false;
        const expected = self.mappedGgufDense(ref) orelse return false;
        return expected.matches(actual);
    }

    pub fn kind(self: TensorStore) StoreKind {
        return self.vtable.kind(self.ptr);
    }

    pub fn weightSource(self: TensorStore) !?weight_source_mod.WeightSource {
        return self.vtable.weightSource(self.ptr);
    }

    pub fn describeTensor(self: TensorStore, allocator: std.mem.Allocator, name: []const u8) !LazyTensorRef {
        return self.vtable.describeTensor(self.ptr, allocator, name);
    }

    pub fn describeTensorRange(self: TensorStore, allocator: std.mem.Allocator, name: []const u8) !?TensorRangeRef {
        return self.vtable.describeTensorRange(self.ptr, allocator, name);
    }

    pub fn loadTensorRef(self: TensorStore, tensor_ref: *const LazyTensorRef) !weight_source_mod.LoadedWeight {
        return self.vtable.loadTensorRef(self.ptr, tensor_ref);
    }

    pub fn loadQuantizedStorageRef(self: TensorStore, tensor_ref: *const LazyTensorRef) !?weight_source_mod.QuantizedStorage {
        return self.vtable.loadQuantizedStorageRef(self.ptr, tensor_ref);
    }

    /// Best-effort release of clean file-backed pages for a tensor whose last
    /// runtime borrower has been dropped. Heap-backed stores intentionally do
    /// nothing; their LoadedWeight teardown already releases physical memory.
    pub fn discardTensorFileCache(self: TensorStore, name: []const u8) void {
        self.vtable.discardTensorFileCache(self.ptr, name);
    }

    /// Preserve clean mapped checkpoint pages when this store closes. The
    /// kernel may still reclaim them under pressure, but a replacement
    /// process can reuse them without another storage read.
    pub fn preserveFileCacheOnDeinit(self: TensorStore) void {
        self.vtable.preserveFileCacheOnDeinit(self.ptr);
    }

    pub fn ggufFile(self: TensorStore) ?*const gguf_mod.format.File {
        return self.vtable.ggufFile(self.ptr);
    }

    /// Borrow the exact complete artifact used by this store. Composite and
    /// custom stores cannot masquerade as a single verified bundle.
    pub fn ggufArtifactBytes(self: TensorStore) ?[]const u8 {
        if (self.vtable != &GgufStore.vtable) return null;
        const store: *const GgufStore = @ptrCast(@alignCast(self.ptr));
        return store.rawData();
    }

    pub fn ggufMappedArtifactBytes(self: TensorStore) ?[]const u8 {
        if (self.vtable != &GgufStore.vtable) return null;
        const store: *const GgufStore = @ptrCast(@alignCast(self.ptr));
        return if (store.mmap_region) |mapping| mapping.data else null;
    }

    /// Borrow the canonical decoder mapping and its open descriptor together.
    /// A projector-backed store still keeps the two GGUF files independent.
    pub fn primaryGgufMapping(self: TensorStore) ?struct { bytes: []const u8, fd: std.posix.fd_t } {
        const primary = if (self.vtable == &CompositeProjectorStore.vtable) blk: {
            const composite: *CompositeProjectorStore = @ptrCast(@alignCast(self.ptr));
            break :blk composite.primary.tensorStore();
        } else self;
        return .{
            .bytes = primary.ggufMappedArtifactBytes() orelse return null,
            .fd = primary.streamedGgufDescriptor() orelse return null,
        };
    }

    /// Borrow the opened GGUF on supported hosts for positional reads of streamed
    /// weights. The descriptor has the same lifetime and identity as the map.
    pub fn streamedGgufDescriptor(self: TensorStore) ?std.posix.fd_t {
        if (comptime builtin.os.tag != .macos and builtin.os.tag != .linux) return null;
        if (self.vtable != &GgufStore.vtable) return null;
        const store: *const GgufStore = @ptrCast(@alignCast(self.ptr));
        return if (store.mmap_region) |mapping| mapping.fd else null;
    }

    pub const NativeQuantizedSource = struct {
        tensor_type: gguf_mod.tensor_types.TensorType,
        raw_bytes: []const u8,
        shape: [2]i64,
        source_name: []const u8,
        mmap_backed: bool,
    };

    /// Values-only geometry of the SAME mapped bytes returned by
    /// loadQuantizedStorageRef. No payload allocation, file reopening, admission,
    /// or preparation. The actual retained Model keeps this store/source alive;
    /// the receiving owner must revalidate the full store and entry identities.
    /// Packed experts/composite/custom stores retain their original path.
    pub fn nativeQuantizedSource(self: TensorStore, ref: *const LazyTensorRef) !?NativeQuantizedSource {
        if (self.vtable != &GgufStore.vtable or ref.packed_expert_index != null or ref.packed_expert_count != 0) return null;
        const store: *const GgufStore = @ptrCast(@alignCast(self.ptr));
        const source_name = ref.source_name orelse ref.name;
        const tensor = gguf_mod.tensor_catalog.Catalog.init(&store.parsed).find(source_name) orelse return error.TensorNotFound;
        if (!tensor.tensor_type.isQuantized() or tensor.dimensions.len != 2) return null;
        const bytes_u64 = gguf_mod.tensor_types.byteLen(tensor.tensor_type, tensor.dimensions) orelse return error.UnsupportedTensorType;
        const bytes = std.math.cast(usize, bytes_u64) orelse return error.InvalidTensorShape;
        const offset = std.math.cast(usize, tensor.data_offset) orelse return error.InvalidTensorShape;
        const end = std.math.add(usize, offset, bytes) catch return error.InvalidTensorShape;
        const raw = store.rawData();
        if (end > raw.len) return error.InvalidTensorShape;
        var shape: [2]i64 = undefined;
        for (0..2) |i| {
            shape[i] = std.math.cast(i64, tensor.dimensions[1 - i]) orelse return error.InvalidTensorShape;
            if (shape[i] <= 0) return error.InvalidTensorShape;
        }
        return .{ .tensor_type = tensor.tensor_type, .raw_bytes = raw[offset..end], .shape = shape, .source_name = source_name, .mmap_backed = store.mmap_region != null };
    }

    /// SAME immutable mapped branch as MMapReader.readTensor, with no shard
    /// opening/allocation/Io. Caller serializes actual shard publication and
    /// retains this canonical Model/store through every byte/shape borrow.
    /// An owned/copy/custom source grants no mapped-parent authority.
    pub fn nativeTypedMappedSource(self: TensorStore, ref: *const LazyTensorRef) !?@import("../backends/tensor.zig").Tensor {
        return if (try self.nativeTypedFile(ref)) |source| source.tensor else null;
    }

    pub const NativeTypedFile = struct {
        tensor: @import("../backends/tensor.zig").Tensor,
        fd: if (builtin.os.tag == .macos) std.posix.fd_t else void,
        offset: u64,
    };

    /// The open checkpoint descriptor and metadata come from the same reader.
    /// A destination can consume the payload with pread without faulting the
    /// mapped tensor into a second resident process buffer.
    pub fn nativeBf16ProjectionFile(self: TensorStore, ref: *const LazyTensorRef) !?NativeTypedFile {
        if (comptime builtin.os.tag != .macos) return null;
        const source = (try self.nativeTypedFile(ref)) orelse return null;
        if (source.tensor.dtype != .bf16 or source.tensor.shape.len != 2 or source.tensor.data.len == 0) return null;
        return source;
    }

    pub fn nativeTypedFile(self: TensorStore, ref: *const LazyTensorRef) !?NativeTypedFile {
        if (ref.quantized or ref.packed_expert_index != null or ref.packed_expert_count != 0 or ref.fused_gate_up or ref.fused_gate_up_index != 0) return null;
        // Both attested safetensor loadTensorRef implementations consume name,
        // not the GGUF/composite source alias. No unsliced alias transform is
        // accepted as a full mapped tensor by this exact branch.
        if (ref.source_name) |source_name| if (!std.mem.eql(u8, source_name, ref.name)) return null;
        const reader = if (self.vtable == &SafetensorsStore.vtable) blk: {
            const store: *const SafetensorsStore = @ptrCast(@alignCast(self.ptr));
            break :blk &store.source.reader;
        } else if (self.vtable == &ShardedSafetensorsStore.vtable) blk: {
            const store: *const ShardedSafetensorsStore = @ptrCast(@alignCast(self.ptr));
            const shard = store.source.reader.index.weight_map.get(ref.name) orelse return error.TensorNotFound;
            break :blk store.source.reader.readers.get(shard) orelse return error.NativeTypedShardNotOpened;
        } else return null;
        const meta = reader.header.tensors.get(ref.name) orelse return error.TensorNotFound;
        if (meta.encoding != .dense or (meta.dtype != .f32 and meta.dtype != .bf16 and meta.dtype != .f16)) return null;
        if (reader.mmap_region == null) return null;
        const start = try std.math.add(u64, reader.data_offset, meta.data_start);
        const end = try std.math.add(u64, reader.data_offset, meta.data_end);
        if (meta.data_start > meta.data_end or end > reader.file_bytes.len) return error.InvalidOffset;
        var elements: usize = 1;
        for (meta.shape) |axis| {
            if (axis < 0) return error.InvalidShape;
            elements = try std.math.mul(usize, elements, std.math.cast(usize, axis) orelse return error.InvalidShape);
        }
        const bytes = try std.math.mul(usize, elements, meta.dtype.byteSize());
        if (end - start != bytes or bytes != ref.byte_len) return error.InvalidTensorSize;
        const raw = reader.file_bytes[@intCast(start)..@intCast(end)];
        if (@intFromPtr(raw.ptr) % meta.dtype.byteSize() != 0) return null;
        return .{
            .tensor = .{ .data = @constCast(raw), .dtype = meta.dtype, .shape = meta.shape, .name = ref.name, .allocator = reader.allocator, .owns_data = false, .owns_shape = false, .mmap_source_bytes = reader.file_bytes },
            .fd = if (comptime builtin.os.tag == .macos) reader.mmap_region.?.fd else {},
            .offset = start,
        };
    }

    pub const GlinerGgufSnapshot = struct {
        encoder: []const u8,
        head: []const u8,
        tensor_count: usize,
        all_f32: bool,
    };

    /// Borrow both exact open GGUF artifacts. Never reopen a pathname to
    /// establish the identity of an already loaded split GLiNER session.
    pub fn glinerGgufSnapshot(self: TensorStore) ?GlinerGgufSnapshot {
        if (self.vtable != &CompositeGlinerStore.vtable) return null;
        const store: *const CompositeGlinerStore = @ptrCast(@alignCast(self.ptr));
        const head = store.head_gguf orelse return null;
        if (store.head_safetensors != null) return null;
        var all_f32 = true;
        for (store.encoder.parsed.tensors) |tensor| {
            if (tensor.tensor_type != .known or tensor.tensor_type.known != .F32) all_f32 = false;
            // Reject shadowing across the encoder and auxiliary head.
            for (head.parsed.tensors) |other| {
                if (std.mem.eql(u8, tensor.name, other.name)) return null;
            }
        }
        for (head.parsed.tensors) |tensor| {
            if (tensor.tensor_type != .known or tensor.tensor_type.known != .F32) all_f32 = false;
        }
        return .{
            .encoder = store.encoder.rawData(),
            .head = head.rawData(),
            .tensor_count = store.encoder.parsed.tensors.len + head.parsed.tensors.len,
            .all_f32 = all_f32,
        };
    }

    pub fn singleSafetensorsReader(self: TensorStore) ?*const @import("safetensors.zig").MMapReader {
        if (self.vtable != &SafetensorsStore.vtable) return null;
        const store: *const SafetensorsStore = @ptrCast(@alignCast(self.ptr));
        return &store.source.reader;
    }

    pub fn deinit(self: TensorStore) void {
        self.vtable.deinit(self.ptr);
    }
};

fn discardTensorFileCacheNoop(_: *anyopaque, _: []const u8) void {}

pub const SafetensorsStore = struct {
    source: *weight_source_mod.SafetensorsSource,
    path: []const u8,

    const vtable = TensorStore.VTable{
        .visitStorageSpans = @ptrCast(&visitStorageSpansImpl),
        .kind = @ptrCast(&kindImpl),
        .weightSource = @ptrCast(&weightSourceImpl),
        .describeTensor = @ptrCast(&describeTensorImpl),
        .describeTensorRange = @ptrCast(&describeTensorRangeImpl),
        .loadTensorRef = @ptrCast(&loadTensorRefImpl),
        .loadQuantizedStorageRef = @ptrCast(&loadQuantizedStorageRefImpl),
        .discardTensorFileCache = &discardTensorFileCacheNoop,
        .preserveFileCacheOnDeinit = @ptrCast(&preserveFileCacheOnDeinitImpl),
        .ggufFile = @ptrCast(&ggufFileImpl),
        .deinit = @ptrCast(&deinitSelf),
    };

    pub fn initAbsolute(allocator: std.mem.Allocator, path: []const u8) !*SafetensorsStore {
        const self = try allocator.create(SafetensorsStore);
        errdefer allocator.destroy(self);
        const source = try weight_source_mod.SafetensorsSource.initAbsolute(allocator, path);
        errdefer source.weightSource().deinit();
        const owned_path = try allocator.dupe(u8, path);
        self.* = .{
            .source = source,
            .path = owned_path,
        };
        return self;
    }

    pub fn tensorStore(self: *SafetensorsStore) TensorStore {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn visitStorageSpansImpl(self: *SafetensorsStore, visitor: StorageVisitor) !void {
        try visitSafetensorsStorage(&self.source.reader, visitor);
    }

    fn kindImpl(_: *SafetensorsStore) StoreKind {
        return .safetensors;
    }

    fn weightSourceImpl(self: *SafetensorsStore) !?weight_source_mod.WeightSource {
        return self.source.weightSource();
    }

    fn describeTensorImpl(self: *SafetensorsStore, allocator: std.mem.Allocator, name: []const u8) !LazyTensorRef {
        const meta = self.source.reader.header.tensors.get(name) orelse return error.TensorNotFound;
        return .{
            .name = try allocator.dupe(u8, name),
            .byte_len = @intCast(meta.data_end - meta.data_start),
            .quantized = false,
        };
    }

    fn describeTensorRangeImpl(self: *SafetensorsStore, _: std.mem.Allocator, name: []const u8) !?TensorRangeRef {
        const meta = self.source.reader.header.tensors.get(name) orelse return error.TensorNotFound;
        const len_u64 = meta.data_end - meta.data_start;
        return .{
            .name = name,
            .path = self.path,
            .byte_offset = self.source.reader.data_offset + meta.data_start,
            .byte_len = @intCast(len_u64),
            .dtype = meta.dtype,
            .shape = meta.shape,
        };
    }

    fn loadTensorRefImpl(self: *SafetensorsStore, tensor_ref: *const LazyTensorRef) !weight_source_mod.LoadedWeight {
        return .{
            .tensor = try self.source.reader.readTensor(tensor_ref.name),
            .quantized = false,
        };
    }

    fn loadQuantizedStorageRefImpl(_: *SafetensorsStore, _: *const LazyTensorRef) !?weight_source_mod.QuantizedStorage {
        return null;
    }

    fn ggufFileImpl(_: *SafetensorsStore) ?*const gguf_mod.format.File {
        return null;
    }

    fn preserveFileCacheOnDeinitImpl(self: *SafetensorsStore) void {
        if (self.source.reader.mmap_region) |*region| region.preserveFileCacheOnDeinit();
    }

    fn deinitSelf(self: *SafetensorsStore) void {
        const allocator = self.source.reader.allocator;
        self.source.weightSource().deinit();
        allocator.free(self.path);
        allocator.destroy(self);
    }
};

pub const ShardedSafetensorsStore = struct {
    source: *weight_source_mod.ShardedSafetensorsSource,

    const vtable = TensorStore.VTable{
        .visitStorageSpans = @ptrCast(&visitStorageSpansImpl),
        .kind = @ptrCast(&kindImpl),
        .weightSource = @ptrCast(&weightSourceImpl),
        .describeTensor = @ptrCast(&describeTensorImpl),
        .describeTensorRange = @ptrCast(&describeTensorRangeImpl),
        .loadTensorRef = @ptrCast(&loadTensorRefImpl),
        .loadQuantizedStorageRef = @ptrCast(&loadQuantizedStorageRefImpl),
        .discardTensorFileCache = &discardTensorFileCacheNoop,
        .preserveFileCacheOnDeinit = @ptrCast(&preserveFileCacheOnDeinitImpl),
        .ggufFile = @ptrCast(&ggufFileImpl),
        .deinit = @ptrCast(&deinitSelf),
    };

    pub fn initAbsolute(allocator: std.mem.Allocator, index_path: []const u8) !*ShardedSafetensorsStore {
        const self = try allocator.create(ShardedSafetensorsStore);
        errdefer allocator.destroy(self);
        self.* = .{
            .source = try weight_source_mod.ShardedSafetensorsSource.initAbsolute(allocator, index_path),
        };
        return self;
    }

    pub fn tensorStore(self: *ShardedSafetensorsStore) TensorStore {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn visitStorageSpansImpl(self: *ShardedSafetensorsStore, visitor: StorageVisitor) !void {
        var readers = self.source.reader.readers.valueIterator();
        while (readers.next()) |reader| try visitSafetensorsStorage(reader.*, visitor);
    }

    fn kindImpl(_: *ShardedSafetensorsStore) StoreKind {
        return .safetensors;
    }

    fn weightSourceImpl(self: *ShardedSafetensorsStore) !?weight_source_mod.WeightSource {
        return self.source.weightSource();
    }

    fn describeTensorImpl(self: *ShardedSafetensorsStore, allocator: std.mem.Allocator, name: []const u8) !LazyTensorRef {
        const resolved = try self.source.reader.findTensorMeta(name);
        return .{
            .name = try allocator.dupe(u8, name),
            .byte_len = @intCast(resolved.meta.data_end - resolved.meta.data_start),
            .quantized = false,
        };
    }

    fn describeTensorRangeImpl(self: *ShardedSafetensorsStore, allocator: std.mem.Allocator, name: []const u8) !?TensorRangeRef {
        const resolved = try self.source.reader.findTensorMetaWithShard(name);
        const path = try std.fmt.allocPrint(allocator, "{s}/{s}", .{ self.source.reader.model_dir, resolved.shard_name });
        errdefer allocator.free(path);
        return .{
            .name = name,
            .path = path,
            .byte_offset = resolved.reader.data_offset + resolved.meta.data_start,
            .byte_len = @intCast(resolved.meta.data_end - resolved.meta.data_start),
            .dtype = resolved.meta.dtype,
            .shape = resolved.meta.shape,
            .owned_path = path,
        };
    }

    fn loadTensorRefImpl(self: *ShardedSafetensorsStore, tensor_ref: *const LazyTensorRef) !weight_source_mod.LoadedWeight {
        const resolved = try self.source.reader.findTensorMeta(tensor_ref.name);
        return .{
            .tensor = try resolved.reader.readTensor(tensor_ref.name),
            .quantized = false,
        };
    }

    fn loadQuantizedStorageRefImpl(_: *ShardedSafetensorsStore, _: *const LazyTensorRef) !?weight_source_mod.QuantizedStorage {
        return null;
    }

    fn ggufFileImpl(_: *ShardedSafetensorsStore) ?*const gguf_mod.format.File {
        return null;
    }

    fn preserveFileCacheOnDeinitImpl(self: *ShardedSafetensorsStore) void {
        self.source.reader.keep_file_cache = true;
    }

    fn deinitSelf(self: *ShardedSafetensorsStore) void {
        const allocator = self.source.reader.allocator;
        self.source.weightSource().deinit();
        allocator.destroy(self);
    }
};

pub const GgufStore = struct {
    allocator: std.mem.Allocator,
    path: ?[]const u8 = null,
    mmap_region: ?c_file.MmapRegion = null,
    owned_bytes: ?[]u8 = null,
    parsed: gguf_mod.format.File,

    const vtable = TensorStore.VTable{
        .visitStorageSpans = @ptrCast(&visitStorageSpansImpl),
        .kind = @ptrCast(&kindImpl),
        .weightSource = @ptrCast(&weightSourceImpl),
        .describeTensor = @ptrCast(&describeTensorImpl),
        .describeTensorRange = @ptrCast(&describeTensorRangeImpl),
        .loadTensorRef = @ptrCast(&loadTensorRefImpl),
        .loadQuantizedStorageRef = @ptrCast(&loadQuantizedStorageRefImpl),
        .discardTensorFileCache = @ptrCast(&discardTensorFileCacheImpl),
        .preserveFileCacheOnDeinit = @ptrCast(&preserveFileCacheOnDeinitImpl),
        .ggufFile = @ptrCast(&ggufFileImpl),
        .deinit = @ptrCast(&deinitSelf),
    };

    pub fn initAbsolute(allocator: std.mem.Allocator, path: []const u8) !*GgufStore {
        if (comptime builtin.os.tag == .freestanding) return error.UnsupportedOnFreestanding;
        const self = try allocator.create(GgufStore);
        errdefer allocator.destroy(self);

        var mapped = try @import("mapped_gguf.zig").MappedGguf.open(allocator, path);
        errdefer mapped.deinit(allocator);
        self.* = .{
            .allocator = allocator,
            .path = try allocator.dupe(u8, path),
            .mmap_region = mapped.region,
            .owned_bytes = null,
            .parsed = mapped.parsed,
        };
        return self;
    }

    pub fn initOwnedBytes(
        allocator: std.mem.Allocator,
        name_hint: []const u8,
        raw_bytes: []const u8,
    ) !*GgufStore {
        const self = try allocator.create(GgufStore);
        errdefer allocator.destroy(self);

        const owned_bytes = try allocator.dupe(u8, raw_bytes);
        errdefer allocator.free(owned_bytes);

        var parsed = try gguf_mod.format.parse(allocator, owned_bytes);
        errdefer parsed.deinit(allocator);
        try gguf_mod.format.validateTensorDataRanges(&parsed, owned_bytes.len);

        self.* = .{
            .allocator = allocator,
            .path = try allocator.dupe(u8, name_hint),
            .mmap_region = null,
            .owned_bytes = owned_bytes,
            .parsed = parsed,
        };
        return self;
    }

    pub fn tensorStore(self: *GgufStore) TensorStore {
        return .{ .ptr = self, .vtable = &vtable };
    }

    /// Drop clean file-cache pages after a request-scoped consumer has copied
    /// a tensor into its compute representation. Persistent model stores do not
    /// call this because another concurrent execution may still be borrowing
    /// their mapped weights.
    pub fn discardTensorFileCache(self: *GgufStore, name: []const u8) void {
        const region = if (self.mmap_region) |*mapped| mapped else return;
        const tensor = gguf_mod.tensor_catalog.Catalog.init(&self.parsed).find(name) orelse return;
        const byte_len_u64 = gguf_mod.tensor_types.byteLen(
            tensor.tensor_type,
            tensor.dimensions,
        ) orelse return;
        const offset = std.math.cast(usize, tensor.data_offset) orelse return;
        const byte_len = std.math.cast(usize, byte_len_u64) orelse return;
        region.discardFileRange(offset, byte_len);
    }

    fn discardTensorFileCacheImpl(self: *GgufStore, name: []const u8) void {
        self.discardTensorFileCache(name);
    }

    fn preserveFileCacheOnDeinitImpl(self: *GgufStore) void {
        if (self.mmap_region) |*region| region.preserveFileCacheOnDeinit();
    }

    pub fn rawData(self: *const GgufStore) []const u8 {
        if (self.owned_bytes) |owned| return owned;
        return self.mmap_region.?.data;
    }

    fn visitStorageSpansImpl(self: *GgufStore, visitor: StorageVisitor) !void {
        if (self.mmap_region) |region| try visitor.visit(region.data, .mapped_file) else if (self.owned_bytes) |bytes| try visitor.visit(bytes, .owned_heap);
    }

    fn kindImpl(_: *GgufStore) StoreKind {
        return .gguf;
    }

    fn weightSourceImpl(self: *GgufStore) !?weight_source_mod.WeightSource {
        return .{ .ptr = self, .vtable = &gguf_weight_source_vtable };
    }

    fn describeTensorImpl(self: *GgufStore, allocator: std.mem.Allocator, name: []const u8) !LazyTensorRef {
        const tensor = gguf_mod.tensor_catalog.Catalog.init(&self.parsed).find(name) orelse return error.TensorNotFound;
        const byte_len_u64 = gguf_mod.tensor_types.byteLen(tensor.tensor_type, tensor.dimensions) orelse return error.UnsupportedTensorType;
        return .{
            .name = try allocator.dupe(u8, name),
            .byte_len = @intCast(byte_len_u64),
            .quantized = tensor.tensor_type.isQuantized(),
            .gguf_dense = if (self.mmap_region != null and ggufDenseTensorDType(tensor.tensor_type) != null) .{
                .store = self,
                .index = (@intFromPtr(tensor) - @intFromPtr(self.parsed.tensors.ptr)) / @sizeOf(gguf_mod.format.TensorInfo),
            } else null,
        };
    }

    fn describeTensorRangeImpl(_: *GgufStore, _: std.mem.Allocator, _: []const u8) !?TensorRangeRef {
        return null;
    }

    fn loadTensorRefImpl(self: *GgufStore, tensor_ref: *const LazyTensorRef) !weight_source_mod.LoadedWeight {
        return ggufGetTensorRef(self, tensor_ref);
    }

    fn loadQuantizedStorageRefImpl(self: *GgufStore, tensor_ref: *const LazyTensorRef) !?weight_source_mod.QuantizedStorage {
        return ggufGetQuantizedStorageRef(self, tensor_ref);
    }

    fn ggufFileImpl(self: *GgufStore) ?*const gguf_mod.format.File {
        return &self.parsed;
    }

    fn deinitSelf(self: *GgufStore) void {
        self.parsed.deinit(self.allocator);
        if (self.mmap_region) |*region| region.deinit();
        if (self.owned_bytes) |owned| self.allocator.free(owned);
        if (self.path) |path| self.allocator.free(path);
        self.allocator.destroy(self);
    }
};

const gguf_weight_source_vtable = weight_source_mod.WeightSource.VTable{
    .getTensor = @ptrCast(&ggufGetTensor),
    .listNames = @ptrCast(&ggufListNames),
    .deinit = @ptrCast(&ggufNoopDeinit),
};

fn ggufGetTensor(self: *GgufStore, name: []const u8) !weight_source_mod.LoadedWeight {
    const tensor = gguf_mod.tensor_catalog.Catalog.init(&self.parsed).find(name) orelse return error.TensorNotFound;
    const byte_len_u64 = gguf_mod.tensor_types.byteLen(tensor.tensor_type, tensor.dimensions) orelse return error.UnsupportedTensorType;
    const byte_len: usize = @intCast(byte_len_u64);
    const data_off: usize = @intCast(tensor.data_offset);
    const raw_bytes = self.rawData()[data_off .. data_off + byte_len];

    const shape = try normalizedShapeFromDims(self.allocator, tensor.dimensions);
    defer self.allocator.free(shape);

    const quantized_storage = if (tensor.tensor_type.isQuantized()) blk: {
        const quant_shape = try self.allocator.dupe(i64, shape);
        errdefer self.allocator.free(quant_shape);
        const storage_source_name = try self.allocator.dupe(u8, tensor.name);
        errdefer self.allocator.free(storage_source_name);
        break :blk weight_source_mod.QuantizedStorage{
            .tensor_type = tensor.tensor_type,
            .raw_bytes = @constCast(raw_bytes),
            .shape = quant_shape,
            .source_name = storage_source_name,
            .dense_workload = @import("projection_workload.zig").registered(storage_source_name),
            .raw_owned = false,
            .raw_mmap_backed = self.mmap_region != null,
            .raw_mmap_source_bytes = if (self.mmap_region != null) self.rawData() else null,
            .raw_file_fd = rawFileFd(self.mmap_region),
            .allocator = self.allocator,
        };
    } else null;
    errdefer {
        if (quantized_storage) |storage_value| {
            var storage = storage_value;
            storage.deinit();
        }
    }

    if (ggufDenseTensorDType(tensor.tensor_type)) |dtype| {
        const owned_shape = try self.allocator.dupe(i64, shape);
        return .{
            .tensor = .{
                .data = @constCast(raw_bytes),
                .dtype = dtype,
                .shape = owned_shape,
                .name = tensor.name,
                .allocator = self.allocator,
                .owns_data = false,
                .owns_shape = true,
                .mmap_source_bytes = if (self.mmap_region != null) self.rawData() else null,
            },
            .quantized = false,
            .quantized_storage = quantized_storage,
        };
    }

    var materialized = (try gguf_mod.quant_codec.materializeDense(self.allocator, tensor.name, tensor.tensor_type, shape, raw_bytes)) orelse return error.UnsupportedTensorType;
    errdefer materialized.deinit();
    if (materialized.dtype == .f16 or materialized.dtype == .bf16) {
        const converted = try weight_source_mod.convertToF32(self.allocator, &materialized);
        materialized.deinit();
        materialized = converted;
    }
    return .{
        .tensor = materialized,
        .quantized = tensor.tensor_type.isQuantized(),
        .quantized_storage = quantized_storage,
    };
}

fn ggufGetTensorRef(self: *GgufStore, tensor_ref: *const LazyTensorRef) !weight_source_mod.LoadedWeight {
    if (tensor_ref.packed_expert_index) |expert_index| {
        return ggufGetPackedExpertTensor(self, tensor_ref, expert_index);
    }

    const source_name = tensor_ref.source_name orelse tensor_ref.name;
    return ggufGetTensor(self, source_name);
}

fn ggufGetQuantizedStorageRef(self: *GgufStore, tensor_ref: *const LazyTensorRef) !?weight_source_mod.QuantizedStorage {
    if (tensor_ref.packed_expert_index) |expert_index| {
        return ggufGetPackedExpertQuantizedStorage(self, tensor_ref, expert_index);
    }
    if (tensor_ref.packed_expert_count != 0 and tensor_ref.source_name != null) {
        return ggufGetPackedMoeQuantizedStorage(self, tensor_ref);
    }

    const source_name = tensor_ref.source_name orelse tensor_ref.name;
    const tensor = gguf_mod.tensor_catalog.Catalog.init(&self.parsed).find(source_name) orelse return error.TensorNotFound;
    if (!tensor.tensor_type.isQuantized()) return null;

    const full_shape = try normalizedShapeFromDims(self.allocator, tensor.dimensions);
    errdefer self.allocator.free(full_shape);
    const byte_len_u64 = gguf_mod.tensor_types.byteLen(tensor.tensor_type, tensor.dimensions) orelse return error.UnsupportedTensorType;
    const byte_len: usize = @intCast(byte_len_u64);
    const data_off: usize = @intCast(tensor.data_offset);
    const raw_bytes = self.rawData()[data_off .. data_off + byte_len];

    return weight_source_mod.QuantizedStorage{
        .tensor_type = tensor.tensor_type,
        .raw_bytes = @constCast(raw_bytes),
        .shape = full_shape,
        .source_name = try self.allocator.dupe(u8, source_name),
        .raw_owned = false,
        .raw_mmap_backed = self.mmap_region != null,
        .raw_mmap_source_bytes = if (self.mmap_region != null) self.rawData() else null,
        .raw_file_fd = rawFileFd(self.mmap_region),
        .allocator = self.allocator,
    };
}

fn ggufGetPackedExpertTensor(
    self: *GgufStore,
    tensor_ref: *const LazyTensorRef,
    expert_index: u32,
) !weight_source_mod.LoadedWeight {
    const source_name = tensor_ref.source_name orelse return error.TensorNotFound;
    const tensor = gguf_mod.tensor_catalog.Catalog.init(&self.parsed).find(source_name) orelse return error.TensorNotFound;

    const full_shape = try normalizedShapeFromDims(self.allocator, tensor.dimensions);
    defer self.allocator.free(full_shape);
    const expert_axis = findPackedExpertAxis(full_shape, tensor_ref.packed_expert_count) orelse return error.InvalidPackedExpertTensor;
    if (expert_index >= @as(u32, @intCast(full_shape[expert_axis]))) return error.InvalidPackedExpertTensor;

    const byte_len_u64 = gguf_mod.tensor_types.byteLen(tensor.tensor_type, tensor.dimensions) orelse return error.UnsupportedTensorType;
    const byte_len: usize = @intCast(byte_len_u64);
    const data_off: usize = @intCast(tensor.data_offset);
    const raw_bytes = self.rawData()[data_off .. data_off + byte_len];

    if (tensor.tensor_type.isQuantized()) {
        const quant_shape = try self.allocator.dupe(i64, full_shape);
        errdefer self.allocator.free(quant_shape);
        var fused_row_offset: u32 = 0;
        var fused_row_count_override: ?usize = null;
        if (tensor_ref.fused_gate_up and full_shape.len == 3) {
            const out_dim_axis = try ggufPackedFusedGateUpOutputAxis(self, full_shape, expert_axis);
            const half_dim: u32 = @intCast(@divExact(full_shape[out_dim_axis], 2));
            fused_row_count_override = half_dim;
            if (tensor_ref.fused_gate_up_index == 1) {
                fused_row_offset = half_dim;
            }
        }
        const quantized_storage: weight_source_mod.QuantizedStorage = .{
            .tensor_type = tensor.tensor_type,
            .raw_bytes = @constCast(raw_bytes),
            .shape = quant_shape,
            .source_name = try self.allocator.dupe(u8, source_name),
            .packed_expert = .{
                .expert_index = expert_index,
                .expert_count = tensor_ref.packed_expert_count,
                .expert_axis = @intCast(expert_axis),
                .row_offset = fused_row_offset,
            },
            .raw_owned = false,
            .raw_mmap_backed = self.mmap_region != null,
            .raw_mmap_source_bytes = if (self.mmap_region != null) self.rawData() else null,
            .allocator = self.allocator,
        };
        errdefer {
            var storage = quantized_storage;
            storage.deinit();
        }

        if (try gguf_mod.quant_codec.materializePackedExpertDense(
            self.allocator,
            tensor_ref.name,
            tensor.tensor_type,
            full_shape,
            raw_bytes,
            expert_axis,
            expert_index,
            fused_row_offset,
            fused_row_count_override,
        )) |materialized| {
            return .{
                .tensor = materialized,
                .quantized = true,
                .quantized_storage = quantized_storage,
            };
        }
    }

    var loaded = try ggufGetTensor(self, source_name);
    errdefer loaded.deinit();
    const sliced = try slicePackedExpertTensor(
        self.allocator,
        &loaded.tensor,
        expert_index,
        tensor_ref.packed_expert_count,
        tensor_ref.name,
    );
    loaded.deinit();
    return .{
        .tensor = sliced,
        .quantized = loaded.quantized,
        .quantized_storage = null,
    };
}

fn ggufGetPackedExpertQuantizedStorage(
    self: *GgufStore,
    tensor_ref: *const LazyTensorRef,
    expert_index: u32,
) !?weight_source_mod.QuantizedStorage {
    const source_name = tensor_ref.source_name orelse return error.TensorNotFound;
    const tensor = gguf_mod.tensor_catalog.Catalog.init(&self.parsed).find(source_name) orelse return error.TensorNotFound;
    if (!tensor.tensor_type.isQuantized()) return null;

    const full_shape = try normalizedShapeFromDims(self.allocator, tensor.dimensions);
    errdefer self.allocator.free(full_shape);
    const expert_axis = findPackedExpertAxis(full_shape, tensor_ref.packed_expert_count) orelse return error.InvalidPackedExpertTensor;
    if (expert_index >= @as(u32, @intCast(full_shape[expert_axis]))) return error.InvalidPackedExpertTensor;

    const byte_len_u64 = gguf_mod.tensor_types.byteLen(tensor.tensor_type, tensor.dimensions) orelse return error.UnsupportedTensorType;
    const byte_len: usize = @intCast(byte_len_u64);
    const data_off: usize = @intCast(tensor.data_offset);
    const raw_bytes = self.rawData()[data_off .. data_off + byte_len];

    // An outermost expert axis keeps each expert's rows contiguous.
    if (tensor_ref.expert_slice and expert_axis == 0 and full_shape.len == 3 and !tensor_ref.fused_gate_up) {
        const experts: usize = @intCast(full_shape[0]);
        const expert_bytes = byte_len / experts;
        const shape = try self.allocator.alloc(i64, 2);
        errdefer self.allocator.free(shape);
        shape[0] = full_shape[1];
        shape[1] = full_shape[2];
        self.allocator.free(full_shape);
        const start = @as(usize, expert_index) * expert_bytes;
        return weight_source_mod.QuantizedStorage{
            .tensor_type = tensor.tensor_type,
            .raw_bytes = @constCast(raw_bytes[start..][0..expert_bytes]),
            .shape = shape,
            .source_name = try self.allocator.dupe(u8, source_name),
            .raw_owned = false,
            .raw_mmap_backed = self.mmap_region != null,
            .raw_mmap_source_bytes = if (self.mmap_region != null) self.rawData() else null,
            .allocator = self.allocator,
        };
    }

    // For fused gate+up tensors, set row_offset so w1 (gate) uses the first
    // half of the out_dim axis and w3 (up) uses the second half.
    // Keep the full shape for correct stride calculation.
    var row_offset: u32 = 0;
    if (tensor_ref.fused_gate_up and full_shape.len == 3) {
        const out_dim_axis = try ggufPackedFusedGateUpOutputAxis(self, full_shape, expert_axis);
        const half_dim: u32 = @intCast(@divExact(full_shape[out_dim_axis], 2));
        if (tensor_ref.fused_gate_up_index == 1) {
            row_offset = half_dim;
        }
    }

    return weight_source_mod.QuantizedStorage{
        .tensor_type = tensor.tensor_type,
        .raw_bytes = @constCast(raw_bytes),
        .shape = full_shape,
        .source_name = try self.allocator.dupe(u8, source_name),
        .packed_expert = .{
            .expert_index = expert_index,
            .expert_count = tensor_ref.packed_expert_count,
            .expert_axis = @intCast(expert_axis),
            .row_offset = row_offset,
        },
        .raw_owned = false,
        .raw_mmap_backed = self.mmap_region != null,
        .raw_mmap_source_bytes = if (self.mmap_region != null) self.rawData() else null,
        .allocator = self.allocator,
    };
}

fn ggufGetPackedMoeQuantizedStorage(
    self: *GgufStore,
    tensor_ref: *const LazyTensorRef,
) !?weight_source_mod.QuantizedStorage {
    const source_name = tensor_ref.source_name orelse return error.TensorNotFound;
    const tensor = gguf_mod.tensor_catalog.Catalog.init(&self.parsed).find(source_name) orelse return error.TensorNotFound;
    if (!tensor.tensor_type.isQuantized()) return null;

    const full_shape = try normalizedShapeFromDims(self.allocator, tensor.dimensions);
    errdefer self.allocator.free(full_shape);
    const expert_axis = findPackedExpertAxis(full_shape, tensor_ref.packed_expert_count) orelse return error.InvalidPackedExpertTensor;

    const byte_len_u64 = gguf_mod.tensor_types.byteLen(tensor.tensor_type, tensor.dimensions) orelse return error.UnsupportedTensorType;
    const byte_len: usize = @intCast(byte_len_u64);
    const data_off: usize = @intCast(tensor.data_offset);
    const raw_bytes = self.rawData()[data_off .. data_off + byte_len];

    var row_offset: u32 = 0;
    if (tensor_ref.fused_gate_up and full_shape.len == 3) {
        const out_dim_axis = try ggufPackedFusedGateUpOutputAxis(self, full_shape, expert_axis);
        const half_dim: u32 = @intCast(@divExact(full_shape[out_dim_axis], 2));
        if (tensor_ref.fused_gate_up_index == 1) {
            row_offset = half_dim;
        }
    }

    return weight_source_mod.QuantizedStorage{
        .tensor_type = tensor.tensor_type,
        .raw_bytes = @constCast(raw_bytes),
        .shape = full_shape,
        .source_name = try self.allocator.dupe(u8, source_name),
        .packed_expert = .{
            .expert_index = 0,
            .expert_count = tensor_ref.packed_expert_count,
            .expert_axis = @intCast(expert_axis),
            .row_offset = row_offset,
        },
        .raw_owned = false,
        .raw_mmap_backed = self.mmap_region != null,
        .raw_mmap_source_bytes = if (self.mmap_region != null) self.rawData() else null,
        .allocator = self.allocator,
    };
}

fn normalizedShapeFromDims(allocator: std.mem.Allocator, dimensions: []const u64) ![]i64 {
    const shape = try allocator.alloc(i64, dimensions.len);
    for (0..dimensions.len) |i| shape[i] = @intCast(dimensions[dimensions.len - 1 - i]);
    return shape;
}

fn slicePackedExpertTensor(
    allocator: std.mem.Allocator,
    tensor: *const @import("../backends/tensor.zig").Tensor,
    expert_index: u32,
    expert_count: u32,
    name: []const u8,
) !@import("../backends/tensor.zig").Tensor {
    if (tensor.shape.len < 2) return error.InvalidPackedExpertTensor;
    if (expert_count == 0) return error.InvalidPackedExpertTensor;

    const axis = findPackedExpertAxis(tensor.shape, expert_count) orelse return error.InvalidPackedExpertTensor;
    if (expert_index >= @as(u32, @intCast(tensor.shape[axis]))) return error.InvalidPackedExpertTensor;

    const out_rank = tensor.shape.len - 1;
    const out_shape = try allocator.alloc(i64, out_rank);
    errdefer allocator.free(out_shape);
    {
        var dst: usize = 0;
        for (tensor.shape, 0..) |dim, i| {
            if (i == axis) continue;
            out_shape[dst] = dim;
            dst += 1;
        }
    }

    const elem_size = tensor.dtype.byteSize();
    const out_count = elementCount(out_shape) orelse return error.InvalidPackedExpertTensor;
    const out_bytes = try allocator.alloc(u8, out_count * elem_size);
    errdefer allocator.free(out_bytes);

    const in_strides = try computeRowMajorStrides(allocator, tensor.shape);
    defer allocator.free(in_strides);
    const out_strides = try computeRowMajorStrides(allocator, out_shape);
    defer allocator.free(out_strides);

    const out_indices = try allocator.alloc(usize, out_rank);
    defer allocator.free(out_indices);
    var in_indices = try allocator.alloc(usize, tensor.shape.len);
    defer allocator.free(in_indices);

    for (0..out_count) |linear_out| {
        linearIndexToIndices(linear_out, out_shape, out_strides, out_indices);
        {
            var src_i: usize = 0;
            for (0..tensor.shape.len) |dim_i| {
                if (dim_i == axis) {
                    in_indices[dim_i] = expert_index;
                } else {
                    in_indices[dim_i] = out_indices[src_i];
                    src_i += 1;
                }
            }
        }
        const in_linear = indicesToLinearIndex(in_indices, in_strides);
        const src_start = in_linear * elem_size;
        const dst_start = linear_out * elem_size;
        @memcpy(out_bytes[dst_start .. dst_start + elem_size], tensor.data[src_start .. src_start + elem_size]);
    }

    return .{
        .data = out_bytes,
        .dtype = tensor.dtype,
        .shape = out_shape,
        .name = name,
        .allocator = allocator,
        .owns_data = true,
        .owns_shape = true,
    };
}

fn ggufDenseTensorDType(tensor_type: gguf_mod.tensor_types.TensorType) ?@import("../backends/tensor.zig").DType {
    return switch (tensor_type) {
        .known => |known| switch (known) {
            .F32 => .f32,
            .F16 => .f16,
            .BF16 => .bf16,
            .F64 => .f64,
            .I8 => .i8,
            .I16 => .i16,
            .I32 => .i32,
            .I64 => .i64,
            else => null,
        },
        .bitnet_tl2 => null,
        .unknown => null,
    };
}

fn findPackedExpertAxis(shape: []const i64, expert_count: u32) ?usize {
    var found: ?usize = null;
    for (shape, 0..) |dim, axis| {
        if (dim != @as(i64, @intCast(expert_count))) continue;
        if (found != null) return null;
        found = axis;
    }
    return found;
}

fn ggufPackedFusedGateUpOutputAxis(self: *GgufStore, shape: []const i64, expert_axis: usize) !usize {
    if (shape.len != 3 or expert_axis >= shape.len) return error.InvalidPackedExpertTensor;
    const meta = gguf_mod.metadata.View.init(&self.parsed);
    if (meta.getString("general.architecture")) |arch| {
        const key = try std.fmt.allocPrint(self.allocator, "{s}.expert_feed_forward_length", .{arch});
        defer self.allocator.free(key);
        if (meta.getU64(key)) |expert_ff| {
            const fused_rows: i64 = @intCast(expert_ff * 2);
            for (shape, 0..) |dim, axis| {
                if (axis != expert_axis and dim == fused_rows) return axis;
            }
        }
    }

    if (expert_axis == 0) return 1;
    if (expert_axis == 2) return 1;
    return 0;
}

fn computeRowMajorStrides(allocator: std.mem.Allocator, shape: []const i64) ![]usize {
    const strides = try allocator.alloc(usize, shape.len);
    var stride: usize = 1;
    var i: usize = shape.len;
    while (i > 0) {
        i -= 1;
        strides[i] = stride;
        stride *= @intCast(shape[i]);
    }
    return strides;
}

fn linearIndexToIndices(linear_index: usize, shape: []const i64, strides: []const usize, out_indices: []usize) void {
    var remaining = linear_index;
    for (shape, 0..) |dim, i| {
        const stride = strides[i];
        out_indices[i] = remaining / stride;
        remaining %= stride;
        std.debug.assert(out_indices[i] < @as(usize, @intCast(dim)));
    }
}

fn indicesToLinearIndex(indices: []const usize, strides: []const usize) usize {
    var linear: usize = 0;
    for (indices, 0..) |index, i| linear += index * strides[i];
    return linear;
}

fn elementCount(shape: []const i64) ?usize {
    var total: usize = 1;
    for (shape) |dim| {
        if (dim < 0) return null;
        total = std.math.mul(usize, total, @as(usize, @intCast(dim))) catch return null;
    }
    return total;
}

fn ggufListNames(self: *GgufStore, allocator: std.mem.Allocator) ![][]const u8 {
    const names = try allocator.alloc([]const u8, self.parsed.tensors.len);
    for (self.parsed.tensors, 0..) |tensor, i| names[i] = tensor.name;
    return names;
}

fn ggufNoopDeinit(_: *GgufStore) void {}

pub const CompositeGlinerStore = struct {
    allocator: std.mem.Allocator,
    encoder: *GgufStore,
    head_safetensors: ?*SafetensorsStore = null,
    head_gguf: ?*GgufStore = null,

    const vtable = TensorStore.VTable{
        .visitStorageSpans = @ptrCast(&visitStorageSpansImpl),
        .kind = @ptrCast(&kindImpl),
        .weightSource = @ptrCast(&weightSourceImpl),
        .describeTensor = @ptrCast(&describeTensorImpl),
        .describeTensorRange = @ptrCast(&describeTensorRangeImpl),
        .loadTensorRef = @ptrCast(&loadTensorRefImpl),
        .loadQuantizedStorageRef = @ptrCast(&loadQuantizedStorageRefImpl),
        .discardTensorFileCache = @ptrCast(&discardTensorFileCacheImpl),
        .preserveFileCacheOnDeinit = @ptrCast(&preserveFileCacheOnDeinitImpl),
        .ggufFile = @ptrCast(&ggufFileImpl),
        .deinit = @ptrCast(&deinitSelf),
    };

    const weight_source_vtable = weight_source_mod.WeightSource.VTable{
        .getTensor = @ptrCast(&getTensorImpl),
        .listNames = @ptrCast(&listNamesImpl),
        .deinit = @ptrCast(&weightSourceNoopDeinit),
    };

    pub fn initAbsolute(
        allocator: std.mem.Allocator,
        encoder_path: []const u8,
        head_path: []const u8,
        head_is_gguf: bool,
    ) !*CompositeGlinerStore {
        const self = try allocator.create(CompositeGlinerStore);
        errdefer allocator.destroy(self);
        self.* = .{
            .allocator = allocator,
            .encoder = try GgufStore.initAbsolute(allocator, encoder_path),
            .head_safetensors = if (head_is_gguf) null else try SafetensorsStore.initAbsolute(allocator, head_path),
            .head_gguf = if (head_is_gguf) try GgufStore.initAbsolute(allocator, head_path) else null,
        };
        return self;
    }

    pub fn tensorStore(self: *CompositeGlinerStore) TensorStore {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn visitStorageSpansImpl(self: *CompositeGlinerStore, visitor: StorageVisitor) !void {
        try GgufStore.visitStorageSpansImpl(self.encoder, visitor);
        if (self.head_gguf) |head| try GgufStore.visitStorageSpansImpl(head, visitor);
        if (self.head_safetensors) |head| try SafetensorsStore.visitStorageSpansImpl(head, visitor);
    }

    fn kindImpl(_: *CompositeGlinerStore) StoreKind {
        return .gguf;
    }

    fn weightSourceImpl(self: *CompositeGlinerStore) !?weight_source_mod.WeightSource {
        return .{ .ptr = self, .vtable = &weight_source_vtable };
    }

    fn hasHeadTensor(self: *CompositeGlinerStore, name: []const u8) bool {
        if (self.head_safetensors) |head| return head.source.reader.header.tensors.contains(name);
        if (self.head_gguf) |head| {
            for (head.parsed.tensors) |tensor| {
                if (std.mem.eql(u8, tensor.name, name)) return true;
            }
        }
        return false;
    }

    fn describeTensorImpl(self: *CompositeGlinerStore, allocator: std.mem.Allocator, name: []const u8) !LazyTensorRef {
        if (self.hasHeadTensor(name)) {
            if (self.head_safetensors) |head| return head.describeTensorImpl(allocator, name);
            return self.head_gguf.?.describeTensorImpl(allocator, name);
        }
        return self.encoder.describeTensorImpl(allocator, name);
    }

    fn describeTensorRangeImpl(self: *CompositeGlinerStore, allocator: std.mem.Allocator, name: []const u8) !?TensorRangeRef {
        if (self.hasHeadTensor(name)) {
            if (self.head_safetensors) |head| return head.describeTensorRangeImpl(allocator, name);
            return null;
        }
        return null;
    }

    fn loadTensorRefImpl(self: *CompositeGlinerStore, tensor_ref: *const LazyTensorRef) !weight_source_mod.LoadedWeight {
        if (self.hasHeadTensor(tensor_ref.name)) {
            if (self.head_safetensors) |head| return head.loadTensorRefImpl(tensor_ref);
            return self.head_gguf.?.loadTensorRefImpl(tensor_ref);
        }
        return self.encoder.loadTensorRefImpl(tensor_ref);
    }

    fn loadQuantizedStorageRefImpl(self: *CompositeGlinerStore, tensor_ref: *const LazyTensorRef) !?weight_source_mod.QuantizedStorage {
        if (self.hasHeadTensor(tensor_ref.name)) {
            if (self.head_safetensors != null) return null;
            return self.head_gguf.?.loadQuantizedStorageRefImpl(tensor_ref);
        }
        return self.encoder.loadQuantizedStorageRefImpl(tensor_ref);
    }

    fn discardTensorFileCacheImpl(self: *CompositeGlinerStore, name: []const u8) void {
        if (self.hasHeadTensor(name)) {
            if (self.head_gguf) |head| head.discardTensorFileCache(name);
            return;
        }
        self.encoder.discardTensorFileCache(name);
    }

    fn preserveFileCacheOnDeinitImpl(self: *CompositeGlinerStore) void {
        self.encoder.preserveFileCacheOnDeinitImpl();
        if (self.head_gguf) |head| head.preserveFileCacheOnDeinitImpl();
    }

    fn ggufFileImpl(self: *CompositeGlinerStore) ?*const gguf_mod.format.File {
        return &self.encoder.parsed;
    }

    fn deinitSelf(self: *CompositeGlinerStore) void {
        self.encoder.tensorStore().deinit();
        if (self.head_safetensors) |head| head.tensorStore().deinit();
        if (self.head_gguf) |head| head.tensorStore().deinit();
        self.allocator.destroy(self);
    }

    fn getTensorImpl(self: *CompositeGlinerStore, name: []const u8) !weight_source_mod.LoadedWeight {
        if (self.hasHeadTensor(name)) {
            if (self.head_safetensors) |head| {
                var tensor = try head.source.reader.readTensor(name);
                if (tensor.dtype == .f16 or tensor.dtype == .bf16) {
                    const converted = try weight_source_mod.convertToF32(self.allocator, &tensor);
                    tensor.deinit();
                    return .{ .tensor = converted, .quantized = false };
                }
                return .{ .tensor = tensor, .quantized = false };
            }
            return ggufGetTensor(self.head_gguf.?, name);
        }
        return ggufGetTensor(self.encoder, name);
    }

    fn listNamesImpl(self: *CompositeGlinerStore, allocator: std.mem.Allocator) ![][]const u8 {
        const encoder_names = try ggufListNames(self.encoder, allocator);
        errdefer allocator.free(encoder_names);
        const head_names = if (self.head_safetensors) |head|
            try head.source.reader.header.tensorNames(allocator)
        else
            try ggufListNames(self.head_gguf.?, allocator);
        errdefer allocator.free(head_names);
        const names = try allocator.alloc([]const u8, encoder_names.len + head_names.len);
        @memcpy(names[0..encoder_names.len], encoder_names);
        @memcpy(names[encoder_names.len..], head_names);
        allocator.free(encoder_names);
        allocator.free(head_names);
        return names;
    }

    fn weightSourceNoopDeinit(_: *CompositeGlinerStore) void {}
};

/// A GGUF checkpoint together with its multimodal projector GGUF. Audio
/// encoder tensors (`a.*`, `mm.a.*`) resolve to the projector file, so a
/// session can register them as ordinary lazy weights and keep them
/// resident on the backend across requests instead of reloading and
/// dequantizing the whole encoder per request. Name listing covers the
/// checkpoint only; sessions ask for `projectorAudioNames` explicitly, so
/// backends that never call the encoder do not register or load them.
pub const CompositeProjectorStore = struct {
    allocator: std.mem.Allocator,
    primary: *GgufStore,
    projector: *GgufStore,

    const vtable = TensorStore.VTable{
        .visitStorageSpans = @ptrCast(&visitStorageSpansImpl),
        .kind = @ptrCast(&kindImpl),
        .weightSource = @ptrCast(&weightSourceImpl),
        .describeTensor = @ptrCast(&describeTensorImpl),
        .describeTensorRange = @ptrCast(&describeTensorRangeImpl),
        .loadTensorRef = @ptrCast(&loadTensorRefImpl),
        .loadQuantizedStorageRef = @ptrCast(&loadQuantizedStorageRefImpl),
        .discardTensorFileCache = @ptrCast(&discardTensorFileCacheImpl),
        .preserveFileCacheOnDeinit = @ptrCast(&preserveFileCacheOnDeinitImpl),
        .ggufFile = @ptrCast(&ggufFileImpl),
        .deinit = @ptrCast(&deinitSelf),
    };

    const weight_source_vtable = weight_source_mod.WeightSource.VTable{
        .getTensor = @ptrCast(&getTensorImpl),
        .listNames = @ptrCast(&listNamesImpl),
        .deinit = @ptrCast(&weightSourceNoopDeinit),
    };

    pub fn initAbsolute(allocator: std.mem.Allocator, primary_path: []const u8, projector_path: []const u8) !*CompositeProjectorStore {
        const self = try allocator.create(CompositeProjectorStore);
        errdefer allocator.destroy(self);
        const primary = try GgufStore.initAbsolute(allocator, primary_path);
        errdefer primary.tensorStore().deinit();
        const projector = try GgufStore.initAbsolute(allocator, projector_path);
        self.* = .{ .allocator = allocator, .primary = primary, .projector = projector };
        return self;
    }

    pub fn tensorStore(self: *CompositeProjectorStore) TensorStore {
        return .{ .ptr = self, .vtable = &vtable };
    }

    /// Whether the projector carries a Gemma 4 audio encoder, the only
    /// consumer of resident projector tensors today.
    pub fn hasGemma4AudioEncoder(self: *const CompositeProjectorStore) bool {
        const meta = gguf_mod.metadata.View.init(&self.projector.parsed);
        const projector_type = meta.getString("clip.audio.projector_type") orelse return false;
        return std.mem.startsWith(u8, projector_type, "gemma4");
    }

    pub fn isProjectorAudioName(name: []const u8) bool {
        return std.mem.startsWith(u8, name, "a.") or std.mem.startsWith(u8, name, "mm.a.");
    }

    /// Audio encoder tensor names, borrowed from the projector file for the
    /// store's lifetime; the caller frees only the slice.
    pub fn projectorAudioNames(self: *const CompositeProjectorStore, allocator: std.mem.Allocator) ![][]const u8 {
        var names = std.ArrayListUnmanaged([]const u8).empty;
        errdefer names.deinit(allocator);
        for (self.projector.parsed.tensors) |tensor| {
            if (isProjectorAudioName(tensor.name)) try names.append(allocator, tensor.name);
        }
        return names.toOwnedSlice(allocator);
    }

    fn hasProjectorTensor(self: *CompositeProjectorStore, name: []const u8) bool {
        if (gguf_mod.tensor_catalog.Catalog.init(&self.primary.parsed).find(name) != null) return false;
        return gguf_mod.tensor_catalog.Catalog.init(&self.projector.parsed).find(name) != null;
    }

    fn storeFor(self: *CompositeProjectorStore, name: []const u8) *GgufStore {
        return if (self.hasProjectorTensor(name)) self.projector else self.primary;
    }

    fn visitStorageSpansImpl(self: *CompositeProjectorStore, visitor: StorageVisitor) !void {
        try GgufStore.visitStorageSpansImpl(self.primary, visitor);
        try GgufStore.visitStorageSpansImpl(self.projector, visitor);
    }

    fn kindImpl(_: *CompositeProjectorStore) StoreKind {
        return .gguf;
    }

    fn weightSourceImpl(self: *CompositeProjectorStore) !?weight_source_mod.WeightSource {
        return .{ .ptr = self, .vtable = &weight_source_vtable };
    }

    fn describeTensorImpl(self: *CompositeProjectorStore, allocator: std.mem.Allocator, name: []const u8) !LazyTensorRef {
        return self.storeFor(name).describeTensorImpl(allocator, name);
    }

    fn describeTensorRangeImpl(_: *CompositeProjectorStore, _: std.mem.Allocator, _: []const u8) !?TensorRangeRef {
        return null;
    }

    fn loadTensorRefImpl(self: *CompositeProjectorStore, tensor_ref: *const LazyTensorRef) !weight_source_mod.LoadedWeight {
        return ggufGetTensorRef(self.storeFor(tensor_ref.name), tensor_ref);
    }

    fn loadQuantizedStorageRefImpl(self: *CompositeProjectorStore, tensor_ref: *const LazyTensorRef) !?weight_source_mod.QuantizedStorage {
        return ggufGetQuantizedStorageRef(self.storeFor(tensor_ref.name), tensor_ref);
    }

    fn discardTensorFileCacheImpl(self: *CompositeProjectorStore, name: []const u8) void {
        self.storeFor(name).discardTensorFileCache(name);
    }

    fn preserveFileCacheOnDeinitImpl(self: *CompositeProjectorStore) void {
        self.primary.preserveFileCacheOnDeinitImpl();
        self.projector.preserveFileCacheOnDeinitImpl();
    }

    fn ggufFileImpl(self: *CompositeProjectorStore) ?*const gguf_mod.format.File {
        return &self.primary.parsed;
    }

    fn deinitSelf(self: *CompositeProjectorStore) void {
        self.primary.tensorStore().deinit();
        self.projector.tensorStore().deinit();
        self.allocator.destroy(self);
    }

    fn getTensorImpl(self: *CompositeProjectorStore, name: []const u8) !weight_source_mod.LoadedWeight {
        return ggufGetTensor(self.storeFor(name), name);
    }

    fn listNamesImpl(self: *CompositeProjectorStore, allocator: std.mem.Allocator) ![][]const u8 {
        return ggufListNames(self.primary, allocator);
    }

    fn weightSourceNoopDeinit(_: *CompositeProjectorStore) void {}
};

/// The projector audio tensor names a session should register as lazy
/// weights, or null when `store` is not a projector composite. The caller
/// frees the slice only.
pub fn projectorAudioTensorNames(store: TensorStore, allocator: std.mem.Allocator) !?[][]const u8 {
    if (store.vtable != &CompositeProjectorStore.vtable) return null;
    const composite: *CompositeProjectorStore = @ptrCast(@alignCast(store.ptr));
    return try composite.projectorAudioNames(allocator);
}

pub fn openFromManifest(allocator: std.mem.Allocator, manifest: manifest_mod.ModelManifest) !TensorStore {
    if (manifest.hasIncompleteGlinerBundle()) return error.IncompleteGlinerBundle;
    if (manifest.hasIncompleteFlorence2GgufBundle()) return error.IncompleteFlorence2Bundle;
    switch (manifest.nativeCompanion()) {
        .none => {},
        .gliner_gguf, .gliner_safetensors => |kind| {
            const store = try CompositeGlinerStore.initAbsolute(allocator, manifest.gguf_path.?, manifest.nativeCompanionPath().?, kind == .gliner_gguf);
            return store.tensorStore();
        },
        .projector => {
            const store = try CompositeProjectorStore.initAbsolute(allocator, manifest.gguf_path.?, manifest.gguf_projector_path.?);
            if (store.hasGemma4AudioEncoder()) return store.tensorStore();
            // The vision pipeline opens its own projector. Transfer the
            // already-parsed decoder mapping to the caller and keep clean
            // projector pages available for the upcoming media request.
            const primary = store.primary.tensorStore();
            store.projector.preserveFileCacheOnDeinitImpl();
            store.projector.deinitSelf();
            allocator.destroy(store);
            return primary;
        },
    }
    return switch (manifest.nativeWeightArtifactKind() orelse return error.NoTensorStoreFound) {
        .gguf => (try GgufStore.initAbsolute(allocator, manifest.gguf_path.?)).tensorStore(),
        .safetensors => (try SafetensorsStore.initAbsolute(allocator, manifest.safetensors_path.?)).tensorStore(),
        .sharded_safetensors => (try ShardedSafetensorsStore.initAbsolute(
            allocator,
            manifest.safetensors_index_path.?,
        )).tensorStore(),
    };
}

test "open sharded safetensors tensor store from manifest" {
    const allocator = std.testing.allocator;

    const shard1_json =
        \\{"tensor_a": {"dtype": "F32", "shape": [2], "data_offsets": [0, 8]}}
    ;
    const shard2_json =
        \\{"tensor_b": {"dtype": "F32", "shape": [2], "data_offsets": [0, 8]}}
    ;
    const index_json =
        \\{"weight_map":{"tensor_a":"model-00001-of-00002.safetensors","tensor_b":"model-00002-of-00002.safetensors"}}
    ;

    var shard1 = std.ArrayListUnmanaged(u8).empty;
    defer shard1.deinit(allocator);
    try appendLe(u64, allocator, &shard1, shard1_json.len);
    try shard1.appendSlice(allocator, shard1_json);
    try shard1.appendSlice(allocator, std.mem.asBytes(&[_]f32{ 1.0, 2.0 }));

    var shard2 = std.ArrayListUnmanaged(u8).empty;
    defer shard2.deinit(allocator);
    try appendLe(u64, allocator, &shard2, shard2_json.len);
    try shard2.appendSlice(allocator, shard2_json);
    try shard2.appendSlice(allocator, std.mem.asBytes(&[_]f32{ 3.0, 4.0 }));

    const dir_path = try testScratchDir(allocator, "tensor-store-sharded-safetensors");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }
    const shard1_path = try std.fs.path.join(allocator, &.{ dir_path, "model-00001-of-00002.safetensors" });
    defer allocator.free(shard1_path);
    const shard2_path = try std.fs.path.join(allocator, &.{ dir_path, "model-00002-of-00002.safetensors" });
    defer allocator.free(shard2_path);
    const index_path = try std.fs.path.join(allocator, &.{ dir_path, "model.safetensors.index.json" });
    defer allocator.free(index_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = shard1_path, .data = shard1.items });
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = shard2_path, .data = shard2.items });
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = index_path, .data = index_json });

    var manifest = manifest_mod.ModelManifest{
        .allocator = allocator,
        .safetensors_index_path = try allocator.dupe(u8, index_path),
    };
    defer manifest.deinit();

    const store = try openFromManifest(allocator, manifest);
    defer store.deinit();
    try std.testing.expectEqual(StoreKind.safetensors, store.kind());
    try expectMappedStorageInventory(store, allocator, 0);

    const source = (try store.weightSource()) orelse return error.TestUnexpectedResult;
    const names = try source.listNames(allocator);
    defer allocator.free(names);
    try std.testing.expectEqual(@as(usize, 2), names.len);

    var tensor_ref = try store.describeTensor(allocator, "tensor_b");
    defer tensor_ref.deinit(allocator);
    try std.testing.expectEqual(@as(usize, 8), tensor_ref.byte_len);

    var loaded = try store.loadTensorRef(&tensor_ref);
    defer loaded.deinit();
    try std.testing.expectEqual(@as(usize, 2), loaded.tensor.elementCount());
    try std.testing.expectApproxEqAbs(@as(f32, 3.0), loaded.tensor.asFloat32()[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 4.0), loaded.tensor.asFloat32()[1], 1e-6);
    try expectMappedStorageInventory(store, allocator, shard2.items.len);
    var first_ref = try store.describeTensor(allocator, "tensor_a");
    defer first_ref.deinit(allocator);
    try expectMappedStorageInventory(store, allocator, shard1.items.len + shard2.items.len);
}

test "safetensors tensor store preserves f16 dtype" {
    const allocator = std.testing.allocator;

    const json =
        \\{"weights": {"dtype": "F16", "shape": [2], "data_offsets": [0, 4]}}
    ;

    var file = std.ArrayListUnmanaged(u8).empty;
    defer file.deinit(allocator);
    try appendLe(u64, allocator, &file, json.len);
    try file.appendSlice(allocator, json);
    const values = [_]u16{ 0x3C00, 0x4000 };
    try file.appendSlice(allocator, std.mem.asBytes(&values));

    const dir_path = try testScratchDir(allocator, "tensor-store-safetensors-f16");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }
    const path = try std.fs.path.join(allocator, &.{ dir_path, "model.safetensors" });
    defer allocator.free(path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = path, .data = file.items });
    const gguf_path = try std.fs.path.join(allocator, &.{ dir_path, "export.gguf" });
    defer allocator.free(gguf_path);
    // A default export is colocated with its safetensors source. Keep this
    // deliberately invalid so the test proves the runtime never opens it.
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = gguf_path, .data = "stale export" });

    var manifest = manifest_mod.ModelManifest{
        .allocator = allocator,
        .safetensors_path = try allocator.dupe(u8, path),
        .gguf_path = try allocator.dupe(u8, gguf_path),
        // A colocated projector cannot turn the unused GGUF export into the
        // primary source when SafeTensors won artifact selection.
        .gguf_projector_path = try allocator.dupe(u8, "missing-unused-projector.gguf"),
    };
    defer manifest.deinit();

    const store = try openFromManifest(allocator, manifest);
    defer store.deinit();
    try expectMappedStorageInventory(store, allocator, file.items.len);
    try std.testing.expectEqual(StoreKind.safetensors, store.kind());

    var tensor_ref = try store.describeTensor(allocator, "weights");
    defer tensor_ref.deinit(allocator);
    var loaded = try store.loadTensorRef(&tensor_ref);
    defer loaded.deinit();
    try std.testing.expectEqual(@import("../backends/tensor.zig").DType.f16, loaded.tensor.dtype);
    try std.testing.expectEqualSlices(u8, std.mem.asBytes(&values), loaded.tensor.data);
}

test "safetensors tensor store describes absolute byte ranges" {
    const allocator = std.testing.allocator;

    const json =
        \\{"weights": {"dtype": "BF16", "shape": [2, 2], "data_offsets": [0, 8]}}
    ;

    var file = std.ArrayListUnmanaged(u8).empty;
    defer file.deinit(allocator);
    try appendLe(u64, allocator, &file, json.len);
    try file.appendSlice(allocator, json);
    const payload_offset = file.items.len;
    try file.appendSlice(allocator, &.{ 1, 2, 3, 4, 5, 6, 7, 8 });

    const dir_path = try testScratchDir(allocator, "tensor-store-safetensors-range");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }
    const path = try std.fs.path.join(allocator, &.{ dir_path, "model.safetensors" });
    defer allocator.free(path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = path, .data = file.items });

    var manifest = manifest_mod.ModelManifest{
        .allocator = allocator,
        .safetensors_path = try allocator.dupe(u8, path),
    };
    defer manifest.deinit();

    const store = try openFromManifest(allocator, manifest);
    defer store.deinit();

    var range = (try store.describeTensorRange(allocator, "weights")) orelse return error.TestUnexpectedResult;
    defer range.deinit(allocator);
    try std.testing.expectEqualStrings(path, range.path);
    try std.testing.expectEqual(@as(u64, @intCast(payload_offset)), range.byte_offset);
    try std.testing.expectEqual(@as(usize, 8), range.byte_len);
    try std.testing.expectEqual(DType.bf16, range.dtype);
    try std.testing.expectEqual(@as(i64, 2), range.shape[0]);
    try std.testing.expectEqual(@as(i64, 2), range.shape[1]);
}

test "open gguf tensor store from manifest" {
    const allocator = std.testing.allocator;

    var data = std.ArrayListUnmanaged(u8).empty;
    defer data.deinit(allocator);

    try data.appendSlice(allocator, "GGUF");
    try appendLe(u32, allocator, &data, 3);
    try appendLe(u64, allocator, &data, 1);
    try appendLe(u64, allocator, &data, 0);
    try appendString(allocator, &data, "tok_embeddings.weight");
    try appendLe(u32, allocator, &data, 1);
    try appendLe(u64, allocator, &data, 4);
    try appendLe(u32, allocator, &data, @backingInt(gguf_mod.tensor_types.KnownTensorType.F16));
    try appendLe(u64, allocator, &data, 0);
    try padToAlignment(allocator, &data, gguf_mod.format.default_alignment);
    try data.appendSlice(allocator, &[_]u8{ 0x00, 0x3C, 0x00, 0x40, 0x00, 0x42, 0x00, 0x44 });

    const dir_path = try testScratchDir(allocator, "tensor-store-gguf");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }
    const path = try std.fs.path.join(allocator, &.{ dir_path, "model.gguf" });
    defer allocator.free(path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = path, .data = data.items });

    var manifest = manifest_mod.ModelManifest{
        .allocator = allocator,
        .gguf_path = try allocator.dupe(u8, path),
    };
    defer manifest.deinit();

    const store = try openFromManifest(allocator, manifest);
    defer store.deinit();
    try expectMappedStorageInventory(store, allocator, data.items.len);
    try std.testing.expectEqual(StoreKind.gguf, store.kind());
    try std.testing.expect(store.ggufFile() != null);

    try std.testing.expect((try store.weightSource()) != null);
    var tensor_ref = try store.describeTensor(allocator, "tok_embeddings.weight");
    try std.testing.expectEqual(@as(usize, 8), tensor_ref.byte_len);
    var loaded = try store.loadTensorRef(&tensor_ref);
    defer loaded.deinit();
    try std.testing.expectEqual(@as(usize, 4), loaded.tensor.elementCount());
    try std.testing.expectEqual(@import("../backends/tensor.zig").DType.f16, loaded.tensor.dtype);
    try std.testing.expectEqualSlices(u8, &[_]u8{ 0x00, 0x3C, 0x00, 0x40, 0x00, 0x42, 0x00, 0x44 }, loaded.tensor.data);
    tensor_ref.deinit(allocator);
}

fn appendTestGgufF32Tensor(allocator: std.mem.Allocator, data: *std.ArrayListUnmanaged(u8), name: []const u8, offset: u64) !void {
    try appendString(allocator, data, name);
    try appendLe(u32, allocator, data, 1);
    try appendLe(u64, allocator, data, 2);
    try appendLe(u32, allocator, data, @backingInt(gguf_mod.tensor_types.KnownTensorType.F32));
    try appendLe(u64, allocator, data, offset);
}

/// A minimal Gemma 4 audio projector GGUF on disk for tests: `clip` with
/// `gemma4a` audio metadata, one `a.*` tensor (`[5, 6]`) and one `v.*`
/// tensor (`[7, 8]`), written under a scratch directory the caller removes
/// through `deinit`.
pub const Gemma4AudioProjectorFixture = struct {
    dir_path: []u8,
    projector_path: []u8,

    pub fn deinit(self: *Gemma4AudioProjectorFixture, allocator: std.mem.Allocator) void {
        compat.cwd().deleteTree(compat.io(), self.dir_path) catch {};
        allocator.free(self.projector_path);
        allocator.free(self.dir_path);
    }
};

pub fn writeGemma4AudioProjectorFixture(allocator: std.mem.Allocator, dir_name: []const u8) !Gemma4AudioProjectorFixture {
    var projector = std.ArrayListUnmanaged(u8).empty;
    defer projector.deinit(allocator);
    try appendGemma4AudioProjectorFixtureBytes(allocator, &projector);
    const dir_path = try testScratchDir(allocator, dir_name);
    errdefer allocator.free(dir_path);
    const projector_path = try std.fs.path.join(allocator, &.{ dir_path, "mmproj.gguf" });
    errdefer allocator.free(projector_path);
    try compat.cwd().writeFile(compat.io(), .{ .sub_path = projector_path, .data = projector.items });
    return .{ .dir_path = dir_path, .projector_path = projector_path };
}

fn appendGemma4AudioProjectorFixtureBytes(allocator: std.mem.Allocator, projector: *std.ArrayListUnmanaged(u8)) !void {
    try projector.appendSlice(allocator, "GGUF");
    try appendLe(u32, allocator, projector, 3);
    try appendLe(u64, allocator, projector, 2);
    try appendLe(u64, allocator, projector, 2);
    try appendString(allocator, projector, "general.architecture");
    try appendLe(u32, allocator, projector, 8);
    try appendString(allocator, projector, "clip");
    try appendString(allocator, projector, "clip.audio.projector_type");
    try appendLe(u32, allocator, projector, 8);
    try appendString(allocator, projector, "gemma4a");
    try appendTestGgufF32Tensor(allocator, projector, "a.blk.0.ffn_up.weight", 0);
    try appendTestGgufF32Tensor(allocator, projector, "v.blk.0.attn_q.weight", gguf_mod.format.default_alignment);
    try padToAlignment(allocator, projector, gguf_mod.format.default_alignment);
    try projector.appendSlice(allocator, std.mem.asBytes(&[_]f32{ 5.0, 6.0 }));
    try padToAlignment(allocator, projector, gguf_mod.format.default_alignment);
    try projector.appendSlice(allocator, std.mem.asBytes(&[_]f32{ 7.0, 8.0 }));
}

test "open gguf checkpoint with its gemma4 audio projector from manifest" {
    const allocator = std.testing.allocator;

    // Checkpoint: one string metadata entry, one tensor.
    var primary = std.ArrayListUnmanaged(u8).empty;
    defer primary.deinit(allocator);
    try primary.appendSlice(allocator, "GGUF");
    try appendLe(u32, allocator, &primary, 3);
    try appendLe(u64, allocator, &primary, 1);
    try appendLe(u64, allocator, &primary, 1);
    try appendString(allocator, &primary, "general.architecture");
    try appendLe(u32, allocator, &primary, 8);
    try appendString(allocator, &primary, "gemma4");
    try appendTestGgufF32Tensor(allocator, &primary, "blk.0.attn_q.weight", 0);
    try padToAlignment(allocator, &primary, gguf_mod.format.default_alignment);
    try primary.appendSlice(allocator, std.mem.asBytes(&[_]f32{ 1.0, 2.0 }));

    // Projector: audio type metadata, one audio tensor and one vision tensor.
    var projector = std.ArrayListUnmanaged(u8).empty;
    defer projector.deinit(allocator);
    try appendGemma4AudioProjectorFixtureBytes(allocator, &projector);

    const dir_path = try testScratchDir(allocator, "tensor-store-projector-composite");
    defer {
        compat.cwd().deleteTree(compat.io(), dir_path) catch {};
        allocator.free(dir_path);
    }
    const gguf_path = try std.fs.path.join(allocator, &.{ dir_path, "model.gguf" });
    defer allocator.free(gguf_path);
    const projector_path = try std.fs.path.join(allocator, &.{ dir_path, "mmproj.gguf" });
    defer allocator.free(projector_path);
    try compat.cwd().writeFile(compat.io(), .{ .sub_path = gguf_path, .data = primary.items });
    try compat.cwd().writeFile(compat.io(), .{ .sub_path = projector_path, .data = projector.items });

    var manifest = manifest_mod.ModelManifest{
        .allocator = allocator,
        .gguf_path = try allocator.dupe(u8, gguf_path),
        .gguf_projector_path = try allocator.dupe(u8, projector_path),
    };
    defer manifest.deinit();

    const store = try openFromManifest(allocator, manifest);
    defer store.deinit();
    try expectMappedStorageInventory(store, allocator, primary.items.len + projector.items.len);
    if (builtin.os.tag == .macos or builtin.os.tag == .linux) {
        const model = store.primaryGgufMapping() orelse return error.TestUnexpectedResult;
        try std.testing.expectEqualSlices(u8, primary.items, model.bytes);
        const alias = try std.posix.mmap(null, model.bytes.len, .{ .READ = true }, .{ .TYPE = .SHARED }, model.fd, 0);
        defer std.posix.munmap(alias);
        try std.testing.expectEqualSlices(u8, primary.items, alias);
    }
    try std.testing.expectEqual(StoreKind.gguf, store.kind());
    try std.testing.expect(store.ggufFile() != null);

    // Listing covers the checkpoint only; audio names come from the helper.
    const source = (try store.weightSource()) orelse return error.TestUnexpectedResult;
    const names = try source.listNames(allocator);
    defer allocator.free(names);
    try std.testing.expectEqual(@as(usize, 1), names.len);
    try std.testing.expectEqualStrings("blk.0.attn_q.weight", names[0]);
    const audio_names = (try projectorAudioTensorNames(store, allocator)) orelse return error.TestUnexpectedResult;
    defer allocator.free(audio_names);
    try std.testing.expectEqual(@as(usize, 1), audio_names.len);
    try std.testing.expectEqualStrings("a.blk.0.ffn_up.weight", audio_names[0]);

    // Audio tensors load from the projector, checkpoint tensors from the primary.
    var audio_ref = try store.describeTensor(allocator, "a.blk.0.ffn_up.weight");
    defer audio_ref.deinit(allocator);
    var audio = try store.loadTensorRef(&audio_ref);
    defer audio.deinit();
    try std.testing.expectEqualSlices(f32, &[_]f32{ 5.0, 6.0 }, audio.tensor.asFloat32());
    var primary_ref = try store.describeTensor(allocator, "blk.0.attn_q.weight");
    defer primary_ref.deinit(allocator);
    var primary_loaded = try store.loadTensorRef(&primary_ref);
    defer primary_loaded.deinit();
    try std.testing.expectEqualSlices(f32, &[_]f32{ 1.0, 2.0 }, primary_loaded.tensor.asFloat32());
    try std.testing.expect(store.matchesMappedGgufF32(&audio_ref, &audio.tensor));
    try std.testing.expect(store.matchesMappedGgufF32(&primary_ref, &primary_loaded.tensor));
    var foreign_payload = audio.tensor;
    foreign_payload.data = primary_loaded.tensor.data;
    try std.testing.expect(!store.matchesMappedGgufF32(&audio_ref, &foreign_payload));
    var foreign_mapping = audio.tensor;
    foreign_mapping.mmap_source_bytes = primary_loaded.tensor.mmap_source_bytes;
    try std.testing.expect(!store.matchesMappedGgufF32(&audio_ref, &foreign_mapping));
    var wrong_index = audio_ref;
    wrong_index.gguf_dense.?.index += 1;
    try std.testing.expect(!store.matchesMappedGgufF32(&wrong_index, &audio.tensor));
    wrong_index.gguf_dense.?.index = std.math.maxInt(usize);
    try std.testing.expect(!store.matchesMappedGgufF32(&wrong_index, &audio.tensor));
    const auxiliary = (try store.auxiliaryTensorNames(allocator)) orelse return error.TestUnexpectedResult;
    defer allocator.free(auxiliary);
    try std.testing.expectEqual(@as(usize, 2), auxiliary.len);
    var vision_ref = try store.describeTensor(allocator, "v.blk.0.attn_q.weight");
    defer vision_ref.deinit(allocator);
    var vision = try store.loadTensorRef(&vision_ref);
    defer vision.deinit();
    try std.testing.expectEqual(@as(usize, 2), vision.tensor.asFloat32().len);

    // A plain checkpoint store is not a projector composite.
    var plain_manifest = manifest_mod.ModelManifest{
        .allocator = allocator,
        .gguf_path = try allocator.dupe(u8, gguf_path),
    };
    defer plain_manifest.deinit();
    const plain = try openFromManifest(allocator, plain_manifest);
    defer plain.deinit();
    try std.testing.expect((try projectorAudioTensorNames(plain, allocator)) == null);
}

test "open split gliner gguf bundle from manifest" {
    const allocator = std.testing.allocator;

    var gguf_data = std.ArrayListUnmanaged(u8).empty;
    defer gguf_data.deinit(allocator);
    try gguf_data.appendSlice(allocator, "GGUF");
    try appendLe(u32, allocator, &gguf_data, 3);
    try appendLe(u64, allocator, &gguf_data, 1);
    try appendLe(u64, allocator, &gguf_data, 1);
    try appendString(allocator, &gguf_data, "general.architecture");
    try appendLe(u32, allocator, &gguf_data, 8);
    try appendString(allocator, &gguf_data, "deberta");
    try appendString(allocator, &gguf_data, "embeddings.word_embeddings.weight");
    try appendLe(u32, allocator, &gguf_data, 1);
    try appendLe(u64, allocator, &gguf_data, 4);
    try appendLe(u32, allocator, &gguf_data, @backingInt(gguf_mod.tensor_types.KnownTensorType.F16));
    try appendLe(u64, allocator, &gguf_data, 0);
    try padToAlignment(allocator, &gguf_data, gguf_mod.format.default_alignment);
    try gguf_data.appendSlice(allocator, &[_]u8{ 0x00, 0x3C, 0x00, 0x40, 0x00, 0x42, 0x00, 0x44 });

    var head_data = std.ArrayListUnmanaged(u8).empty;
    defer head_data.deinit(allocator);
    try head_data.appendSlice(allocator, "GGUF");
    try appendLe(u32, allocator, &head_data, 3);
    try appendLe(u64, allocator, &head_data, 2);
    try appendLe(u64, allocator, &head_data, 1);
    try appendString(allocator, &head_data, "general.architecture");
    try appendLe(u32, allocator, &head_data, 8);
    try appendString(allocator, &head_data, "antfly-gliner-head");
    try appendString(allocator, &head_data, "span_rep.test");
    try appendLe(u32, allocator, &head_data, 1);
    try appendLe(u64, allocator, &head_data, 2);
    try appendLe(u32, allocator, &head_data, @backingInt(gguf_mod.tensor_types.KnownTensorType.F32));
    try appendLe(u64, allocator, &head_data, 0);
    try appendString(allocator, &head_data, "span_rep.quant.weight");
    try appendLe(u32, allocator, &head_data, 2);
    try appendLe(u64, allocator, &head_data, 256);
    try appendLe(u64, allocator, &head_data, 2);
    try appendLe(u32, allocator, &head_data, @backingInt(gguf_mod.tensor_types.KnownTensorType.Q4_K));
    try appendLe(u64, allocator, &head_data, gguf_mod.format.default_alignment);
    try padToAlignment(allocator, &head_data, gguf_mod.format.default_alignment);
    try head_data.appendSlice(allocator, std.mem.asBytes(&[_]f32{ 5.0, 6.0 }));
    try padToAlignment(allocator, &head_data, gguf_mod.format.default_alignment);
    try head_data.appendNTimes(allocator, 0, 288);

    const dir_path = try testScratchDir(allocator, "tensor-store-gliner-split");
    defer {
        std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
        allocator.free(dir_path);
    }
    const gguf_path = try std.fs.path.join(allocator, &.{ dir_path, "encoder.gguf" });
    defer allocator.free(gguf_path);
    const head_path = try std.fs.path.join(allocator, &.{ dir_path, "gliner_head.gguf" });
    defer allocator.free(head_path);
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = gguf_path, .data = gguf_data.items });
    try std.Io.Dir.cwd().writeFile(compat.testingIo(), .{ .sub_path = head_path, .data = head_data.items });

    var manifest = manifest_mod.ModelManifest{
        .allocator = allocator,
        .gguf_path = try allocator.dupe(u8, gguf_path),
        .gliner_head_gguf_path = try allocator.dupe(u8, head_path),
        .gliner_model_type = try allocator.dupe(u8, "gliner2"),
    };
    defer manifest.deinit();

    const store = try openFromManifest(allocator, manifest);
    defer store.deinit();
    try expectMappedStorageInventory(store, allocator, gguf_data.items.len + head_data.items.len);
    try std.testing.expectEqual(StoreKind.gguf, store.kind());
    try std.testing.expect(store.ggufFile() != null);

    const snapshot = store.glinerGgufSnapshot() orelse return error.TestUnexpectedResult;
    try std.testing.expectEqualSlices(u8, gguf_data.items, snapshot.encoder);
    try std.testing.expectEqualSlices(u8, head_data.items, snapshot.head);
    try std.testing.expectEqual(@as(usize, 3), snapshot.tensor_count);
    try std.testing.expect(!snapshot.all_f32);
    try std.testing.expect(store.ggufArtifactBytes() == null);

    const composite: *CompositeGlinerStore = @ptrCast(@alignCast(store.ptr));
    const original_name = composite.head_gguf.?.parsed.tensors[0].name;
    composite.head_gguf.?.parsed.tensors[0].name = composite.encoder.parsed.tensors[0].name;
    const shadowed = store.glinerGgufSnapshot();
    composite.head_gguf.?.parsed.tensors[0].name = original_name;
    try std.testing.expect(shadowed == null);

    const source = (try store.weightSource()) orelse return error.TestUnexpectedResult;
    const names = try source.listNames(allocator);
    defer allocator.free(names);
    try std.testing.expectEqual(@as(usize, 3), names.len);

    var head_ref = try store.describeTensor(allocator, "span_rep.test");
    defer head_ref.deinit(allocator);
    var head_loaded = try store.loadTensorRef(&head_ref);
    defer head_loaded.deinit();
    try std.testing.expectEqual(@as(usize, 2), head_loaded.tensor.elementCount());
    const first_bits = std.mem.readInt(u32, head_loaded.tensor.data[0..4], .little);
    const second_bits = std.mem.readInt(u32, head_loaded.tensor.data[4..8], .little);
    try std.testing.expectApproxEqAbs(@as(f32, 5.0), @as(f32, @bitCast(first_bits)), 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 6.0), @as(f32, @bitCast(second_bits)), 1e-6);

    var quant_ref = try store.describeTensor(allocator, "span_rep.quant.weight");
    defer quant_ref.deinit(allocator);
    try std.testing.expect(quant_ref.quantized);
    var quant_storage = (try store.loadQuantizedStorageRef(&quant_ref)) orelse return error.TestUnexpectedResult;
    defer quant_storage.deinit();
    try std.testing.expectEqual(
        gguf_mod.tensor_types.TensorType{ .known = .Q4_K },
        quant_storage.tensor_type,
    );
    try std.testing.expectEqualSlices(i64, &.{ 2, 256 }, quant_storage.shape);
    try std.testing.expectEqual(@as(usize, 288), quant_storage.raw_bytes.len);
    try std.testing.expect(!quant_storage.raw_owned);

    var encoder_ref = try store.describeTensor(allocator, "embeddings.word_embeddings.weight");
    defer encoder_ref.deinit(allocator);
    var encoder_loaded = try store.loadTensorRef(&encoder_ref);
    defer encoder_loaded.deinit();
    try std.testing.expectEqual(@as(usize, 4), encoder_loaded.tensor.elementCount());
}

fn appendLe(comptime T: type, allocator: std.mem.Allocator, data: *std.ArrayListUnmanaged(u8), value: T) !void {
    var buf: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &buf, value, .little);
    try data.appendSlice(allocator, &buf);
}

fn appendString(allocator: std.mem.Allocator, data: *std.ArrayListUnmanaged(u8), value: []const u8) !void {
    try appendLe(u64, allocator, data, value.len);
    try data.appendSlice(allocator, value);
}

fn testScratchDir(allocator: std.mem.Allocator, name: []const u8) ![]u8 {
    const root = try std.fmt.allocPrint(allocator, "antfly-inference-model-tests-{d}", .{std.posix.system.getpid()});
    defer allocator.free(root);
    const dir_path = try std.fs.path.join(allocator, &.{ ".zig-cache", "tmp", root, name });
    errdefer allocator.free(dir_path);
    std.Io.Dir.cwd().deleteTree(compat.testingIo(), dir_path) catch {};
    try std.Io.Dir.cwd().createDirPath(compat.testingIo(), dir_path);
    return dir_path;
}

fn padToAlignment(allocator: std.mem.Allocator, data: *std.ArrayListUnmanaged(u8), alignment: u64) !void {
    const rem = data.items.len % alignment;
    if (rem == 0) return;
    try data.appendNTimes(allocator, 0, alignment - rem);
}

fn expectMappedStorageInventory(store: TensorStore, allocator: std.mem.Allocator, expected: usize) !void {
    const inventory = @import("../execution/storage_inventory.zig");
    var collector = inventory.Collector{ .allocator = allocator };
    defer collector.deinit();
    try std.testing.expect(try store.visitStorageSpans(collector.visitor()));
    const result = try collector.finish(true);
    try std.testing.expectEqual(@as(u64, expected), result.mapped_file_extent_bytes);
    try std.testing.expectEqual(@as(u64, 0), result.owned_heap_payload_bytes);
    for (collector.ranges.items) |span| {
        if (span.class != .mapped_file) continue;
        const pointer: [*]const u8 = @ptrFromInt(span.start);
        const mapped = pointer[0 .. span.end - span.start];
        try std.testing.expect(store.ownsMappedStorageSpan(mapped));
        if (mapped.len > 1) try std.testing.expect(!store.ownsMappedStorageSpan(mapped[1..]));
        var copied = store;
        var copied_table = store.vtable.*;
        copied.vtable = &copied_table;
        try std.testing.expect(!copied.ownsMappedStorageSpan(mapped));
    }
    // Even a familiar kind cannot authorize a downcast for an opaque source.
    var custom = store;
    var table = store.vtable.*;
    table.visitStorageSpans = null;
    custom.vtable = &table;
    try std.testing.expect(!try custom.visitStorageSpans(collector.visitor()));
}

test "Native canonical GGUF cold geometry is exact same immutable quantized source without payload preparation" {
    const a = std.testing.allocator;
    const writer = @import("../gguf/writer.zig");
    var layout = try writer.buildLayout(a, &.{}, &.{.{ .name = "matrix.weight", .dimensions = &.{ 32, 64 }, .tensor_type = .{ .known = .Q8_0 } }});
    defer layout.deinit(a);
    var bytes: std.ArrayListUnmanaged(u8) = .empty;
    defer bytes.deinit(a);
    try bytes.appendSlice(a, layout.header_bytes);
    const data_offset = std.mem.alignForward(usize, bytes.items.len, @intCast(layout.alignment));
    try bytes.appendNTimes(a, 0, data_offset - bytes.items.len + 64 * 34);
    const canonical = try GgufStore.initOwnedBytes(a, "native-cold-geometry", bytes.items);
    const store = canonical.tensorStore();
    defer store.deinit();
    var ref = try store.describeTensor(a, "matrix.weight");
    defer ref.deinit(a);
    const geometry = (try store.nativeQuantizedSource(&ref)) orelse return error.TestUnexpectedResult;
    var actual = (try store.loadQuantizedStorageRef(&ref)) orelse return error.TestUnexpectedResult;
    defer actual.deinit();
    try std.testing.expect(geometry.raw_bytes.ptr == actual.raw_bytes.ptr);
    try std.testing.expectEqual(actual.raw_bytes.len, geometry.raw_bytes.len);
    try std.testing.expectEqualSlices(i64, actual.shape, &geometry.shape);
    try std.testing.expectEqualSlices(i64, &.{ 64, 32 }, &geometry.shape);
    try std.testing.expectEqualStrings(actual.source_name.?, geometry.source_name);
    try std.testing.expectEqual(@as(usize, 0), actual.prepared.ownedBytes());
    // Metadata aliases of the public table cannot certify a foreign ctx.
    var copied = store.vtable.*;
    var forged = store;
    forged.vtable = &copied;
    forged.ptr = @ptrFromInt(16);
    try std.testing.expect((try forged.nativeQuantizedSource(&ref)) == null);
    ref.packed_expert_count = 2;
    try std.testing.expect((try store.nativeQuantizedSource(&ref)) == null);
}

test "Native typed mapped source rejects fused expert alias and copied-table recipes before opaque access" {
    const canonical = TensorStore{ .ptr = @ptrFromInt(16), .vtable = &SafetensorsStore.vtable };
    for ([_]LazyTensorRef{
        .{ .name = "weight", .fused_gate_up = true },
        .{ .name = "weight", .fused_gate_up_index = 1 },
        .{ .name = "weight", .packed_expert_index = 0 },
        .{ .name = "weight", .packed_expert_count = 2 },
        .{ .name = "alias", .source_name = "actual" },
    }) |ref| try std.testing.expect(try canonical.nativeTypedMappedSource(&ref) == null);
    var copied = SafetensorsStore.vtable;
    const foreign = TensorStore{ .ptr = @ptrFromInt(16), .vtable = &copied };
    try std.testing.expect(try foreign.nativeTypedMappedSource(&.{ .name = "weight" }) == null);
}

test "PJRT admission measures expanded operands from safetensors metadata" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var temporary = std.testing.tmpDir(.{});
    defer temporary.cleanup();
    const json = "{\"w\":{\"dtype\":\"BF16\",\"shape\":[2,2],\"data_offsets\":[0,8]}}";
    const padding = (8 - json.len % 8) % 8;
    const header = std.fmt.comptimePrint("{s}{s}", .{ json, "        "[0..padding] });
    const length = std.mem.nativeToLittle(u64, header.len);
    const payload: [8]u8 = @splat(0);
    var file = try temporary.dir.createFile(io, "weights.safetensors", .{});
    defer file.close(io);
    try file.writeStreamingAll(io, std.mem.asBytes(&length));
    try file.writeStreamingAll(io, header);
    try file.writeStreamingAll(io, &payload);
    const path = try temporary.dir.realPathFileAlloc(io, "weights.safetensors", a);
    defer a.free(path);
    const owner = try SafetensorsStore.initAbsolute(a, path);
    const store = owner.tensorStore();
    defer store.deinit();
    const footprint = try store.float32Footprint(a);
    try std.testing.expectEqual(@as(usize, 16), footprint.bytes);
    try std.testing.expectEqual(@as(usize, 16), footprint.largest_tensor_bytes);
    try std.testing.expectEqual(@as(usize, 0), footprint.mapped_f32_alias_bytes);
    var invalid = TensorStore.Float32Footprint{};
    try std.testing.expectError(error.ResourceLimitExceeded, invalid.addShape(&[_]i64{-1}, 0));
    try std.testing.expectError(error.ResourceLimitExceeded, invalid.addShape(&[_]usize{std.math.maxInt(usize)}, 0));
}

test "PJRT admission inventories actual aligned F32 mapping aliases" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var temporary = std.testing.tmpDir(.{});
    defer temporary.cleanup();
    const json = "{\"w\":{\"dtype\":\"F32\",\"shape\":[2],\"data_offsets\":[0,8]}}";
    const padding = (8 - json.len % 8) % 8;
    const header = std.fmt.comptimePrint("{s}{s}", .{ json, "        "[0..padding] });
    const length = std.mem.nativeToLittle(u64, header.len);
    const values = [_]f32{ 1.25, -2.5 };
    var file = try temporary.dir.createFile(io, "weights.safetensors", .{});
    defer file.close(io);
    try file.writeStreamingAll(io, std.mem.asBytes(&length));
    try file.writeStreamingAll(io, header);
    try file.writeStreamingAll(io, std.mem.asBytes(&values));
    const path = try temporary.dir.realPathFileAlloc(io, "weights.safetensors", a);
    defer a.free(path);
    const owner = try SafetensorsStore.initAbsolute(a, path);
    const store = owner.tensorStore();
    defer store.deinit();
    const footprint = try store.float32Footprint(a);
    try std.testing.expectEqual(@as(usize, 8), footprint.bytes);
    try std.testing.expectEqual(@as(usize, 8), footprint.mapped_f32_alias_bytes);
    var tensor = try owner.source.reader.readTensor("w");
    defer tensor.deinit();
    try std.testing.expect(!tensor.owns_data);
    try std.testing.expectEqualSlices(f32, &values, tensor.asFloat32());
    try std.testing.expectEqual(@intFromPtr(owner.source.reader.file_bytes.ptr) + owner.source.reader.data_offset, @intFromPtr(tensor.data.ptr));
}

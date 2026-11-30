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

/// Lossless widening of checkpoint BF16 bits, including unaligned file views.
/// Explicit vectors avoid scalar byte assembly in the hot weight-load path.
pub fn widenBf16LittleEndian(bytes: []const u8, output: []f32) void {
    std.debug.assert(bytes.len == output.len * 2);
    var i: usize = 0;
    if (comptime @import("builtin").cpu.arch.endian() == .little) {
        const source: [*]align(1) const u16 = @ptrCast(bytes.ptr);
        const shift: @Vector(8, u32) = @splat(16);
        while (i + 8 <= output.len) : (i += 8) {
            const narrow: @Vector(8, u16) = source[i..][0..8].*;
            const wide: @Vector(8, u32) = narrow;
            output[i..][0..8].* = @as(@Vector(8, f32), @bitCast(wide << shift));
        }
    }
    while (i < output.len) : (i += 1) {
        output[i] = @bitCast(@as(u32, std.mem.readInt(u16, bytes[i * 2 ..][0..2], .little)) << 16);
    }
}

test "embeddinggemma2 BF16 widening preserves every bit pattern unaligned views and tails" {
    const a = std.testing.allocator;
    const bytes = try a.alloc(u8, 65536 * 2 + 1);
    defer a.free(bytes);
    const output = try a.alloc(f32, 65536);
    defer a.free(output);
    for ([_]usize{ 0, 1 }) |offset| {
        for (0..65536) |i| std.mem.writeInt(u16, bytes[offset + i * 2 ..][0..2], @intCast(i), .little);
        for ([_]usize{ 0, 1, 7, 8, 9, 65535, 65536 }) |count| {
            widenBf16LittleEndian(bytes[offset..][0 .. count * 2], output[0..count]);
            for (output[0..count], 0..) |x, i| try std.testing.expectEqual(@as(u32, @intCast(i)) << 16, @as(u32, @bitCast(x)));
        }
    }
}

pub const DType = enum {
    f32,
    f16,
    bf16,
    f64,
    i8,
    i16,
    i32,
    i64,
    u8,
    bool_,

    pub fn byteSize(self: DType) usize {
        return switch (self) {
            .f32, .i32 => 4,
            .f16, .bf16, .i16 => 2,
            .f64, .i64 => 8,
            .i8, .u8, .bool_ => 1,
        };
    }
    /// Dense scalar storage only. Packed quantized extents belong to their codec.
    pub inline fn byteCount(self: DType, elements: usize) error{Overflow}!usize {
        return std.math.mul(usize, elements, self.byteSize());
    }
};

pub const TensorInfo = struct {
    name: []const u8,
    dtype: DType,
    shape: []const i64,
};

/// Optional ownership hook for resources whose lifetime must cover the tensor.
/// Session output admission uses one shared ref-counted hook across a returned
/// tensor batch, without coupling this low-level type to the memory controller.
pub const Lifetime = struct {
    context: *anyopaque,
    release: *const fn (*anyopaque) void,
};

/// A multi-dimensional tensor backed by a flat buffer.
pub const Tensor = struct {
    data: []u8,
    dtype: DType,
    shape: []const i64,
    name: []const u8,
    allocator: std.mem.Allocator,
    owns_data: bool,
    owns_shape: bool,
    /// Alignment used to allocate owned `data`. Typed constructors and adopted
    /// storage preserve their original alignment for the allocator's free contract.
    data_alignment: std.mem.Alignment = .@"1",
    /// When set, `data` is a slice inside this stable mmap-backed byte range.
    mmap_source_bytes: ?[]const u8 = null,
    /// Allocation provenance for immutable row views. The source owner pins
    /// this entire range through the invocation, including on borrowedView.
    /// Enables rejoining adjacent rows without copying their shared storage.
    shared_storage: ?[]u8 = null,
    /// Opaque admission controller owning the pinned host storage. Set only by
    /// a live output owner whose lease covers this range; borrowed views inherit
    /// it, but copies allocating new storage must not. Not an ownership hook.
    admitted_storage_domain: ?*anyopaque = null,
    lifetime: ?Lifetime = null,

    fn initOwned(
        comptime T: type,
        allocator: std.mem.Allocator,
        name: []const u8,
        shape: []const i64,
        data: []const T,
        dtype: DType,
    ) !Tensor {
        // A byte allocation is not guaranteed to satisfy T's alignment (most
        // notably inside an arena after string allocations). asInt64/asFloat32
        // require typed alignment, including on repeated WASM requests.
        const owned_data = try allocator.dupe(T, data);
        errdefer allocator.free(owned_data);
        return adoptSlices(T, allocator, name, try allocator.dupe(i64, shape), owned_data, dtype);
    }

    fn adoptSlices(comptime T: type, allocator: std.mem.Allocator, name: []const u8, owned_shape: []i64, owned_data: []T, dtype: DType) Tensor {
        return .{
            .data = std.mem.sliceAsBytes(owned_data),
            .dtype = dtype,
            .shape = owned_shape,
            .name = name,
            .allocator = allocator,
            .owns_data = true,
            .owns_shape = true,
            .data_alignment = .of(T),
        };
    }

    pub fn initFloat32(allocator: std.mem.Allocator, name: []const u8, shape: []const i64, data: []const f32) !Tensor {
        return initOwned(f32, allocator, name, shape, data, .f32);
    }

    /// Adopt caller-allocated f32 storage without copying it. Ownership moves
    /// only after this function succeeds; on error the caller still owns
    /// `data`. This is intended for preprocessors that can write directly into
    /// the backend tensor's final host representation.
    pub fn initFloat32Owned(
        allocator: std.mem.Allocator,
        name: []const u8,
        shape: []const i64,
        data: []f32,
    ) !Tensor {
        return adoptFloat32(allocator, name, try allocator.dupe(i64, shape), data);
    }

    /// Both slices come from the given allocator and transfer together.
    pub fn adoptFloat32(allocator: std.mem.Allocator, name: []const u8, shape: []i64, data: []f32) Tensor {
        return adoptSlices(f32, allocator, name, shape, data, .f32);
    }

    pub fn initInt64(allocator: std.mem.Allocator, name: []const u8, shape: []const i64, data: []const i64) !Tensor {
        return initOwned(i64, allocator, name, shape, data, .i64);
    }

    pub fn initInt32(allocator: std.mem.Allocator, name: []const u8, shape: []const i64, data: []const i32) !Tensor {
        return initOwned(i32, allocator, name, shape, data, .i32);
    }

    pub fn initInt8(allocator: std.mem.Allocator, name: []const u8, shape: []const i64, data: []const i8) !Tensor {
        return initOwned(i8, allocator, name, shape, data, .i8);
    }

    pub fn initInt16(allocator: std.mem.Allocator, name: []const u8, shape: []const i64, data: []const i16) !Tensor {
        return initOwned(i16, allocator, name, shape, data, .i16);
    }

    pub fn initFloat64(allocator: std.mem.Allocator, name: []const u8, shape: []const i64, data: []const f64) !Tensor {
        return initOwned(f64, allocator, name, shape, data, .f64);
    }

    pub fn initBool(allocator: std.mem.Allocator, name: []const u8, shape: []const i64, data: []const u8) !Tensor {
        return initOwned(u8, allocator, name, shape, data, .bool_);
    }

    pub fn asFloat32(self: *const Tensor) []const f32 {
        const aligned: []align(@alignOf(f32)) const u8 = @alignCast(self.data);
        return std.mem.bytesAsSlice(f32, aligned);
    }

    pub fn isAlignedFor(self: *const Tensor, comptime T: type) bool {
        return (@intFromPtr(self.data.ptr) % @alignOf(T)) == 0;
    }

    pub fn asFloat32IfAligned(self: *const Tensor) ?[]const f32 {
        if (!self.isAlignedFor(f32)) return null;
        return self.asFloat32();
    }

    pub fn asFloat32Mut(self: *Tensor) []f32 {
        const aligned: []align(@alignOf(f32)) u8 = @alignCast(self.data);
        return std.mem.bytesAsSlice(f32, aligned);
    }

    /// Synchronous consumers may borrow an immutable payload and its shape.
    pub fn borrowInt64(allocator: std.mem.Allocator, name: []const u8, shape: []const i64, values: []const i64) Tensor {
        return borrow(allocator, name, shape, std.mem.sliceAsBytes(values), .i64);
    }

    pub fn borrowFloat32(allocator: std.mem.Allocator, name: []const u8, shape: []const i64, values: []const f32) Tensor {
        return borrow(allocator, name, shape, std.mem.sliceAsBytes(values), .f32);
    }

    fn borrow(allocator: std.mem.Allocator, name: []const u8, shape: []const i64, bytes: []const u8, dtype: DType) Tensor {
        return .{
            .data = @constCast(bytes),
            .dtype = dtype,
            .shape = shape,
            .name = name,
            .allocator = allocator,
            .owns_data = false,
            .owns_shape = false,
        };
    }

    /// The caller owns the returned slice. Adopt storage with no attached lifetime.
    pub fn takeOrCopyFloat32(self: *Tensor, allocator: std.mem.Allocator) ![]f32 {
        if (self.dtype != .f32 or self.data.len % @sizeOf(f32) != 0 or !self.isAlignedFor(f32)) return error.InvalidTensorData;
        if (self.lifetime == null and self.owns_data and self.data_alignment == std.mem.Alignment.of(f32) and
            self.allocator.ptr == allocator.ptr and self.allocator.vtable == allocator.vtable)
        {
            self.owns_data = false;
            return self.asFloat32Mut();
        }
        return allocator.dupe(f32, self.asFloat32());
    }

    pub fn asInt64(self: *const Tensor) []const i64 {
        const aligned: []align(@alignOf(i64)) const u8 = @alignCast(self.data);
        return std.mem.bytesAsSlice(i64, aligned);
    }

    pub fn asFloat16IfAligned(self: *const Tensor) ?[]const f16 {
        if (!self.isAlignedFor(f16)) return null;
        const aligned: []align(@alignOf(f16)) const u8 = @alignCast(self.data);
        return std.mem.bytesAsSlice(f16, aligned);
    }

    pub fn asInt8(self: *const Tensor) []const i8 {
        return std.mem.bytesAsSlice(i8, self.data);
    }

    pub fn asInt16(self: *const Tensor) []const i16 {
        const aligned: []align(@alignOf(i16)) const u8 = @alignCast(self.data);
        return std.mem.bytesAsSlice(i16, aligned);
    }

    pub fn asFloat64(self: *const Tensor) []const f64 {
        const aligned: []align(@alignOf(f64)) const u8 = @alignCast(self.data);
        return std.mem.bytesAsSlice(f64, aligned);
    }

    /// Copy dense scalar storage to F32 without imposing mapped-byte alignment.
    pub fn toOwnedF32(self: *const Tensor, allocator: std.mem.Allocator) ![]f32 {
        const count = self.elementCount();
        if (try self.dtype.byteCount(count) > self.data.len) return error.InvalidTensorData;
        const out = try allocator.alloc(f32, count);
        switch (self.dtype) {
            .f32 => {
                if (self.asFloat32IfAligned()) |src| {
                    @memcpy(out, src[0..count]);
                } else {
                    const src_bytes: [*]const u8 = self.data.ptr;
                    for (0..count) |i| {
                        const offset = i * 4;
                        const bits: u32 = @bitCast([4]u8{
                            src_bytes[offset],
                            src_bytes[offset + 1],
                            src_bytes[offset + 2],
                            src_bytes[offset + 3],
                        });
                        out[i] = @bitCast(bits);
                    }
                }
            },
            .f16 => {
                const src_bytes: [*]const u8 = self.data.ptr;
                for (0..count) |i| {
                    const offset = i * 2;
                    const half: f16 = @bitCast([2]u8{ src_bytes[offset], src_bytes[offset + 1] });
                    out[i] = @floatCast(half);
                }
            },
            .bf16 => {
                widenBf16LittleEndian(self.data[0 .. count * 2], out);
            },
            .f64 => {
                const src_bytes: [*]const u8 = self.data.ptr;
                for (0..count) |i| {
                    const offset = i * 8;
                    const bits = std.mem.readInt(u64, src_bytes[offset..][0..8], .little);
                    const value: f64 = @bitCast(bits);
                    out[i] = @floatCast(value);
                }
            },
            .i8 => {
                const src = self.asInt8()[0..count];
                for (src, 0..) |value, i| out[i] = @floatFromInt(value);
            },
            .i16 => {
                const src_bytes: [*]const u8 = self.data.ptr;
                for (0..count) |i| {
                    const offset = i * 2;
                    const value = std.mem.readInt(i16, src_bytes[offset..][0..2], .little);
                    out[i] = @floatFromInt(value);
                }
            },
            .i32 => {
                const src_bytes: [*]const u8 = self.data.ptr;
                for (0..count) |i| {
                    const offset = i * 4;
                    const value = std.mem.readInt(i32, src_bytes[offset..][0..4], .little);
                    out[i] = @floatFromInt(value);
                }
            },
            .i64 => {
                const src_bytes: [*]const u8 = self.data.ptr;
                for (0..count) |i| {
                    const offset = i * 8;
                    const value = std.mem.readInt(i64, src_bytes[offset..][0..8], .little);
                    out[i] = @floatFromInt(value);
                }
            },
            .u8 => {
                const src = self.data[0..count];
                for (src, 0..) |value, i| out[i] = @floatFromInt(value);
            },
            .bool_ => {
                const src = self.data[0..count];
                for (src, 0..) |value, i| out[i] = if (value == 0) 0.0 else 1.0;
            },
        }
        return out;
    }

    pub fn elementCount(self: *const Tensor) usize {
        var count: usize = 1;
        for (self.shape) |dim| {
            count *= @intCast(dim);
        }
        return count;
    }

    /// Validate the complete dense payload before conversion or allocation.
    /// Checkpoint dimensions and byte counts must not wrap or permit an
    /// out-of-bounds read in optimized builds.
    pub fn denseElementCount(self: *const Tensor) !usize {
        const count = try denseShapeElements(self.shape);
        const bytes = self.dtype.byteCount(count) catch return error.ShapeMismatch;
        if (bytes != self.data.len) return error.ShapeMismatch;
        return count;
    }

    pub fn denseShapeElements(shape: []const i64) !usize {
        var count: usize = 1;
        for (shape) |dim| {
            if (dim < 0) return error.ShapeMismatch;
            count = std.math.mul(usize, count, std.math.cast(usize, dim) orelse return error.ShapeMismatch) catch return error.ShapeMismatch;
        }
        return count;
    }

    /// Return a non-owning view suitable for passing an existing tensor under
    /// a different input name. The source tensor remains responsible for its
    /// buffers and any attached lifetime hook; deinitializing the view is a
    /// no-op. Shallow-copying a Tensor is not sufficient because it would copy
    /// the lifetime hook without retaining it and can therefore release a
    /// shared admission lease more than once.
    pub fn borrowedView(self: *const Tensor, name: []const u8) Tensor {
        var view = self.*;
        view.name = name;
        view.owns_data = false;
        view.owns_shape = false;
        view.lifetime = null;
        return view;
    }

    pub fn deinit(self: *Tensor) void {
        if (self.owns_data and self.data.len > 0) self.allocator.rawFree(self.data, self.data_alignment, @returnAddress());
        if (self.owns_shape) self.allocator.free(self.shape);
        if (self.lifetime) |lifetime| {
            self.lifetime = null;
            lifetime.release(lifetime.context);
        }
    }
};

test "tensor f32 round-trip" {
    const allocator = std.testing.allocator;
    const data = [_]f32{ 1.0, 2.0, 3.0, 4.0 };
    var t = try Tensor.initFloat32(allocator, "test", &.{ 2, 2 }, &data);
    defer t.deinit();

    try std.testing.expectEqual(@as(usize, 4), t.elementCount());
    const slice = t.asFloat32();
    try std.testing.expectApproxEqAbs(@as(f32, 1.0), slice[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 4.0), slice[3], 1e-6);
}

test "tensor constructors preserve typed alignment after odd arena allocations" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    _ = try a.alloc(u8, 1);
    var ints = try Tensor.initInt64(a, "ids", &.{2}, &.{ 50281, 50282 });
    defer ints.deinit();
    try std.testing.expect(ints.isAlignedFor(i64));
    try std.testing.expectEqualSlices(i64, &.{ 50281, 50282 }, ints.asInt64());
    _ = try a.alloc(u8, 3);
    var floats = try Tensor.initFloat32(a, "logits", &.{2}, &.{ 1, 2 });
    defer floats.deinit();
    try std.testing.expect(floats.isAlignedFor(f32));
    try std.testing.expectEqualSlices(f32, &.{ 1, 2 }, floats.asFloat32());
}

test "tensor constructor frees copied data when shape allocation fails" {
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 1 });
    const data = [_]f32{ 1.0, 2.0 };

    try std.testing.expectError(
        error.OutOfMemory,
        Tensor.initFloat32(failing.allocator(), "test", &.{2}, &data),
    );
    try std.testing.expect(failing.has_induced_failure);
    try std.testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
}

test "tensor adopts float storage only after shape allocation succeeds" {
    const alloc = std.testing.allocator;
    const data = try alloc.alloc(f32, 2);
    data[0] = 1.0;
    data[1] = 2.0;
    const original_ptr = data.ptr;
    var tensor = try Tensor.initFloat32Owned(alloc, "owned", &.{2}, data);
    try std.testing.expectEqual(@intFromPtr(original_ptr), @intFromPtr(tensor.asFloat32().ptr));
    tensor.deinit();

    const retained = try alloc.alloc(f32, 1);
    defer alloc.free(retained);
    var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    try std.testing.expectError(
        error.OutOfMemory,
        Tensor.initFloat32Owned(failing.allocator(), "retained", &.{1}, retained),
    );
    retained[0] = 3.0;
    try std.testing.expectEqual(@as(f32, 3.0), retained[0]);
}

test "tensor scalar dtype sizes" {
    try std.testing.expectEqual(@as(usize, 1), DType.i8.byteSize());
    try std.testing.expectEqual(@as(usize, 2), DType.i16.byteSize());
    try std.testing.expectEqual(@as(usize, 8), DType.f64.byteSize());
}

test "borrowed tensor view does not release source lifetime" {
    const ReleaseCounter = struct {
        count: usize = 0,

        fn release(raw: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.count += 1;
        }
    };

    var counter = ReleaseCounter{};
    var source = try Tensor.initFloat32(std.testing.allocator, "source", &.{1}, &.{1.0});
    source.lifetime = .{ .context = &counter, .release = ReleaseCounter.release };

    var view = source.borrowedView("renamed");
    try std.testing.expectEqualStrings("renamed", view.name);
    try std.testing.expect(!view.owns_data);
    try std.testing.expect(!view.owns_shape);
    try std.testing.expect(view.lifetime == null);

    view.deinit();
    try std.testing.expectEqual(@as(usize, 0), counter.count);
    source.deinit();
    try std.testing.expectEqual(@as(usize, 1), counter.count);
}

test "tensor dense byte extents preserve empty values and reject overflow" {
    inline for (std.meta.tags(DType)) |dtype| {
        try std.testing.expectEqual(@as(usize, 0), try dtype.byteCount(0));
        try std.testing.expectEqual(dtype.byteSize() * 17, try dtype.byteCount(17));
        const bound = std.math.maxInt(usize) / dtype.byteSize();
        try std.testing.expectEqual(bound * dtype.byteSize(), try dtype.byteCount(bound));
        if (dtype.byteSize() > 1) try std.testing.expectError(error.Overflow, dtype.byteCount(bound + 1));
    }
}

test "dense F32 conversion accepts unaligned scalar storage and retains source bytes" {
    const a = std.testing.allocator;
    inline for (.{ .{ f16, DType.f16 }, .{ f64, DType.f64 }, .{ i8, DType.i8 }, .{ i16, DType.i16 }, .{ i32, DType.i32 }, .{ i64, DType.i64 } }) |entry| {
        const T = entry[0];
        const values = [_]T{ 1, -2 };
        var storage: [1 + @sizeOf(@TypeOf(values))]u8 align(8) = @splat(0xa5);
        @memcpy(storage[1..], std.mem.sliceAsBytes(&values));
        const original = storage;
        const source = Tensor{ .data = storage[1..], .dtype = entry[1], .shape = &.{2}, .name = "", .allocator = a, .owns_data = false, .owns_shape = false };
        const result = try source.toOwnedF32(a);
        defer a.free(result);
        try std.testing.expectEqualSlices(f32, &.{ 1, -2 }, result);
        try std.testing.expectEqualSlices(u8, &original, &storage);
    }
    const bits = [_]u32{ 0x80000000, 0x7fc01234, 0x7f800000, 0xff800000 };
    var bytes: [17]u8 align(8) = @splat(0xa5);
    @memcpy(bytes[1..], std.mem.sliceAsBytes(&bits));
    const source = Tensor{ .data = bytes[1..], .dtype = .f32, .shape = &.{4}, .name = "", .allocator = a, .owns_data = false, .owns_shape = false };
    const result = try source.toOwnedF32(a);
    defer a.free(result);
    try std.testing.expectEqualSlices(u8, std.mem.sliceAsBytes(&bits), std.mem.sliceAsBytes(result));
}

test "dense F32 conversion respects logical prefixes and rejects truncated storage" {
    const a = std.testing.allocator;
    inline for (std.meta.tags(DType)) |dtype| {
        var data: [3 * 8]u8 align(8) = @splat(0);
        switch (dtype) {
            .f32 => std.mem.writeInt(u32, data[0..4], @bitCast(@as(f32, 1)), .little),
            .f16 => std.mem.writeInt(u16, data[0..2], @bitCast(@as(f16, 1)), .little),
            .bf16 => std.mem.writeInt(u16, data[0..2], 0x3f80, .little),
            .f64 => std.mem.writeInt(u64, data[0..8], @bitCast(@as(f64, 1)), .little),
            .i8, .i16, .i32, .i64, .u8, .bool_ => data[0] = 1,
        }
        const retained = data;
        var tensor = Tensor{ .data = &data, .dtype = dtype, .shape = &.{1}, .name = "prefix", .allocator = a, .owns_data = false, .owns_shape = false };
        const result = try tensor.toOwnedF32(a);
        defer a.free(result);
        try std.testing.expectEqualSlices(f32, &.{1}, result);
        try std.testing.expectEqualSlices(u8, &retained, &data);
        tensor.data = data[0 .. dtype.byteSize() - 1];
        try std.testing.expectError(error.InvalidTensorData, tensor.toOwnedF32(a));
        tensor.shape = &.{0};
        tensor.data = &.{};
        const empty = try tensor.toOwnedF32(a);
        defer a.free(empty);
        try std.testing.expectEqual(@as(usize, 0), empty.len);
    }
}

test "float output keeps attached backing until tensor retirement" {
    const Hook = struct {
        fn release(raw: *anyopaque) void {
            const count: *usize = @ptrCast(@alignCast(raw));
            count.* += 1;
        }
    };
    const a = std.testing.allocator;
    var releases: usize = 0;
    var tensor = try Tensor.initFloat32(a, "logits", &.{2}, &.{ 2, 4 });
    tensor.lifetime = .{ .context = &releases, .release = Hook.release };
    var retired = false;
    defer if (!retired) tensor.deinit();
    const values = try tensor.takeOrCopyFloat32(a);
    defer a.free(values);
    try std.testing.expectEqual(@as(usize, 0), releases);
    try std.testing.expect(values.ptr != tensor.asFloat32().ptr);
    tensor.deinit();
    retired = true;
    try std.testing.expectEqual(@as(usize, 1), releases);
    try std.testing.expectEqualSlices(f32, &.{ 2, 4 }, values);
}

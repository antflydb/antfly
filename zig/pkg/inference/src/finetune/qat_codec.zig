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

//! Shared weight-only GGUF simulation and export contract.
const std = @import("std");
const codec = @import("../gguf/quant_codec.zig");
const DType = @import("../backends/tensor.zig").DType;
pub const Precision = enum {
    f16,
    bf16,
    f32,
    pub fn round(self: Precision, value: f32) f32 {
        return switch (self) {
            .f32 => value,
            .f16 => @as(f16, @floatCast(value)),
            .bf16 => blk: {
                if (!std.math.isFinite(value)) return value;
                const bits: u32 = @bitCast(value);
                break :blk @bitCast((bits +% (0x7fff + ((bits >> 16) & 1))) & 0xffff0000);
            },
        };
    }
    pub fn fromDtype(dtype: DType) Precision {
        return switch (dtype) {
            .f16 => .f16,
            .bf16 => .bf16,
            .f32 => .f32,
            else => unreachable,
        };
    }
};

const types = @import("../gguf/tensor_types.zig");
pub const Format = enum {
    q8_0,
    q4_k,
    pub fn dtype(self: Format) types.TensorType {
        return .{ .known = switch (self) {
            .q8_0 => .Q8_0,
            .q4_k => .Q4_K,
        } };
    }
    pub fn width(self: Format) usize {
        return types.valuesPerBlock(self.dtype()).?;
    }
    pub fn size(self: Format) usize {
        return types.bytesPerBlock(self.dtype()).?;
    }
    pub fn encodedLen(self: Format, len: usize) !usize {
        if (len == 0 or len % self.width() != 0) return error.InvalidQatShape;
        return std.math.mul(usize, len / self.width(), self.size());
    }
    /// Apply the serving precision after decoding. Callers must validate
    /// the row width separately so a block never straddles two rows.
    pub fn simulate(self: Format, values: []f32, precision: Precision, encoded: ?[]u8) !void {
        const len = try self.encodedLen(values.len);
        if (encoded) |out| if (out.len != len) return error.InvalidQatShape;
        const n = self.width();
        const b = self.size();
        var scratch: [Format.q4_k.size()]u8 = undefined;
        for (0..values.len / n) |i| {
            const block = values[i * n ..][0..n];
            var peak: f32 = 0;
            for (block) |v| {
                if (!std.math.isFinite(v)) return error.NonFiniteQatWeight;
                peak = @max(peak, @abs(v));
            }
            const bytes = if (encoded) |out| out[i * b ..][0..b] else scratch[0..b];
            switch (self) {
                .q8_0 => {
                    if (peak != 0 and (peak / 127 == 0 or !std.math.isFinite(1 / (peak / 127)))) return error.InvalidQatScale;
                    codec.quantizeQ8_0Block(block, bytes);
                },
                .q4_k => {
                    // An affine group cannot represent a magnitude above
                    // 15 codes plus the offset, each scaled by at most 63.
                    if (peak > 16 * 63 * @as(f32, std.math.floatMax(f16))) return error.InvalidQatScale;
                    codec.quantizeQ4_KBlock(block, bytes);
                },
            }
            try codec.dequantizeToFloat32(self.dtype(), bytes, block);
            for (block) |*v| {
                v.* = precision.round(v.*);
                if (!std.math.isFinite(v.*)) return error.NonFiniteQatWeight;
            }
        }
    }
};
pub fn roundTrip(values: []f32, precision: Precision, encoded: ?[]u8) !void {
    return Format.q8_0.simulate(values, precision, encoded);
}

pub const GraphSchedule = Schedule;
pub const Schedule = struct {
    format: Format,
    mode: enum { qat, ptq } = .qat,
    start_step: u64 = 0,

    pub fn check(self: @This(), updates: u64) !void {
        if (self.start_step >= updates or (self.mode == .ptq and self.start_step != 0)) return error.InvalidQatSchedule;
    }
    pub fn active(self: @This(), completed: u64) bool {
        return self.mode == .qat and completed >= self.start_step;
    }
    pub fn count(self: @This(), updates: u64) u64 {
        return if (self.mode == .qat) updates -| self.start_step else 0;
    }
};
const gguf = @import("../gguf/root.zig");
/// A set of replacement matrices in original parameter orientation, without
/// a second copy of the unmodified base. This is not a standalone model.
pub const Overlay = struct {
    file: std.Io.File,
    io: std.Io,
    offsets: std.StringHashMapUnmanaged(u64) = .empty,
    pub const path = "qat/projections.gguf";
    pub const Matrix = struct { name: []const u8, cols: usize, rows: usize, format: Format = .q8_0 };
    /// Metadata and the offset map live in the caller's scratch arena.
    pub fn create(a: std.mem.Allocator, io: std.Io, stage: std.Io.Dir, matrices: []const Matrix) !Overlay {
        const specs = try a.alloc(gguf.writer.TensorSpec, matrices.len);
        for (matrices, specs) |p, *spec| {
            if (p.rows == 0 or p.cols == 0 or p.cols % p.format.width() != 0) return error.InvalidQatShape;
            spec.* = .{ .name = p.name, .dimensions = try a.dupe(u64, &.{ p.cols, p.rows }), .tensor_type = p.format.dtype() };
        }
        const layout = try gguf.writer.buildLayout(a, &.{}, specs);
        try stage.createDir(io, "qat", .default_dir);
        const file = try stage.createFile(io, path, .{ .exclusive = true });
        errdefer file.close(io);
        try file.writePositionalAll(io, layout.header_bytes, 0);
        var result = Overlay{ .file = file, .io = io };
        for (matrices, layout.offsets) |matrix, offset| try result.offsets.put(a, matrix.name, std.mem.alignForward(u64, layout.header_bytes.len, layout.alignment) + offset);
        return result;
    }
};

test "QAT schedule rejects silent no-op jobs and rounds at the deployment precision" {
    const schedule = Schedule{ .format = .q8_0, .start_step = 2 };
    try std.testing.expectError(error.InvalidQatSchedule, schedule.check(2));
    try schedule.check(3);
    try std.testing.expect(!schedule.active(1));
    try std.testing.expect(schedule.active(2));
    try std.testing.expectEqual(@as(u64, 1), schedule.count(3));
    try std.testing.expectError(error.InvalidQatSchedule, (Schedule{ .format = .q8_0, .mode = .ptq, .start_step = 1 }).check(3));
    var values: [32]f32 = undefined;
    for (&values, 0..) |*v, i| v.* = @as(f32, @floatFromInt(i)) / 23;
    var decoded = values;
    try roundTrip(&decoded, .f32, null);
    for ([_]Precision{ .bf16, .f16 }) |precision| {
        var result = values;
        try roundTrip(&result, precision, null);
        for (result, decoded) |v, raw| try std.testing.expectEqual(precision.round(raw), v);
    }
}

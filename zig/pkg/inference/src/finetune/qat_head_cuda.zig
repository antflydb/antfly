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

//! Output-only QAT for frozen decoders. A tied input embedding remains
//! immutable. The deployment overlay defines a separate vocabulary head.
const std = @import("std");
const Trainer = @import("frozen_head_lora_cuda.zig").Trainer;
const Buffer = @import("../ops/cuda/buffer.zig").DeviceBuffer;
const qat = @import("qat_cuda.zig");
const Allocator = std.mem.Allocator;
pub const Schedule = @import("qat_codec.zig").Schedule;
pub const Head = struct {
    resident: qat.Resident,
    format: @import("qat_codec.zig").Format,
    bf16: Buffer = .{},
    widened: Buffer = .{},

    pub fn init(a: Allocator, t: *Trainer, schedule: Schedule) !Head {
        const base = t.head orelse return error.MissingQatParameter;
        const n = try std.math.mul(u32, t.hidden, t.vocab);
        var bf16: Buffer = .{};
        errdefer bf16.free(t.ctx);
        var widened: Buffer = .{};
        errdefer widened.free(t.ctx);
        if (t.projection == .uncapped_f32) {
            bf16 = try Buffer.alloc(t.ctx, @as(usize, n) * 2);
            widened = try Buffer.alloc(t.ctx, @as(usize, n) * 4);
            try t.loss.convertF32(t.ctx, bf16, base, n);
            try t.ctx.synchronize();
        }
        var self = Head{ .format = schedule.format, .bf16 = bf16, .widened = widened, .resident = undefined };
        self.resident = try qat.Resident.init(a, t.ctx, &.{self.matrix(t)});
        return self;
    }
    fn matrix(self: *const Head, t: *Trainer) qat.Matrix {
        return .{ .format = self.format, .base = if (self.bf16.len != 0) self.bf16 else t.head.?, .rows = t.vocab, .cols = t.hidden, .rank = t.rank, .scale = 1, .a = t.a.values, .b = t.b.values };
    }
    pub fn deinit(self: *Head, a: Allocator, t: *Trainer) void {
        t.merged_head = null;
        self.resident.deinit(a);
        self.widened.free(t.ctx);
        self.bf16.free(t.ctx);
    }
    pub fn bind(self: *Head, t: *Trainer, active: bool) !void {
        t.merged_head = null;
        if (!active) return;
        try self.resident.refresh(&.{self.matrix(t)});
        const merged = self.resident.weights[0];
        if (self.widened.len != 0) try t.loss.convertBf16(t.ctx, self.widened, merged, t.hidden * t.vocab);
        t.merged_head = if (self.widened.len != 0) self.widened else merged;
    }
    pub fn save(self: *Head, a: Allocator, io: std.Io, path: []const u8, t: *Trainer) !void {
        try self.resident.save(a, io, path, &.{self.matrix(t)}, &.{"lm_head.weight"});
    }
};

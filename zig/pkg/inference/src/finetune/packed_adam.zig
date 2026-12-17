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

//! Transactional ownership of one packed FP32 Adam slot and its reduced
//! precision mirror. Only the binding knows how to borrow or transfer a
//! backend tensor. The old generation remains live until the last sync.
const std = @import("std");
const transaction = @import("seeded_device_transaction.zig");
const Control = @import("../execution_control.zig").InferenceExecutionControl;

pub fn PackedAdam(comptime Binding: type) type {
    const Buffer = Binding.Buffer;
    return struct {
        const Self = @This();

        pub const Weights = struct {
            master: Buffer = .{},
            first_moment: Buffer = .{},
            second_moment: Buffer = .{},
            mirror: Buffer = .{},

            pub fn init(device: Binding, count: usize) !Weights {
                var result = Weights{};
                errdefer result.deinit(device);
                inline for (.{ "master", "first_moment", "second_moment" }) |name| {
                    @field(result, name) = try device.allocate(count, false);
                }
                result.mirror = try device.allocate(count, true);
                return result;
            }

            pub fn deinit(self: *Weights, device: Binding) void {
                device.release(&self.mirror);
                device.release(&self.second_moment);
                device.release(&self.first_moment);
                device.release(&self.master);
            }

            pub fn checkpoint(self: Weights) [3]Buffer {
                return .{ self.master, self.first_moment, self.second_moment };
            }
        };

        weights: Weights = .{},
        grad_accum: Buffer = .{},
        current_grad: Buffer = .{},

        pub fn init(device: Binding, count: usize) !Self {
            var state = Self{};
            errdefer state.deinit(device);
            state.weights = try Weights.init(device, count);
            state.grad_accum = try device.allocate(count, false);
            state.current_grad = try device.allocate(count, false);
            errdefer device.sync() catch {};
            for (state.weights.checkpoint() ++ [2]Buffer{ state.grad_accum, state.current_grad }) |buf| try device.zero(buf, count);
            return state;
        }

        pub fn deinit(self: *Self, device: Binding) void {
            device.release(&self.current_grad);
            device.release(&self.grad_accum);
            self.weights.deinit(device);
        }

        pub fn refresh(device: Binding, weights: Weights, count: usize) !void {
            try device.convert(weights.mirror, weights.master, count);
            try device.sync();
        }

        // On success the caller owns the retired buffers. On failure it
        // still owns the unpublished staging buffers. Both use one defer.
        pub fn restore(self: *Self, device: Binding, next: *Weights, count: usize) !void {
            try refresh(device, next.*, count);
            std.mem.swap(Weights, &self.weights, next);
        }

        pub fn commit(self: *Self, device: Binding, pending: *transaction.Pending, count: usize, control: ?Control) !void {
            if (pending.replacements.len != 1) return error.InvalidPackedReplacement;
            const slot = pending.replacements[0];
            if ((slot.weight != null) != pending.receipt.optimizer_stepped or slot.slot != 0 or slot.grad_accum == null or (slot.weight != null) != (slot.m != null) or (slot.weight != null) != (slot.v != null)) return error.InvalidPackedReplacement;
            var next = Weights{};
            defer next.deinit(device);
            errdefer device.sync() catch {};
            if (slot.weight) |tensor| {
                next.mirror = try device.allocate(count, true);
                try device.convert(next.mirror, device.borrow(tensor), count);
            }
            // Conversion and clearing the consumed gradient share a stream
            // and disjoint storage. Fence both once before publication.
            try device.zero(self.current_grad, count);
            try device.sync();
            if (control) |active| try active.check();

            // Ownership transfer and publication below cannot fail.
            const replacement = pending.take(0);
            var retired = self.grad_accum;
            self.grad_accum = device.take(replacement.grad_accum.?);
            if (replacement.weight) |tensor| {
                next.master = device.take(tensor);
                next.first_moment = device.take(replacement.m.?);
                next.second_moment = device.take(replacement.v.?);
                std.mem.swap(Weights, &self.weights, &next);
            }
            device.release(&retired);
        }
    };
}

test "packed Adam preserves the previous generation on allocation or conversion failure" {
    const Device = struct {
        const Buffer = struct { id: usize = 0 };
        state: *State,
        const State = struct { live: usize = 0, issued: usize = 0, limit: usize = 3, fail: bool = true, fences: usize = 0 };
        const D = @This();
        fn allocate(d: D, _: usize, _: bool) !Buffer {
            if (d.state.live == d.state.limit) return error.OutOfMemory;
            d.state.live += 1;
            d.state.issued += 1;
            return .{ .id = d.state.issued };
        }
        fn release(d: D, b: *Buffer) void {
            if (b.id != 0) d.state.live -= 1;
            b.* = .{};
        }
        fn zero(_: D, _: Buffer, _: usize) !void {}
        fn sync(d: D) !void {
            d.state.fences += 1;
        }
        fn borrow(_: D, t: *anyopaque) Buffer {
            return @as(*Buffer, @ptrCast(@alignCast(t))).*;
        }
        fn take(d: D, t: *anyopaque) Buffer {
            const value = d.borrow(t);
            @as(*Buffer, @ptrCast(@alignCast(t))).* = .{};
            return value;
        }
        fn convert(d: D, _: Buffer, _: Buffer, _: usize) !void {
            if (d.state.fail) return error.ConversionFailed;
        }
    };
    const Slot = PackedAdam(Device);
    var device = Device.State{};
    const link = Device{ .state = &device };
    try std.testing.expectError(error.OutOfMemory, Slot.init(link, 10));
    try std.testing.expectEqual(0, device.live);
    device.limit = 10;
    var state = try Slot.init(link, 10);
    var staged = try Slot.Weights.init(link, 10);
    const before = state.weights;
    const expected = staged;
    try std.testing.expectError(error.ConversionFailed, state.restore(link, &staged, 10));
    try std.testing.expectEqualDeep(before, state.weights);
    try std.testing.expectEqualDeep(expected, staged);
    device.fail = false;
    try state.restore(link, &staged, 10);
    try std.testing.expectEqualDeep(expected, state.weights);
    try std.testing.expectEqualDeep(before, staged);
    staged.deinit(link);
    device.limit = 11;
    var inputs: [4]Device.Buffer = undefined;
    for (&inputs) |*value| value.* = try link.allocate(10, false);
    var replacements = [_]transaction.Replacement{.{
        .slot = 0,
        .grad_accum = &inputs[0],
        .weight = &inputs[1],
        .m = &inputs[2],
        .v = &inputs[3],
        .adam_step = 1,
        .present = true,
    }};
    var pending: transaction.Pending = undefined;
    pending.replacements = &replacements;
    pending.receipt.optimizer_stepped = true;
    const active = state;
    const Cancel = struct {
        fn check(_: ?*anyopaque) !void {
            return error.Cancelled;
        }
    };
    try std.testing.expectError(error.Cancelled, state.commit(link, &pending, 10, .{ .check_fn = Cancel.check }));
    try std.testing.expectEqualDeep(active, state);
    try std.testing.expectEqual(10, device.live);
    try std.testing.expect(replacements[0].weight != null);
    const new_master = inputs[1];
    device.fences = 0;
    try state.commit(link, &pending, 10, null);
    try std.testing.expectEqualDeep(new_master, state.weights.master);
    try std.testing.expectEqual(1, device.fences);
    try std.testing.expectEqual(6, device.live);
    try std.testing.expect(replacements[0].weight == null);
    for (inputs) |value| try std.testing.expectEqual(0, value.id);
    state.deinit(link);
    try std.testing.expectEqual(0, device.live);
}

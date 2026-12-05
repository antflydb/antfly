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
const Budget = @import("allocation_budget.zig").Budget;
const memory = @import("../../runtime/tier/memory.zig");
const HostAdmission = @import("load_plan.zig").PlaneHostAdmission;

/// Direct CLI construction can reclassify its existing upload reservation.
/// Managed loads retain their independently funded host charge until unmap.
pub const Funding = union(enum) {
    run: *memory.RunBudget,
    /// The constructor already excluded possible maps from its GPU weight
    /// estimate. After preparing all maps it reserves the remaining uploads.
    unplaced: *memory.RunBudget,
    managed: HostAdmission,

    fn acquire(self: Funding, bank_bytes: usize, mapped_bytes: usize) ?Charge {
        return switch (self) {
            .run => |budget| blk: {
                if (budget.backend_weight_bytes < bank_bytes) return null;
                var candidate = budget.*;
                candidate.release(.{ .kind = .weight, .tier = .backend, .bytes = bank_bytes });
                const host = candidate.tryReserveWeight(.host, mapped_bytes) catch return null;
                budget.* = candidate;
                break :blk .{ .run = .{ .budget = budget, .host = host } };
            },
            .unplaced => |budget| blk: {
                var candidate = budget.*;
                const host = candidate.tryReserveWeight(.host, mapped_bytes) catch return null;
                budget.* = candidate;
                break :blk .{ .run = .{ .budget = budget, .host = host } };
            },
            .managed => |policy| blk: {
                const controller = policy.controller orelse return null;
                var lease = controller.tryAcquire(.gpu, policy.limits, .{ .host_weight_bytes = mapped_bytes }, true) catch return null;
                lease.retain(lease.amounts) catch {
                    lease.release();
                    return null;
                };
                break :blk .{ .managed = lease };
            },
        };
    }
};

const Charge = union(enum) {
    run: struct { budget: *memory.RunBudget, host: memory.Reservation },
    managed: memory.AdmissionLease,

    fn release(self: *Charge) void {
        switch (self.*) {
            .run => |charge| charge.budget.release(charge.host),
            .managed => |*lease| lease.release(),
        }
    }
};

pub const Bank = struct {
    mapping: []align(std.heap.page_size_min) u8,
    data: []const u8,
    charged_bytes: usize,
    charge: Charge,

    /// An independent descriptor-backed mmap keeps the original bytes alive
    /// even when the tensor store closes its descriptor and decoder mapping.
    pub fn open(fd: std.posix.fd_t, offset: usize, bytes: usize, funding: Funding, device: *Budget, process: *Budget) !?Bank {
        if (comptime @import("builtin").os.tag != .linux) return null;
        if (bytes == 0 or offset % 16 != 0 or bytes % 2 != 0) return null;
        const page = std.heap.pageSize();
        const start = std.mem.alignBackward(usize, offset, page);
        const prefix = offset - start;
        const span = try std.math.add(usize, prefix, bytes);
        const padded = try std.math.add(usize, span, page - 1);
        const charged_bytes = std.mem.alignBackward(usize, padded, page);
        const mapped = std.posix.mmap(null, span, .{ .READ = true }, .{ .TYPE = .SHARED }, fd, start) catch return null;
        var transferred = false;
        defer if (!transferred) std.posix.munmap(mapped);
        device.reserve(charged_bytes) catch return null;
        defer if (!transferred) device.release(charged_bytes);
        process.reserve(charged_bytes) catch return null;
        defer if (!transferred) process.release(charged_bytes);
        const charge = funding.acquire(bytes, charged_bytes) orelse return null;
        device.allocatedWithPurpose(charged_bytes, .model_cache);
        process.allocatedWithPurpose(charged_bytes, .model_cache);
        transferred = true;
        return .{ .mapping = mapped, .data = mapped[prefix..], .charged_bytes = charged_bytes, .charge = charge };
    }

    /// The tensor owner must drain any outstanding readers before closing.
    pub fn close(self: *Bank, device: *Budget, process: *Budget) void {
        std.posix.munmap(self.mapping);
        device.freedWithPurpose(self.charged_bytes, .model_cache);
        process.freedWithPurpose(self.charged_bytes, .model_cache);
        self.charge.release();
    }
};

test "CUDA read-only BF16 bank funds exact pages and outlives the checkpoint mapping" {
    if (comptime @import("builtin").os.tag != .linux) return error.SkipZigTest;
    const a = std.testing.allocator;
    const page = std.heap.pageSize();
    const data = try a.alloc(u8, page * 3);
    defer a.free(data);
    for (data, 0..) |*value, i| value.* = @truncate(i *% 137);
    const c_file = @import("../../util/c_file.zig");
    var source = try c_file.mmapTempCopy(a, "mapped-bf16-bank", data);
    var source_live = true;
    defer if (source_live) source.deinit();
    const offset = page + 32;
    // A bank can begin inside a file page and span the following page.
    const len = page;
    const charged = page * 2;
    var device: Budget = .{};
    var process: Budget = .{};
    var controller: memory.AdmissionController = .{};
    const funded: Funding = .{ .managed = .{ .controller = &controller, .limits = .{ .host_limit_bytes = charged } } };
    const denied: Funding = .{ .managed = .{ .controller = &controller, .limits = .{ .host_limit_bytes = charged - 1 } } };
    try std.testing.expect((try Bank.open(source.fd, offset + 2, len, funded, &device, &process)) == null);
    try std.testing.expect((try Bank.open(source.fd, offset, len, denied, &device, &process)) == null);
    try process.setLimit(charged - 1);
    try std.testing.expect((try Bank.open(source.fd, offset, len, funded, &device, &process)) == null);
    try std.testing.expectEqual(@as(usize, 0), device.snapshot().live);
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().host_weight_bytes);
    try process.setLimit(charged);
    var mapped = (try Bank.open(source.fd, offset, len, funded, &device, &process)).?;
    source.deinit();
    source_live = false;
    try std.testing.expectEqualSlices(u8, data[offset..][0..len], mapped.data);
    try std.testing.expectEqual(charged, controller.snapshot().host_weight_bytes);
    try std.testing.expectEqual(charged, process.snapshot().physical_live);
    mapped.close(&device, &process);
    try std.testing.expectEqual(@as(usize, 0), controller.snapshot().host_weight_bytes);
    try std.testing.expectEqual(@as(usize, 0), process.snapshot().physical_live);
    try std.testing.expectEqual(@as(usize, 0), device.snapshot().live);
}

test "CUDA read-only BF16 bank reclassifies an admitted upload within a unified run" {
    var budget = memory.RunBudget.init(.{ .host_limit_bytes = 4096, .backend_limit_bytes = 8192, .combined_limit_bytes = 8192 });
    _ = try budget.tryReserveWeight(.backend, 8192);
    const funding: Funding = .{ .run = &budget };
    try std.testing.expect(funding.acquire(4096, 8192) == null);
    try std.testing.expectEqual(@as(usize, 8192), budget.backend_weight_bytes);
    try std.testing.expectEqual(@as(usize, 0), budget.host_weight_bytes);
    var charge = funding.acquire(4096, 4096).?;
    try std.testing.expectEqual(@as(usize, 4096), budget.backend_weight_bytes);
    try std.testing.expectEqual(@as(usize, 4096), budget.host_weight_bytes);
    charge.release();
    try std.testing.expectEqual(@as(usize, 0), budget.host_weight_bytes);
}

test "CUDA read-only BF16 bank pressure charges cached host pages before fallback uploads" {
    // Driver free space is 2 pages. Two other pages of model data are already
    // in the file cache and can be addressed by the GPU without allocating.
    const page: usize = 4096;
    var budget = memory.RunBudget.init(.{ .host_limit_bytes = 2 * page, .backend_limit_bytes = 2 * page, .combined_limit_bytes = 4 * page });
    _ = try budget.tryReserveWeight(.backend, page);
    const funding: Funding = .{ .unplaced = &budget };
    var cached = funding.acquire(2 * page, 2 * page).?;
    try std.testing.expect(funding.acquire(page, page) == null);
    const fallback = try budget.tryReserveWeight(.backend, page);
    try std.testing.expectEqual(2 * page, budget.backendTotalBytes());
    try std.testing.expectEqual(2 * page, budget.hostTotalBytes());
    try std.testing.expectError(error.MemoryBudgetExceeded, budget.tryReserveWeight(.backend, 1));
    cached.release();
    budget.release(fallback);
    try std.testing.expectEqual(@as(usize, 0), budget.hostTotalBytes());
    try std.testing.expectEqual(page, budget.backendTotalBytes());
}

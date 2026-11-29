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

//! Per-owner physical DeviceBuffer accounting. Cached and deferred-free buffers
//! stay charged until cuMemFree succeeds. Driver/library-private memory is not
//! visible here and requires separate deployment headroom.
const std = @import("std");

/// Physical DeviceBuffer bytes across all CUDA model contexts in this worker.
/// The serving process may narrow this independently of per-owner quotas.
/// Module storage, NVDEC and vendor-library-private allocations are excluded.
pub var process_device_allocations: Budget = .{};

pub const OwnedPurpose = enum { unclassified, kv_state, model_cache, command_workspace };
const purpose_count = @typeInfo(OwnedPurpose).@"enum".field_names.len;

pub const Budget = struct {
    mutex: std.atomic.Mutex = .unlocked,
    limit: usize = std.math.maxInt(usize),
    live: usize = 0,
    peak: usize = 0,
    physical_live: usize = 0,
    physical_peak: usize = 0,
    frees: u64 = 0,
    purpose_live: [purpose_count]u64 = @splat(0),
    /// Stable identity used by the process allocation ledger across moves of
    /// a model's CudaContext value. Assigned lazily under the ledger lock.
    owner_id: u64 = 0,

    pub const Snapshot = struct { limit: usize, live: usize, peak: usize, physical_live: usize, physical_peak: usize, frees: u64, purpose_live: [purpose_count]u64 };

    pub fn snapshot(self: *Budget) Snapshot {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.mutex.unlock();
        return .{ .limit = self.limit, .live = self.live, .peak = self.peak, .physical_live = self.physical_live, .physical_peak = self.physical_peak, .frees = self.frees, .purpose_live = self.purpose_live };
    }

    pub fn setLimit(self: *Budget, limit: usize) error{CudaMemoryLimitExceeded}!void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.mutex.unlock();
        if (limit == 0 or self.live > limit) return error.CudaMemoryLimitExceeded;
        self.limit = limit;
    }

    pub fn reserve(self: *Budget, bytes: usize) error{CudaMemoryLimitExceeded}!void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.mutex.unlock();
        if (bytes > self.limit - self.live) return error.CudaMemoryLimitExceeded;
        self.live += bytes;
        self.peak = @max(self.peak, self.live);
    }

    pub fn allocatedWithPurpose(self: *Budget, bytes: usize, purpose: OwnedPurpose) void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.mutex.unlock();
        std.debug.assert(bytes <= self.live - self.physical_live);
        self.physical_live += bytes;
        self.purpose_live[@backingInt(purpose)] += bytes;
        self.physical_peak = @max(self.physical_peak, self.physical_live);
    }

    pub fn freedWithPurpose(self: *Budget, bytes: usize, purpose: OwnedPurpose) void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.mutex.unlock();
        const index = @backingInt(purpose);
        std.debug.assert(bytes <= self.physical_live and bytes <= self.purpose_live[index]);
        self.physical_live -= bytes;
        self.purpose_live[index] -= bytes;
        self.live -= bytes;
        self.frees +%= 1;
    }

    pub fn release(self: *Budget, bytes: usize) void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
        defer self.mutex.unlock();
        std.debug.assert(bytes <= self.live);
        self.live -= bytes;
    }
};

test "CUDA boundary physical allocation budget rejects overflow and preserves failed reservations" {
    var budget: Budget = .{};
    try budget.reserve(12);
    try std.testing.expectError(error.CudaMemoryLimitExceeded, budget.setLimit(11));
    try budget.setLimit(32);
    try budget.reserve(20);
    try std.testing.expectError(error.CudaMemoryLimitExceeded, budget.reserve(1));
    try std.testing.expectError(error.CudaMemoryLimitExceeded, budget.reserve(std.math.maxInt(usize)));
    try std.testing.expectEqual(@as(usize, 32), budget.snapshot().live);
    budget.release(20);
    try budget.reserve(20);
    budget.release(32);
    try std.testing.expectEqual(@as(usize, 0), budget.snapshot().live);
    try std.testing.expectEqual(@as(usize, 32), budget.snapshot().peak);
}

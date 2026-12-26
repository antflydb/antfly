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

//! Request-local allocation admission, including arena capacity and page data.
//! The owner must have a stable address and outlive every allocated object.
const std = @import("std");
const Budget = @This();
pub const AllocationGuard = @import("antfly_platform").allocator.reclamation.Guard;
const Residency = @import("antfly_platform").allocator.reclamation;

pub fn parentAllocator(a: std.mem.Allocator) ?std.mem.Allocator {
    if (a.vtable.alloc != alloc and a.vtable.alloc != scratchAlloc) return null;
    const self: *Budget = @ptrCast(@alignCast(a.ptr));
    return if (a.vtable.alloc == scratchAlloc) reclaimingAllocator(self.backing) else self.backing;
}

/// Transport-neutral classification of shared host admission. This callback
/// never raises local limits and runs outside the budget's accounting lock.
pub const Pressure = struct {
    ptr: *anyopaque,
    exhausted: *const fn (*anyopaque) bool,
    /// Expose a known shared admission layer without hiding the original
    /// allocator's quotas or refund semantics from optional work planning.
    capacity: ?struct { backing: std.mem.Allocator, available: *const fn (*anyopaque) usize } = null,
};
/// Stable owners register optional residency without retaining a request or
/// allocator callback beyond unregister. The list lock protects callback life.
pub const Reclaimer = Residency.Reclaimer;
residency: Residency.Registry = .{},
pressure: ?Pressure = null,
backing: std.mem.Allocator,
limit: usize,
live: usize = 0,
peak: usize = 0,
/// Request regions may retain freed backing buffers. In this mode frees and
/// shrinks never refund admission, and remap may only resize in place.
monotonic: bool = false,
/// A managed join can retain private cells in operator buffers. Do not
/// release or relocate backing storage until its contents have been erased.
erase_on_free: bool = false,
spent: usize = 0,
exhausted: bool = false,
/// Backing allocation failures are distinct from policy denials. A recovered
/// optional denial must never conceal a later physical allocation failure.
backing_allocation_failed: bool = false,
mutex: std.atomic.Mutex = .unlocked,
/// Optional shared admission for the live allocations of an active operation.
/// Reservations grow with actual allocator capacity, never a size estimate.
admission: ?struct { ptr: *anyopaque, reserve: *const fn (*anyopaque, usize) bool, release: *const fn (*anyopaque, usize) void } = null,
admission_exhausted: bool = false,

/// Full replacement capacity, including coexistence with the old buffer.
/// Use the collection's public growth rule instead of guessing per-row bytes.
pub fn arrayListGrowthBytes(values: anytype, additional: usize) usize {
    const required = values.items.len +| additional;
    if (required <= values.capacity) return 0;
    return @TypeOf(values).growCapacity(required) *| @sizeOf(@TypeOf(values.items[0]));
}

/// Conservative replacement bound for the standard 80%-load ordinal maps.
/// KV size/alignment covers both arrays, metadata and alignment padding; old
/// capacity is already charged to live memory and must not be subtracted.
pub fn hashTableGrowthBytes(table: anytype, additional: usize) usize {
    if (additional <= table.available) return 0;
    const required = (table.count() +| additional) *| 100 / std.hash_map.default_max_load_percentage +| 1;
    const capacity = std.math.ceilPowerOfTwo(usize, @max(8, required)) catch return std.math.maxInt(usize);
    const Entry = @TypeOf(table).KV;
    return capacity *| (@sizeOf(Entry) + @alignOf(Entry) + 1) +| 64;
}

/// Sequential row/program admission across independently retained regions.
/// Unlike live-allocation callbacks, retirement never refunds parent-arena
/// capacity. begin/finish bracket every operation that can grow the region.
/// Both the memory owner and remaining counter must outlive this binding.
pub const RegionAdmission = struct {
    memory: *Budget,
    remaining: *usize,
    ceiling: usize,
    admitted: usize,

    pub fn init(memory: *Budget, remaining: *usize) !RegionAdmission {
        const used = memory.footprint();
        if (used > remaining.*) return error.SqlProgramLimitExceeded;
        remaining.* -= used;
        return .{ .memory = memory, .remaining = remaining, .ceiling = memory.limit, .admitted = used };
    }

    pub fn begin(self: *RegionAdmission) void {
        self.finish();
        self.memory.lock();
        defer self.memory.mutex.unlock();
        // Previously admitted peak/spent capacity remains available for reuse;
        // only growth beyond it competes with other row/program regions.
        self.memory.limit = @min(self.ceiling, self.admitted +| self.remaining.*);
    }

    pub fn finish(self: *RegionAdmission) void {
        const used = self.memory.footprint();
        self.remaining.* -|= used -| self.admitted;
        self.admitted = @max(self.admitted, used);
    }
};

pub fn registerReclaimer(self: *Budget, owner: *Reclaimer) void {
    self.residency.register(owner);
}
pub fn unregisterReclaimer(self: *Budget, owner: *Reclaimer) void {
    self.residency.unregister(owner);
}
pub fn preflight(self: *Budget, a: std.mem.Allocator, growth: usize) void {
    if (growth == 0 or !AllocationGuard.allowed() or !self.residency.active()) return;
    while (true) {
        const available = headroom(a) orelse headroom(self.allocator()) orelse return;
        if (growth <= available or !self.residency.reclaimOne()) return;
    }
}

pub fn finishAdmission(self: *Budget) void {
    self.lock();
    defer self.mutex.unlock();
    if (self.admission) |owner| owner.release(owner.ptr, self.live);
    self.admission = null;
}

fn lock(self: *Budget) void {
    while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
}

pub fn allocator(self: *Budget) std.mem.Allocator {
    return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
}
/// Reusable child owners distinguish local failed admission from a parent's
/// historical failure; restoring parent headroom can admit healthy new work.
pub fn isLocallyExhausted(self: *Budget) bool {
    self.lock();
    const exhausted = self.exhausted or self.admission_exhausted;
    const pressure = self.pressure;
    self.mutex.unlock();
    return exhausted or if (pressure) |owner| owner.exhausted(owner.ptr) else false;
}
/// Conservative operation-level attribution: mixed recovered failures cannot
/// establish that the escaping OOM was caused by this owner's admission.
pub fn allocationFailureIsLocal(self: *Budget) bool {
    self.lock();
    defer self.mutex.unlock();
    return (self.exhausted or self.admission_exhausted) and !self.backing_allocation_failed;
}
/// Temporary owners may bypass standard arenas without bypassing this budget
/// or any enclosing budget/failure allocator. Returned objects must be freed
/// through this allocator, never through the original region allocator.
pub fn reclaimingAllocator(a: std.mem.Allocator) std.mem.Allocator {
    return reclaiming(a, 0);
}
fn reclaiming(a: std.mem.Allocator, depth: usize) std.mem.Allocator {
    if (depth == 16) return a;
    const unwrapped = @import("antfly_platform").allocator.reclaimingScratch(a);
    if (unwrapped.ptr != a.ptr or unwrapped.vtable != a.vtable) return reclaiming(unwrapped, depth + 1);
    if (a.vtable.alloc != alloc) return a;
    const self: *Budget = @ptrCast(@alignCast(a.ptr));
    const backing = reclaiming(self.backing, depth + 1);
    if (backing.ptr == self.backing.ptr and backing.vtable == self.backing.vtable) return a;
    return .{ .ptr = self, .vtable = &.{ .alloc = scratchAlloc, .resize = scratchResize, .remap = scratchRemap, .free = scratchFree } };
}
fn scratchAlloc(p: *anyopaque, n: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
    return allocate(true, p, n, alignment, ra);
}
fn scratchResize(p: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, n: usize, ra: usize) bool {
    return resizeMode(true, p, bytes, alignment, n, ra);
}
fn scratchRemap(p: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, n: usize, ra: usize) ?[*]u8 {
    return remapMode(true, p, bytes, alignment, n, ra);
}
fn scratchFree(p: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ra: usize) void {
    freeMode(true, p, bytes, alignment, ra);
}
pub fn isExhausted(self: *Budget) bool {
    self.lock();
    const exhausted = self.exhausted or self.admission_exhausted;
    const backing = self.backing;
    const pressure = self.pressure;
    self.mutex.unlock();
    // A child can be below its own limit when shared parent admission fails.
    // Preserve genuine allocator OOMs: only known Budget owners carry policy.
    return exhausted or (if (pressure) |owner| owner.exhausted(owner.ptr) else false) or allocatorExhausted(backing);
}
fn allocatorExhausted(a: std.mem.Allocator) bool {
    if (@import("parallel_scheduler.zig").LockedAllocator.parentAllocator(a)) |parent| return allocatorExhausted(parent);
    if (@import("spill.zig").Manager.parentAllocator(a)) |parent| return allocatorExhausted(parent);
    if (a.vtable.alloc != alloc and a.vtable.alloc != scratchAlloc) return false;
    const parent: *Budget = @ptrCast(@alignCast(a.ptr));
    const backing = if (a.vtable.alloc == scratchAlloc) reclaimingAllocator(parent.backing) else parent.backing;
    return parent.isLocallyExhausted() or allocatorExhausted(backing);
}
/// Conservative region footprint, including intermediate buffers retained by
/// an enclosing arena. Ordinary reclaiming owners retain peak-live accounting.
pub fn footprint(self: *Budget) usize {
    self.lock();
    defer self.mutex.unlock();
    return if (self.monotonic) self.spent else self.peak;
}
/// Live headroom of this allocator's budget chain, when known. Unknown backing
/// allocators provide no extra bound; they never imply unlimited admission.
pub fn headroom(a: std.mem.Allocator) ?usize {
    if (Residency.Quota.owner(a)) |owner| {
        const available = owner.available();
        return if (headroom(owner.backing)) |parent| @min(available, parent) else available;
    }
    if (@import("parallel_scheduler.zig").LockedAllocator.parentAllocator(a)) |parent| return headroom(parent);
    if (@import("spill.zig").Manager.parentAllocator(a)) |parent| return headroom(parent);
    if (@import("../storage/resource_manager.zig").BudgetedAllocator.reclamationLayer(a)) |layer| {
        const available = layer.owner.availableAllocationBytesThreadSafe();
        return if (headroom(layer.backing)) |parent| @min(available, parent) else available;
    }
    if (a.vtable.alloc != alloc and a.vtable.alloc != scratchAlloc) return null;
    const self: *Budget = @ptrCast(@alignCast(a.ptr));
    const held = AllocationGuard.held(&self.mutex);
    if (!held) self.lock();
    var available = self.limit -| if (self.monotonic) self.spent else self.live;
    var backing = self.backing;
    const pressure = self.pressure;
    if (!held) self.mutex.unlock();
    if (pressure) |shared| if (shared.capacity) |capacity| {
        available = @min(available, capacity.available(shared.ptr));
        backing = capacity.backing;
    };
    // Scratch forwards through reclaimed arena backings; admission introspection
    // must follow that same allocator path rather than stopping at the region.
    const actual = if (a.vtable.alloc == scratchAlloc) reclaimingAllocator(backing) else backing;
    return if (headroom(actual)) |parent| @min(available, parent) else available;
}
/// Inspect only this known budget layer so other allocation owners can compose
/// complete headroom chains without treating opaque backings as unbounded.
/// External reservation owners have no locally provable spare capacity.
pub fn optionalLocalHeadroom(a: std.mem.Allocator) ?struct { available: usize, backing: std.mem.Allocator } {
    if (Residency.Quota.owner(a)) |owner| return .{ .available = owner.available(), .backing = owner.backing };
    if (a.vtable.alloc != alloc and a.vtable.alloc != scratchAlloc) return null;
    const self: *Budget = @ptrCast(@alignCast(a.ptr));
    self.lock();
    const admitted = self.admission != null;
    var available = self.limit -| if (self.monotonic) self.spent else self.live;
    var backing = self.backing;
    const pressure = self.pressure;
    self.mutex.unlock();
    if (admitted) return null;
    if (pressure) |shared| if (shared.capacity) |capacity| {
        available = @min(available, capacity.available(shared.ptr));
        backing = capacity.backing;
    };
    return .{ .available = available, .backing = backing };
}
/// Optional acceleration must not speculate through an opaque quota wrapper.
/// Recognize only our complete budget chain and standard unbounded backings;
/// mandatory allocations continue to use the normal allocator error contract.
pub fn optionalHeadroom(a: std.mem.Allocator) ?usize {
    if (optionalLocalHeadroom(a)) |layer| {
        const parent = optionalHeadroom(layer.backing) orelse return null;
        return @min(layer.available, parent);
    }
    if (a.vtable == std.heap.page_allocator.vtable) return std.math.maxInt(usize);
    if (comptime !@import("builtin").single_threaded) {
        if (a.vtable == std.heap.smp_allocator.vtable) return std.math.maxInt(usize);
    }
    if (comptime @import("builtin").link_libc) {
        if (a.vtable == std.heap.c_allocator.vtable) return std.math.maxInt(usize);
    }
    return null;
}
/// Upper bound for optional reusable buffers. Unknown quota wrappers, spill
/// owners, historical/monotonic budgets and opaque shared reservations cannot
/// prove that a refused speculation leaves mandatory work's admission intact.
pub fn reusableHeadroom(a: std.mem.Allocator) ?usize {
    const actual = reclaimingAllocator(a);
    if (@import("parallel_scheduler.zig").LockedAllocator.parentAllocator(actual)) |parent| {
        const reclaimed = reclaimingAllocator(parent);
        // Inspection cannot change the allocator hidden behind a lock. An
        // arena there would keep speculative frees until its owner's teardown.
        if (reclaimed.ptr != parent.ptr or reclaimed.vtable != parent.vtable) return null;
        return reusableHeadroom(parent);
    }
    if (@import("spill.zig").Manager.parentAllocator(actual) != null) return null;
    if (actual.vtable.alloc == alloc or actual.vtable.alloc == scratchAlloc) {
        const self: *Budget = @ptrCast(@alignCast(actual.ptr));
        self.lock();
        const reusable = !self.monotonic and self.admission == null;
        var available = self.limit -| self.live;
        var backing = self.backing;
        const pressure = self.pressure;
        self.mutex.unlock();
        if (!reusable) return null;
        if (pressure) |shared| if (shared.capacity) |capacity| {
            available = @min(available, capacity.available(shared.ptr));
            backing = capacity.backing;
            const reclaimed = reclaimingAllocator(backing);
            // Allocation still goes through the shared owner's actual backing.
            // An arena hidden there cannot promise refunds merely because
            // introspection could unwrap it.
            if (reclaimed.ptr != backing.ptr or reclaimed.vtable != backing.vtable) return null;
        };
        return @min(available, reusableHeadroom(backing) orelse return null);
    }
    if (Residency.Quota.owner(actual)) |owner| {
        const backing = reclaimingAllocator(owner.backing);
        if (backing.ptr != owner.backing.ptr or backing.vtable != owner.backing.vtable) return null;
        return @min(owner.available(), reusableHeadroom(owner.backing) orelse return null);
    }
    if (comptime @import("builtin").is_test) {
        if (actual.vtable == std.testing.allocator.vtable and actual.ptr == std.testing.allocator.ptr) return std.math.maxInt(usize);
    }
    return optionalHeadroom(actual);
}

test "logical value speculative reads refuse nonrefundable and opaque admission" {
    const a = std.testing.allocator;
    var live: Budget = .{ .backing = a, .limit = 65536 };
    try std.testing.expectEqual(@as(usize, 65536), reusableHeadroom(live.allocator()).?);
    var monotonic: Budget = .{ .backing = a, .limit = 65536, .monotonic = true };
    try std.testing.expect(reusableHeadroom(monotonic.allocator()) == null);
    var opaque_allocator = std.testing.FailingAllocator.init(a, .{});
    try std.testing.expect(reusableHeadroom(opaque_allocator.allocator()) == null);
    var region = std.heap.ArenaAllocator.init(live.allocator());
    defer region.deinit();
    var hidden: @import("parallel_scheduler.zig").LockedAllocator = .{ .backing = region.allocator() };
    try std.testing.expect(reusableHeadroom(hidden.allocator()) == null);
    var locked: @import("parallel_scheduler.zig").LockedAllocator = .{ .backing = live.allocator() };
    try std.testing.expectEqual(@as(usize, 65536), reusableHeadroom(locked.allocator()).?);
    try std.testing.expectEqual(@as(usize, 0), monotonic.spent);
    try std.testing.expect(!monotonic.exhausted);
}
fn admit(self: *Budget, growth: usize) bool {
    if (growth > self.limit -| if (self.monotonic) self.spent else self.live) {
        self.exhausted = true;
        return false;
    }
    if (self.admission) |owner| if (!owner.reserve(owner.ptr, growth)) {
        self.admission_exhausted = true;
        return false;
    };
    return true;
}
fn releaseAdmission(self: *Budget, bytes: usize) void {
    if (self.admission) |owner| owner.release(owner.ptr, bytes);
}
fn account(self: *Budget, old: usize, new: usize) void {
    if (self.monotonic) self.spent += new -| old;
    self.live = self.live - old + new;
    self.peak = @max(self.peak, self.live);
}
fn alloc(ptr: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
    return allocate(false, ptr, len, alignment, ra);
}
fn allocate(comptime scratch: bool, ptr: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
    return allocateMode(scratch, false, ptr, len, alignment, ra) catch null;
}

pub fn createChecked(self: *Budget, comptime T: type) error{ OutOfMemory, MemoryBudgetExceeded }!*T {
    if (@sizeOf(T) == 0) return self.allocator().create(T);
    return @ptrCast(@alignCast(try allocateMode(false, true, self, @sizeOf(T), .of(T), @returnAddress())));
}

pub const AllocationError = error{ OutOfMemory, MemoryBudgetExceeded };

/// Carry the current admission result through the SQL allocator chain. Keep
/// synchronizing wrappers in the path so their locks and reclamation still run.
pub fn rawAllocChecked(a: std.mem.Allocator, len: usize, alignment: std.mem.Alignment, ra: usize) AllocationError![*]u8 {
    if (a.vtable.alloc == alloc) return allocateMode(false, true, a.ptr, len, alignment, ra);
    if (a.vtable.alloc == scratchAlloc) return allocateMode(true, true, a.ptr, len, alignment, ra);
    if (@import("parallel_scheduler.zig").LockedAllocator.parentAllocator(a) != null)
        return @import("parallel_scheduler.zig").LockedAllocator.allocateMode(true, a.ptr, len, alignment, ra);
    if (@import("spill.zig").Manager.parentAllocator(a) != null)
        return @import("spill.zig").Manager.allocateMode(true, a.ptr, len, alignment, ra);
    return a.rawAlloc(len, alignment, ra) orelse error.OutOfMemory;
}

fn allocateMode(comptime scratch: bool, comptime checked: bool, ptr: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) AllocationError![*]u8 {
    const self: *Budget = @ptrCast(@alignCast(ptr));
    @import("spill.zig").Manager.prepareAllocator(if (scratch) reclaimingAllocator(self.allocator()) else self.allocator(), len);
    AllocationGuard.enter(&self.mutex);
    defer AllocationGuard.leave();
    self.lock();
    defer self.mutex.unlock();
    const backing = if (scratch) reclaimingAllocator(self.backing) else self.backing;
    if (!self.admit(len)) {
        if (comptime @hasDecl(@import("root"), "lakeExecutionProbeAllocationDenied")) {
            @import("root").lakeExecutionProbeAllocationDenied(len, self.live, self.peak, self.limit, ra);
        }
        return error.MemoryBudgetExceeded;
    }
    errdefer self.releaseAdmission(len);
    const result = if (checked) rawAllocChecked(backing, len, alignment, ra) catch |err| {
        self.backing_allocation_failed = true;
        return err;
    } else backing.rawAlloc(len, alignment, ra) orelse {
        self.backing_allocation_failed = true;
        return error.OutOfMemory;
    };
    self.account(0, len);
    return result;
}
fn resize(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) bool {
    return resizeMode(false, ptr, bytes, alignment, len, ra);
}
fn resizeMode(comptime scratch: bool, ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) bool {
    const self: *Budget = @ptrCast(@alignCast(ptr));
    @import("spill.zig").Manager.prepareAllocator(if (scratch) reclaimingAllocator(self.allocator()) else self.allocator(), len -| bytes.len);
    AllocationGuard.enter(&self.mutex);
    defer AllocationGuard.leave();
    self.lock();
    defer self.mutex.unlock();
    const backing = if (scratch) reclaimingAllocator(self.backing) else self.backing;
    if (self.erase_on_free and len < bytes.len) return false;
    if (!self.admit(len -| bytes.len)) return false;
    if (!backing.rawResize(bytes, alignment, len, ra)) {
        self.releaseAdmission(len -| bytes.len);
        return false;
    }
    self.releaseAdmission(bytes.len -| len);
    self.account(bytes.len, len);
    return true;
}
fn remap(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
    return remapMode(false, ptr, bytes, alignment, len, ra);
}
fn remapMode(comptime scratch: bool, ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
    const self: *Budget = @ptrCast(@alignCast(ptr));
    @import("spill.zig").Manager.prepareAllocator(if (scratch) reclaimingAllocator(self.allocator()) else self.allocator(), len -| bytes.len);
    AllocationGuard.enter(&self.mutex);
    defer AllocationGuard.leave();
    self.lock();
    defer self.mutex.unlock();
    const backing = if (scratch) reclaimingAllocator(self.backing) else self.backing;
    if (self.erase_on_free and len < bytes.len) return null;
    if (!self.admit(len -| bytes.len)) return null;
    const result = if (self.monotonic or self.erase_on_free) blk: {
        // A moving remap may leave the old allocation in a parent arena.
        // Force allocator fallback to reserve the complete replacement.
        if (!backing.rawResize(bytes, alignment, len, ra)) {
            self.releaseAdmission(len -| bytes.len);
            return null;
        }
        break :blk bytes.ptr;
    } else backing.rawRemap(bytes, alignment, len, ra) orelse {
        self.releaseAdmission(len -| bytes.len);
        return null;
    };
    self.releaseAdmission(bytes.len -| len);
    self.account(bytes.len, len);
    return result;
}
fn free(ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ra: usize) void {
    return freeMode(false, ptr, bytes, alignment, ra);
}
fn freeMode(comptime scratch: bool, ptr: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ra: usize) void {
    const self: *Budget = @ptrCast(@alignCast(ptr));
    const reuse = AllocationGuard.reuse(&self.mutex);
    AllocationGuard.enter(&self.mutex);
    defer AllocationGuard.leave();
    if (!reuse) self.lock();
    defer if (!reuse) self.mutex.unlock();
    const backing = if (scratch) reclaimingAllocator(self.backing) else self.backing;
    if (self.erase_on_free) std.crypto.secureZero(u8, bytes);
    backing.rawFree(bytes, alignment, ra);
    self.releaseAdmission(bytes.len);
    self.account(bytes.len, 0);
}

test "SQL monotonic region budget charges freed and replacement buffers without refund" {
    var region = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer region.deinit();
    var budget: Budget = .{ .backing = region.allocator(), .limit = 256, .monotonic = true };
    const a = budget.allocator();
    const first = try a.alloc(u8, 100);
    const separator = try a.alloc(u8, 10);
    @memset(first, 42);
    // Not the arena tail: realloc must own a complete replacement, not merely
    // charge its 20-byte growth while retaining the original 100 bytes.
    const replacement = try a.realloc(first, 120);
    for (replacement[0..100]) |byte| try std.testing.expectEqual(@as(u8, 42), byte);
    try std.testing.expectEqual(@as(usize, 230), budget.footprint());
    a.free(separator);
    a.free(replacement);
    try std.testing.expectEqual(@as(usize, 0), budget.live);
    try std.testing.expectEqual(@as(?usize, 26), headroom(a));
    try std.testing.expectError(error.OutOfMemory, a.alloc(u8, 27));
    const last = try a.alloc(u8, 26);
    a.free(last);
    try std.testing.expectEqual(@as(usize, 256), budget.footprint());
    try std.testing.expectEqual(@as(?usize, 0), headroom(a));
}

test "SQL monotonic region budget admits in-place growth and never refunds shrinking" {
    var buffer: [256]u8 = undefined;
    var fixed = std.heap.FixedBufferAllocator.init(&buffer);
    var budget: Budget = .{ .backing = fixed.allocator(), .limit = 128, .monotonic = true };
    const a = budget.allocator();
    const original = try a.alloc(u8, 64);
    const grown = try a.realloc(original, 96);
    try std.testing.expectEqual(original.ptr, grown.ptr);
    try std.testing.expectEqual(@as(usize, 96), budget.footprint());
    const shrunk = try a.realloc(grown, 32);
    try std.testing.expectEqual(@as(usize, 96), budget.footprint());
    a.free(shrunk);
    const final = try a.alloc(u8, 32);
    a.free(final);
    try std.testing.expectEqual(@as(usize, 128), budget.footprint());
}

test "SQL nested memory budget headroom respects the live shared parent" {
    var parent: Budget = .{ .backing = std.testing.allocator, .limit = 4096 };
    var child: Budget = .{ .backing = parent.allocator(), .limit = 8192 };
    const a = child.allocator();
    try std.testing.expectEqual(@as(?usize, 4096), headroom(a));
    const bytes = try a.alloc(u8, 128);
    try std.testing.expectEqual(@as(?usize, 3968), headroom(a));
    a.free(bytes);
    try std.testing.expectEqual(@as(?usize, 4096), headroom(a));
    try std.testing.expect(headroom(std.testing.allocator) == null);
}

test "SQL memory budget rejects before allocation and reclaims page capacity" {
    var budget: Budget = .{ .backing = std.testing.allocator, .limit = 128 };
    const a = budget.allocator();
    const first = try a.alloc(u8, 100);
    try std.testing.expectError(error.OutOfMemory, a.alloc(u8, 29));
    try std.testing.expectEqual(@as(usize, 100), budget.live);
    a.free(first);
    const second = try a.alloc(u8, 128);
    a.free(second);
    try std.testing.expectEqual(@as(usize, 0), budget.live);
    try std.testing.expectEqual(@as(usize, 128), budget.peak);
}

test "SQL memory headroom follows synchronization and spill allocator parents" {
    const a = std.testing.allocator;
    var parent: Budget = .{ .backing = a, .limit = 1024 };
    var locked: @import("parallel_scheduler.zig").LockedAllocator = .{ .backing = parent.allocator() };
    var manager: @import("spill.zig").Manager = .{ .alloc = locked.allocator(), .io = std.testing.io, .context = undefined, .checkpoint = struct {
        fn check(_: *anyopaque) !void {}
    }.check };
    defer manager.deinit();
    const reservation = try parent.allocator().alloc(u8, 512);
    defer parent.allocator().free(reservation);
    try std.testing.expectEqual(@as(?usize, 512), headroom(manager.allocator()));
    var child: Budget = .{ .backing = manager.allocator(), .limit = 2048 };
    const bytes = try child.allocator().alloc(u8, 128);
    try std.testing.expectEqual(@as(?usize, 384), headroom(child.allocator()));
    child.allocator().free(bytes);
    try std.testing.expectEqual(@as(?usize, 512), headroom(locked.allocator()));
    try std.testing.expect(headroom(a) == null);
}

test "SQL reclaimable scratch preserves nested quotas and failure allocators across regions" {
    const Fixture = struct {
        fn run(a: std.mem.Allocator) !void {
            var parent: Budget = .{ .backing = a, .limit = 4096 };
            var region = std.heap.ArenaAllocator.init(parent.allocator());
            defer region.deinit();
            var child: Budget = .{ .backing = region.allocator(), .limit = 1024 };
            const scratch = reclaimingAllocator(child.allocator());
            var bytes = try scratch.alloc(u8, 512);
            defer scratch.free(bytes);
            try std.testing.expectEqual(@as(usize, 512), child.live);
            try std.testing.expectEqual(child.live, parent.live);
            bytes = try scratch.realloc(bytes, 768);
            try std.testing.expectEqual(@as(usize, 768), child.live);
            try std.testing.expectEqual(child.live, parent.live);
            try std.testing.expectError(error.OutOfMemory, scratch.alloc(u8, 512));
            // A shared parent also retains admission authority after unwrapping.
            parent.limit = parent.live;
            try std.testing.expectError(error.OutOfMemory, scratch.alloc(u8, 1));
            try std.testing.expectEqual(@as(usize, 768), child.live);
        }
    };
    try Fixture.run(std.testing.allocator);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "SQL memory budget reports parent admission without misclassifying allocator OOM" {
    var parent: Budget = .{ .backing = std.testing.allocator, .limit = 32 };
    var child: Budget = .{ .backing = parent.allocator(), .limit = 128 };
    const bytes = try child.allocator().alloc(u8, 16);
    defer child.allocator().free(bytes);
    try std.testing.expectError(error.OutOfMemory, child.allocator().alloc(u8, 17));
    try std.testing.expect(child.isExhausted());
    try std.testing.expect(!child.isLocallyExhausted());
    try std.testing.expect(!child.exhausted);
    try std.testing.expectEqual(@as(usize, 16), parent.live);
    var empty: [0]u8 = .{};
    var fixed = std.heap.FixedBufferAllocator.init(&empty);
    var allocator_oom: Budget = .{ .backing = fixed.allocator(), .limit = 128 };
    try std.testing.expectError(error.OutOfMemory, allocator_oom.allocator().alloc(u8, 1));
    try std.testing.expect(!allocator_oom.isExhausted());
    // Scheduler and spill wrappers preserve the same parent policy evidence.
    var locked: @import("parallel_scheduler.zig").LockedAllocator = .{ .backing = parent.allocator() };
    var manager: @import("spill.zig").Manager = .{ .alloc = locked.allocator(), .io = std.testing.io, .context = undefined, .checkpoint = struct {
        fn check(_: *anyopaque) !void {}
    }.check };
    defer manager.deinit();
    var wrapped: Budget = .{ .backing = manager.allocator(), .limit = 128 };
    try std.testing.expectError(error.OutOfMemory, wrapped.allocator().alloc(u8, 17));
    try std.testing.expect(wrapped.isExhausted());
    try std.testing.expect(!wrapped.isLocallyExhausted());
    try std.testing.expect(!wrapped.exhausted);
    locked.backing = fixed.allocator();
    try std.testing.expectError(error.OutOfMemory, wrapped.allocator().alloc(u8, 1));
    try std.testing.expect(!wrapped.isExhausted());
}

test "SQL reclaimable scratch headroom follows quota owners behind regions" {
    var parent: Budget = .{ .backing = std.testing.allocator, .limit = 8192 };
    var arena = std.heap.ArenaAllocator.init(parent.allocator());
    defer arena.deinit();
    var child: Budget = .{ .backing = arena.allocator(), .limit = 4096 };
    const scratch = reclaimingAllocator(child.allocator());
    var nested: Budget = .{ .backing = scratch, .limit = 8192 };
    const bytes = try nested.allocator().alloc(u8, 512);
    defer nested.allocator().free(bytes);
    parent.limit = parent.live + 64;
    try std.testing.expectEqual(@as(?usize, 64), headroom(scratch));
    try std.testing.expectEqual(@as(?usize, 64), headroom(nested.allocator()));
    try std.testing.expectError(error.OutOfMemory, nested.allocator().alloc(u8, 65));
    try std.testing.expect(nested.isExhausted());
    try std.testing.expectEqual(@as(usize, 512), parent.live);
}

test "SQL shared backing pressure propagates through nested execution budgets without classifying backing OOM" {
    const Shared = struct {
        denied: bool = false,
        fn exhausted(raw: *anyopaque) bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            return self.denied;
        }
    };
    var shared: Shared = .{};
    var parent: Budget = .{ .backing = std.testing.allocator, .limit = 4096, .pressure = .{ .ptr = &shared, .exhausted = Shared.exhausted } };
    var child: Budget = .{ .backing = parent.allocator(), .limit = 1024 };
    try std.testing.expect(!child.isExhausted());
    shared.denied = true;
    try std.testing.expect(child.isExhausted());
    shared.denied = false;
    try std.testing.expect(!child.isExhausted());
    var failures = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    var backing: Budget = .{ .backing = failures.allocator(), .limit = 1024 };
    try std.testing.expectError(error.OutOfMemory, backing.allocator().alloc(u8, 16));
    try std.testing.expect(!backing.isExhausted());
}

test "SQL checked budget creation carries only the current allocation cause" {
    const Credit = struct {
        available: usize = 64,
        fn reserve(raw: *anyopaque, bytes: usize) bool {
            const self: *@This() = @ptrCast(@alignCast(raw));
            if (bytes > self.available) return false;
            self.available -= bytes;
            return true;
        }
        fn release(raw: *anyopaque, bytes: usize) void {
            const self: *@This() = @ptrCast(@alignCast(raw));
            self.available += bytes;
        }
    };
    var credit: Credit = .{};
    var failing = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    var parent: Budget = .{ .backing = failing.allocator(), .limit = 32 };
    var locked: @import("parallel_scheduler.zig").LockedAllocator = .{ .backing = parent.allocator() };
    var spill: @import("spill.zig").Manager = .{
        .alloc = locked.allocator(),
        .io = std.testing.io,
        .context = &credit,
        .checkpoint = struct {
            fn check(_: *anyopaque) !void {}
        }.check,
    };
    var child: Budget = .{ .backing = spill.allocator(), .limit = 64, .admission = .{ .ptr = &credit, .reserve = Credit.reserve, .release = Credit.release } };
    // An optional oversized allocation was refused and recovered earlier.
    try std.testing.expectError(error.OutOfMemory, parent.allocator().alloc(u8, 33));
    try std.testing.expect(parent.isExhausted());
    // The current required allocation fits both quotas; its physical OOM must
    // not be inferred from that historical refusal in the shared parent.
    try std.testing.expectError(error.OutOfMemory, child.createChecked(u64));
    try std.testing.expectEqual(@as(usize, 64), credit.available);
    try std.testing.expectEqual(@as(usize, 0), parent.live);
    try std.testing.expectEqual(@as(usize, 0), child.live);
    try std.testing.expectError(error.MemoryBudgetExceeded, child.createChecked([33]u8));
    try std.testing.expectEqual(@as(usize, 64), credit.available);
    try std.testing.expectError(error.MemoryBudgetExceeded, child.createChecked([65]u8));
    try std.testing.expectEqual(@as(usize, 64), credit.available);
    failing.fail_index = std.math.maxInt(usize);
    const object = try child.createChecked(u64);
    try std.testing.expectEqual(@as(usize, 56), credit.available);
    object.* = 42;
    try std.testing.expectEqual(@as(usize, 8), parent.live);
    try std.testing.expectEqual(@as(usize, 8), child.live);
    child.allocator().destroy(object);
    try std.testing.expectEqual(@as(usize, 64), credit.available);
    try std.testing.expectEqual(@as(usize, 0), parent.live);
    try std.testing.expectEqual(@as(usize, 0), child.live);
}

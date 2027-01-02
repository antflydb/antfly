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
pub const reclamation = @import("allocator_reclamation.zig");

/// Checked backing for measured allocation-heavy test fixtures. Keep safety,
/// poisoning and leak checks; capture successful allocation stacks on demand.
pub const CheckedTestAllocator = struct {
    safe: std.heap.SafeAllocator = .init(std.heap.page_allocator, .{ .stack_trace_frames = 0, .check_write_after_free = true }),
    traces: bool = false,

    pub fn init() !CheckedTestAllocator {
        const value = std.testing.environ.getAlloc(std.testing.allocator, "ANTFLY_TEST_ALLOCATOR_TRACES") catch |err| switch (err) {
            error.EnvironmentVariableMissing => return .{},
            else => return err,
        };
        defer std.testing.allocator.free(value);
        return .{ .traces = @import("env.zig").truthy(value) };
    }

    pub fn allocator(self: *@This()) std.mem.Allocator {
        return if (self.traces) std.testing.allocator else self.safe.allocator();
    }

    pub fn deinit(self: *@This()) void {
        if (self.safe.deinit() != 0) @panic("checked test allocator leaked");
    }
};

pub fn cOrFallback(fallback: std.mem.Allocator) std.mem.Allocator {
    if (comptime builtin.link_libc) return std.heap.c_allocator;
    return fallback;
}

pub fn processAllocator(fallback: std.mem.Allocator) std.mem.Allocator {
    return cOrFallback(fallback);
}

/// Give synchronous temporary work an independently reclaimable allocator.
/// Unwrap only standard arenas; quota, failure and other allocator wrappers
/// remain the boundary so temporary and retained allocations share accounting.
pub fn reclaimingScratch(alloc: std.mem.Allocator) std.mem.Allocator {
    var probe = std.heap.ArenaAllocator.init(alloc);
    var current = alloc;
    for (0..16) |_| {
        if (current.vtable != probe.allocator().vtable) break;
        const arena: *std.heap.ArenaAllocator = @ptrCast(@alignCast(current.ptr));
        const next = arena.child_allocator;
        if (next.ptr == current.ptr and next.vtable == current.vtable) break;
        current = next;
    }
    return current;
}

/// Transparent allocation-pressure layer. Reclaim once after a denied
/// allocation, preserving the parent's limits and ownership. Resize/remap
/// failure alone is not pressure: allocators may simply require a move.
pub const PressureAllocator = struct {
    parent: std.mem.Allocator,
    reclaim: *const fn (*PressureAllocator) bool,

    pub fn allocator(self: *@This()) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = allocate, .resize = resize, .remap = remap, .free = free } };
    }

    /// Introspection only: accounting may inspect the underlying budget,
    /// while actual allocation retains this layer's reclamation behavior.
    pub fn parentAllocator(candidate: std.mem.Allocator) ?std.mem.Allocator {
        if (candidate.vtable.alloc != allocate) return null;
        const self: *@This() = @ptrCast(@alignCast(candidate.ptr));
        return self.parent;
    }

    fn allocate(raw: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        if (self.parent.rawAlloc(len, alignment, ra)) |bytes| return bytes;
        if (!self.reclaim(self)) return null;
        return self.parent.rawAlloc(len, alignment, ra);
    }
    fn resize(raw: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) bool {
        const self: *@This() = @ptrCast(@alignCast(raw));
        return self.parent.rawResize(memory, alignment, len, ra);
    }
    fn remap(raw: *anyopaque, memory: []u8, alignment: std.mem.Alignment, len: usize, ra: usize) ?[*]u8 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        return self.parent.rawRemap(memory, alignment, len, ra);
    }
    fn free(raw: *anyopaque, memory: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.parent.rawFree(memory, alignment, ra);
    }
};

/// Return unused libc heap pages to the operating system after a coarse
/// process-lifetime teardown boundary. glibc normally retains freed arenas for
/// reuse, which is efficient for steady allocation shapes but can preserve the
/// peak RSS of a server that rotates between differently shaped multi-GiB
/// models. `malloc_trim` examines every arena on supported glibc versions and
/// is therefore intentionally reserved for cold paths such as model eviction,
/// not individual frees or request completion.
///
/// The operation is advisory: `false` means either that this target has no
/// supported process allocator purge or that glibc did not release pages.
pub fn reclaimUnusedProcessMemory() bool {
    if (comptime is_glibc) {
        return glibc.malloc_trim(0) != 0;
    }
    if (comptime is_darwin_libc) {
        // Freed large blocks stay dirty in the default zone's cache (and in
        // the process footprint) until a pressure event; release them now.
        return darwin.malloc_zone_pressure_relief(null, 0) != 0;
    }
    return false;
}

const is_glibc = builtin.os.tag == .linux and builtin.link_libc and builtin.abi.isGnu();
const is_darwin_libc = builtin.os.tag.isDarwin() and builtin.link_libc;
const darwin = if (is_darwin_libc) struct {
    extern "c" fn malloc_zone_pressure_relief(zone: ?*anyopaque, goal: usize) usize;
} else struct {};
const glibc = if (is_glibc) struct {
    const M_TRIM_THRESHOLD = -1;
    const M_MMAP_THRESHOLD = -3;
    extern "c" fn mallopt(param: c_int, value: c_int) c_int;
    extern "c" fn malloc_trim(pad: usize) c_int;
} else struct {};

/// Called once by the executable before runtime dispatch. Embedded callers
/// own their process allocator. Pinning both thresholds keeps large transient
/// buffers from raising the adaptive mmap cutoff for later allocations.
pub fn configureProcessAllocator(env: *const std.process.Environ.Map) error{MalloptFailed}!void {
    if (comptime !is_glibc) return;
    if (!shouldTuneGlibc(env)) return;
    const threshold = 128 * 1024;
    const mmap_ok = glibc.mallopt(glibc.M_MMAP_THRESHOLD, threshold) != 0;
    const trim_ok = glibc.mallopt(glibc.M_TRIM_THRESHOLD, threshold) != 0;
    if (!mmap_ok or !trim_ok) return error.MalloptFailed;
}

/// Evaluate operator policy without changing process-wide allocator state.
pub fn shouldTuneGlibc(env: *const std.process.Environ.Map) bool {
    if (env.get("ANTFLY_GLIBC_MALLOC_TUNING")) |value| {
        if (!@import("env.zig").truthy(value)) return false;
    }
    // Either setting disables dynamic tuning. Leave the pair to the operator.
    if (env.get("MALLOC_MMAP_THRESHOLD_") != null or env.get("MALLOC_TRIM_THRESHOLD_") != null) return false;
    var entries = std.mem.tokenizeScalar(u8, env.get("GLIBC_TUNABLES") orelse "", ':');
    while (entries.next()) |entry| {
        if (std.mem.startsWith(u8, entry, "glibc.malloc.mmap_threshold=") or
            std.mem.startsWith(u8, entry, "glibc.malloc.trim_threshold=")) return false;
    }
    return true;
}

test "process allocator defaults respect either operator threshold and opt-out" {
    var env = std.process.Environ.Map.init(std.testing.allocator);
    defer env.deinit();
    try std.testing.expect(shouldTuneGlibc(&env));
    try env.put("ANTFLY_GLIBC_MALLOC_TUNING", "off");
    try std.testing.expect(!shouldTuneGlibc(&env));
    try configureProcessAllocator(&env);
    try env.put("ANTFLY_GLIBC_MALLOC_TUNING", "on");
    try env.put("GLIBC_TUNABLES", "glibc.malloc.arena_max=2:other.glibc.malloc.trim_threshold=1");
    try std.testing.expect(shouldTuneGlibc(&env));
    for ([_][]const u8{ "MALLOC_MMAP_THRESHOLD_", "MALLOC_TRIM_THRESHOLD_" }) |key| {
        try env.put(key, "0");
        try std.testing.expect(!shouldTuneGlibc(&env));
        try std.testing.expect(env.swapRemove(key));
    }
    for ([_][]const u8{ "glibc.malloc.arena_max=2:glibc.malloc.mmap_threshold=1", "glibc.malloc.trim_threshold=0:glibc.malloc.arena_max=2" }) |value| {
        try env.put("GLIBC_TUNABLES", value);
        try std.testing.expect(!shouldTuneGlibc(&env));
    }
}

test "glibc startup policy controls direct mappings after a large free" {
    if (comptime !is_glibc) return error.SkipZigTest;
    // CI runs each case in a fresh process. glibc cannot restore adaptive
    // thresholds after a successful mallopt call.
    const mode = @import("env.zig").getenv("ANTFLY_TEST_GLIBC_MALLOPT") orelse return error.SkipZigTest;
    const tuned = std.mem.eql(u8, mode, "1");
    var env = std.process.Environ.Map.init(std.testing.allocator);
    defer env.deinit();
    if (!tuned) try env.put("ANTFLY_GLIBC_MALLOC_TUNING", "off");
    try configureProcessAllocator(&env);

    // Only use the mapping count from the glibc 2.28 ABI. Its 32-bit byte
    // counters can overflow, but this isolated test has few mappings.
    const Heap = struct {
        const Info = extern struct {
            arena: c_int,
            ordblks: c_int,
            smblks: c_int,
            hblks: c_int,
            hblkhd: c_int,
            usmblks: c_int,
            fsmblks: c_int,
            uordblks: c_int,
            fordblks: c_int,
            keepcost: c_int,
        };
        extern "c" fn mallinfo() Info;
    };
    const before = Heap.mallinfo().hblks;
    const large = std.c.malloc(8 * 1024 * 1024) orelse return error.OutOfMemory;
    std.mem.doNotOptimizeAway(large);
    const peak = Heap.mallinfo().hblks;
    std.c.free(large);
    try std.testing.expectEqual(before + 1, peak);
    try std.testing.expectEqual(before, Heap.mallinfo().hblks);

    // The free above normally raises the mmap cutoff above 1 MiB.
    const medium = std.c.malloc(1024 * 1024) orelse return error.OutOfMemory;
    defer std.c.free(medium);
    std.mem.doNotOptimizeAway(medium);
    try std.testing.expectEqual(before + @as(c_int, @intFromBool(tuned)), Heap.mallinfo().hblks);
}

test "process allocator reclamation is a portable best-effort operation" {
    _ = reclaimUnusedProcessMemory();
}

/// Process-lifetime fallback for shared caches and independently owned work.
/// Browser instances have one execution thread and use the WASM heap; native
/// threaded owners retain the scalable allocator and its cross-thread frees.
pub fn concurrentFallback() std.mem.Allocator {
    if (comptime builtin.cpu.arch == .wasm32 or builtin.cpu.arch == .wasm64) return std.heap.wasm_allocator;
    if (comptime builtin.single_threaded) return std.heap.page_allocator;
    return std.heap.smp_allocator;
}

/// Keep allocation-failure enumeration independent of the backing allocator's
/// ability to resize or relocate a block on a particular iteration. SafeAllocator
/// can remap blocks differently as its backing memory layout changes. Refusing
/// remaps exercises the allocate/copy/free fallback and retains leak detection.
/// Normalize base alignment too: mixed-alignment arena padding must not depend
/// on a reused backing block's address and change the number of arena spills.
pub fn checkAllAllocationFailures(backing: std.mem.Allocator, comptime test_fn: anytype, extra_args: anytype) !void {
    var stable: StableTestAllocator = .{ .backing = backing };
    try std.testing.checkAllAllocationFailures(stable.allocator(), test_fn, extra_args);
}

/// Test backing with deterministic base alignment and allocate/copy/free
/// growth. Also useful for bounded-memory regressions that must succeed when
/// the host allocator cannot grow an arena in place.
pub const StableTestAllocator = struct {
    backing: std.mem.Allocator,
    const vtable: std.mem.Allocator.VTable = .{ .alloc = alloc, .resize = resize, .remap = remap, .free = free };
    pub fn allocator(self: *StableTestAllocator) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &vtable };
    }
    /// The allocator this wrapper forwards to, when `a` is one. Lets
    /// allocator-identity allowlists treat the wrapper as its backing.
    pub fn backingOf(a: std.mem.Allocator) ?std.mem.Allocator {
        if (a.vtable != &vtable) return null;
        const self: *const StableTestAllocator = @ptrCast(@alignCast(a.ptr));
        return self.backing;
    }
    fn stableAlignment(alignment: std.mem.Alignment) std.mem.Alignment {
        return @fromBackingInt(@intCast(@max(@backingInt(alignment), 6)));
    }
    fn alloc(context: *anyopaque, size: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
        const self: *StableTestAllocator = @ptrCast(@alignCast(context));
        return self.backing.rawAlloc(size, stableAlignment(alignment), ra);
    }
    fn resize(_: *anyopaque, _: []u8, _: std.mem.Alignment, _: usize, _: usize) bool {
        return false;
    }
    fn remap(_: *anyopaque, _: []u8, _: std.mem.Alignment, _: usize, _: usize) ?[*]u8 {
        return null;
    }
    fn free(context: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, ra: usize) void {
        const self: *StableTestAllocator = @ptrCast(@alignCast(context));
        self.backing.rawFree(bytes, stableAlignment(alignment), ra);
    }
};

/// Request-local arenas and bounded allocators may be touched by a peer that
/// owns a fused token step. Wrap the complete temporary lifetime, then return
/// only buffers whose eventual owner frees through the original allocator.
pub const SynchronizedAllocator = struct {
    child: std.mem.Allocator,
    mutex: std.atomic.Mutex = .unlocked,

    /// Put concurrent child arenas on the caller's reclaimable backing. An
    /// enclosing quota allocator remains in the chain.
    pub fn forScratch(parent: std.mem.Allocator) @This() {
        return .{ .child = reclaimingScratch(parent) };
    }

    pub fn allocator(self: *@This()) std.mem.Allocator {
        return .{ .ptr = self, .vtable = &.{ .alloc = alloc, .resize = resize, .remap = remap, .free = free } };
    }
    fn lock(self: *@This()) void {
        while (!self.mutex.tryLock()) std.atomic.spinLoopHint();
    }
    fn alloc(raw: *anyopaque, len: usize, alignment: std.mem.Alignment, address: usize) ?[*]u8 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.lock();
        defer self.mutex.unlock();
        return self.child.rawAlloc(len, alignment, address);
    }
    fn resize(raw: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, address: usize) bool {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.lock();
        defer self.mutex.unlock();
        return self.child.rawResize(bytes, alignment, len, address);
    }
    fn remap(raw: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, len: usize, address: usize) ?[*]u8 {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.lock();
        defer self.mutex.unlock();
        return self.child.rawRemap(bytes, alignment, len, address);
    }
    fn free(raw: *anyopaque, bytes: []u8, alignment: std.mem.Alignment, address: usize) void {
        const self: *@This() = @ptrCast(@alignCast(raw));
        self.lock();
        defer self.mutex.unlock();
        self.child.rawFree(bytes, alignment, address);
    }
};

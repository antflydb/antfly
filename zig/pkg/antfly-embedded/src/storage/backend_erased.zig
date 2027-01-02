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

const builtin = @import("builtin");
const std = @import("std");
const platform = @import("antfly_platform");
const Allocator = std.mem.Allocator;
const backend_adapter = @import("backend_adapter.zig");
const backend_types = @import("backend_types.zig");
const change_journal_mod = @import("db/derived/change_journal.zig");
const internal_keys = @import("internal_keys.zig");
const runtime_callback_abi = @import("../runtime_callback_abi.zig");

pub const types = backend_types;

pub const Entry = backend_adapter.Entry;
pub const ReplayEntry = backend_types.ReplayEntry;

/// Backend-agnostic mirror of `native_catalog_backend.Mutation`'s shape,
/// without this file depending on that Lite-specific module (this erasure
/// layer stays backend-agnostic; `native_catalog_backend.zig` already
/// depends on it, so the reverse import would be circular). Populated only
/// when the concrete backend behind a `NamespaceWriteTxn`/`NamespaceBatch`
/// supports harvesting pending mutations before commit -- see
/// `NamespaceWriteTxn.pendingMutations`.
pub const PendingMutation = struct {
    namespace: ?[]const u8,
    key: []const u8,
    value: []const u8 = "",
    is_delete: bool = false,
};

fn Box(comptime T: type) type {
    return struct {
        allocator: Allocator,
        handle: T,
    };
}

const SnapshotRetention = @import("snapshot_retention.zig");

fn ParentBox(comptime T: type) type {
    return struct {
        allocator: Allocator,
        handle: T,
        mutex: std.atomic.Mutex = .unlocked,
        child_count: usize = 0,
        owner_closed: bool = false,
        finalizing: bool = false,
        parent_release: ?ParentRelease = null,
        // Only the immutable root can own a dependency. Its original
        // destructor already waits for all cursors and transitive forks.
        retention: SnapshotRetention = .{},

        fn retainChild(self: *@This()) !void {
            platform.sync.lockYielding(&self.mutex);
            defer self.mutex.unlock();
            if (self.owner_closed or self.finalizing) return error.TransactionClosed;
            self.child_count += 1;
        }

        // A live fork can extend the immutable snapshot's lifetime after its
        // original owner closes. Its own reference proves the anchor is live.
        fn retainSnapshot(self: *@This()) !void {
            platform.sync.lockYielding(&self.mutex);
            defer self.mutex.unlock();
            if (self.finalizing or (self.owner_closed and self.child_count == 0)) return error.TransactionClosed;
            self.child_count = try std.math.add(usize, self.child_count, 1);
        }

        fn requestAbort(self: *@This()) void {
            platform.sync.lockYielding(&self.mutex);
            std.debug.assert(!self.owner_closed);
            self.owner_closed = true;
            const finalize = self.child_count == 0;
            if (finalize) self.finalizing = true;
            self.mutex.unlock();
            if (finalize) self.finalizeAbort();
        }

        fn releaseChild(self: *@This()) void {
            platform.sync.lockYielding(&self.mutex);
            std.debug.assert(self.child_count > 0);
            self.child_count -= 1;
            const finalize = self.owner_closed and self.child_count == 0 and !self.finalizing;
            if (finalize) self.finalizing = true;
            self.mutex.unlock();
            if (finalize) self.finalizeAbort();
        }

        fn commit(self: *@This()) !void {
            platform.sync.lockYielding(&self.mutex);
            if (self.owner_closed or self.finalizing) {
                self.mutex.unlock();
                return error.TransactionClosed;
            }
            if (self.child_count != 0) {
                self.mutex.unlock();
                return error.TransactionCursorActive;
            }
            self.finalizing = true;
            self.mutex.unlock();

            self.handle.commit() catch |err| {
                platform.sync.lockYielding(&self.mutex);
                self.finalizing = false;
                self.mutex.unlock();
                return err;
            };
            const allocator = self.allocator;
            allocator.destroy(self);
        }

        fn finalizeAbort(self: *@This()) void {
            const allocator = self.allocator;
            const parent_release = self.parent_release;
            // The metadata allocator may belong to the storage owner.
            // Release the owner only after destroying its last allocation.
            var retention = self.retention;
            self.handle.abort();
            allocator.destroy(self);
            retention.deinit();
            if (parent_release) |parent| parent.release(parent.ptr);
        }
    };
}

const ParentRelease = struct {
    ptr: *anyopaque,
    release: *const fn (*anyopaque) void,
    retain_snapshot: *const fn (*anyopaque) anyerror!void,
};

fn parentReleaseFor(parent: anytype) ParentRelease {
    const Parent = @TypeOf(parent.*);
    const release = struct {
        fn run(ptr: *anyopaque) void {
            const typed: *Parent = @ptrCast(@alignCast(ptr));
            typed.releaseChild();
        }
    }.run;
    const retain_snapshot = struct {
        fn run(ptr: *anyopaque) !void {
            const typed: *Parent = @ptrCast(@alignCast(ptr));
            try typed.retainSnapshot();
        }
    }.run;
    return .{ .ptr = parent, .release = release, .retain_snapshot = retain_snapshot };
}

fn allocBox(allocator: Allocator, value: anytype) !*Box(@TypeOf(value)) {
    const T = @TypeOf(value);
    const box = try allocator.create(Box(T));
    box.* = .{ .allocator = allocator, .handle = value };
    return box;
}

fn allocParentBox(allocator: Allocator, value: anytype) !*ParentBox(@TypeOf(value)) {
    const T = @TypeOf(value);
    const a = if (@hasDecl(T, "metadataAllocator")) value.metadataAllocator(allocator) else allocator;
    const box = try a.create(ParentBox(T));
    box.* = .{ .allocator = a, .handle = value };
    return box;
}

fn wrapperBoxAllocator(fallback: Allocator) Allocator {
    const effective_fallback = if (!builtin.single_threaded) std.heap.smp_allocator else fallback;
    return platform.allocator.processAllocator(effective_fallback);
}

fn replayHintOrdinalFromSingleMask(mask: u8) ?u8 {
    if (mask == 0 or (mask & (mask - 1)) != 0) return null;
    inline for (@typeInfo(change_journal_mod.TargetHint).@"enum".field_values) |field_value| {
        if (mask == (@as(u8, 1) << @intCast(field_value))) return @intCast(field_value);
    }
    return null;
}

pub const Cursor = struct {
    allocator: Allocator,
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,

    pub const VTable = struct {
        close: *const fn (Allocator, *anyopaque) void,
        first: *const fn (*anyopaque) anyerror!?Entry,
        last: *const fn (*anyopaque) anyerror!?Entry,
        next: *const fn (*anyopaque) anyerror!?Entry,
        prev: *const fn (*anyopaque) anyerror!?Entry,
        seek_at_or_after: *const fn (*anyopaque, []const u8) anyerror!?Entry,
        seek_at_or_before: *const fn (*anyopaque, []const u8) anyerror!?Entry,
        set_upper_bound: ?*const fn (*anyopaque, ?[]const u8) void = null,
        set_keys_only: ?*const fn (*anyopaque) void = null,
        set_verified_keys: ?*const fn (*anyopaque) void = null,
        set_length_only: ?*const fn (*anyopaque) void = null,
        last_value_len: ?*const fn (*anyopaque) usize = null,
        bound_persisted_run_block_residency: ?*const fn (*anyopaque) void = null,
    };
    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);

    pub fn close(self: *Cursor) void {
        self.vtable.close(self.allocator, self.ptr);
        self.* = undefined;
    }

    pub fn first(self: *Cursor) !?Entry {
        return try BoundaryAbi.call("first", self.boundary_dispatch, self.vtable.first, .{self.ptr});
    }

    pub fn last(self: *Cursor) !?Entry {
        return try BoundaryAbi.call("last", self.boundary_dispatch, self.vtable.last, .{self.ptr});
    }

    pub fn next(self: *Cursor) !?Entry {
        return try BoundaryAbi.call("next", self.boundary_dispatch, self.vtable.next, .{self.ptr});
    }

    pub fn prev(self: *Cursor) !?Entry {
        return try BoundaryAbi.call("prev", self.boundary_dispatch, self.vtable.prev, .{self.ptr});
    }

    pub fn seekAtOrAfter(self: *Cursor, key: []const u8) !?Entry {
        return try BoundaryAbi.call("seek_at_or_after", self.boundary_dispatch, self.vtable.seek_at_or_after, .{ self.ptr, key });
    }

    pub fn seekAtOrBefore(self: *Cursor, key: []const u8) !?Entry {
        return try BoundaryAbi.call("seek_at_or_before", self.boundary_dispatch, self.vtable.seek_at_or_before, .{ self.ptr, key });
    }

    pub fn setUpperBound(self: *Cursor, upper: ?[]const u8) void {
        if (self.vtable.set_upper_bound) |set_upper_bound| set_upper_bound(self.ptr, upper);
    }

    /// Keep decoded persisted blocks only for the active merge source.
    /// Call before the first move and consume each value before advancing.
    pub fn boundPersistedRunBlockResidency(self: *Cursor) void {
        if (self.vtable.bound_persisted_run_block_residency) |bound| bound(self.ptr);
    }

    /// Call before the first move. Unsupported adapters retain normal reads.
    pub fn setKeysOnly(self: *Cursor) void {
        if (self.vtable.set_keys_only) |set| set(self.ptr);
    }

    /// Validation consumes every value but does not need its bytes. Keep
    /// normal full reads for adapters without a verifying traversal.
    pub fn setVerifiedKeys(self: *Cursor) void {
        if (self.vtable.set_verified_keys) |set| set(self.ptr);
    }

    /// Use lengths without loading external values when the backend can
    /// supply them. Other backends keep returning ordinary entries.
    pub fn setLengthOnly(self: *Cursor) void {
        if (self.vtable.set_length_only) |set| set(self.ptr);
    }

    pub fn valueLen(self: *Cursor, entry: Entry) usize {
        return if (self.vtable.last_value_len) |len| len(self.ptr) else entry.value.len;
    }

    /// Count borrowed keys on this snapshot without retaining or copying values.
    pub fn countPrefix(self: *Cursor, prefix: []const u8) !u64 {
        self.setKeysOnly();
        var row = try self.seekAtOrAfter(prefix);
        var count: u64 = 0;
        while (row) |entry| : (row = try self.next()) {
            if (!std.mem.startsWith(u8, entry.key, prefix)) break;
            count += 1;
        }
        return count;
    }

    pub fn start(self: *Cursor, options: backend_types.CursorOptions) !?Entry {
        return switch (options.start) {
            .first => switch (options.order) {
                .forward => try self.first(),
                .reverse => try self.last(),
            },
            .at_or_after => |key| try self.seekAtOrAfter(key),
            .at_or_before => |key| try self.seekAtOrBefore(key),
        };
    }
};

/// Values remain valid until reset or close, independently of other scopes.
/// Read transactions share one immutable snapshot. Native Lite write scopes
/// copy the current pending overlay; cursor fallbacks use their cursor view.
pub const RangeRequest = @import("value_ranges.zig").Request;
pub const ValueRange = @import("value_ranges.zig").Range;
pub const ReadScope = struct {
    allocator: Allocator,
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,
    const VTable = struct {
        get_ranges_many: ?*const fn (*anyopaque, []const RangeRequest) anyerror!void = null,
        get_ranges: ?*const fn (*anyopaque, []const u8, []const ValueRange, [][]const u8) anyerror!void = null,
        probe_prefix: ?*const fn (*anyopaque, []const u8, usize) anyerror![]const u8 = null,
        get_range: ?*const fn (*anyopaque, []const u8, u64, usize) anyerror![]const u8 = null,
        get: *const fn (*anyopaque, []const u8) anyerror![]const u8,
        get_many_sorted: ?*const fn (*anyopaque, []const []const u8, []?[]const u8) anyerror!void = null,
        close: *const fn (Allocator, *anyopaque) void,
        reset: ?*const fn (*anyopaque) anyerror!void = null,
        begin_score_batch: ?*const fn (*anyopaque) anyerror!void = null,
        reset_score_batch: ?*const fn (*anyopaque) anyerror!void = null,
        get_many_sorted_into: ?*const fn (*anyopaque, []const []const u8, []const []u8, []?[]const u8) anyerror!void = null,
        visit_many_sorted_scores: ?*const fn (*anyopaque, []const []const u8, backend_types.ScoreSink) anyerror!void = null,
        read_sorted_score_column: ?*const fn (*anyopaque, []const u8, []const []const u8, []f64) anyerror!usize = null,
        working_allocator: ?*const fn (*anyopaque) Allocator = null,
        prepared_score_plan: ?*const fn (*anyopaque) ?*@import("prepared_score_plan.zig").PreparedScorePlan = null,
        prepared_score_allocator: ?*const fn (*anyopaque) Allocator = null,
        visit_prepared_request: ?*const fn (*anyopaque, *const @import("prepared_score_request.zig").PreparedScoreRequest, backend_types.CompleteScoreSink) anyerror!void = null,
        visit_prepared_scores: ?*const fn (*anyopaque, *@import("prepared_score_plan.zig").PreparedScorePlan, backend_types.CompleteScoreSink) anyerror!void = null,
        get_many_sorted_scores: ?*const fn (*anyopaque, []const []const u8, []?f64) anyerror!void = null,
        get_into: ?*const fn (*anyopaque, []const u8, []u8) anyerror![]const u8 = null,
    };
    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);
    /// Sorted document keys share one index traversal on capable backends.
    pub fn getRangesMany(self: *@This(), requests: []const RangeRequest) !void {
        if (requests.len > 64) return error.InvalidBatch;
        if (requests.len == 0) return;
        for (requests, 0..) |request, i| {
            if (request.ranges.len != request.output.len or request.ranges.len > @import("value_ranges.zig").maximum_ranges) return error.InvalidBatch;
            if (i != 0 and std.mem.order(u8, requests[i - 1].key, request.key) == .gt) return error.InvalidBatch;
        }
        if (self.vtable.get_ranges_many) |read| return BoundaryAbi.call("get_ranges_many", self.boundary_dispatch, read, .{ self.ptr, requests });
        for (requests) |request| try self.getRanges(request.key, request.ranges, request.output);
    }
    pub fn getRanges(self: *@This(), key: []const u8, ranges: []const ValueRange, output: [][]const u8) !void {
        if (ranges.len != output.len or ranges.len > @import("value_ranges.zig").maximum_ranges) return error.InvalidBatch;
        if (ranges.len == 0) return;
        if (self.vtable.get_ranges) |read| return BoundaryAbi.call("get_ranges", self.boundary_dispatch, read, .{ self.ptr, key, ranges, output });
        const bytes = try self.get(key);
        for (ranges, output) |range, *out| {
            if (range.offset > bytes.len or range.length > bytes.len - range.offset) return error.EndOfStream;
            out.* = bytes[@intCast(range.offset)..][0..range.length];
        }
    }
    pub fn supportsRange(self: *const @This()) bool {
        return self.vtable.get_range != null;
    }
    /// Read a bounded prefix without requiring a full-value compatibility read.
    pub fn probePrefix(self: *@This(), key: []const u8, length: usize) ![]const u8 {
        if (self.vtable.probe_prefix) |probe| return BoundaryAbi.call("probe_prefix", self.boundary_dispatch, probe, .{ self.ptr, key, length });
        return self.getRange(key, 0, length);
    }

    pub fn getRange(self: *@This(), key: []const u8, offset: u64, length: usize) ![]const u8 {
        const read_range = self.vtable.get_range orelse return error.Unsupported;
        return BoundaryAbi.call("get_range", self.boundary_dispatch, read_range, .{ self.ptr, key, offset, length });
    }
    pub fn supportsSortedScoreColumn(self: *const @This()) bool {
        return self.vtable.read_sorted_score_column != null;
    }
    /// A bounded, strictly increasing logical node span and one physical metric
    /// prefix. The backend encodes keys once and fills caller-owned finite/NaN
    /// scores directly; no per-score erased callback or prepared owner.
    pub fn readSortedScoreColumn(self: *@This(), prefix: []const u8, nodes: []const []const u8, values: []f64) !usize {
        const read = self.vtable.read_sorted_score_column orelse return error.Unsupported;
        return BoundaryAbi.call("read_sorted_score_column", self.boundary_dispatch, read, .{ self.ptr, prefix, nodes, values });
    }
    pub fn preparedScorePlan(self: *@This()) ?*@import("prepared_score_plan.zig").PreparedScorePlan {
        return if (self.vtable.prepared_score_plan) |get_plan| get_plan(self.ptr) else null;
    }
    pub fn preparedScoreAllocator(self: *@This()) Allocator {
        return self.vtable.prepared_score_allocator.?(self.ptr);
    }
    pub fn supportsPreparedRequest(self: *const @This()) bool {
        return self.vtable.visit_prepared_request != null;
    }
    pub fn visitPreparedRequest(self: *@This(), request: *const @import("prepared_score_request.zig").PreparedScoreRequest, sink: backend_types.CompleteScoreSink) !void {
        return BoundaryAbi.call("visit_prepared_request", self.boundary_dispatch, self.vtable.visit_prepared_request orelse return error.Unsupported, .{ self.ptr, request, sink });
    }
    pub fn supportsPreparedScores(self: *const @This()) bool {
        return self.vtable.visit_prepared_scores != null;
    }
    pub fn visitPreparedScores(self: *@This(), plan: *@import("prepared_score_plan.zig").PreparedScorePlan, sink: backend_types.CompleteScoreSink) !void {
        const visit = self.vtable.visit_prepared_scores orelse return error.Unsupported;
        return BoundaryAbi.call("visit_prepared_scores", self.boundary_dispatch, visit, .{ self.ptr, plan, sink });
    }
    pub fn get(self: *@This(), key: []const u8) ![]const u8 {
        return BoundaryAbi.call("get", self.boundary_dispatch, self.vtable.get, .{ self.ptr, key });
    }
    /// The returned slice belongs to out, independently of scope reset.
    pub fn getInto(self: *@This(), key: []const u8, out: []u8) ![]const u8 {
        if (self.vtable.get_into) |get_into| return BoundaryAbi.call("get_into", self.boundary_dispatch, get_into, .{ self.ptr, key, out });
        const value = try self.get(key);
        if (value.len > out.len) return error.BufferTooSmall;
        @memcpy(out[0..value.len], value);
        return out[0..value.len];
    }

    /// Results share the scope lifetime, not the parent snapshot's lifetime.
    pub fn getManySorted(self: *@This(), keys: []const []const u8, values: []?[]const u8) !void {
        if (keys.len != values.len) return error.InvalidBatch;
        @memset(values, null);
        errdefer @memset(values, null);
        for (keys, 0..) |key, i| {
            if (i > 0 and std.mem.order(u8, keys[i - 1], key) == .gt) return error.InvalidBatch;
        }
        if (self.vtable.get_many_sorted) |get_many| return BoundaryAbi.call("get_many_sorted", self.boundary_dispatch, get_many, .{ self.ptr, keys, values });
        for (keys, values) |key, *value| value.* = self.get(key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
    }
    /// True only when the backend implements direct batch delivery.
    pub fn supportsDirectBatchInto(self: *const @This()) bool {
        return self.vtable.get_many_sorted_into != null;
    }

    pub fn workingAllocator(self: *@This()) Allocator {
        return if (self.vtable.working_allocator) |working| working(self.ptr) else self.allocator;
    }
    pub fn supportsScoreVisitor(self: *const @This()) bool {
        return self.vtable.visit_many_sorted_scores != null;
    }
    pub fn visitManySortedScores(self: *@This(), keys: []const []const u8, sink: backend_types.ScoreSink) !void {
        const visit = self.vtable.visit_many_sorted_scores orelse return error.Unsupported;
        return BoundaryAbi.call("visit_many_sorted_scores", self.boundary_dispatch, visit, .{ self.ptr, keys, sink });
    }
    pub fn supportsDirectScores(self: *const @This()) bool {
        return self.vtable.get_many_sorted_scores != null;
    }
    pub fn getManySortedScores(self: *@This(), keys: []const []const u8, scores: []?f64) !void {
        if (keys.len != scores.len) return error.InvalidBatch;
        @memset(scores, null);
        errdefer @memset(scores, null);
        const read = self.vtable.get_many_sorted_scores orelse return error.Unsupported;
        return BoundaryAbi.call("get_many_sorted_scores", self.boundary_dispatch, read, .{ self.ptr, keys, scores });
    }

    /// Slices belong to caller buffers, independently of reset or close.
    /// Output buffers must not overlap each other or the input keys.
    /// Contents may be partially written on errors; result slots are cleared.
    pub fn getManySortedInto(self: *@This(), keys: []const []const u8, buffers: []const []u8, values: []?[]const u8) !void {
        if (keys.len != values.len or keys.len != buffers.len) return error.InvalidBatch;
        @memset(values, null);
        errdefer @memset(values, null);
        for (keys, 0..) |key, i| {
            if (i > 0 and std.mem.order(u8, keys[i - 1], key) == .gt) return error.InvalidBatch;
        }
        if (self.vtable.get_many_sorted_into) |read| return BoundaryAbi.call("get_many_sorted_into", self.boundary_dispatch, read, .{ self.ptr, keys, buffers, values });
        // Preserve a backend's batched lookup when it lacks direct delivery.
        try self.getManySorted(keys, values);
        for (buffers, values) |buffer, *value| if (value.*) |bytes| {
            if (bytes.len > buffer.len) return error.BufferTooSmall;
            @memcpy(buffer[0..bytes.len], bytes);
            value.* = buffer[0..bytes.len];
        };
    }

    /// Invalidates scope values and releases pins; keeps bounded reusable scratch.
    pub fn reset(self: *@This()) !void {
        const reset_scope = self.vtable.reset orelse return error.ReadScopeResetUnsupported;
        try BoundaryAbi.call("reset", self.boundary_dispatch, reset_scope, .{self.ptr});
    }

    /// Opt into working-arena reuse only for bounded, transient score batches.
    pub fn beginScoreBatch(self: *@This()) !void {
        const begin_batch = self.vtable.begin_score_batch orelse return error.Unsupported;
        try BoundaryAbi.call("begin_score_batch", self.boundary_dispatch, begin_batch, .{self.ptr});
    }

    /// Invalidates result and prepared-plan borrows, retaining bounded scratch.
    /// Unsupported scopes must be closed between batches instead.
    pub fn resetScoreBatch(self: *@This()) !void {
        const reset_batch = self.vtable.reset_score_batch orelse return error.Unsupported;
        try BoundaryAbi.call("reset_score_batch", self.boundary_dispatch, reset_batch, .{self.ptr});
    }

    pub fn close(self: *@This()) void {
        self.vtable.close(self.allocator, self.ptr);
        self.* = undefined;
    }
};

pub fn readScopeFrom(alloc: Allocator, handle: anytype) !ReadScope {
    return readScopeFromWithParent(alloc, handle, null);
}

fn readScopeFromWithParent(alloc: Allocator, handle: anytype, parent: ?ParentRelease) !ReadScope {
    const pooled_metadata = @hasDecl(@TypeOf(handle), "metadataAllocator");
    const Receipt = @import("resource_manager.zig").BudgetedAllocator.BorrowedScratch;
    const State = struct {
        handle: @TypeOf(handle),
        parent: ?ParentRelease,
        admission: if (pooled_metadata) ?Receipt else void,
        fn getRangesMany(ptr: *anyopaque, requests: []const RangeRequest) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.getRangesMany(requests);
        }
        fn getRanges(ptr: *anyopaque, key: []const u8, ranges: []const ValueRange, output: [][]const u8) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.getRanges(key, ranges, output);
        }
        fn probePrefix(ptr: *anyopaque, key: []const u8, length: usize) anyerror![]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.probePrefix(key, length);
        }

        fn getRange(ptr: *anyopaque, key: []const u8, offset: u64, length: usize) anyerror![]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.getRange(key, offset, length);
        }
        fn get(ptr: *anyopaque, key: []const u8) anyerror![]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.get(key);
        }
        pub fn getManySorted(ptr: *anyopaque, keys: []const []const u8, values: []?[]const u8) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.getManySorted(keys, values);
        }
        fn getManySortedInto(ptr: *anyopaque, keys: []const []const u8, buffers: []const []u8, values: []?[]const u8) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.getManySortedInto(keys, buffers, values);
        }
        fn visitManySortedScores(ptr: *anyopaque, keys: []const []const u8, sink: backend_types.ScoreSink) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.visitManySortedScores(keys, sink);
        }
        fn visitPreparedRequest(ptr: *anyopaque, request: *const @import("prepared_score_request.zig").PreparedScoreRequest, sink: backend_types.CompleteScoreSink) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.visitPreparedRequest(request, sink);
        }
        fn visitPreparedScores(ptr: *anyopaque, plan: *@import("prepared_score_plan.zig").PreparedScorePlan, sink: backend_types.CompleteScoreSink) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.visitPreparedScores(plan, sink);
        }
        fn preparedScorePlan(ptr: *anyopaque) ?*@import("prepared_score_plan.zig").PreparedScorePlan {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.preparedScorePlan();
        }
        fn preparedScoreAllocator(ptr: *anyopaque) Allocator {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.preparedScoreAllocator();
        }
        fn workingAllocator(ptr: *anyopaque) Allocator {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.workingAllocator();
        }
        fn getManySortedScores(ptr: *anyopaque, keys: []const []const u8, scores: []?f64) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.getManySortedScores(keys, scores);
        }
        fn getInto(ptr: *anyopaque, key: []const u8, out: []u8) anyerror![]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.getInto(key, out);
        }

        fn reset(ptr: *anyopaque) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.reset();
        }

        fn readSortedScoreColumn(ptr: *anyopaque, prefix: []const u8, nodes: []const []const u8, values: []f64) anyerror!usize {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.readSortedScoreColumn(prefix, nodes, values);
        }
        fn beginScoreBatch(ptr: *anyopaque) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.beginScoreBatch();
        }
        fn resetScoreBatch(ptr: *anyopaque) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.handle.resetScoreBatch();
        }

        fn close(a: Allocator, ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const parent_owner = self.parent;
            var admission = self.admission;
            self.handle.close();
            // Destroy store-owned wrapper before dropping its last snapshot pin.
            a.destroy(self);
            if (pooled_metadata) {
                if (admission) |*receipt| receipt.release();
            }
            if (parent_owner) |owner| owner.release(owner.ptr);
        }
    };
    const a = if (@hasDecl(@TypeOf(handle), "metadataAllocator")) handle.metadataAllocator(alloc) else alloc;
    var admission: @FieldType(State, "admission") = if (pooled_metadata) null else {};
    if (pooled_metadata and (a.ptr != alloc.ptr or a.vtable != alloc.vtable)) {
        if (@import("resource_manager.zig").BudgetedAllocator.fromAllocator(alloc)) |budget| {
            const resident = if (@hasDecl(@TypeOf(handle), "metadataResidentManager")) handle.metadataResidentManager() else null;
            admission = try budget.borrowResidentScratch(@sizeOf(State), resident);
        }
    }
    errdefer if (pooled_metadata) {
        if (admission) |*receipt| receipt.release();
    };
    const state = try a.create(State);
    state.* = .{ .handle = handle, .parent = parent, .admission = admission };
    return .{ .allocator = a, .ptr = state, .vtable = &.{ .get_ranges_many = if (@hasDecl(@TypeOf(handle), "getRangesMany")) State.getRangesMany else null, .get_ranges = if (@hasDecl(@TypeOf(handle), "getRanges")) State.getRanges else null, .get_range = if (@hasDecl(@TypeOf(handle), "getRange")) State.getRange else null, .probe_prefix = if (@hasDecl(@TypeOf(handle), "probePrefix")) State.probePrefix else null, .get = State.get, .get_many_sorted = if (@hasDecl(@TypeOf(handle), "getManySorted")) State.getManySorted else null, .close = State.close, .reset = if (@hasDecl(@TypeOf(handle), "reset")) State.reset else null, .begin_score_batch = if (@hasDecl(@TypeOf(handle), "beginScoreBatch")) State.beginScoreBatch else null, .reset_score_batch = if (@hasDecl(@TypeOf(handle), "resetScoreBatch")) State.resetScoreBatch else null, .get_many_sorted_into = if (@hasDecl(@TypeOf(handle), "getManySortedInto")) State.getManySortedInto else null, .visit_many_sorted_scores = if (@hasDecl(@TypeOf(handle), "visitManySortedScores")) State.visitManySortedScores else null, .read_sorted_score_column = if (@hasDecl(@TypeOf(handle), "readSortedScoreColumn")) State.readSortedScoreColumn else null, .working_allocator = if (@hasDecl(@TypeOf(handle), "workingAllocator")) State.workingAllocator else null, .prepared_score_plan = if (@hasDecl(@TypeOf(handle), "preparedScorePlan")) State.preparedScorePlan else null, .prepared_score_allocator = if (@hasDecl(@TypeOf(handle), "preparedScoreAllocator")) State.preparedScoreAllocator else null, .visit_prepared_request = if (@hasDecl(@TypeOf(handle), "visitPreparedRequest")) State.visitPreparedRequest else null, .visit_prepared_scores = if (@hasDecl(@TypeOf(handle), "visitPreparedScores")) State.visitPreparedScores else null, .get_many_sorted_scores = if (@hasDecl(@TypeOf(handle), "getManySortedScores")) State.getManySortedScores else null, .get_into = if (@hasDecl(@TypeOf(handle), "getInto")) State.getInto else null } };
}

/// Portable fallback: cursor-owned storage pins are bounded; returned copies
/// belong to this scope, never to the long-lived transaction.
pub fn cursorReadScope(alloc: Allocator, cursor: Cursor) !ReadScope {
    const Scope = struct {
        cursor: Cursor,
        scratch: @import("../segment_source.zig").Scratch,
        pub fn get(self: *@This(), key: []const u8) ![]const u8 {
            const entry = (try self.cursor.seekAtOrAfter(key)) orelse return error.NotFound;
            if (!std.mem.eql(u8, entry.key, key)) return error.NotFound;
            return self.scratch.allocator().dupe(u8, entry.value);
        }
        pub fn reset(self: *@This()) void {
            self.scratch.reset();
        }

        pub fn close(self: *@This()) void {
            self.cursor.close();
            self.scratch.deinit();
        }
    };
    return readScopeFrom(alloc, Scope{ .cursor = cursor, .scratch = @import("../segment_source.zig").Scratch.init(alloc, 256 * 1024) });
}

var next_read_transaction_identity = platform.atomic.Value(u64).init(1);
fn newReadTransactionIdentity() u64 {
    const id = next_read_transaction_identity.fetchAdd(1, .monotonic);
    if (id == 0 or id == std.math.maxInt(u64)) @panic("read transaction identity exhausted");
    return id;
}

pub const ReadTxn = struct {
    allocator: Allocator,
    ptr: *anyopaque,
    identity: u64 = 0,
    vtable: *const VTable,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,

    pub const VTable = struct {
        snapshot_cache_key: ?*const fn (*anyopaque, []u8) ?[]const u8 = null,
        decoded_results_namespace: ?*const fn (*anyopaque) ?[]const u8 = null,
        can_reuse_decoded_results: ?*const fn (*anyopaque) bool = null,
        abort: *const fn (Allocator, *anyopaque) void,
        get: *const fn (*anyopaque, []const u8) anyerror![]const u8,
        get_many_sorted: ?*const fn (*anyopaque, []const []const u8, []?[]const u8) anyerror!void = null,
        open_cursor: *const fn (Allocator, *anyopaque) anyerror!Cursor,
        bind_snapshot: ?*const fn (*anyopaque, SnapshotRetention) anyerror!void = null,
        fork_read: ?*const fn (Allocator, *anyopaque) anyerror!ReadTxn = null,
        open_read_scope: ?*const fn (Allocator, *anyopaque) anyerror!ReadScope = null,
        snapshot_prefix_cache_key: ?*const fn (*anyopaque, []const u8, []u8) ?[]const u8 = null,
        read_prefix_page: ?*const fn (*anyopaque, Allocator, []const u8, ?[]const u8, usize) anyerror![]Entry = null,
        count_prefix: ?*const fn (*anyopaque, []const u8) anyerror!u64 = null,
    };
    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);

    /// Consume one dependency before publishing an independent read.
    /// Forks inherit it from the root and cannot install another one.
    pub fn bindSnapshot(self: *ReadTxn, dependency: SnapshotRetention) !void {
        var owned = dependency;
        if (owned.readers == null) return;
        errdefer owned.deinit();
        const bind = self.vtable.bind_snapshot orelse return error.ReadSnapshotForkUnsupported;
        try BoundaryAbi.call("bind_snapshot", self.boundary_dispatch, bind, .{ self.ptr, owned });
    }

    /// A process-local key for exactly this pinned data and namespace.
    /// Equal keys permit reusing decoded inline values across read handles.
    /// No key is safer than a partial one, even for an optional cache.
    pub fn snapshotCacheKey(self: *const ReadTxn, dst: []u8) ?[]const u8 {
        const key = self.vtable.snapshot_cache_key orelse return null;
        return BoundaryAbi.call("snapshot_cache_key", self.boundary_dispatch, key, .{ self.ptr, dst }) catch null;
    }

    /// Proof scoped to keys beginning with prefix in this read transaction.
    pub fn snapshotPrefixCacheKey(self: *const ReadTxn, prefix: []const u8, dst: []u8) ?[]const u8 {
        const key = self.vtable.snapshot_prefix_cache_key orelse return null;
        return BoundaryAbi.call("snapshot_prefix_cache_key", self.boundary_dispatch, key, .{ self.ptr, prefix, dst }) catch null;
    }

    /// True only for immutable pinned views that permit cached delivery now.
    /// Mutable overlays, validation bypass and unsupported backends return false.
    pub fn canReuseDecodedResults(self: *const ReadTxn) bool {
        return if (self.vtable.can_reuse_decoded_results) |check| check(self.ptr) else false;
    }

    pub fn decodedResultsNamespace(self: *const ReadTxn) ?[]const u8 {
        if (!self.canReuseDecodedResults()) return null;
        return if (self.vtable.decoded_results_namespace) |get_namespace| get_namespace(self.ptr) else null;
    }

    /// Up to 64 rows, after an exclusive continuation, from this snapshot.
    /// Keys and bounded value prefixes are allocated by the caller.
    pub fn readPrefixPage(self: *ReadTxn, alloc: Allocator, prefix: []const u8, after: ?[]const u8, value_prefix_len: usize) ![]Entry {
        const read = self.vtable.read_prefix_page orelse return error.Unsupported;
        return BoundaryAbi.call("read_prefix_page", self.boundary_dispatch, read, .{ self.ptr, alloc, prefix, after, value_prefix_len });
    }

    pub fn countPrefix(self: *ReadTxn, prefix: []const u8) !u64 {
        if (self.vtable.count_prefix) |count| return BoundaryAbi.call("count_prefix", self.boundary_dispatch, count, .{ self.ptr, prefix });
        var cursor = try self.openCursor();
        defer cursor.close();
        return cursor.countPrefix(prefix);
    }

    pub fn abort(self: *ReadTxn) void {
        self.vtable.abort(self.allocator, self.ptr);
        self.* = undefined;
    }

    pub fn get(self: *ReadTxn, key: []const u8) ![]const u8 {
        return try BoundaryAbi.call("get", self.boundary_dispatch, self.vtable.get, .{ self.ptr, key });
    }

    pub fn getManySorted(self: *ReadTxn, keys: []const []const u8, values: []?[]const u8) !void {
        if (keys.len != values.len) return error.InvalidBatch;
        @memset(values, null);
        if (self.vtable.get_many_sorted) |get_many_sorted| {
            return try BoundaryAbi.call("get_many_sorted", self.boundary_dispatch, get_many_sorted, .{ self.ptr, keys, values });
        }
        for (keys, 0..) |key, i| {
            values[i] = self.get(key) catch |err| blk: {
                if (err == error.NotFound) break :blk null;
                return err;
            };
        }
    }

    pub fn openCursor(self: *ReadTxn) !Cursor {
        return try BoundaryAbi.call("open_cursor", self.boundary_dispatch, self.vtable.open_cursor, .{ self.allocator, self.ptr });
    }

    /// Owns the same immutable snapshot, with independent read/cursor scratch.
    /// The original handle may be aborted before this handle or its cursors.
    pub fn forkRead(self: *ReadTxn) !ReadTxn {
        const fork = self.vtable.fork_read orelse return error.ReadSnapshotForkUnsupported;
        return BoundaryAbi.call("fork_read", self.boundary_dispatch, fork, .{ self.allocator, self.ptr });
    }

    pub fn forkBorrowedRead(self: *ReadTxn) !ReadTxn {
        return self.forkRead();
    }

    pub fn openReadScope(self: *ReadTxn, alloc: Allocator) !ReadScope {
        if (self.vtable.open_read_scope) |open| return BoundaryAbi.call("open_read_scope", self.boundary_dispatch, open, .{ alloc, self.ptr });
        var cursor = try self.openCursor();
        errdefer cursor.close();
        return cursorReadScope(alloc, cursor);
    }
};

pub const ProbeTxn = struct {
    allocator: Allocator,
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,

    pub const VTable = struct {
        /// One get_many_sorted call observes a single committed view. Separate
        /// calls need not share a snapshot; generic per-key fallbacks cannot
        /// claim this capability.
        get_many_sorted_is_atomic: bool = false,
        abort: *const fn (Allocator, *anyopaque) void,
        get: *const fn (*anyopaque, []const u8) anyerror![]const u8,
        contains: ?*const fn (*anyopaque, []const u8) anyerror!bool = null,
        get_leased: ?*const fn (*anyopaque, []const u8) anyerror![]const u8 = null,
        get_many_sorted: ?*const fn (*anyopaque, []const []const u8, []?[]const u8) anyerror!void = null,
        get_many_sorted_with_block_cache_admission: ?*const fn (*anyopaque, []const []const u8, []?[]const u8, backend_types.Namespace.BlockCacheAdmission) anyerror!void = null,
        release_results: ?*const fn (*anyopaque) void = null,
    };
    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);

    pub fn abort(self: *ProbeTxn) void {
        self.vtable.abort(self.allocator, self.ptr);
        self.* = undefined;
    }

    /// Invalidate prior read results and release their resources, while
    /// retaining the probe's view and reusable scratch. Returns false when
    /// the backend requires closing the probe to release its results.
    pub fn releaseResults(self: *ProbeTxn) !bool {
        const release = self.vtable.release_results orelse return false;
        try BoundaryAbi.call("release_results", self.boundary_dispatch, release, .{self.ptr});
        return true;
    }

    pub fn get(self: *ProbeTxn, key: []const u8) ![]const u8 {
        return try BoundaryAbi.call("get", self.boundary_dispatch, self.vtable.get, .{ self.ptr, key });
    }

    /// Exact presence in the probe's committed view, without retaining a value
    /// on backends that implement native presence reads.
    pub fn contains(self: *ProbeTxn, key: []const u8) !bool {
        if (self.vtable.contains) |check| return try BoundaryAbi.call("contains", self.boundary_dispatch, check, .{ self.ptr, key });
        _ = self.get(key) catch |err| switch (err) {
            error.NotFound => return false,
            else => return err,
        };
        return true;
    }

    /// May pin an immutable generation until abort. Prefer get for long-lived
    /// probes; use this for a short-lived point projection.
    pub fn getLeased(self: *ProbeTxn, key: []const u8) ![]const u8 {
        if (self.vtable.get_leased) |get_leased| return try BoundaryAbi.call("get_leased", self.boundary_dispatch, get_leased, .{ self.ptr, key });
        return try self.get(key);
    }

    pub fn getManySorted(self: *ProbeTxn, keys: []const []const u8, values: []?[]const u8) !void {
        if (keys.len != values.len) return error.InvalidBatch;
        @memset(values, null);
        if (self.vtable.get_many_sorted) |get_many_sorted| {
            return try BoundaryAbi.call("get_many_sorted", self.boundary_dispatch, get_many_sorted, .{ self.ptr, keys, values });
        }
        for (keys, 0..) |key, i| {
            values[i] = self.get(key) catch |err| blk: {
                if (err == error.NotFound) break :blk null;
                return err;
            };
        }
    }

    pub fn getManySortedWithBlockCacheAdmission(
        self: *ProbeTxn,
        keys: []const []const u8,
        values: []?[]const u8,
        admission: backend_types.Namespace.BlockCacheAdmission,
    ) !void {
        if (keys.len != values.len) return error.InvalidBatch;
        if (self.vtable.get_many_sorted_with_block_cache_admission) |get_many_sorted| {
            @memset(values, null);
            return try BoundaryAbi.call("get_many_sorted_with_block_cache_admission", self.boundary_dispatch, get_many_sorted, .{ self.ptr, keys, values, admission });
        }
        return try self.getManySorted(keys, values);
    }
};

pub const CurrentScanTxn = struct {
    allocator: Allocator,
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,

    pub const VTable = struct {
        abort: *const fn (Allocator, *anyopaque) void,
        open_cursor: *const fn (Allocator, *anyopaque) anyerror!Cursor,
    };
    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);

    pub fn abort(self: *CurrentScanTxn) void {
        self.vtable.abort(self.allocator, self.ptr);
        self.* = undefined;
    }

    pub fn openCursor(self: *CurrentScanTxn) !Cursor {
        return try BoundaryAbi.call("open_cursor", self.boundary_dispatch, self.vtable.open_cursor, .{ self.allocator, self.ptr });
    }
};

/// Immutable bytes independent of transaction lifetime. Release the owner
/// exactly once. A backend may decline a pin and leave copying to the caller.
pub const PinnedValue = struct {
    bytes: []const u8,
    owner: *anyopaque,
    release: *const fn (*anyopaque) void,
};

pub const NamespaceReadTxn = struct {
    allocator: Allocator,
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,

    pub const VTable = struct {
        abort: *const fn (Allocator, *anyopaque) void,
        get: *const fn (*anyopaque, backend_types.Namespace, []const u8) anyerror![]const u8,
        get_many_sorted: ?*const fn (*anyopaque, backend_types.Namespace, []const []const u8, []?[]const u8) anyerror!void = null,
        open_cursor: ?*const fn (Allocator, *anyopaque, backend_types.Namespace) anyerror!Cursor = null,
        pin_value: ?*const fn (*anyopaque, backend_types.Namespace, []const u8) anyerror!?PinnedValue = null,
    };
    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);

    pub fn pinValue(self: *NamespaceReadTxn, namespace: backend_types.Namespace, key: []const u8) !?PinnedValue {
        const pin = self.vtable.pin_value orelse return null;
        return try BoundaryAbi.call("pin_value", self.boundary_dispatch, pin, .{ self.ptr, namespace, key });
    }

    pub fn abort(self: *NamespaceReadTxn) void {
        self.vtable.abort(self.allocator, self.ptr);
        self.* = undefined;
    }

    pub fn get(self: *NamespaceReadTxn, namespace: backend_types.Namespace, key: []const u8) ![]const u8 {
        return try BoundaryAbi.call("get", self.boundary_dispatch, self.vtable.get, .{ self.ptr, namespace, key });
    }

    pub fn getManySorted(self: *NamespaceReadTxn, namespace: backend_types.Namespace, keys: []const []const u8, values: []?[]const u8) !void {
        if (keys.len != values.len) return error.InvalidBatch;
        @memset(values, null);
        if (self.vtable.get_many_sorted) |get_many_sorted| {
            return try BoundaryAbi.call("get_many_sorted", self.boundary_dispatch, get_many_sorted, .{ self.ptr, namespace, keys, values });
        }
        for (keys, 0..) |key, i| {
            values[i] = self.get(namespace, key) catch |err| blk: {
                if (err == error.NotFound) break :blk null;
                return err;
            };
        }
    }

    pub fn openCursor(self: *NamespaceReadTxn, namespace: backend_types.Namespace) !Cursor {
        const open_cursor = self.vtable.open_cursor orelse return error.Unsupported;
        return try BoundaryAbi.call("open_cursor", self.boundary_dispatch, open_cursor, .{ self.allocator, self.ptr, namespace });
    }
};

/// Generic read/modify/write operations acquire both gates in fixed
/// order. The projection gate is first so a queued generic writer cannot
/// block ordered metadata while a background projection is computing.
const WriterLease = struct {
    projection: ?*std.atomic.Mutex = null,
    primary: ?*std.atomic.Mutex = null,
    start: u64 = 0,
    caller: usize = 0,

    const trace = @import("db/write_stall_trace.zig");

    fn acquire(store: *const Store, options: backend_types.BatchOptions, caller: usize) !WriterLease {
        const gate = store.write_gate orelse return .{};
        const separate = store.projection_gate != null and store.write_serialization == .gate and
            store.write_serialization.gate == gate;
        var held = WriterLease{
            .projection = if (separate and options.write_domain != .primary) store.projection_gate else null,
            .primary = if (separate and options.write_domain == .projection) null else gate,
        };
        if (held.projection) |mutex| try lock(store, mutex, options.try_write_gate);
        errdefer if (held.projection) |mutex| mutex.unlock();
        if (held.primary) |mutex| try lock(store, mutex, options.try_write_gate);
        if (trace.enabled()) {
            held.start = platform.time.monotonicNs();
            held.caller = caller;
        }
        return held;
    }

    fn lock(store: *const Store, mutex: *std.atomic.Mutex, nonblocking: bool) !void {
        if (!nonblocking) return store.lockWriteGate(mutex);
        if (!mutex.tryLock()) {
            trace.deferred("serialized_write_gate", @intFromPtr(mutex), 0);
            return error.WriterLocked;
        }
    }

    fn release(self: WriterLease, gate: ?*std.atomic.Mutex, comptime action: []const u8) void {
        const mutex = gate orelse self.projection orelse return;
        const end = if (self.start != 0) platform.time.monotonicNs() else 0;
        if (gate) |primary| primary.unlock();
        if (self.projection) |projection| projection.unlock();
        if (end -| self.start >= 100 * std.time.ns_per_ms) {
            std.log.info("antfly_stall_gate lock={d} action={s} caller=0x{x} start_ns={d} end_ns={d}", .{
                @intFromPtr(mutex), action, self.caller, self.start, end,
            });
        }
    }
};

pub const WriteTxn = struct {
    allocator: Allocator,
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,
    write_gate: ?*std.atomic.Mutex = null,
    writer_lease: WriterLease = .{},

    pub const VTable = struct {
        abort: *const fn (Allocator, *anyopaque) void,
        commit: *const fn (Allocator, *anyopaque) anyerror!void,
        get: *const fn (*anyopaque, []const u8) anyerror![]const u8,
        has_prefix: ?*const fn (*anyopaque, []const u8) anyerror!bool = null,
        get_many_sorted: ?*const fn (*anyopaque, []const []const u8, []?[]const u8) anyerror!void = null,
        put: *const fn (*anyopaque, []const u8, []const u8) anyerror!void,
        delete: *const fn (*anyopaque, []const u8) anyerror!void,
        open_cursor: *const fn (Allocator, *anyopaque) anyerror!Cursor,
        open_read_scope: ?*const fn (Allocator, *anyopaque) anyerror!ReadScope = null,
        contains: ?*const fn (*anyopaque, []const u8) anyerror!bool = null,
        put_index_catalog: ?*const fn (*anyopaque, scope: []const u8, mutations: []const @import("native_catalog_backend.zig").Mutation) anyerror!void = null,
        get_index_catalog: ?*const fn (*anyopaque, allocator: Allocator, scope: []const u8, namespace: ?[]const u8, key: []const u8) anyerror!?[]u8 = null,
        delete_index_catalog_scope: ?*const fn (*anyopaque, []const u8) anyerror!void = null,
        count_prefix: ?*const fn (*anyopaque, []const u8) anyerror!u64 = null,
    };
    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);

    /// Stages index-catalog mutations to commit in this transaction's own
    /// native commit, as `Batch.putIndexCatalogBatch` does. `error.Unsupported`
    /// on every backend but Lite.
    pub fn deleteIndexCatalogScope(self: *WriteTxn, scope: []const u8) !void {
        const delete_scope = self.vtable.delete_index_catalog_scope orelse return error.Unsupported;
        try BoundaryAbi.call("delete_index_catalog_scope", self.boundary_dispatch, delete_scope, .{ self.ptr, scope });
    }

    pub fn putIndexCatalogBatch(self: *WriteTxn, scope: []const u8, mutations: []const @import("native_catalog_backend.zig").Mutation) !void {
        const put_index_catalog = self.vtable.put_index_catalog orelse return error.Unsupported;
        try BoundaryAbi.call("put_index_catalog", self.boundary_dispatch, put_index_catalog, .{ self.ptr, scope, mutations });
    }

    /// One index-catalog record at this transaction's tip (its own staged
    /// `putIndexCatalogBatch` mutations over the committed root), owned by
    /// `allocator`. `error.Unsupported` on every backend but Lite.
    pub fn getIndexCatalogAlloc(self: *@This(), allocator: Allocator, scope: []const u8, namespace: ?[]const u8, key: []const u8) !?[]u8 {
        const get_index_catalog = self.vtable.get_index_catalog orelse return error.Unsupported;
        return try BoundaryAbi.call("get_index_catalog", self.boundary_dispatch, get_index_catalog, .{ self.ptr, allocator, scope, namespace, key });
    }

    pub fn countPrefix(self: *WriteTxn, prefix: []const u8) !u64 {
        if (self.vtable.count_prefix) |count| return BoundaryAbi.call("count_prefix", self.boundary_dispatch, count, .{ self.ptr, prefix });
        var cursor = try self.openCursor();
        defer cursor.close();
        return cursor.countPrefix(prefix);
    }

    pub fn abort(self: *WriteTxn) void {
        const gate = self.write_gate;
        self.vtable.abort(self.allocator, self.ptr);
        self.writer_lease.release(gate, "txn_abort");
        self.* = undefined;
    }

    pub fn commit(self: *WriteTxn) !void {
        try BoundaryAbi.call("commit", self.boundary_dispatch, self.vtable.commit, .{ self.allocator, self.ptr });
        self.writer_lease.release(self.write_gate, "txn_commit");
        self.* = undefined;
    }

    /// Temporary reads own a separate lifetime. Close before commit; the
    /// adapter prevents publication while native scopes retain the parent.
    pub fn openReadScope(self: *WriteTxn, allocator: Allocator) !ReadScope {
        if (self.vtable.open_read_scope) |open_scope| {
            return try BoundaryAbi.call("open_read_scope", self.boundary_dispatch, open_scope, .{ allocator, self.ptr });
        }
        var cursor = try self.openCursor();
        errdefer cursor.close();
        return cursorReadScope(allocator, cursor);
    }

    pub fn get(self: *WriteTxn, key: []const u8) ![]const u8 {
        return try BoundaryAbi.call("get", self.boundary_dispatch, self.vtable.get, .{ self.ptr, key });
    }

    pub fn contains(self: *WriteTxn, key: []const u8) !bool {
        if (self.vtable.contains) |check| return BoundaryAbi.call("contains", self.boundary_dispatch, check, .{ self.ptr, key });
        _ = self.get(key) catch |err| return if (err == error.NotFound) false else err;
        return true;
    }

    pub fn getManySorted(self: *WriteTxn, keys: []const []const u8, values: []?[]const u8) !void {
        if (keys.len != values.len) return error.InvalidBatch;
        @memset(values, null);
        if (self.vtable.get_many_sorted) |get_many_sorted| {
            return try BoundaryAbi.call("get_many_sorted", self.boundary_dispatch, get_many_sorted, .{ self.ptr, keys, values });
        }
        for (keys, 0..) |key, i| {
            values[i] = self.get(key) catch |err| blk: {
                if (err == error.NotFound) break :blk null;
                return err;
            };
        }
    }

    pub fn put(self: *WriteTxn, key: []const u8, value: []const u8) !void {
        try BoundaryAbi.call("put", self.boundary_dispatch, self.vtable.put, .{ self.ptr, key, value });
    }

    pub fn delete(self: *WriteTxn, key: []const u8) !void {
        try BoundaryAbi.call("delete", self.boundary_dispatch, self.vtable.delete, .{ self.ptr, key });
    }

    /// Test the current transactional key view without hydrating values.
    /// Backends without native support retain ordinary cursor semantics.
    pub fn hasPrefix(self: *WriteTxn, prefix: []const u8) !bool {
        if (self.vtable.has_prefix) |has_prefix| {
            return try BoundaryAbi.call("has_prefix", self.boundary_dispatch, has_prefix, .{ self.ptr, prefix });
        }
        var cursor = try self.openCursor();
        defer cursor.close();
        const row = (try cursor.seekAtOrAfter(prefix)) orelse return false;
        return std.mem.startsWith(u8, row.key, prefix);
    }

    pub fn openCursor(self: *WriteTxn) !Cursor {
        return try BoundaryAbi.call("open_cursor", self.boundary_dispatch, self.vtable.open_cursor, .{ self.allocator, self.ptr });
    }
};

pub const NamespaceWriteTxn = struct {
    allocator: Allocator,
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,

    pub const VTable = struct {
        abort: *const fn (Allocator, *anyopaque) void,
        commit: *const fn (Allocator, *anyopaque) anyerror!void,
        get: *const fn (*anyopaque, backend_types.Namespace, []const u8) anyerror![]const u8,
        get_many_sorted: ?*const fn (*anyopaque, backend_types.Namespace, []const []const u8, []?[]const u8) anyerror!void = null,
        put: *const fn (*anyopaque, backend_types.Namespace, []const u8, []const u8) anyerror!void,
        append_put: ?*const fn (*anyopaque, backend_types.Namespace, []const u8, []const u8) anyerror!void = null,
        delete: *const fn (*anyopaque, backend_types.Namespace, []const u8) anyerror!void,
        open_cursor: ?*const fn (Allocator, *anyopaque, backend_types.Namespace) anyerror!Cursor = null,
        /// Optional: marks the pending commit as a background/ride-along
        /// publication that must not force its own durable sync (it becomes
        /// durable whenever the next real durable boundary runs). Absent for
        /// backends with no such distinction (every commit is durable).
        /// See `NamespaceWriteTxn.setDurableHint`.
        set_durable: ?*const fn (*anyopaque, bool) void = null,
        /// Optional: this transaction's staged mutations harvested before
        /// any commit (lite-single-commit-write-path.md §3.3a's "stage,
        /// then install" mode), to fold into an externally-owned commit.
        /// Absent for every backend but one that can expose its own
        /// pending-mutation list (today, `.native_catalog`). See
        /// `NamespaceWriteTxn.pendingMutations`.
        pending_mutations: ?*const fn (Allocator, *anyopaque) anyerror![]const PendingMutation = null,
        try_adopt: ?*const fn (*anyopaque, backend_types.Namespace, []const u8, Allocator, *[]u8) anyerror!bool = null,
        pin_value: ?*const fn (*anyopaque, backend_types.Namespace, []const u8) anyerror!?PinnedValue = null,
    };
    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);

    /// False leaves the allocation untouched. On error the caller still
    /// owns the slot unless it was cleared by the backend.
    pub fn tryAdopt(self: *NamespaceWriteTxn, namespace: backend_types.Namespace, key: []const u8, owner: Allocator, bytes: *[]u8) !bool {
        const adopt = self.vtable.try_adopt orelse return false;
        return try BoundaryAbi.call("try_adopt", self.boundary_dispatch, adopt, .{ self.ptr, namespace, key, owner, bytes });
    }

    pub fn pinValue(self: *NamespaceWriteTxn, namespace: backend_types.Namespace, key: []const u8) !?PinnedValue {
        const pin = self.vtable.pin_value orelse return null;
        return try BoundaryAbi.call("pin_value", self.boundary_dispatch, pin, .{ self.ptr, namespace, key });
    }

    pub fn abort(self: *NamespaceWriteTxn) void {
        self.vtable.abort(self.allocator, self.ptr);
        self.* = undefined;
    }

    pub fn commit(self: *NamespaceWriteTxn) !void {
        try BoundaryAbi.call("commit", self.boundary_dispatch, self.vtable.commit, .{ self.allocator, self.ptr });
        self.* = undefined;
    }

    /// This transaction's staged mutations, to fold into an externally-
    /// owned commit instead of calling `commit` on this transaction (the
    /// caller must still `abort` it once it has harvested what it needs --
    /// this never talks to the backend's durable sink). `null` when the
    /// concrete backend has no such harvest mechanism. The returned slice
    /// of structs is freshly allocated (caller-owned), but the byte slices
    /// inside are still borrowed from this transaction's own storage and
    /// must be deep-copied before `abort`.
    pub fn pendingMutations(self: *NamespaceWriteTxn) !?[]const PendingMutation {
        const f = self.vtable.pending_mutations orelse return null;
        return try BoundaryAbi.call("pending_mutations", self.boundary_dispatch, f, .{ self.allocator, self.ptr });
    }

    /// Call before `commit()`. `durable = false` asks the backend to ride
    /// this commit along on the next durable boundary instead of forcing
    /// its own (safe only for background/maintenance work the caller can
    /// afford to redo after a crash, never for a publication a caller is
    /// waiting on). A no-op for backends that do not implement it, which
    /// always commit durably regardless.
    pub fn setDurableHint(self: *NamespaceWriteTxn, durable: bool) void {
        if (self.vtable.set_durable) |f| f(self.ptr, durable);
    }

    pub fn get(self: *NamespaceWriteTxn, namespace: backend_types.Namespace, key: []const u8) ![]const u8 {
        return try BoundaryAbi.call("get", self.boundary_dispatch, self.vtable.get, .{ self.ptr, namespace, key });
    }

    pub fn getManySorted(self: *NamespaceWriteTxn, namespace: backend_types.Namespace, keys: []const []const u8, values: []?[]const u8) !void {
        if (keys.len != values.len) return error.InvalidBatch;
        if (self.vtable.get_many_sorted) |get_many_sorted| return try BoundaryAbi.call("get_many_sorted", self.boundary_dispatch, get_many_sorted, .{ self.ptr, namespace, keys, values });
        @memset(values, null);
        for (keys, values) |key, *value| {
            value.* = BoundaryAbi.call("get", self.boundary_dispatch, self.vtable.get, .{ self.ptr, namespace, key }) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
        }
    }

    pub fn put(self: *NamespaceWriteTxn, namespace: backend_types.Namespace, key: []const u8, value: []const u8) !void {
        try BoundaryAbi.call("put", self.boundary_dispatch, self.vtable.put, .{ self.ptr, namespace, key, value });
    }

    pub fn appendPut(self: *NamespaceWriteTxn, namespace: backend_types.Namespace, key: []const u8, value: []const u8) !void {
        const append_put = self.vtable.append_put orelse return error.Unsupported;
        try BoundaryAbi.call("append_put", self.boundary_dispatch, append_put, .{ self.ptr, namespace, key, value });
    }

    pub fn delete(self: *NamespaceWriteTxn, namespace: backend_types.Namespace, key: []const u8) !void {
        try BoundaryAbi.call("delete", self.boundary_dispatch, self.vtable.delete, .{ self.ptr, namespace, key });
    }

    pub fn openCursor(self: *NamespaceWriteTxn, namespace: backend_types.Namespace) !Cursor {
        const open_cursor = self.vtable.open_cursor orelse return error.Unsupported;
        return try BoundaryAbi.call("open_cursor", self.boundary_dispatch, open_cursor, .{ self.allocator, self.ptr, namespace });
    }
};

/// A durability ticket returned by `Batch.commitStaged`. The write's effects
/// are applied (and, for backends with a staged commit phase, enqueued into a
/// group that some thread will drive to a shared fsync) by the time the
/// ticket is returned; `wait` blocks only for that durability, not for
/// applying the write itself. Backends with no staged-commit phase (the
/// hosted LSM, hbc and in-memory backends, which fsync or otherwise durably
/// apply inline) hand back a ticket whose `wait` is a no-op: WS3 §3.2.
pub const Ticket = struct {
    allocator: Allocator = undefined,
    ptr: *anyopaque = undefined,
    wait_fn: ?*const fn (Allocator, *anyopaque) anyerror!void = null,
    /// Optional: set only by a backend whose staged-commit phase can report
    /// the sequence its group committed at (currently just Lite's native
    /// store -- see `lite/docstore.zig`'s `Store.Ticket.waitSequence` and
    /// `batchFrom`'s `commitStaged` below). Regression-B test hook.
    wait_sequence_fn: ?*const fn (Allocator, *anyopaque) anyerror!u64 = null,

    /// A ticket for a write that is already durable (or needed no durability
    /// phase of its own) by the time it is returned.
    pub fn alreadyDurable() Ticket {
        return .{};
    }

    /// A ticket must be waited on exactly once, via either `wait` or
    /// `waitSequence`, never both.
    pub fn wait(self: Ticket) !void {
        if (self.wait_fn) |run| try run(self.allocator, self.ptr);
    }

    /// Like `wait`, also returning the commit sequence this ticket's own
    /// group committed at -- 0 on a backend with no `wait_sequence_fn` (no
    /// such concept, or `alreadyDurable()`'s empty ticket).
    pub fn waitSequence(self: Ticket) !u64 {
        if (self.wait_sequence_fn) |run| return try run(self.allocator, self.ptr);
        try self.wait();
        return 0;
    }
};

pub const Batch = struct {
    allocator: Allocator,
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,
    write_gate: ?*std.atomic.Mutex = null,
    writer_lease: WriterLease = .{},

    pub const VTable = struct {
        abort: *const fn (Allocator, *anyopaque) void,
        commit: *const fn (Allocator, *anyopaque) anyerror!void,
        /// Optional: a backend that can separate "apply and enqueue for
        /// durability" from "wait for durability" (Lite's group commit)
        /// implements this. Backends without it fall back to `commit` plus
        /// an already-durable ticket in `Batch.commitStaged`.
        commit_staged: ?*const fn (Allocator, *anyopaque) anyerror!Ticket = null,
        get: *const fn (*anyopaque, []const u8) anyerror![]const u8,
        has_prefix: ?*const fn (*anyopaque, []const u8) anyerror!bool = null,
        get_many_sorted: ?*const fn (*anyopaque, []const []const u8, []?[]const u8) anyerror!void = null,
        put: *const fn (*anyopaque, []const u8, []const u8) anyerror!void,
        append_put: ?*const fn (*anyopaque, []const u8, []const u8) anyerror!void = null,
        delete: *const fn (*anyopaque, []const u8) anyerror!void,
        open_cursor: ?*const fn (Allocator, *anyopaque) anyerror!Cursor = null,
        set_replay_opaque: ?*const fn (*anyopaque, u64, []const u8) anyerror!void = null,
        set_queued_participant: ?*const fn (*anyopaque, @import("commit_participant.zig").Queued) anyerror!void = null,
        set_commit_participant: ?*const fn (*anyopaque, @import("commit_participant.zig").Participant) anyerror!void = null,
        set_dag_source_image: ?*const fn (*anyopaque, DagSourceImage) anyerror!void = null,
        contains_many_sorted: ?*const fn (*anyopaque, []const []const u8, []bool) anyerror!void = null,
        /// WS4 phase 2: optional second write surface into this handle's
        /// index-catalog root (a catalog root separate from the primary
        /// `get`/`put` keyspace above), applied in the SAME native
        /// transaction as whatever else this `Batch` stages -- see
        /// `native_catalog_backend.zig`'s `Mutation` and
        /// `lite/native.zig`'s `putIndexCatalogBatch`. Only Lite's concrete
        /// `Txn` handle implements this; every other backend leaves it
        /// `null` (no `.native_catalog`-backed `PersistentIndex` exists on
        /// those backends, so this is never called there).
        put_index_catalog: ?*const fn (*anyopaque, scope: []const u8, mutations: []const @import("native_catalog_backend.zig").Mutation) anyerror!void = null,
        get_index_catalog: ?*const fn (*anyopaque, allocator: Allocator, scope: []const u8, namespace: ?[]const u8, key: []const u8) anyerror!?[]u8 = null,
    };
    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);

    /// Installed by `commitStaged` once a ticket has been handed out: the
    /// underlying handle is already owned by that ticket, so every method
    /// is inert instead of touching `ptr` (which may itself be freed by the
    /// time, if ever, one of these runs).
    const consumed_vtable: VTable = .{
        .abort = struct {
            fn run(_: Allocator, _: *anyopaque) void {}
        }.run,
        .commit = struct {
            fn run(_: Allocator, _: *anyopaque) anyerror!void {
                return error.TransactionClosed;
            }
        }.run,
        .get = struct {
            fn run(_: *anyopaque, _: []const u8) anyerror![]const u8 {
                return error.TransactionClosed;
            }
        }.run,
        .put = struct {
            fn run(_: *anyopaque, _: []const u8, _: []const u8) anyerror!void {
                return error.TransactionClosed;
            }
        }.run,
        .delete = struct {
            fn run(_: *anyopaque, _: []const u8) anyerror!void {
                return error.TransactionClosed;
            }
        }.run,
    };

    pub fn abort(self: *Batch) void {
        const gate = self.write_gate;
        self.vtable.abort(self.allocator, self.ptr);
        self.writer_lease.release(gate, "batch_abort");
        self.* = undefined;
    }

    /// Apply the batch and enqueue it for durability, returning a ticket
    /// instead of blocking for the fsync. Callers release locks scoped to
    /// "a transaction is open" (an apply lock, a connection gate, a writer
    /// slot) between this call and `Ticket.wait`, so independent writers can
    /// share one group-commit fsync (WS3). `commit` is exactly this plus an
    /// immediate wait, for callers that have no locks to drop in between.
    pub fn commitStaged(self: *Batch) !Ticket {
        if (self.vtable.commit_staged) |staged| {
            const ticket = try BoundaryAbi.call("commit_staged", self.boundary_dispatch, staged, .{ self.allocator, self.ptr });
            // Ownership of the underlying handle has moved into the ticket,
            // which will tear it down once `wait` resolves -- whether that
            // succeeds or fails, since a staged write cannot be recalled
            // (WS3 design doc §3.2a). `self` must still tolerate a caller's
            // `errdefer batch.abort()` firing later if `wait` itself fails
            // (`commit` is exactly `commitStaged` then `wait`), so leave it
            // pointed at an inert vtable instead of `undefined`: that keeps
            // the pre-split contract that a failed `commit` leaves `self`
            // safely abortable, even though there is nothing left to abort.
            self.vtable = &consumed_vtable;
            self.writer_lease.release(self.write_gate, "batch_staged");
            self.write_gate = null;
            self.writer_lease = .{};
            return ticket;
        }
        try BoundaryAbi.call("commit", self.boundary_dispatch, self.vtable.commit, .{ self.allocator, self.ptr });
        const gate = self.write_gate;
        self.writer_lease.release(gate, "batch_commit");
        self.* = undefined;
        return Ticket.alreadyDurable();
    }

    pub fn commit(self: *Batch) !void {
        var ticket = try self.commitStaged();
        try ticket.wait();
    }

    pub fn get(self: *Batch, key: []const u8) ![]const u8 {
        return try BoundaryAbi.call("get", self.boundary_dispatch, self.vtable.get, .{ self.ptr, key });
    }

    /// Return presence only. Native backends avoid retained value payloads and
    /// share sorted-run/block probes; portable fallbacks preserve get semantics.
    pub fn containsManySorted(self: *Batch, keys: []const []const u8, present: []bool) !void {
        if (keys.len != present.len) return error.InvalidBatch;
        for (keys, 0..) |key, i| if (i != 0 and std.mem.order(u8, keys[i - 1], key) == .gt) return error.InvalidBatch;
        @memset(present, false);
        if (self.vtable.contains_many_sorted) |contains| return BoundaryAbi.call("contains_many_sorted", self.boundary_dispatch, contains, .{ self.ptr, keys, present });
        for (keys, present) |key, *exists| exists.* = if (self.get(key)) |_| true else |err| switch (err) {
            error.NotFound => false,
            else => return err,
        };
    }

    pub fn getManySorted(self: *Batch, keys: []const []const u8, values: []?[]const u8) !void {
        if (keys.len != values.len) return error.InvalidBatch;
        @memset(values, null);
        if (self.vtable.get_many_sorted) |get_many_sorted| {
            return try BoundaryAbi.call("get_many_sorted", self.boundary_dispatch, get_many_sorted, .{ self.ptr, keys, values });
        }
        for (keys, 0..) |key, i| {
            values[i] = self.get(key) catch |err| blk: {
                if (err == error.NotFound) break :blk null;
                return err;
            };
        }
    }

    pub fn put(self: *Batch, key: []const u8, value: []const u8) !void {
        try BoundaryAbi.call("put", self.boundary_dispatch, self.vtable.put, .{ self.ptr, key, value });
    }

    pub fn appendPut(self: *Batch, key: []const u8, value: []const u8) !void {
        const append_put = self.vtable.append_put orelse return error.Unsupported;
        try BoundaryAbi.call("append_put", self.boundary_dispatch, append_put, .{ self.ptr, key, value });
    }

    pub fn delete(self: *Batch, key: []const u8) !void {
        try BoundaryAbi.call("delete", self.boundary_dispatch, self.vtable.delete, .{ self.ptr, key });
    }

    /// Test the current transactional key view without hydrating values.
    /// Backends without native support retain ordinary cursor semantics.
    pub fn hasPrefix(self: *Batch, prefix: []const u8) !bool {
        if (self.vtable.has_prefix) |has_prefix| {
            return try BoundaryAbi.call("has_prefix", self.boundary_dispatch, has_prefix, .{ self.ptr, prefix });
        }
        var cursor = try self.openCursor();
        defer cursor.close();
        const row = (try cursor.seekAtOrAfter(prefix)) orelse return false;
        return std.mem.startsWith(u8, row.key, prefix);
    }

    pub fn openCursor(self: *Batch) !Cursor {
        const open_cursor = self.vtable.open_cursor orelse return error.Unsupported;
        return try BoundaryAbi.call("open_cursor", self.boundary_dispatch, open_cursor, .{ self.allocator, self.ptr });
    }

    pub fn setReplayOpaque(self: *Batch, sequence: u64, payload: []const u8) !void {
        const set_replay_opaque = self.vtable.set_replay_opaque orelse return error.Unsupported;
        try BoundaryAbi.call("set_replay_opaque", self.boundary_dispatch, set_replay_opaque, .{ self.ptr, sequence, payload });
    }

    /// Optional facade capability, not a raw-engine callback. Unsupported
    /// backends must fail rather than silently omit atomic acceptance work.
    pub fn setQueuedParticipant(self: *Batch, participant: @import("commit_participant.zig").Queued) !void {
        const attach = self.vtable.set_queued_participant orelse return error.Unsupported;
        try BoundaryAbi.call("set_queued_participant", self.boundary_dispatch, attach, .{ self.ptr, participant });
    }

    pub const DagSourceImage = @import("db/dag_graph_effects.zig").PreparedSource.Image;

    pub fn setDagSourceImage(self: *Batch, image: DagSourceImage) !void {
        const attach = self.vtable.set_dag_source_image orelse return error.Unsupported;
        try BoundaryAbi.call("set_dag_source_image", self.boundary_dispatch, attach, .{ self.ptr, image });
    }

    pub fn setCommitParticipant(self: *Batch, participant: @import("commit_participant.zig").Participant) !void {
        const attach = self.vtable.set_commit_participant orelse return error.Unsupported;
        try BoundaryAbi.call("set_commit_participant", self.boundary_dispatch, attach, .{ self.ptr, participant });
    }

    /// WS4 phase 2: stage mutations into this handle's index-catalog root
    /// (see `VTable.put_index_catalog`), to be applied in the same native
    /// transaction as this `Batch`'s own primary-keyspace writes once it
    /// commits. `error.Unsupported` on every backend but Lite.
    pub fn putIndexCatalogBatch(self: *Batch, scope: []const u8, mutations: []const @import("native_catalog_backend.zig").Mutation) !void {
        const put_index_catalog = self.vtable.put_index_catalog orelse return error.Unsupported;
        try BoundaryAbi.call("put_index_catalog", self.boundary_dispatch, put_index_catalog, .{ self.ptr, scope, mutations });
    }

    /// One index-catalog record at this transaction's tip (its own staged
    /// `putIndexCatalogBatch` mutations over the committed root), owned by
    /// `allocator`. `error.Unsupported` on every backend but Lite.
    pub fn getIndexCatalogAlloc(self: *@This(), allocator: Allocator, scope: []const u8, namespace: ?[]const u8, key: []const u8) !?[]u8 {
        const get_index_catalog = self.vtable.get_index_catalog orelse return error.Unsupported;
        return try BoundaryAbi.call("get_index_catalog", self.boundary_dispatch, get_index_catalog, .{ self.ptr, allocator, scope, namespace, key });
    }
};

test "erased staged batch releases its write gate at handoff" {
    const Stage = struct {
        fn run(_: Allocator, ptr: *anyopaque) !Ticket {
            const fail: *bool = @ptrCast(@alignCast(ptr));
            if (fail.*) return error.TestStageFailed;
            return Ticket.alreadyDurable();
        }
    };
    var fail = true;
    var vtable = Batch.consumed_vtable;
    vtable.commit_staged = Stage.run;
    var gate: std.atomic.Mutex = .unlocked;
    try std.testing.expect(gate.tryLock());
    var batch: Batch = .{
        .allocator = std.testing.allocator,
        .ptr = &fail,
        .vtable = &vtable,
        .write_gate = &gate,
    };
    try std.testing.expectError(error.TestStageFailed, batch.commitStaged());
    try std.testing.expect(!gate.tryLock());
    fail = false;
    const ticket = try batch.commitStaged();
    try std.testing.expect(gate.tryLock());
    batch.abort();
    try std.testing.expect(!gate.tryLock());
    gate.unlock();
    try ticket.wait();
}

test "ordered artifact inventory erased batches reject unsupported commit participants" {
    const Raw = struct {
        pub fn abort(_: *@This()) void {}
        pub fn commit(_: *@This()) !void {}
        pub fn get(_: *@This(), _: []const u8) ![]const u8 {
            return error.NotFound;
        }
        pub fn put(_: *@This(), _: []const u8, _: []const u8) !void {}
        pub fn delete(_: *@This(), _: []const u8) !void {}
    };
    const Observer = struct {
        fn touch(ptr: *anyopaque) void {
            const count: *usize = @ptrCast(@alignCast(ptr));
            count.* += 1;
        }
        fn observe(ptr: *anyopaque, _: []const u8, _: ?[]const u8) void {
            touch(ptr);
        }
        fn stage(ptr: *anyopaque, _: @import("commit_participant.zig").View, _: []const u8) !void {
            touch(ptr);
        }
    };
    var calls: usize = 0;
    var batch = try batchFrom(std.testing.allocator, Raw{});
    defer batch.abort();
    try std.testing.expectError(error.Unsupported, batch.setCommitParticipant(.{
        .ptr = &calls,
        .reset = Observer.touch,
        .observe = Observer.observe,
        .stage = Observer.stage,
    }));
    try std.testing.expectEqual(@as(usize, 0), calls);
}

pub const NamespaceBatch = struct {
    allocator: Allocator,
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,

    pub const VTable = struct {
        abort: *const fn (Allocator, *anyopaque) void,
        commit: *const fn (Allocator, *anyopaque) anyerror!void,
        get: *const fn (*anyopaque, backend_types.Namespace, []const u8) anyerror![]const u8,
        get_many_sorted: ?*const fn (*anyopaque, backend_types.Namespace, []const []const u8, []?[]const u8) anyerror!void = null,
        put: *const fn (*anyopaque, backend_types.Namespace, []const u8, []const u8) anyerror!void,
        append_put: ?*const fn (*anyopaque, backend_types.Namespace, []const u8, []const u8) anyerror!void = null,
        delete: *const fn (*anyopaque, backend_types.Namespace, []const u8) anyerror!void,
        staged_bytes: ?*const fn (*anyopaque) anyerror!u64 = null,
        /// See `NamespaceWriteTxn.VTable.pending_mutations`.
        pending_mutations: ?*const fn (Allocator, *anyopaque) anyerror![]const PendingMutation = null,
    };
    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);

    /// Bytes staged for commit admission, or null when the backend has no
    /// such measure.
    pub fn stagedBytes(self: *NamespaceBatch) !?u64 {
        const staged = self.vtable.staged_bytes orelse return null;
        return try BoundaryAbi.call("staged_bytes", self.boundary_dispatch, staged, .{self.ptr});
    }

    /// See `NamespaceWriteTxn.pendingMutations`.
    pub fn pendingMutations(self: *NamespaceBatch) !?[]const PendingMutation {
        const f = self.vtable.pending_mutations orelse return null;
        return try BoundaryAbi.call("pending_mutations", self.boundary_dispatch, f, .{ self.allocator, self.ptr });
    }

    pub fn abort(self: *NamespaceBatch) void {
        self.vtable.abort(self.allocator, self.ptr);
        self.* = undefined;
    }

    pub fn commit(self: *NamespaceBatch) !void {
        try BoundaryAbi.call("commit", self.boundary_dispatch, self.vtable.commit, .{ self.allocator, self.ptr });
        self.* = undefined;
    }

    pub fn get(self: *NamespaceBatch, namespace: backend_types.Namespace, key: []const u8) ![]const u8 {
        return try BoundaryAbi.call("get", self.boundary_dispatch, self.vtable.get, .{ self.ptr, namespace, key });
    }

    pub fn getManySorted(self: *NamespaceBatch, namespace: backend_types.Namespace, keys: []const []const u8, values: []?[]const u8) !void {
        if (keys.len != values.len) return error.InvalidBatch;
        if (self.vtable.get_many_sorted) |get_many_sorted| return try BoundaryAbi.call("get_many_sorted", self.boundary_dispatch, get_many_sorted, .{ self.ptr, namespace, keys, values });
        @memset(values, null);
        for (keys, values) |key, *value| {
            value.* = BoundaryAbi.call("get", self.boundary_dispatch, self.vtable.get, .{ self.ptr, namespace, key }) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
        }
    }

    pub fn put(self: *NamespaceBatch, namespace: backend_types.Namespace, key: []const u8, value: []const u8) !void {
        try BoundaryAbi.call("put", self.boundary_dispatch, self.vtable.put, .{ self.ptr, namespace, key, value });
    }

    pub fn appendPut(self: *NamespaceBatch, namespace: backend_types.Namespace, key: []const u8, value: []const u8) !void {
        const append_put = self.vtable.append_put orelse return error.Unsupported;
        try BoundaryAbi.call("append_put", self.boundary_dispatch, append_put, .{ self.ptr, namespace, key, value });
    }

    pub fn delete(self: *NamespaceBatch, namespace: backend_types.Namespace, key: []const u8) !void {
        try BoundaryAbi.call("delete", self.boundary_dispatch, self.vtable.delete, .{ self.ptr, namespace, key });
    }
};

/// Coordination required by consumers that read and modify shared keys inside
/// a write transaction. Gates are backend-owned and shared by all store views.
pub const WriteSerialization = union(enum) {
    unsupported,
    /// Opening a write transaction acquires coordination retained until its
    /// commit or abort. Serializing individual callbacks is insufficient.
    intrinsic,
    /// Callers hold this shared gate for the whole read/modify/write operation.
    gate: *std.atomic.Mutex,
};

/// Classify the mounted storage once, without exposing keys to a borrower.
/// An unknown or WAL-only backend may hold sensitive rows but cannot claim
/// to protect copies of them on disk.
pub const ArtifactProtection = enum {
    unclassified,
    plaintext,
    protected,

    pub fn canCopyTo(self: ArtifactProtection, destination: ArtifactProtection) bool {
        return self == .plaintext or destination == .protected;
    }
};

pub const Store = struct {
    artifact_protection: ArtifactProtection = .unclassified,
    allocator: Allocator,
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,
    /// Opt-in transaction-wide serialization for read/modify/write users.
    /// The backend owns this gate and must outlive all stores/transactions.
    /// Reads and computation outside a write transaction remain concurrent.
    write_gate: ?*std.atomic.Mutex = null,
    projection_gate: ?*std.atomic.Mutex = null,
    write_serialization: WriteSerialization = .unsupported,
    /// Borrowed from the DB executor. A native sleep on its only thread
    /// would prevent the current writer from running to commit or abort.
    write_gate_io: ?std.Io = null,

    fn lockWriteGate(self: *const Store, gate: *std.atomic.Mutex) void {
        if (gate.tryLock()) return;
        const io = self.write_gate_io orelse return platform.sync.lockYielding(gate);
        const protection = io.swapCancelProtection(.blocked);
        defer _ = io.swapCancelProtection(protection);
        // A zero duration can complete inline on cooperative executors.
        while (!gate.tryLock()) io.sleep(.fromMicroseconds(100), .awake) catch std.atomic.spinLoopHint();
    }

    pub fn writeSerialization(self: *const Store) WriteSerialization {
        return if (self.write_gate != null) .intrinsic else self.write_serialization;
    }

    /// Scheduling hint for optional observations only. Writers can enter
    /// immediately after this sample. It grants no read or write authority.
    pub fn writeLeaseHeld(self: *const Store) bool {
        if (self.write_gate) |gate| if (@atomicLoad(std.atomic.Mutex, gate, .monotonic) != .unlocked) return true;
        if (self.projection_gate) |gate| if (@atomicLoad(std.atomic.Mutex, gate, .monotonic) != .unlocked) return true;
        return false;
    }

    pub const ReplayCallback = *const fn (*anyopaque, u64, []const u8) anyerror!void;

    /// Synchronous borrowed replay delivery across archive boundaries. Zig
    /// error integers belong to the consumer's compilation and stay there.
    pub const ReplayVisitor = extern struct {
        context: *anyopaque,
        visit: *const fn (*anyopaque, u64, [*]const u8, usize) callconv(.c) bool,

        fn consume(ptr: *anyopaque, sequence: u64, payload: []const u8) anyerror!void {
            const self: *const ReplayVisitor = @ptrCast(@alignCast(ptr));
            // Only this owner-local adapter returns a Zig error. The caller
            // restores its original failure after the scan unwinds.
            if (!self.visit(self.context, sequence, payload.ptr, payload.len)) return error.Cancelled;
        }
    };

    fn ReplayConsumer(comptime Context: type, comptime callback: fn (Context, u64, []const u8) anyerror!void) type {
        return struct {
            context: Context,
            failure: ?anyerror = null,

            fn visitor(self: *@This()) ReplayVisitor {
                return .{ .context = self, .visit = visit };
            }

            fn visit(ptr: *anyopaque, sequence: u64, data: [*]const u8, len: usize) callconv(.c) bool {
                const self: *@This() = @ptrCast(@alignCast(ptr));
                if (self.failure != null) return false;
                callback(self.context, sequence, data[0..len]) catch |err| {
                    self.failure = err;
                    return false;
                };
                return true;
            }
        };
    }

    pub const VTable = struct {
        deinit: *const fn (Allocator, *anyopaque) void,
        capabilities: *const fn (*anyopaque) backend_types.Capabilities,
        begin_read: *const fn (Allocator, *anyopaque) anyerror!ReadTxn,
        begin_probe: ?*const fn (Allocator, *anyopaque) anyerror!ProbeTxn = null,
        begin_current_scan: ?*const fn (Allocator, *anyopaque) anyerror!CurrentScanTxn = null,
        begin_write: *const fn (Allocator, *anyopaque) anyerror!WriteTxn,
        begin_batch: *const fn (Allocator, *anyopaque) anyerror!Batch,
        begin_batch_with_options: ?*const fn (Allocator, *anyopaque, backend_types.BatchOptions) anyerror!Batch = null,
        sync: ?*const fn (*anyopaque, bool) anyerror!void = null,
        sync_replay_state: ?*const fn (*anyopaque) anyerror!void = null,
        begin_bulk_ingest_session: ?*const fn (*anyopaque) anyerror!void = null,
        finish_bulk_ingest_session: ?*const fn (*anyopaque, backend_types.BulkIngestFinishOptions) anyerror!void = null,
        flush_buffered_writes: ?*const fn (*anyopaque, backend_types.BulkIngestFinishOptions) anyerror!void = null,
        abort_bulk_ingest_session: ?*const fn (*anyopaque) void = null,
        last_replay_sequence: ?*const fn (*anyopaque, u64) u64 = null,
        next_replay_sequence: ?*const fn (*anyopaque, u64) u64 = null,
        adoption_epoch: ?*const fn (*anyopaque) u64 = null,
        append_replay_opaque: ?*const fn (Allocator, *anyopaque, u64, []const u8) anyerror!void = null,
        iterate_replay_from: ?*const fn (Allocator, *anyopaque, u64) anyerror![]ReplayEntry = null,
        for_each_replay_from: ?*const fn (*anyopaque, u64, ReplayVisitor) anyerror!void = null,
        for_each_replay_lane_from: ?*const fn (*anyopaque, u8, u64, usize, ReplayVisitor) anyerror!backend_types.ReplayLaneIterationStats = null,
        for_each_replay_from_matching_hint_mask: ?*const fn (*anyopaque, u64, u8, ReplayVisitor) anyerror!void = null,
        truncate_replay_up_to: ?*const fn (Allocator, *anyopaque, u64) anyerror!void = null,
        // Append-only optional ABI extensions: older stores retain their
        // original transaction layout and fall back to ordinary admission.
        begin_read_with_block_cache_admission: ?*const fn (Allocator, *anyopaque, backend_types.Namespace.BlockCacheAdmission) anyerror!ReadTxn = null,
        begin_probe_with_block_cache_admission: ?*const fn (Allocator, *anyopaque, backend_types.Namespace.BlockCacheAdmission) anyerror!ProbeTxn = null,
        /// Open one stable, range-scoped replay-lane view. The returned
        /// transaction may outlive multiple bounded derived-index windows.
        begin_replay_lane_scan: ?*const fn (Allocator, *anyopaque, u8, u64) anyerror!CurrentScanTxn = null,
        begin_authority_probe: ?*const fn (Allocator, *anyopaque) anyerror!ProbeTxn = null,
    };
    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);

    pub fn deinit(self: *Store) void {
        self.vtable.deinit(self.allocator, self.ptr);
        self.* = undefined;
    }

    pub fn capabilities(self: *Store) backend_types.Capabilities {
        return self.vtable.capabilities(self.ptr);
    }

    pub fn beginRead(self: *Store) !ReadTxn {
        return try BoundaryAbi.call("begin_read", self.boundary_dispatch, self.vtable.begin_read, .{ self.allocator, self.ptr });
    }

    pub fn beginReadWithBlockCacheAdmission(self: *Store, admission: backend_types.Namespace.BlockCacheAdmission) !ReadTxn {
        if (self.vtable.begin_read_with_block_cache_admission) |begin_read| {
            return try BoundaryAbi.call("begin_read_with_block_cache_admission", self.boundary_dispatch, begin_read, .{ self.allocator, self.ptr, admission });
        }
        return try self.beginRead();
    }

    pub fn beginProbe(self: *Store) !ProbeTxn {
        if (self.vtable.begin_probe) |begin_probe| {
            return try BoundaryAbi.call("begin_probe", self.boundary_dispatch, begin_probe, .{ self.allocator, self.ptr });
        }
        return try probeTxnFrom(self.allocator, try self.beginRead());
    }

    /// Read the current published checkpoint even when this handle retains a
    /// snapshot from an earlier external writer.
    pub fn beginAuthorityProbe(self: *Store) !ProbeTxn {
        if (self.vtable.begin_authority_probe) |begin|
            return BoundaryAbi.call("begin_authority_probe", self.boundary_dispatch, begin, .{ self.allocator, self.ptr });
        return self.beginProbe();
    }

    pub fn beginProbeWithBlockCacheAdmission(self: *Store, admission: backend_types.Namespace.BlockCacheAdmission) !ProbeTxn {
        if (self.vtable.begin_probe_with_block_cache_admission) |begin_probe| {
            return try BoundaryAbi.call("begin_probe_with_block_cache_admission", self.boundary_dispatch, begin_probe, .{ self.allocator, self.ptr, admission });
        }
        return try self.beginProbe();
    }

    pub fn beginCurrentScan(self: *Store) !CurrentScanTxn {
        if (self.vtable.begin_current_scan) |begin_current_scan| {
            return try BoundaryAbi.call("begin_current_scan", self.boundary_dispatch, begin_current_scan, .{ self.allocator, self.ptr });
        }
        return try currentScanTxnFrom(self.allocator, try self.beginRead());
    }

    pub fn beginReplayLaneScan(self: *Store, lane_ordinal: u8, from_sequence: u64) !CurrentScanTxn {
        if (self.vtable.begin_replay_lane_scan) |begin_replay_lane_scan| {
            return try BoundaryAbi.call("begin_replay_lane_scan", self.boundary_dispatch, begin_replay_lane_scan, .{
                self.allocator,
                self.ptr,
                lane_ordinal,
                from_sequence,
            });
        }
        return try self.beginCurrentScan();
    }

    pub fn beginWrite(self: *Store) !WriteTxn {
        const held = try WriterLease.acquire(self, .{}, @returnAddress());
        return self.openWriteWithLease(held);
    }

    /// Skip this attempt if another transaction holds a required gate.
    /// The underlying backend open can still perform I/O.
    pub fn tryBeginWrite(self: *Store) !?WriteTxn {
        const held = WriterLease.acquire(self, .{ .try_write_gate = true }, @returnAddress()) catch |err| switch (err) {
            error.WriterLocked => return null,
        };
        return try self.openWriteWithLease(held);
    }

    fn openWriteWithLease(self: *Store, held: WriterLease) !WriteTxn {
        errdefer held.release(held.primary, "open_failed");
        var txn = try BoundaryAbi.call("begin_write", self.boundary_dispatch, self.vtable.begin_write, .{ self.allocator, self.ptr });
        txn.write_gate = held.primary;
        txn.writer_lease = held;
        return txn;
    }

    pub fn beginBatch(self: *Store) !Batch {
        const held = try WriterLease.acquire(self, .{}, @returnAddress());
        errdefer held.release(held.primary, "open_failed");
        var batch = try BoundaryAbi.call("begin_batch", self.boundary_dispatch, self.vtable.begin_batch, .{ self.allocator, self.ptr });
        batch.write_gate = held.primary;
        batch.writer_lease = held;
        return batch;
    }

    pub fn beginBatchWithOptions(self: *Store, options: backend_types.BatchOptions) !Batch {
        const held = try WriterLease.acquire(self, options, @returnAddress());
        errdefer held.release(held.primary, "open_failed");
        var batch = if (self.vtable.begin_batch_with_options) |begin|
            try BoundaryAbi.call("begin_batch_with_options", self.boundary_dispatch, begin, .{ self.allocator, self.ptr, options })
        else
            try BoundaryAbi.call("begin_batch", self.boundary_dispatch, self.vtable.begin_batch, .{ self.allocator, self.ptr });
        batch.write_gate = held.primary;
        batch.writer_lease = held;
        return batch;
    }

    pub fn sync(self: *Store, force: bool) !void {
        if (self.vtable.sync) |sync_fn| {
            try BoundaryAbi.call("sync", self.boundary_dispatch, sync_fn, .{ self.ptr, force });
        }
    }

    pub fn syncReplayState(self: *Store) !void {
        if (self.vtable.sync_replay_state) |sync_replay_state_fn| {
            try BoundaryAbi.call("sync_replay_state", self.boundary_dispatch, sync_replay_state_fn, .{self.ptr});
            return;
        }
        try self.sync(false);
    }

    pub fn beginBulkIngestSession(self: *Store) !void {
        if (self.vtable.begin_bulk_ingest_session) |begin_bulk_ingest_session| {
            try BoundaryAbi.call("begin_bulk_ingest_session", self.boundary_dispatch, begin_bulk_ingest_session, .{self.ptr});
        }
    }

    pub fn finishBulkIngestSessionWithOptions(self: *Store, options: backend_types.BulkIngestFinishOptions) !void {
        if (self.vtable.finish_bulk_ingest_session) |finish_bulk_ingest_session| {
            try BoundaryAbi.call("finish_bulk_ingest_session", self.boundary_dispatch, finish_bulk_ingest_session, .{ self.ptr, options });
        }
    }

    pub fn flushBufferedWritesWithOptions(self: *Store, options: backend_types.BulkIngestFinishOptions) !void {
        if (self.vtable.flush_buffered_writes) |flush_buffered_writes| {
            try BoundaryAbi.call("flush_buffered_writes", self.boundary_dispatch, flush_buffered_writes, .{ self.ptr, options });
        }
    }

    pub fn abortBulkIngestSession(self: *Store) void {
        if (self.vtable.abort_bulk_ingest_session) |abort_bulk_ingest_session| {
            abort_bulk_ingest_session(self.ptr);
        }
    }

    pub fn lastReplaySequence(self: *Store, fallback_last: u64) u64 {
        if (self.vtable.last_replay_sequence) |f| return f(self.ptr, fallback_last);
        return fallback_last;
    }

    pub fn nextReplaySequence(self: *Store, fallback_next: u64) u64 {
        if (self.vtable.next_replay_sequence) |f| return f(self.ptr, fallback_next);
        return fallback_next;
    }

    /// Changes whenever the backend adopts state it did not commit through
    /// this store (another process's or instance's commits). 0 when the
    /// backend never adopts.
    pub fn adoptionEpoch(self: *Store) u64 {
        if (self.vtable.adoption_epoch) |f| return f(self.ptr);
        return 0;
    }

    pub fn appendReplayOpaque(self: *Store, alloc: Allocator, sequence: u64, payload: []const u8) !void {
        const f = self.vtable.append_replay_opaque orelse return error.Unsupported;
        return try BoundaryAbi.call("append_replay_opaque", self.boundary_dispatch, f, .{ alloc, self.ptr, sequence, payload });
    }

    pub fn iterateReplayFrom(self: *Store, alloc: Allocator, from_sequence: u64) ![]ReplayEntry {
        const f = self.vtable.iterate_replay_from orelse return error.Unsupported;
        return try BoundaryAbi.call("iterate_replay_from", self.boundary_dispatch, f, .{ alloc, self.ptr, from_sequence });
    }

    pub fn forEachReplayFrom(
        self: *Store,
        from_sequence: u64,
        ctx: anytype,
        comptime callback: fn (@TypeOf(ctx), u64, []const u8) anyerror!void,
    ) !void {
        if (self.vtable.for_each_replay_from) |f| {
            var consumer = ReplayConsumer(@TypeOf(ctx), callback){ .context = ctx };
            const result = BoundaryAbi.call("for_each_replay_from", self.boundary_dispatch, f, .{ self.ptr, from_sequence, consumer.visitor() });
            if (consumer.failure) |err| return err;
            return result;
        }

        const entries = try self.iterateReplayFrom(self.allocator, from_sequence);
        defer {
            for (entries) |*entry| entry.deinit(self.allocator);
            self.allocator.free(entries);
        }
        for (entries) |entry| try callback(ctx, entry.sequence, entry.payload);
    }

    pub fn forEachReplayFromMatchingHintMask(
        self: *Store,
        from_sequence: u64,
        required_hint_mask: u8,
        ctx: anytype,
        comptime callback: fn (@TypeOf(ctx), u64, []const u8) anyerror!void,
    ) !void {
        if (self.vtable.for_each_replay_from_matching_hint_mask) |f| {
            var consumer = ReplayConsumer(@TypeOf(ctx), callback){ .context = ctx };
            const result = BoundaryAbi.call("for_each_replay_from_matching_hint_mask", self.boundary_dispatch, f, .{ self.ptr, from_sequence, required_hint_mask, consumer.visitor() });
            if (consumer.failure) |err| return err;
            return result;
        }
        if (self.vtable.for_each_replay_lane_from != null) {
            const lane_ordinal = if (required_hint_mask == 0)
                internal_keys.replay_all_kind
            else if (replayHintOrdinalFromSingleMask(required_hint_mask)) |ordinal|
                ordinal
            else
                return error.Unsupported;
            _ = try self.forEachReplayLaneFrom(lane_ordinal, from_sequence, 0, ctx, callback);
            return;
        }

        if (required_hint_mask != 0) return error.Unsupported;
        const entries = try self.iterateReplayFrom(self.allocator, from_sequence);
        defer {
            for (entries) |*entry| entry.deinit(self.allocator);
            self.allocator.free(entries);
        }
        for (entries) |entry| try callback(ctx, entry.sequence, entry.payload);
    }

    pub fn forEachReplayLaneFrom(
        self: *Store,
        lane_ordinal: u8,
        from_sequence: u64,
        max_entries: usize,
        ctx: anytype,
        comptime callback: fn (@TypeOf(ctx), u64, []const u8) anyerror!void,
    ) !backend_types.ReplayLaneIterationStats {
        const f = self.vtable.for_each_replay_lane_from orelse return error.Unsupported;
        var consumer = ReplayConsumer(@TypeOf(ctx), callback){ .context = ctx };
        const result = BoundaryAbi.call("for_each_replay_lane_from", self.boundary_dispatch, f, .{ self.ptr, lane_ordinal, from_sequence, max_entries, consumer.visitor() });
        if (consumer.failure) |err| return err;
        return result;
    }

    pub fn truncateReplayUpTo(self: *Store, alloc: Allocator, up_to_sequence: u64) !void {
        const f = self.vtable.truncate_replay_up_to orelse return error.Unsupported;
        return try BoundaryAbi.call("truncate_replay_up_to", self.boundary_dispatch, f, .{ alloc, self.ptr, up_to_sequence });
    }
};

pub const NamespaceStore = struct {
    allocator: Allocator,
    ptr: *anyopaque,
    vtable: *const VTable,
    boundary_dispatch: BoundaryAbi.Dispatch = BoundaryAbi.local_dispatch,

    pub const VTable = struct {
        deinit: *const fn (Allocator, *anyopaque) void,
        capabilities: *const fn (*anyopaque) backend_types.Capabilities,
        begin_read: *const fn (Allocator, *anyopaque) anyerror!NamespaceReadTxn,
        begin_probe: ?*const fn (Allocator, *anyopaque) anyerror!NamespaceReadTxn = null,
        begin_write: *const fn (Allocator, *anyopaque) anyerror!NamespaceWriteTxn,
        begin_batch: *const fn (Allocator, *anyopaque) anyerror!NamespaceBatch,
        begin_batch_with_options: ?*const fn (Allocator, *anyopaque, backend_types.BatchOptions) anyerror!NamespaceBatch = null,
    };
    const BoundaryAbi = runtime_callback_abi.Boundary(VTable);

    pub fn deinit(self: *NamespaceStore) void {
        self.vtable.deinit(self.allocator, self.ptr);
        self.* = undefined;
    }

    pub fn capabilities(self: *NamespaceStore) backend_types.Capabilities {
        return self.vtable.capabilities(self.ptr);
    }

    pub fn beginRead(self: *NamespaceStore) !NamespaceReadTxn {
        return try BoundaryAbi.call("begin_read", self.boundary_dispatch, self.vtable.begin_read, .{ self.allocator, self.ptr });
    }

    pub fn beginProbe(self: *NamespaceStore) !NamespaceReadTxn {
        if (self.vtable.begin_probe) |begin_probe| {
            return try BoundaryAbi.call("begin_probe", self.boundary_dispatch, begin_probe, .{ self.allocator, self.ptr });
        }
        return try self.beginRead();
    }

    pub fn beginWrite(self: *NamespaceStore) !NamespaceWriteTxn {
        return try BoundaryAbi.call("begin_write", self.boundary_dispatch, self.vtable.begin_write, .{ self.allocator, self.ptr });
    }

    pub fn beginBatch(self: *NamespaceStore) !NamespaceBatch {
        return try BoundaryAbi.call("begin_batch", self.boundary_dispatch, self.vtable.begin_batch, .{ self.allocator, self.ptr });
    }

    pub fn beginBatchWithOptions(self: *NamespaceStore, options: backend_types.BatchOptions) !NamespaceBatch {
        if (self.vtable.begin_batch_with_options) |begin_batch_with_options| {
            return try BoundaryAbi.call("begin_batch_with_options", self.boundary_dispatch, begin_batch_with_options, .{ self.allocator, self.ptr, options });
        }
        return try self.beginBatch();
    }
};

pub fn cursorFrom(allocator: Allocator, handle: anytype) !Cursor {
    return try cursorFromWithParent(allocator, handle, null);
}

fn cursorFromWithParent(allocator: Allocator, handle: anytype, parent: ?ParentRelease) !Cursor {
    const Handle = @TypeOf(handle);
    const cursor_box_allocator = wrapperBoxAllocator(allocator);
    const CursorBox = struct {
        allocator: Allocator,
        handle: Handle,
        parent: ?ParentRelease,
    };
    const box_ptr = try cursor_box_allocator.create(CursorBox);
    box_ptr.* = .{
        .allocator = cursor_box_allocator,
        .handle = handle,
        .parent = parent,
    };

    const vt = struct {
        fn unbox(ptr: *anyopaque) *CursorBox {
            return @ptrCast(@alignCast(ptr));
        }

        fn close(_: Allocator, ptr: *anyopaque) void {
            const state = unbox(ptr);
            const box_allocator = state.allocator;
            const parent_owner = state.parent;
            state.handle.close();
            box_allocator.destroy(state);
            if (parent_owner) |owner| owner.release(owner.ptr);
        }

        fn first(ptr: *anyopaque) anyerror!?Entry {
            return unbox(ptr).handle.first() catch |err| {
                if (err == error.NotFound) return null;
                return err;
            };
        }

        fn last(ptr: *anyopaque) anyerror!?Entry {
            return unbox(ptr).handle.last() catch |err| {
                if (err == error.NotFound) return null;
                return err;
            };
        }

        fn next(ptr: *anyopaque) anyerror!?Entry {
            return unbox(ptr).handle.next() catch |err| {
                if (err == error.NotFound) return null;
                return err;
            };
        }

        fn prev(ptr: *anyopaque) anyerror!?Entry {
            return unbox(ptr).handle.prev() catch |err| {
                if (err == error.NotFound) return null;
                return err;
            };
        }

        fn seekAtOrAfter(ptr: *anyopaque, key: []const u8) anyerror!?Entry {
            return unbox(ptr).handle.seekAtOrAfter(key) catch |err| {
                if (err == error.NotFound) return null;
                return err;
            };
        }

        fn seekAtOrBefore(ptr: *anyopaque, key: []const u8) anyerror!?Entry {
            return unbox(ptr).handle.seekAtOrBefore(key) catch |err| {
                if (err == error.NotFound) return null;
                return err;
            };
        }

        pub fn boundPersistedRunBlockResidency(ptr: *anyopaque) void {
            unbox(ptr).handle.boundPersistedRunBlockResidency();
        }

        pub fn setKeysOnly(ptr: *anyopaque) void {
            unbox(ptr).handle.setKeysOnly();
        }

        fn setVerifiedKeys(ptr: *anyopaque) void {
            unbox(ptr).handle.setVerifiedKeys();
        }

        fn setLengthOnly(ptr: *anyopaque) void {
            unbox(ptr).handle.setLengthOnly();
        }

        fn lastValueLen(ptr: *anyopaque) usize {
            return unbox(ptr).handle.lastValueLen();
        }

        pub fn setUpperBound(ptr: *anyopaque, upper: ?[]const u8) void {
            unbox(ptr).handle.setUpperBound(upper);
        }
    };

    return .{
        .allocator = cursor_box_allocator,
        .ptr = box_ptr,
        .vtable = &.{
            .close = vt.close,
            .first = vt.first,
            .last = vt.last,
            .next = vt.next,
            .prev = vt.prev,
            .seek_at_or_after = vt.seekAtOrAfter,
            .seek_at_or_before = vt.seekAtOrBefore,
            .set_upper_bound = if (@hasDecl(Handle, "setUpperBound")) vt.setUpperBound else null,
            .set_keys_only = if (@hasDecl(Handle, "setKeysOnly")) vt.setKeysOnly else null,
            .set_verified_keys = if (@hasDecl(Handle, "setVerifiedKeys")) vt.setVerifiedKeys else null,
            .set_length_only = if (@hasDecl(Handle, "setLengthOnly") and @hasDecl(Handle, "lastValueLen")) vt.setLengthOnly else null,
            .last_value_len = if (@hasDecl(Handle, "setLengthOnly") and @hasDecl(Handle, "lastValueLen")) vt.lastValueLen else null,
            .bound_persisted_run_block_residency = if (@hasDecl(Handle, "boundPersistedRunBlockResidency")) vt.boundPersistedRunBlockResidency else null,
        },
    };
}

pub fn readTxnFrom(allocator: Allocator, handle: anytype) !ReadTxn {
    return readTxnFromWithParent(allocator, handle, null);
}

fn readTxnFromWithParent(allocator: Allocator, handle: anytype, parent_release: ?ParentRelease) anyerror!ReadTxn {
    const Handle = @TypeOf(handle);
    const wrapper_box_allocator = wrapperBoxAllocator(allocator);
    const box_ptr = try allocParentBox(wrapper_box_allocator, handle);
    box_ptr.parent_release = parent_release;

    const vt = struct {
        fn unbox(ptr: *anyopaque) *ParentBox(Handle) {
            return @ptrCast(@alignCast(ptr));
        }

        fn snapshotPrefixCacheKey(ptr: *anyopaque, prefix: []const u8, dst: []u8) ?[]const u8 {
            return unbox(ptr).handle.snapshotPrefixCacheKey(prefix, dst);
        }

        fn snapshotCacheKey(ptr: *anyopaque, dst: []u8) ?[]const u8 {
            return unbox(ptr).handle.snapshotCacheKey(dst);
        }

        fn decodedResultsNamespace(ptr: *anyopaque) ?[]const u8 {
            return unbox(ptr).handle.decodedResultsNamespace();
        }

        fn canReuseDecodedResults(ptr: *anyopaque) bool {
            return unbox(ptr).handle.canReuseDecodedResults();
        }

        fn abort(_: Allocator, ptr: *anyopaque) void {
            unbox(ptr).requestAbort();
        }

        fn get(ptr: *anyopaque, key: []const u8) anyerror![]const u8 {
            return try unbox(ptr).handle.get(key);
        }

        pub fn getManySorted(ptr: *anyopaque, keys: []const []const u8, values: []?[]const u8) anyerror!void {
            if (keys.len != values.len) return error.InvalidBatch;
            if (@hasDecl(Handle, "getManySorted")) {
                return try unbox(ptr).handle.getManySorted(keys, values);
            }
            for (keys, 0..) |key, i| {
                values[i] = unbox(ptr).handle.get(key) catch |err| blk: {
                    if (err == error.NotFound) break :blk null;
                    return err;
                };
            }
        }

        pub fn openCursor(alloc: Allocator, ptr: *anyopaque) anyerror!Cursor {
            const parent = unbox(ptr);
            try parent.retainChild();
            errdefer parent.releaseChild();
            var cursor = try parent.handle.openCursor();
            errdefer cursor.close();
            return try cursorFromWithParent(alloc, cursor, parentReleaseFor(parent));
        }

        fn bindSnapshot(ptr: *anyopaque, retention: SnapshotRetention) anyerror!void {
            const root = unbox(ptr);
            if (root.parent_release != null or root.retention.readers != null or root.child_count != 0 or
                root.owner_closed or root.finalizing) return error.InvalidArgument;
            root.retention = retention;
        }

        pub fn forkRead(alloc: Allocator, ptr: *anyopaque) anyerror!ReadTxn {
            const parent = unbox(ptr);
            try parent.retainChild();
            defer parent.releaseChild();
            // Forks pin the original immutable owner, never their immediate
            // scratch handle. Repeated fork/close therefore retains constant
            // ownership depth and cannot recurse through an unbounded chain.
            const anchor = parent.parent_release orelse parentReleaseFor(parent);
            try anchor.retain_snapshot(anchor.ptr);
            errdefer anchor.release(anchor.ptr);
            var forked = try parent.handle.forkBorrowedRead();
            errdefer forked.abort();
            return readTxnFromWithParent(alloc, forked, anchor);
        }

        pub fn openReadScope(alloc: Allocator, ptr: *anyopaque) anyerror!ReadScope {
            const parent = unbox(ptr);
            try parent.retainChild();
            errdefer parent.releaseChild();
            var scope = try parent.handle.openReadScope(alloc);
            errdefer scope.close();
            return readScopeFromWithParent(alloc, scope, parentReleaseFor(parent));
        }
    };

    return .{
        .allocator = wrapper_box_allocator,
        .ptr = box_ptr,
        .identity = newReadTransactionIdentity(),
        .vtable = &.{
            .snapshot_prefix_cache_key = if (@hasDecl(Handle, "snapshotPrefixCacheKey")) vt.snapshotPrefixCacheKey else null,
            .snapshot_cache_key = if (@hasDecl(Handle, "snapshotCacheKey")) vt.snapshotCacheKey else null,
            .decoded_results_namespace = if (@hasDecl(Handle, "decodedResultsNamespace")) vt.decodedResultsNamespace else null,
            .can_reuse_decoded_results = if (@hasDecl(Handle, "canReuseDecodedResults")) vt.canReuseDecodedResults else null,
            .abort = vt.abort,
            .get = vt.get,
            .get_many_sorted = vt.getManySorted,
            .open_cursor = vt.openCursor,
            .bind_snapshot = vt.bindSnapshot,
            .fork_read = if (@hasDecl(Handle, "forkBorrowedRead")) vt.forkRead else null,
            .open_read_scope = if (@hasDecl(Handle, "openReadScope")) vt.openReadScope else null,
        },
    };
}

pub fn probeTxnFrom(allocator: Allocator, handle: anytype) !ProbeTxn {
    const Handle = @TypeOf(handle);
    const wrapper_box_allocator = wrapperBoxAllocator(allocator);
    const box_ptr = try allocBox(wrapper_box_allocator, handle);

    const vt = struct {
        fn unbox(ptr: *anyopaque) *Box(Handle) {
            return @ptrCast(@alignCast(ptr));
        }

        fn abort(_: Allocator, ptr: *anyopaque) void {
            const state = unbox(ptr);
            const box_allocator = state.allocator;
            state.handle.abort();
            box_allocator.destroy(state);
        }

        fn releaseResults(ptr: *anyopaque) void {
            unbox(ptr).handle.releaseResults();
        }

        fn get(ptr: *anyopaque, key: []const u8) anyerror![]const u8 {
            return try unbox(ptr).handle.get(key);
        }

        fn contains(ptr: *anyopaque, key: []const u8) anyerror!bool {
            return try unbox(ptr).handle.contains(key);
        }

        pub fn getLeased(ptr: *anyopaque, key: []const u8) anyerror![]const u8 {
            if (@hasDecl(Handle, "getLeased")) return try unbox(ptr).handle.getLeased(key);
            return try unbox(ptr).handle.get(key);
        }

        pub fn getManySorted(ptr: *anyopaque, keys: []const []const u8, values: []?[]const u8) anyerror!void {
            if (keys.len != values.len) return error.InvalidBatch;
            if (@hasDecl(Handle, "getManySorted")) {
                return try unbox(ptr).handle.getManySorted(keys, values);
            }
            for (keys, 0..) |key, i| {
                values[i] = unbox(ptr).handle.get(key) catch |err| blk: {
                    if (err == error.NotFound) break :blk null;
                    return err;
                };
            }
        }

        pub fn getManySortedWithBlockCacheAdmission(
            ptr: *anyopaque,
            keys: []const []const u8,
            values: []?[]const u8,
            admission: backend_types.Namespace.BlockCacheAdmission,
        ) anyerror!void {
            if (@hasDecl(Handle, "getManySortedWithBlockCacheAdmission")) {
                return try unbox(ptr).handle.getManySortedWithBlockCacheAdmission(keys, values, admission);
            }
            return try getManySorted(ptr, keys, values);
        }
    };

    return .{
        .allocator = wrapper_box_allocator,
        .ptr = box_ptr,
        .vtable = &.{
            .get_many_sorted_is_atomic = @hasDecl(Handle, "get_many_sorted_is_atomic") and Handle.get_many_sorted_is_atomic,
            .abort = vt.abort,
            .release_results = if (@hasDecl(Handle, "releaseResults")) vt.releaseResults else null,
            .get = vt.get,
            .contains = if (@hasDecl(Handle, "contains")) vt.contains else null,
            .get_leased = vt.getLeased,
            .get_many_sorted = vt.getManySorted,
            .get_many_sorted_with_block_cache_admission = vt.getManySortedWithBlockCacheAdmission,
        },
    };
}

pub fn currentScanTxnFrom(allocator: Allocator, handle: anytype) !CurrentScanTxn {
    const Handle = @TypeOf(handle);
    const wrapper_box_allocator = wrapperBoxAllocator(allocator);
    const box_ptr = try allocParentBox(wrapper_box_allocator, handle);

    const vt = struct {
        fn unbox(ptr: *anyopaque) *ParentBox(Handle) {
            return @ptrCast(@alignCast(ptr));
        }

        fn abort(_: Allocator, ptr: *anyopaque) void {
            unbox(ptr).requestAbort();
        }

        pub fn openCursor(alloc: Allocator, ptr: *anyopaque) anyerror!Cursor {
            const parent = unbox(ptr);
            try parent.retainChild();
            errdefer parent.releaseChild();
            var cursor = try parent.handle.openCursor();
            errdefer cursor.close();
            return try cursorFromWithParent(alloc, cursor, parentReleaseFor(parent));
        }
    };

    return .{
        .allocator = wrapper_box_allocator,
        .ptr = box_ptr,
        .vtable = &.{
            .abort = vt.abort,
            .open_cursor = vt.openCursor,
        },
    };
}

pub fn namespaceReadTxnFrom(
    allocator: Allocator,
    handle: anytype,
    comptime LocalNamespace: type,
    comptime mapNamespace: fn (backend_types.Namespace) anyerror!LocalNamespace,
) !NamespaceReadTxn {
    const Handle = @TypeOf(handle);
    const wrapper_box_allocator = wrapperBoxAllocator(allocator);
    const box_ptr = try allocParentBox(wrapper_box_allocator, handle);

    const vt = struct {
        fn unbox(ptr: *anyopaque) *ParentBox(Handle) {
            return @ptrCast(@alignCast(ptr));
        }

        fn abort(_: Allocator, ptr: *anyopaque) void {
            unbox(ptr).requestAbort();
        }

        fn pinValue(ptr: *anyopaque, namespace: backend_types.Namespace, key: []const u8) anyerror!?PinnedValue {
            return try unbox(ptr).handle.pinValue(try mapNamespace(namespace), key);
        }

        fn get(ptr: *anyopaque, namespace: backend_types.Namespace, key: []const u8) anyerror![]const u8 {
            return try unbox(ptr).handle.get(try mapNamespace(namespace), key);
        }

        pub fn getManySorted(ptr: *anyopaque, namespace: backend_types.Namespace, keys: []const []const u8, values: []?[]const u8) anyerror!void {
            if (keys.len != values.len) return error.InvalidBatch;
            if (@hasDecl(Handle, "getManySorted")) {
                return try unbox(ptr).handle.getManySorted(try mapNamespace(namespace), keys, values);
            }
            for (keys, 0..) |key, i| {
                values[i] = unbox(ptr).handle.get(try mapNamespace(namespace), key) catch |err| blk: {
                    if (err == error.NotFound) break :blk null;
                    return err;
                };
            }
        }

        pub fn openCursor(alloc: Allocator, ptr: *anyopaque, namespace: backend_types.Namespace) anyerror!Cursor {
            const parent = unbox(ptr);
            try parent.retainChild();
            errdefer parent.releaseChild();
            var cursor = try parent.handle.openCursor(try mapNamespace(namespace));
            errdefer cursor.close();
            return try cursorFromWithParent(alloc, cursor, parentReleaseFor(parent));
        }
    };

    return .{
        .allocator = wrapper_box_allocator,
        .ptr = box_ptr,
        .vtable = &.{
            .abort = vt.abort,
            .pin_value = if (@hasDecl(Handle, "pinValue")) vt.pinValue else null,
            .get = vt.get,
            .get_many_sorted = vt.getManySorted,
            .open_cursor = if (@hasDecl(Handle, "openCursor")) vt.openCursor else null,
        },
    };
}

pub fn writeTxnFrom(allocator: Allocator, handle: anytype) !WriteTxn {
    const Handle = @TypeOf(handle);
    const wrapper_box_allocator = wrapperBoxAllocator(allocator);
    const box_ptr = try allocParentBox(wrapper_box_allocator, handle);

    const vt = struct {
        fn unbox(ptr: *anyopaque) *ParentBox(Handle) {
            return @ptrCast(@alignCast(ptr));
        }

        fn abort(_: Allocator, ptr: *anyopaque) void {
            unbox(ptr).requestAbort();
        }

        fn commit(_: Allocator, ptr: *anyopaque) anyerror!void {
            try unbox(ptr).commit();
        }

        fn get(ptr: *anyopaque, key: []const u8) anyerror![]const u8 {
            return try unbox(ptr).handle.get(key);
        }

        fn contains(ptr: *anyopaque, key: []const u8) anyerror!bool {
            return unbox(ptr).handle.contains(key);
        }

        pub fn getManySorted(ptr: *anyopaque, keys: []const []const u8, values: []?[]const u8) anyerror!void {
            if (keys.len != values.len) return error.InvalidBatch;
            if (@hasDecl(Handle, "getManySorted")) {
                return try unbox(ptr).handle.getManySorted(keys, values);
            }
            for (keys, 0..) |key, i| {
                values[i] = unbox(ptr).handle.get(key) catch |err| blk: {
                    if (err == error.NotFound) break :blk null;
                    return err;
                };
            }
        }

        fn hasPrefix(ptr: *anyopaque, prefix: []const u8) anyerror!bool {
            return try unbox(ptr).handle.hasPrefix(prefix);
        }

        fn put(ptr: *anyopaque, key: []const u8, value: []const u8) anyerror!void {
            try unbox(ptr).handle.put(key, value);
        }

        fn delete(ptr: *anyopaque, key: []const u8) anyerror!void {
            try unbox(ptr).handle.delete(key);
        }

        pub fn openReadScope(alloc: Allocator, ptr: *anyopaque) anyerror!ReadScope {
            const parent = unbox(ptr);
            try parent.retainChild();
            errdefer parent.releaseChild();
            var scope = try parent.handle.openReadScope(alloc);
            errdefer scope.close();
            return readScopeFromWithParent(alloc, scope, parentReleaseFor(parent));
        }

        pub fn openCursor(alloc: Allocator, ptr: *anyopaque) anyerror!Cursor {
            const parent = unbox(ptr);
            try parent.retainChild();
            errdefer parent.releaseChild();
            var cursor = try parent.handle.openCursor();
            errdefer cursor.close();
            return try cursorFromWithParent(alloc, cursor, parentReleaseFor(parent));
        }

        pub fn deleteIndexCatalogScope(ptr: *anyopaque, scope: []const u8) anyerror!void {
            return unbox(ptr).handle.deleteIndexCatalogScope(scope);
        }

        pub fn putIndexCatalogBatch(ptr: *anyopaque, scope: []const u8, mutations: []const @import("native_catalog_backend.zig").Mutation) anyerror!void {
            return unbox(ptr).handle.putIndexCatalogBatch(scope, mutations);
        }

        pub fn getIndexCatalogAlloc(ptr: *anyopaque, value_allocator: Allocator, scope: []const u8, namespace: ?[]const u8, key: []const u8) anyerror!?[]u8 {
            return unbox(ptr).handle.getIndexCatalogAlloc(value_allocator, scope, namespace, key);
        }
    };

    return .{
        .allocator = wrapper_box_allocator,
        .ptr = box_ptr,
        .vtable = &.{
            .abort = vt.abort,
            .commit = vt.commit,
            .get = vt.get,
            .contains = if (@hasDecl(Handle, "contains")) vt.contains else null,
            .get_many_sorted = vt.getManySorted,
            .has_prefix = if (@hasDecl(Handle, "hasPrefix")) vt.hasPrefix else null,
            .put = vt.put,
            .delete = vt.delete,
            .open_cursor = vt.openCursor,
            .open_read_scope = if (@hasDecl(Handle, "openReadScope")) vt.openReadScope else null,
            .put_index_catalog = if (@hasDecl(Handle, "putIndexCatalogBatch")) vt.putIndexCatalogBatch else null,
            .get_index_catalog = if (@hasDecl(Handle, "getIndexCatalogAlloc")) vt.getIndexCatalogAlloc else null,
            .delete_index_catalog_scope = if (@hasDecl(Handle, "deleteIndexCatalogScope")) vt.deleteIndexCatalogScope else null,
        },
    };
}

pub fn namespaceWriteTxnFrom(
    allocator: Allocator,
    handle: anytype,
    comptime LocalNamespace: type,
    comptime mapNamespace: fn (backend_types.Namespace) anyerror!LocalNamespace,
) !NamespaceWriteTxn {
    const Handle = @TypeOf(handle);
    const wrapper_box_allocator = wrapperBoxAllocator(allocator);
    const box_ptr = try allocParentBox(wrapper_box_allocator, handle);

    const vt = struct {
        fn unbox(ptr: *anyopaque) *ParentBox(Handle) {
            return @ptrCast(@alignCast(ptr));
        }

        fn abort(_: Allocator, ptr: *anyopaque) void {
            unbox(ptr).requestAbort();
        }

        fn commit(_: Allocator, ptr: *anyopaque) anyerror!void {
            try unbox(ptr).commit();
        }

        fn pinValue(ptr: *anyopaque, namespace: backend_types.Namespace, key: []const u8) anyerror!?PinnedValue {
            return try unbox(ptr).handle.pinValue(try mapNamespace(namespace), key);
        }

        fn get(ptr: *anyopaque, namespace: backend_types.Namespace, key: []const u8) anyerror![]const u8 {
            return try unbox(ptr).handle.get(try mapNamespace(namespace), key);
        }

        pub fn getManySorted(ptr: *anyopaque, namespace: backend_types.Namespace, keys: []const []const u8, values: []?[]const u8) anyerror!void {
            try unbox(ptr).handle.getManySorted(try mapNamespace(namespace), keys, values);
        }

        fn tryAdopt(ptr: *anyopaque, namespace: backend_types.Namespace, key: []const u8, owner: Allocator, bytes: *[]u8) anyerror!bool {
            return try unbox(ptr).handle.tryAdopt(try mapNamespace(namespace), key, owner, bytes);
        }

        fn put(ptr: *anyopaque, namespace: backend_types.Namespace, key: []const u8, value: []const u8) anyerror!void {
            try unbox(ptr).handle.put(try mapNamespace(namespace), key, value);
        }

        pub fn appendPut(ptr: *anyopaque, namespace: backend_types.Namespace, key: []const u8, value: []const u8) anyerror!void {
            try unbox(ptr).handle.appendPut(try mapNamespace(namespace), key, value);
        }

        fn delete(ptr: *anyopaque, namespace: backend_types.Namespace, key: []const u8) anyerror!void {
            try unbox(ptr).handle.delete(try mapNamespace(namespace), key);
        }

        pub fn openCursor(alloc: Allocator, ptr: *anyopaque, namespace: backend_types.Namespace) anyerror!Cursor {
            const parent = unbox(ptr);
            try parent.retainChild();
            errdefer parent.releaseChild();
            var cursor = try parent.handle.openCursor(try mapNamespace(namespace));
            errdefer cursor.close();
            return try cursorFromWithParent(alloc, cursor, parentReleaseFor(parent));
        }

        pub fn setDurable(ptr: *anyopaque, durable: bool) void {
            unbox(ptr).handle.setDurable(durable);
        }

        pub fn pendingMutations(alloc: Allocator, ptr: *anyopaque) anyerror![]const PendingMutation {
            const raw = unbox(ptr).handle.pendingMutations();
            const out = try alloc.alloc(PendingMutation, raw.len);
            for (raw, out) |m, *o| o.* = .{ .namespace = m.namespace, .key = m.key, .value = m.value, .is_delete = m.is_delete };
            return out;
        }
    };

    return .{
        .allocator = wrapper_box_allocator,
        .ptr = box_ptr,
        .vtable = &.{
            .abort = vt.abort,
            .commit = vt.commit,
            .pin_value = if (@hasDecl(Handle, "pinValue")) vt.pinValue else null,
            .get = vt.get,
            .get_many_sorted = if (@hasDecl(Handle, "getManySorted")) vt.getManySorted else null,
            .put = vt.put,
            .try_adopt = if (@hasDecl(Handle, "tryAdopt")) vt.tryAdopt else null,
            .append_put = if (@hasDecl(Handle, "appendPut")) vt.appendPut else null,
            .delete = vt.delete,
            .open_cursor = if (@hasDecl(Handle, "openCursor")) vt.openCursor else null,
            .set_durable = if (@hasDecl(Handle, "setDurable")) vt.setDurable else null,
            .pending_mutations = if (@hasDecl(Handle, "pendingMutations")) vt.pendingMutations else null,
        },
    };
}

pub fn batchFrom(allocator: Allocator, handle: anytype) !Batch {
    const Handle = @TypeOf(handle);
    const wrapper_box_allocator = wrapperBoxAllocator(allocator);
    const box_ptr = try allocParentBox(wrapper_box_allocator, handle);

    const vt = struct {
        fn unbox(ptr: *anyopaque) *ParentBox(Handle) {
            return @ptrCast(@alignCast(ptr));
        }

        fn abort(_: Allocator, ptr: *anyopaque) void {
            unbox(ptr).requestAbort();
        }

        fn commit(_: Allocator, ptr: *anyopaque) anyerror!void {
            try unbox(ptr).commit();
        }

        /// Mirrors `ParentBox.commit`'s close guard, but the fsync-durability
        /// wait moves into the returned ticket instead of running here. If
        /// `Handle.commitStaged` itself fails synchronously, `finalizing` is
        /// rolled back and the box is left alone, exactly like `commit`'s
        /// error path (the caller may still call `abort`). Once a ticket is
        /// handed out, the parent box is torn down only from the ticket's
        /// `wait` callback below, whether that wait succeeds or fails.
        fn commitStaged(ticket_allocator: Allocator, ptr: *anyopaque) anyerror!Ticket {
            const parent = unbox(ptr);
            platform.sync.lockYielding(&parent.mutex);
            if (parent.owner_closed or parent.finalizing) {
                parent.mutex.unlock();
                return error.TransactionClosed;
            }
            if (parent.child_count != 0) {
                parent.mutex.unlock();
                return error.TransactionCursorActive;
            }
            parent.finalizing = true;
            parent.mutex.unlock();

            errdefer {
                platform.sync.lockYielding(&parent.mutex);
                parent.finalizing = false;
                parent.mutex.unlock();
            }
            const TicketBox = struct {
                parent: *ParentBox(Handle),
                payload: @typeInfo(@typeInfo(@TypeOf(Handle.commitStaged)).@"fn".return_type.?).error_union.payload,
            };
            const box = try ticket_allocator.create(TicketBox);
            errdefer ticket_allocator.destroy(box);
            const payload = try parent.handle.commitStaged();
            box.* = .{ .parent = parent, .payload = payload };
            return .{
                .allocator = ticket_allocator,
                .ptr = box,
                .wait_fn = struct {
                    fn run(alloc: Allocator, raw: *anyopaque) anyerror!void {
                        const typed: *TicketBox = @ptrCast(@alignCast(raw));
                        const boxed_parent = typed.parent;
                        const parent_allocator = boxed_parent.allocator;
                        defer alloc.destroy(typed);
                        defer parent_allocator.destroy(boxed_parent);
                        typed.payload.wait() catch |err| {
                            // (See the matching catch in `wait_sequence_fn`
                            // below -- same contract, different return type.)
                            // On success `payload.wait` (the backend's own
                            // staged-commit type) already released/freed
                            // everything it owns. On failure it deliberately
                            // leaves the handle exactly as `commitStaged`
                            // left it -- abortable, not yet torn down -- so
                            // `OutcomeUnknown`/a rejected apply does not leak
                            // the pending-write state. Finish that abort here
                            // instead of in `Batch.abort` (which cannot reach
                            // it any more: the caller's `backend_erased.Batch`
                            // was already pointed at the inert `consumed_vtable`
                            // once this ticket was handed out).
                            boxed_parent.handle.abort();
                            return err;
                        };
                    }
                }.run,
                // Regression-B test hook: only when `Handle.commitStaged`'s
                // own result type (`@TypeOf(payload)`, Lite's `StagedCommit`)
                // actually exposes `waitSequence` -- currently always true,
                // since Lite is the only `Handle` with `commitStaged` at
                // all, but guarded the same way every other optional vtable
                // entry above is, in case that ever changes.
                .wait_sequence_fn = if (@hasDecl(@TypeOf(payload), "waitSequence")) struct {
                    fn run(alloc: Allocator, raw: *anyopaque) anyerror!u64 {
                        const typed: *TicketBox = @ptrCast(@alignCast(raw));
                        const boxed_parent = typed.parent;
                        const parent_allocator = boxed_parent.allocator;
                        defer alloc.destroy(typed);
                        defer parent_allocator.destroy(boxed_parent);
                        return typed.payload.waitSequence() catch |err| {
                            boxed_parent.handle.abort();
                            return err;
                        };
                    }
                }.run else null,
            };
        }

        fn get(ptr: *anyopaque, key: []const u8) anyerror![]const u8 {
            return try unbox(ptr).handle.get(key);
        }

        pub fn containsManySorted(ptr: *anyopaque, keys: []const []const u8, present: []bool) anyerror!void {
            return unbox(ptr).handle.containsManySorted(keys, present);
        }

        pub fn getManySorted(ptr: *anyopaque, keys: []const []const u8, values: []?[]const u8) anyerror!void {
            if (@hasDecl(Handle, "getManySorted")) {
                return try unbox(ptr).handle.getManySorted(keys, values);
            }
            for (keys, 0..) |key, i| {
                values[i] = unbox(ptr).handle.get(key) catch |err| blk: {
                    if (err == error.NotFound) break :blk null;
                    return err;
                };
            }
        }

        fn hasPrefix(ptr: *anyopaque, prefix: []const u8) anyerror!bool {
            return try unbox(ptr).handle.hasPrefix(prefix);
        }

        fn put(ptr: *anyopaque, key: []const u8, value: []const u8) anyerror!void {
            try unbox(ptr).handle.put(key, value);
        }

        pub fn appendPut(ptr: *anyopaque, key: []const u8, value: []const u8) anyerror!void {
            try unbox(ptr).handle.appendPut(key, value);
        }

        fn delete(ptr: *anyopaque, key: []const u8) anyerror!void {
            try unbox(ptr).handle.delete(key);
        }

        pub fn openCursor(alloc: Allocator, ptr: *anyopaque) anyerror!Cursor {
            const parent = unbox(ptr);
            try parent.retainChild();
            errdefer parent.releaseChild();
            var cursor = try parent.handle.openCursor();
            errdefer cursor.close();
            return try cursorFromWithParent(alloc, cursor, parentReleaseFor(parent));
        }

        pub fn setReplayOpaque(ptr: *anyopaque, sequence: u64, payload: []const u8) anyerror!void {
            if (@hasDecl(Handle, "setReplayOpaque")) {
                return try unbox(ptr).handle.setReplayOpaque(sequence, payload);
            }
            return error.Unsupported;
        }

        pub fn setQueuedParticipant(ptr: *anyopaque, participant: @import("commit_participant.zig").Queued) anyerror!void {
            return unbox(ptr).handle.setQueuedParticipant(participant);
        }

        pub fn setDagSourceImage(ptr: *anyopaque, image: Batch.DagSourceImage) anyerror!void {
            return unbox(ptr).handle.setDagSourceImage(image);
        }

        pub fn setCommitParticipant(ptr: *anyopaque, participant: @import("commit_participant.zig").Participant) anyerror!void {
            return unbox(ptr).handle.setCommitParticipant(participant);
        }

        pub fn putIndexCatalogBatch(ptr: *anyopaque, scope: []const u8, mutations: []const @import("native_catalog_backend.zig").Mutation) anyerror!void {
            return unbox(ptr).handle.putIndexCatalogBatch(scope, mutations);
        }

        pub fn getIndexCatalogAlloc(ptr: *anyopaque, value_allocator: Allocator, scope: []const u8, namespace: ?[]const u8, key: []const u8) anyerror!?[]u8 {
            return unbox(ptr).handle.getIndexCatalogAlloc(value_allocator, scope, namespace, key);
        }
    };

    return .{
        .allocator = wrapper_box_allocator,
        .ptr = box_ptr,
        .vtable = &.{
            .abort = vt.abort,
            .commit = vt.commit,
            .commit_staged = if (@hasDecl(Handle, "commitStaged")) vt.commitStaged else null,
            .get = vt.get,
            .get_many_sorted = vt.getManySorted,
            .has_prefix = if (@hasDecl(Handle, "hasPrefix")) vt.hasPrefix else null,
            .put = vt.put,
            .append_put = if (@hasDecl(Handle, "appendPut")) vt.appendPut else null,
            .delete = vt.delete,
            .open_cursor = if (@hasDecl(Handle, "openCursor")) vt.openCursor else null,
            .set_replay_opaque = if (@hasDecl(Handle, "setReplayOpaque")) vt.setReplayOpaque else null,
            .set_queued_participant = if (@hasDecl(Handle, "setQueuedParticipant")) vt.setQueuedParticipant else null,
            .set_commit_participant = if (@hasDecl(Handle, "setCommitParticipant")) vt.setCommitParticipant else null,
            .set_dag_source_image = if (@hasDecl(Handle, "setDagSourceImage")) vt.setDagSourceImage else null,
            .contains_many_sorted = if (@hasDecl(Handle, "containsManySorted")) vt.containsManySorted else null,
            .put_index_catalog = if (@hasDecl(Handle, "putIndexCatalogBatch")) vt.putIndexCatalogBatch else null,
            .get_index_catalog = if (@hasDecl(Handle, "getIndexCatalogAlloc")) vt.getIndexCatalogAlloc else null,
        },
    };
}

pub fn namespaceBatchFrom(
    allocator: Allocator,
    handle: anytype,
    comptime LocalNamespace: type,
    comptime mapNamespace: fn (backend_types.Namespace) anyerror!LocalNamespace,
) !NamespaceBatch {
    const Handle = @TypeOf(handle);
    const wrapper_box_allocator = wrapperBoxAllocator(allocator);
    const box_ptr = try allocBox(wrapper_box_allocator, handle);

    const vt = struct {
        fn unbox(ptr: *anyopaque) *Box(Handle) {
            return @ptrCast(@alignCast(ptr));
        }

        fn abort(_: Allocator, ptr: *anyopaque) void {
            const state = unbox(ptr);
            const box_allocator = state.allocator;
            state.handle.abort();
            box_allocator.destroy(state);
        }

        fn commit(_: Allocator, ptr: *anyopaque) anyerror!void {
            const state = unbox(ptr);
            const box_allocator = state.allocator;
            try state.handle.commit();
            box_allocator.destroy(state);
        }

        fn get(ptr: *anyopaque, namespace: backend_types.Namespace, key: []const u8) anyerror![]const u8 {
            return try unbox(ptr).handle.get(try mapNamespace(namespace), key);
        }

        pub fn getManySorted(ptr: *anyopaque, namespace: backend_types.Namespace, keys: []const []const u8, values: []?[]const u8) anyerror!void {
            try unbox(ptr).handle.getManySorted(try mapNamespace(namespace), keys, values);
        }

        fn put(ptr: *anyopaque, namespace: backend_types.Namespace, key: []const u8, value: []const u8) anyerror!void {
            try unbox(ptr).handle.put(try mapNamespace(namespace), key, value);
        }

        pub fn appendPut(ptr: *anyopaque, namespace: backend_types.Namespace, key: []const u8, value: []const u8) anyerror!void {
            try unbox(ptr).handle.appendPut(try mapNamespace(namespace), key, value);
        }

        fn delete(ptr: *anyopaque, namespace: backend_types.Namespace, key: []const u8) anyerror!void {
            try unbox(ptr).handle.delete(try mapNamespace(namespace), key);
        }

        pub fn stagedBytes(ptr: *anyopaque) anyerror!u64 {
            const inner = &unbox(ptr).handle;
            if (comptime @hasDecl(Handle, "stagedLogicalBytes")) return inner.stagedLogicalBytes();
            return try inner.stagedBytes() orelse error.Unsupported;
        }

        pub fn pendingMutations(alloc: Allocator, ptr: *anyopaque) anyerror![]const PendingMutation {
            const raw = unbox(ptr).handle.pendingMutations();
            const out = try alloc.alloc(PendingMutation, raw.len);
            for (raw, out) |m, *o| o.* = .{ .namespace = m.namespace, .key = m.key, .value = m.value, .is_delete = m.is_delete };
            return out;
        }
    };

    const has_staged = comptime @hasDecl(Handle, "stagedLogicalBytes") or @hasDecl(Handle, "stagedBytes");
    return .{
        .allocator = wrapper_box_allocator,
        .ptr = box_ptr,
        .vtable = &.{
            .abort = vt.abort,
            .commit = vt.commit,
            .get = vt.get,
            .get_many_sorted = if (@hasDecl(Handle, "getManySorted")) vt.getManySorted else null,
            .put = vt.put,
            .append_put = if (@hasDecl(Handle, "appendPut")) vt.appendPut else null,
            .delete = vt.delete,
            .staged_bytes = if (has_staged) vt.stagedBytes else null,
            .pending_mutations = if (@hasDecl(Handle, "pendingMutations")) vt.pendingMutations else null,
        },
    };
}

pub fn storeFrom(allocator: Allocator, handle: anytype) !Store {
    const Handle = @TypeOf(handle);
    const wrapper_box_allocator = wrapperBoxAllocator(allocator);
    const box_ptr = try allocBox(wrapper_box_allocator, handle);

    const vt = struct {
        fn unbox(ptr: *anyopaque) *Box(Handle) {
            return @ptrCast(@alignCast(ptr));
        }

        pub fn deinit(_: Allocator, ptr: *anyopaque) void {
            const state = unbox(ptr);
            const box_allocator = state.allocator;
            box_allocator.destroy(state);
        }

        fn capabilities(ptr: *anyopaque) backend_types.Capabilities {
            return unbox(ptr).handle.capabilities();
        }

        fn beginAuthorityProbe(alloc: Allocator, ptr: *anyopaque) anyerror!ProbeTxn {
            if (Handle == Store) return unbox(ptr).handle.beginAuthorityProbe();
            var probe = try unbox(ptr).handle.beginAuthorityProbe();
            errdefer probe.abort();
            return probeTxnFrom(alloc, probe);
        }

        fn beginRead(alloc: Allocator, ptr: *anyopaque) anyerror!ReadTxn {
            var opened = try unbox(ptr).handle.beginRead();
            errdefer opened.abort();
            return try readTxnFrom(alloc, opened);
        }

        pub fn beginReadWithBlockCacheAdmission(alloc: Allocator, ptr: *anyopaque, admission: backend_types.Namespace.BlockCacheAdmission) anyerror!ReadTxn {
            if (Handle == Store) {
                return try unbox(ptr).handle.beginReadWithBlockCacheAdmission(admission);
            }
            var opened = try unbox(ptr).handle.beginReadWithBlockCacheAdmission(admission);
            errdefer opened.abort();
            return try readTxnFrom(alloc, opened);
        }

        pub fn beginProbe(alloc: Allocator, ptr: *anyopaque) anyerror!ProbeTxn {
            if (Handle == Store) {
                return try unbox(ptr).handle.beginProbe();
            }
            if (@hasDecl(Handle, "beginProbe")) {
                var opened = try unbox(ptr).handle.beginProbe();
                errdefer opened.abort();
                return try probeTxnFrom(alloc, opened);
            }
            var opened = try unbox(ptr).handle.beginRead();
            errdefer opened.abort();
            return try probeTxnFrom(alloc, opened);
        }

        pub fn beginProbeWithBlockCacheAdmission(alloc: Allocator, ptr: *anyopaque, admission: backend_types.Namespace.BlockCacheAdmission) anyerror!ProbeTxn {
            if (Handle == Store) {
                return try unbox(ptr).handle.beginProbeWithBlockCacheAdmission(admission);
            }
            var opened = try unbox(ptr).handle.beginProbeWithBlockCacheAdmission(admission);
            errdefer opened.abort();
            return try probeTxnFrom(alloc, opened);
        }

        pub fn beginCurrentScan(alloc: Allocator, ptr: *anyopaque) anyerror!CurrentScanTxn {
            if (Handle == Store) {
                return try unbox(ptr).handle.beginCurrentScan();
            }
            if (@hasDecl(Handle, "beginCurrentScan")) {
                var opened = try unbox(ptr).handle.beginCurrentScan();
                errdefer opened.abort();
                return try currentScanTxnFrom(alloc, opened);
            }
            var opened = try unbox(ptr).handle.beginRead();
            errdefer opened.abort();
            return try currentScanTxnFrom(alloc, opened);
        }

        pub fn beginReplayLaneScan(alloc: Allocator, ptr: *anyopaque, lane_ordinal: u8, from_sequence: u64) anyerror!CurrentScanTxn {
            if (Handle == Store) {
                return try unbox(ptr).handle.beginReplayLaneScan(lane_ordinal, from_sequence);
            }
            if (@hasDecl(Handle, "beginReplayLaneScan")) {
                var opened = try unbox(ptr).handle.beginReplayLaneScan(lane_ordinal, from_sequence);
                errdefer opened.abort();
                return try currentScanTxnFrom(alloc, opened);
            }
            return try beginCurrentScan(alloc, ptr);
        }

        fn beginWrite(alloc: Allocator, ptr: *anyopaque) anyerror!WriteTxn {
            var opened = try unbox(ptr).handle.beginWrite();
            errdefer opened.abort();
            return try writeTxnFrom(alloc, opened);
        }

        fn beginBatch(alloc: Allocator, ptr: *anyopaque) anyerror!Batch {
            var opened = try unbox(ptr).handle.beginBatch();
            errdefer opened.abort();
            return try batchFrom(alloc, opened);
        }

        pub fn beginBatchWithOptions(alloc: Allocator, ptr: *anyopaque, options: backend_types.BatchOptions) anyerror!Batch {
            if (@hasDecl(Handle, "beginBatchWithOptions")) {
                var opened = try unbox(ptr).handle.beginBatchWithOptions(options);
                errdefer opened.abort();
                return try batchFrom(alloc, opened);
            }
            return try beginBatch(alloc, ptr);
        }

        pub fn sync(ptr: *anyopaque, force: bool) anyerror!void {
            if (Handle == Store) {
                const state = unbox(ptr);
                if (state.handle.vtable.sync) |sync_fn| {
                    return try sync_fn(state.handle.ptr, force);
                }
                return;
            }
            if (@hasDecl(Handle, "sync")) {
                try unbox(ptr).handle.sync(force);
            }
        }

        pub fn syncReplayState(ptr: *anyopaque) anyerror!void {
            if (Handle == Store) {
                const state = unbox(ptr);
                if (state.handle.vtable.sync_replay_state) |sync_replay_state_fn| {
                    return try sync_replay_state_fn(state.handle.ptr);
                }
                if (state.handle.vtable.sync) |sync_fn| {
                    return try sync_fn(state.handle.ptr, false);
                }
                return;
            }
            if (@hasDecl(Handle, "syncReplayState")) {
                try unbox(ptr).handle.syncReplayState();
                return;
            }
            if (@hasDecl(Handle, "sync")) {
                try unbox(ptr).handle.sync(false);
            }
        }

        pub fn beginBulkIngestSession(ptr: *anyopaque) anyerror!void {
            if (@hasDecl(Handle, "beginBulkIngestSession")) {
                try unbox(ptr).handle.beginBulkIngestSession();
            }
        }

        pub fn finishBulkIngestSession(ptr: *anyopaque, options: backend_types.BulkIngestFinishOptions) anyerror!void {
            if (@hasDecl(Handle, "finishBulkIngestSessionWithOptions")) {
                try unbox(ptr).handle.finishBulkIngestSessionWithOptions(options);
            } else if (@hasDecl(Handle, "finishBulkIngestSession")) {
                try unbox(ptr).handle.finishBulkIngestSession();
            }
        }

        fn flushBufferedWrites(ptr: *anyopaque, options: backend_types.BulkIngestFinishOptions) anyerror!void {
            if (Handle == Store) {
                const state = unbox(ptr);
                if (state.handle.vtable.flush_buffered_writes) |flush_buffered_writes| {
                    return try flush_buffered_writes(state.handle.ptr, options);
                }
                return;
            }
            if (@hasDecl(Handle, "flushBufferedWritesWithOptions")) {
                try unbox(ptr).handle.flushBufferedWritesWithOptions(options);
            }
        }

        pub fn abortBulkIngestSession(ptr: *anyopaque) void {
            if (@hasDecl(Handle, "abortBulkIngestSession")) {
                unbox(ptr).handle.abortBulkIngestSession();
            }
        }

        pub fn lastReplaySequence(ptr: *anyopaque, fallback_last: u64) u64 {
            if (@hasDecl(Handle, "lastReplaySequence")) {
                return unbox(ptr).handle.lastReplaySequence(fallback_last);
            }
            return fallback_last;
        }

        pub fn nextReplaySequence(ptr: *anyopaque, fallback_next: u64) u64 {
            if (@hasDecl(Handle, "nextReplaySequence")) {
                return unbox(ptr).handle.nextReplaySequence(fallback_next);
            }
            return fallback_next;
        }

        pub fn adoptionEpoch(ptr: *anyopaque) u64 {
            if (@hasDecl(Handle, "adoptionEpoch")) return unbox(ptr).handle.adoptionEpoch();
            return 0;
        }

        pub fn appendReplayOpaque(alloc: Allocator, ptr: *anyopaque, sequence: u64, payload: []const u8) anyerror!void {
            if (@hasDecl(Handle, "appendReplayOpaque")) {
                return try unbox(ptr).handle.appendReplayOpaque(alloc, sequence, payload);
            }
            return error.Unsupported;
        }

        pub fn iterateReplayFrom(alloc: Allocator, ptr: *anyopaque, from_sequence: u64) anyerror![]ReplayEntry {
            if (@hasDecl(Handle, "iterateReplayFrom")) {
                return try unbox(ptr).handle.iterateReplayFrom(alloc, from_sequence);
            }
            return error.Unsupported;
        }

        pub fn forEachReplayFrom(
            ptr: *anyopaque,
            from_sequence: u64,
            replay_visitor: Store.ReplayVisitor,
        ) anyerror!void {
            var visitor = replay_visitor;
            if (Handle == Store) {
                return try unbox(ptr).handle.forEachReplayFrom(from_sequence, @as(*anyopaque, &visitor), Store.ReplayVisitor.consume);
            } else if (@hasDecl(Handle, "forEachReplayFrom")) {
                return try unbox(ptr).handle.forEachReplayFrom(from_sequence, @as(*anyopaque, &visitor), Store.ReplayVisitor.consume);
            }
            if (@hasDecl(Handle, "iterateReplayFrom")) {
                const state = unbox(ptr);
                const entries = try state.handle.iterateReplayFrom(state.allocator, from_sequence);
                defer {
                    for (entries) |*entry| entry.deinit(state.allocator);
                    state.allocator.free(entries);
                }
                for (entries) |entry| try Store.ReplayVisitor.consume(&visitor, entry.sequence, entry.payload);
                return;
            }
            return error.Unsupported;
        }

        pub fn forEachReplayFromMatchingHintMask(
            ptr: *anyopaque,
            from_sequence: u64,
            required_hint_mask: u8,
            replay_visitor: Store.ReplayVisitor,
        ) anyerror!void {
            var visitor = replay_visitor;
            if (Handle == Store) {
                return try unbox(ptr).handle.forEachReplayFromMatchingHintMask(from_sequence, required_hint_mask, @as(*anyopaque, &visitor), Store.ReplayVisitor.consume);
            } else if (@hasDecl(Handle, "forEachReplayFromMatchingHintMask")) {
                return try unbox(ptr).handle.forEachReplayFromMatchingHintMask(from_sequence, required_hint_mask, @as(*anyopaque, &visitor), Store.ReplayVisitor.consume);
            } else if (@hasDecl(Handle, "forEachReplayLaneFrom")) {
                const lane_ordinal = if (required_hint_mask == 0)
                    internal_keys.replay_all_kind
                else if (replayHintOrdinalFromSingleMask(required_hint_mask)) |ordinal|
                    ordinal
                else
                    return error.Unsupported;
                _ = try unbox(ptr).handle.forEachReplayLaneFrom(lane_ordinal, from_sequence, 0, @as(*anyopaque, &visitor), Store.ReplayVisitor.consume);
                return;
            }
            return error.Unsupported;
        }

        pub fn forEachReplayLaneFrom(
            ptr: *anyopaque,
            lane_ordinal: u8,
            from_sequence: u64,
            max_entries: usize,
            replay_visitor: Store.ReplayVisitor,
        ) anyerror!backend_types.ReplayLaneIterationStats {
            var visitor = replay_visitor;
            if (Handle == Store) {
                return try unbox(ptr).handle.forEachReplayLaneFrom(lane_ordinal, from_sequence, max_entries, @as(*anyopaque, &visitor), Store.ReplayVisitor.consume);
            } else if (@hasDecl(Handle, "forEachReplayLaneFrom")) {
                return try unbox(ptr).handle.forEachReplayLaneFrom(lane_ordinal, from_sequence, max_entries, @as(*anyopaque, &visitor), Store.ReplayVisitor.consume);
            }
            return error.Unsupported;
        }

        pub fn truncateReplayUpTo(alloc: Allocator, ptr: *anyopaque, up_to_sequence: u64) anyerror!void {
            if (@hasDecl(Handle, "truncateReplayUpTo")) {
                return try unbox(ptr).handle.truncateReplayUpTo(alloc, up_to_sequence);
            }
            return error.Unsupported;
        }
    };

    return .{
        .allocator = wrapper_box_allocator,
        .ptr = box_ptr,
        .artifact_protection = if (Handle == Store) handle.artifact_protection else .unclassified,
        .write_serialization = if (Handle == Store)
            handle.writeSerialization()
        else if (@hasDecl(Handle, "writeSerialization"))
            box_ptr.handle.writeSerialization()
        else
            .unsupported,
        .vtable = &.{
            .deinit = vt.deinit,
            .capabilities = vt.capabilities,
            .begin_read = vt.beginRead,
            .begin_read_with_block_cache_admission = if (Handle == Store or @hasDecl(Handle, "beginReadWithBlockCacheAdmission")) vt.beginReadWithBlockCacheAdmission else null,
            .begin_probe = if (Handle == Store or @hasDecl(Handle, "beginProbe")) vt.beginProbe else null,
            .begin_authority_probe = if (Handle == Store or @hasDecl(Handle, "beginAuthorityProbe")) vt.beginAuthorityProbe else null,
            .begin_probe_with_block_cache_admission = if (Handle == Store or @hasDecl(Handle, "beginProbeWithBlockCacheAdmission")) vt.beginProbeWithBlockCacheAdmission else null,
            .begin_current_scan = if (Handle == Store or @hasDecl(Handle, "beginCurrentScan")) vt.beginCurrentScan else null,
            .begin_replay_lane_scan = if (Handle == Store or @hasDecl(Handle, "beginReplayLaneScan")) vt.beginReplayLaneScan else null,
            .begin_write = vt.beginWrite,
            .begin_batch = vt.beginBatch,
            .begin_batch_with_options = vt.beginBatchWithOptions,
            .sync = vt.sync,
            .sync_replay_state = vt.syncReplayState,
            .begin_bulk_ingest_session = vt.beginBulkIngestSession,
            .finish_bulk_ingest_session = vt.finishBulkIngestSession,
            .flush_buffered_writes = vt.flushBufferedWrites,
            .abort_bulk_ingest_session = vt.abortBulkIngestSession,
            .last_replay_sequence = vt.lastReplaySequence,
            .next_replay_sequence = vt.nextReplaySequence,
            .adoption_epoch = vt.adoptionEpoch,
            .append_replay_opaque = vt.appendReplayOpaque,
            .iterate_replay_from = vt.iterateReplayFrom,
            .for_each_replay_from = vt.forEachReplayFrom,
            .for_each_replay_lane_from = vt.forEachReplayLaneFrom,
            .for_each_replay_from_matching_hint_mask = vt.forEachReplayFromMatchingHintMask,
            .truncate_replay_up_to = vt.truncateReplayUpTo,
        },
    };
}

pub fn namespaceStoreFrom(
    allocator: Allocator,
    handle: anytype,
    comptime LocalNamespace: type,
    comptime mapNamespace: fn (backend_types.Namespace) anyerror!LocalNamespace,
) !NamespaceStore {
    const Handle = @TypeOf(handle);
    const HandleDecl = switch (@typeInfo(Handle)) {
        .pointer => |pointer| pointer.child,
        else => Handle,
    };
    const wrapper_box_allocator = wrapperBoxAllocator(allocator);
    const box_ptr = try allocBox(wrapper_box_allocator, handle);

    const vt = struct {
        fn unbox(ptr: *anyopaque) *Box(Handle) {
            return @ptrCast(@alignCast(ptr));
        }

        pub fn deinit(_: Allocator, ptr: *anyopaque) void {
            const state = unbox(ptr);
            const box_allocator = state.allocator;
            box_allocator.destroy(state);
        }

        fn capabilities(ptr: *anyopaque) backend_types.Capabilities {
            return unbox(ptr).handle.capabilities();
        }

        fn beginRead(alloc: Allocator, ptr: *anyopaque) anyerror!NamespaceReadTxn {
            var opened = try unbox(ptr).handle.beginRead();
            errdefer opened.abort();
            return try namespaceReadTxnFrom(alloc, opened, LocalNamespace, mapNamespace);
        }

        pub fn beginProbe(alloc: Allocator, ptr: *anyopaque) anyerror!NamespaceReadTxn {
            if (@hasDecl(HandleDecl, "beginProbe")) {
                var opened = try unbox(ptr).handle.beginProbe();
                errdefer opened.abort();
                return try namespaceReadTxnFrom(alloc, opened, LocalNamespace, mapNamespace);
            }
            return try beginRead(alloc, ptr);
        }

        fn beginWrite(alloc: Allocator, ptr: *anyopaque) anyerror!NamespaceWriteTxn {
            var opened = try unbox(ptr).handle.beginWrite();
            errdefer opened.abort();
            return try namespaceWriteTxnFrom(alloc, opened, LocalNamespace, mapNamespace);
        }

        fn beginBatch(alloc: Allocator, ptr: *anyopaque) anyerror!NamespaceBatch {
            var opened = try unbox(ptr).handle.beginBatch();
            errdefer opened.abort();
            return try namespaceBatchFrom(alloc, opened, LocalNamespace, mapNamespace);
        }

        pub fn beginBatchWithOptions(alloc: Allocator, ptr: *anyopaque, options: backend_types.BatchOptions) anyerror!NamespaceBatch {
            if (@hasDecl(HandleDecl, "beginBatchWithOptions")) {
                var opened = try unbox(ptr).handle.beginBatchWithOptions(options);
                errdefer opened.abort();
                return try namespaceBatchFrom(alloc, opened, LocalNamespace, mapNamespace);
            }
            return try beginBatch(alloc, ptr);
        }
    };

    return .{
        .allocator = wrapper_box_allocator,
        .ptr = box_ptr,
        .vtable = &.{
            .deinit = vt.deinit,
            .capabilities = vt.capabilities,
            .begin_read = vt.beginRead,
            .begin_probe = if (Handle == NamespaceStore or @hasDecl(HandleDecl, "beginProbe")) vt.beginProbe else null,
            .begin_write = vt.beginWrite,
            .begin_batch = vt.beginBatch,
            .begin_batch_with_options = vt.beginBatchWithOptions,
        },
    };
}

test "runtime store erases concrete single-namespace store handles" {
    const MockCursor = struct {
        closed: bool = false,

        pub fn close(self: *@This()) void {
            self.closed = true;
        }

        pub fn first(_: *@This()) !?Entry {
            return .{ .key = "a", .value = "1" };
        }

        pub fn last(_: *@This()) !?Entry {
            return .{ .key = "z", .value = "9" };
        }

        pub fn next(_: *@This()) !?Entry {
            return null;
        }

        pub fn prev(_: *@This()) !?Entry {
            return null;
        }

        pub fn seekAtOrAfter(_: *@This(), key: []const u8) !?Entry {
            return .{ .key = key, .value = "x" };
        }

        pub fn seekAtOrBefore(_: *@This(), key: []const u8) !?Entry {
            return .{ .key = key, .value = "y" };
        }
    };

    const MockRead = struct {
        box_alloc: ?Allocator = null,
        aborted: ?*bool = null,

        pub fn metadataAllocator(self: *const @This(), fallback: Allocator) Allocator {
            return self.box_alloc orelse fallback;
        }
        pub fn abort(self: *@This()) void {
            if (self.aborted) |aborted| aborted.* = true;
        }
        pub fn get(_: *@This(), _: []const u8) ![]const u8 {
            return "r";
        }
        pub fn openCursor(_: *@This()) !MockCursor {
            return .{};
        }
    };

    const MockWrite = struct {
        value: ?[]const u8 = null,

        box_alloc: ?Allocator = null,
        aborted: ?*bool = null,
        pub fn metadataAllocator(self: *const @This(), fallback: Allocator) Allocator {
            return self.box_alloc orelse fallback;
        }
        pub fn abort(self: *@This()) void {
            if (self.aborted) |aborted| aborted.* = true;
        }
        pub fn commit(_: *@This()) !void {}
        pub fn get(self: *@This(), _: []const u8) ![]const u8 {
            return self.value orelse error.NotFound;
        }
        pub fn put(self: *@This(), _: []const u8, value: []const u8) !void {
            self.value = value;
        }
        pub fn delete(self: *@This(), _: []const u8) !void {
            self.value = null;
        }
        pub fn openCursor(_: *@This()) !MockCursor {
            return .{};
        }
    };

    const MockBatch = struct {
        value: ?[]const u8 = null,

        pub fn abort(_: *@This()) void {}
        pub fn commit(_: *@This()) !void {}
        pub fn get(self: *@This(), _: []const u8) ![]const u8 {
            return self.value orelse error.NotFound;
        }
        pub fn put(self: *@This(), _: []const u8, value: []const u8) !void {
            self.value = value;
        }
        pub fn delete(self: *@This(), _: []const u8) !void {
            self.value = null;
        }
    };

    const MockStore = struct {
        fail_open: *bool,
        write: MockWrite = .{},
        read: MockRead = .{},
        pub fn capabilities(_: *@This()) backend_types.Capabilities {
            return .{ .cursors = true };
        }

        pub fn beginRead(self: *@This()) !MockRead {
            return self.read;
        }

        pub fn beginWrite(self: *@This()) !MockWrite {
            if (self.fail_open.*) return error.OpenFailed;
            return self.write;
        }

        pub fn beginBatch(self: *@This()) !MockBatch {
            if (self.fail_open.*) return error.OpenFailed;
            return .{};
        }
    };

    var fail_open = false;
    const mock = MockStore{ .fail_open = &fail_open };
    var store = try storeFrom(std.testing.allocator, mock);
    defer store.deinit();
    var gate: std.atomic.Mutex = .unlocked;
    store.write_gate = &gate;
    try std.testing.expect(store.capabilities().cursors);

    var read = try store.beginRead();
    defer read.abort();
    try std.testing.expectEqualStrings("r", try read.get("k"));
    var cur = try read.openCursor();
    defer cur.close();
    try std.testing.expectEqualStrings("a", (try cur.first()).?.key);

    var probe = try store.beginProbe();
    defer probe.abort();
    try std.testing.expectEqualStrings("r", try probe.get("k"));

    var current_scan = try store.beginCurrentScan();
    defer current_scan.abort();
    var current_scan_cur = try current_scan.openCursor();
    defer current_scan_cur.close();
    try std.testing.expectEqualStrings("a", (try current_scan_cur.first()).?.key);

    var write = try store.beginWrite();
    try std.testing.expect(!gate.tryLock());
    try std.testing.expect(try store.tryBeginWrite() == null);
    try std.testing.expect(!gate.tryLock());
    try write.put("k", "w");
    try std.testing.expectEqualStrings("w", try write.get("k"));
    try write.commit();
    try std.testing.expect(gate.tryLock());
    gate.unlock();

    var batch = try store.beginBatch();
    try std.testing.expect(!gate.tryLock());
    try batch.put("k", "b");
    try std.testing.expectEqualStrings("b", try batch.get("k"));
    try batch.commit();
    try std.testing.expect(gate.tryLock());
    gate.unlock();
    batch = try store.beginBatchWithOptions(.{});
    try std.testing.expect(!gate.tryLock());
    batch.abort();
    try std.testing.expect(gate.tryLock());
    gate.unlock();
    fail_open = true;
    try std.testing.expectError(error.OpenFailed, store.beginWrite());
    try std.testing.expect(gate.tryLock());
    gate.unlock();
    try std.testing.expectError(error.OpenFailed, store.beginBatch());
    try std.testing.expect(gate.tryLock());
    gate.unlock();
    try std.testing.expectError(error.OpenFailed, store.beginBatchWithOptions(.{}));
    try std.testing.expect(gate.tryLock());
    gate.unlock();
    var denied = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
    var aborted = false;
    fail_open = false;
    var no_box = try storeFrom(std.testing.allocator, MockStore{
        .fail_open = &fail_open,
        .read = .{ .box_alloc = denied.allocator(), .aborted = &aborted },
        .write = .{ .box_alloc = denied.allocator(), .aborted = &aborted },
    });
    defer no_box.deinit();
    try std.testing.expectError(error.OutOfMemory, no_box.beginRead());
    try std.testing.expect(aborted);
    aborted = false;
    no_box.write_gate = &gate;
    try std.testing.expectError(error.OutOfMemory, no_box.beginWrite());
    try std.testing.expect(aborted);
    try std.testing.expect(gate.tryLock());
    gate.unlock();
}

test "failed commit keeps erased write handle abortable" {
    const MockCursor = struct {
        pub fn close(_: *@This()) void {}
        pub fn first(_: *@This()) !?Entry {
            return null;
        }
        pub fn last(_: *@This()) !?Entry {
            return null;
        }
        pub fn next(_: *@This()) !?Entry {
            return null;
        }
        pub fn prev(_: *@This()) !?Entry {
            return null;
        }
        pub fn seekAtOrAfter(_: *@This(), _: []const u8) !?Entry {
            return null;
        }
        pub fn seekAtOrBefore(_: *@This(), _: []const u8) !?Entry {
            return null;
        }
    };

    const Shared = struct {
        commits: usize = 0,
        aborted: bool = false,
    };

    const MockWrite = struct {
        shared: *Shared,

        pub fn abort(self: *@This()) void {
            self.shared.aborted = true;
        }
        pub fn commit(self: *@This()) !void {
            self.shared.commits += 1;
            return error.CommitFailed;
        }
        pub fn get(_: *@This(), _: []const u8) ![]const u8 {
            return error.NotFound;
        }
        pub fn put(_: *@This(), _: []const u8, _: []const u8) !void {}
        pub fn delete(_: *@This(), _: []const u8) !void {}
        pub fn openCursor(_: *@This()) !MockCursor {
            return .{};
        }
    };

    var shared = Shared{};
    var txn = try writeTxnFrom(std.testing.allocator, MockWrite{ .shared = &shared });
    var gate: std.atomic.Mutex = .unlocked;
    try std.testing.expect(gate.tryLock());
    txn.write_gate = &gate;
    try std.testing.expectError(error.CommitFailed, txn.commit());
    try std.testing.expect(!gate.tryLock());
    txn.abort();
    try std.testing.expect(gate.tryLock());
    gate.unlock();
    try std.testing.expectEqual(@as(usize, 1), shared.commits);
    try std.testing.expect(shared.aborted);
    shared = .{};
    var batch = try batchFrom(std.testing.allocator, MockWrite{ .shared = &shared });
    try std.testing.expect(gate.tryLock());
    batch.write_gate = &gate;
    try std.testing.expectError(error.CommitFailed, batch.commit());
    try std.testing.expect(!gate.tryLock());
    batch.abort();
    try std.testing.expect(gate.tryLock());
    gate.unlock();
    try std.testing.expect(shared.aborted);
}

test "runtime namespace store maps logical namespaces into concrete partitions" {
    const LocalNamespace = enum { meta, docs };

    const Shared = struct {
        read_calls: usize = 0,
        probe_calls: usize = 0,
    };

    const MockRead = struct {
        probe: bool = false,

        pub fn abort(_: *@This()) void {}
        pub fn get(self: *@This(), ns: LocalNamespace, _: []const u8) ![]const u8 {
            if (self.probe) return "p";
            return switch (ns) {
                .meta => "m",
                .docs => "d",
            };
        }
    };

    const MockWrite = struct {
        value: ?[]const u8 = null,

        pub fn abort(_: *@This()) void {}
        pub fn commit(_: *@This()) !void {}
        pub fn get(self: *@This(), _: LocalNamespace, _: []const u8) ![]const u8 {
            return self.value orelse error.NotFound;
        }
        pub fn put(self: *@This(), _: LocalNamespace, _: []const u8, value: []const u8) !void {
            self.value = value;
        }
        pub fn delete(self: *@This(), _: LocalNamespace, _: []const u8) !void {
            self.value = null;
        }
    };

    const MockBatch = struct {
        value: ?[]const u8 = null,

        pub fn abort(_: *@This()) void {}
        pub fn commit(_: *@This()) !void {}
        pub fn get(self: *@This(), _: LocalNamespace, _: []const u8) ![]const u8 {
            return self.value orelse error.NotFound;
        }
        pub fn put(self: *@This(), _: LocalNamespace, _: []const u8, value: []const u8) !void {
            self.value = value;
        }
        pub fn delete(self: *@This(), _: LocalNamespace, _: []const u8) !void {
            self.value = null;
        }
    };

    const MockStore = struct {
        shared: *Shared,

        pub fn capabilities(_: *@This()) backend_types.Capabilities {
            return .{ .native_namespaces = true };
        }

        pub fn beginRead(self: *@This()) !MockRead {
            self.shared.read_calls += 1;
            return .{};
        }

        pub fn beginProbe(self: *@This()) !MockRead {
            self.shared.probe_calls += 1;
            return .{ .probe = true };
        }

        pub fn beginWrite(_: *@This()) !MockWrite {
            return .{};
        }

        pub fn beginBatch(_: *@This()) !MockBatch {
            return .{};
        }
    };

    const mapNamespace = struct {
        fn map(ns: backend_types.Namespace) !LocalNamespace {
            if (ns.name == null) return .meta;
            if (std.mem.eql(u8, ns.name.?, "docs")) return .docs;
            return error.InvalidNamespace;
        }
    }.map;

    var shared = Shared{};
    const mock = MockStore{ .shared = &shared };
    var store = try namespaceStoreFrom(std.testing.allocator, mock, LocalNamespace, mapNamespace);
    defer store.deinit();
    try std.testing.expect(store.capabilities().native_namespaces);

    var read = try store.beginRead();
    defer read.abort();
    try std.testing.expectEqualStrings("m", try read.get(.{}, "k"));
    try std.testing.expectEqualStrings("d", try read.get(.{ .name = "docs" }, "k"));

    var probe = try store.beginProbe();
    defer probe.abort();
    try std.testing.expectEqualStrings("p", try probe.get(.{}, "k"));
    try std.testing.expectEqual(@as(usize, 1), shared.read_calls);
    try std.testing.expectEqual(@as(usize, 1), shared.probe_calls);

    var write = try store.beginWrite();
    try write.put(.{ .name = "docs" }, "k", "wv");
    try std.testing.expectEqualStrings("wv", try write.get(.{ .name = "docs" }, "k"));
    try write.commit();

    var batch = try store.beginBatch();
    try batch.put(.{}, "k", "bv");
    try std.testing.expectEqualStrings("bv", try batch.get(.{}, "k"));
    try batch.commit();
}

test "runtime namespace store forwards batch options" {
    const LocalNamespace = enum { meta, docs };

    const Shared = struct {
        saw_batch_options: bool = false,
        last_mode: backend_types.BatchMode = .default,
    };

    const MockRead = struct {
        pub fn abort(_: *@This()) void {}
        pub fn get(_: *@This(), _: LocalNamespace, _: []const u8) ![]const u8 {
            return error.NotFound;
        }
    };

    const MockWrite = struct {
        pub fn abort(_: *@This()) void {}
        pub fn commit(_: *@This()) !void {}
        pub fn get(_: *@This(), _: LocalNamespace, _: []const u8) ![]const u8 {
            return error.NotFound;
        }
        pub fn put(_: *@This(), _: LocalNamespace, _: []const u8, _: []const u8) !void {}
        pub fn delete(_: *@This(), _: LocalNamespace, _: []const u8) !void {}
    };

    const MockBatch = struct {
        pub fn abort(_: *@This()) void {}
        pub fn commit(_: *@This()) !void {}
        pub fn get(_: *@This(), _: LocalNamespace, _: []const u8) ![]const u8 {
            return error.NotFound;
        }
        pub fn put(_: *@This(), _: LocalNamespace, _: []const u8, _: []const u8) !void {}
        pub fn delete(_: *@This(), _: LocalNamespace, _: []const u8) !void {}
    };

    const MockStore = struct {
        shared: *Shared,

        pub fn capabilities(_: *@This()) backend_types.Capabilities {
            return .{};
        }

        pub fn beginRead(_: *@This()) !MockRead {
            return .{};
        }

        pub fn beginWrite(_: *@This()) !MockWrite {
            return .{};
        }

        pub fn beginBatch(_: *@This()) !MockBatch {
            return .{};
        }

        pub fn beginBatchWithOptions(self: *@This(), options: backend_types.BatchOptions) !MockBatch {
            self.shared.saw_batch_options = true;
            self.shared.last_mode = options.mode;
            return .{};
        }
    };

    const mapNamespace = struct {
        fn map(ns: backend_types.Namespace) !LocalNamespace {
            if (ns.name == null) return .meta;
            if (std.mem.eql(u8, ns.name.?, "docs")) return .docs;
            return error.InvalidNamespace;
        }
    }.map;

    var shared = Shared{};
    const mock = MockStore{ .shared = &shared };
    var store = try namespaceStoreFrom(std.testing.allocator, mock, LocalNamespace, mapNamespace);
    defer store.deinit();

    var batch = try store.beginBatchWithOptions(.{ .mode = .bulk_ingest });
    try batch.commit();
    try std.testing.expect(shared.saw_batch_options);
    try std.testing.expectEqual(backend_types.BatchMode.bulk_ingest, shared.last_mode);
}

test "graph maintenance erased read forks flatten snapshot ownership and retain cursors" {
    const Shared = struct { live: usize = 1, owner_aborts: usize = 0 };
    const MockCursor = struct {
        shared: *Shared,
        pub fn close(_: *@This()) void {}
        pub fn first(self: *@This()) !?Entry {
            if (self.shared.owner_aborts != 0) return error.TransactionClosed;
            return .{ .key = "key", .value = "snapshot" };
        }
        pub fn last(self: *@This()) !?Entry {
            return self.first();
        }
        pub fn next(_: *@This()) !?Entry {
            return null;
        }
        pub fn prev(_: *@This()) !?Entry {
            return null;
        }
        pub fn seekAtOrAfter(self: *@This(), _: []const u8) !?Entry {
            return self.first();
        }
        pub fn seekAtOrBefore(self: *@This(), _: []const u8) !?Entry {
            return self.first();
        }
    };
    const MockRead = struct {
        shared: *Shared,
        owner: bool = true,
        pub fn forkBorrowedRead(self: *@This()) !@This() {
            if (self.shared.owner_aborts != 0) return error.TransactionClosed;
            self.shared.live += 1;
            return .{ .shared = self.shared, .owner = false };
        }
        pub fn abort(self: *@This()) void {
            self.shared.live -= 1;
            if (self.owner) self.shared.owner_aborts += 1;
        }
        pub fn get(self: *@This(), _: []const u8) ![]const u8 {
            if (self.shared.owner_aborts != 0) return error.TransactionClosed;
            return "snapshot";
        }
        pub fn openCursor(self: *@This()) !MockCursor {
            return .{ .shared = self.shared };
        }
    };
    const Run = struct {
        fn run(a: Allocator, iterations: usize) !void {
            var shared: Shared = .{};
            var read = try readTxnFrom(a, MockRead{ .shared = &shared });
            var read_open = true;
            defer if (read_open) read.abort();
            var retained: ?Cursor = null;
            defer if (retained) |*cursor| cursor.close();
            for (0..iterations) |i| {
                const next = try read.forkRead();
                read.abort();
                read = next;
                if (i == 1) retained = try read.openCursor();
                try std.testing.expect(shared.live <= 3);
                try std.testing.expectEqualStrings("snapshot", try read.get("key"));
            }
            read.abort();
            read_open = false;
            try std.testing.expectEqualStrings("snapshot", (try retained.?.first()).?.value);
            retained.?.close();
            retained = null;
            try std.testing.expectEqual(@as(usize, 0), shared.live);
            try std.testing.expectEqual(@as(usize, 1), shared.owner_aborts);
        }
    };
    try Run.run(std.testing.allocator, 100_000);
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Run.run, .{@as(usize, 8)});
}

test "erased cursor retains read transaction until cursor close" {
    const Shared = struct {
        aborted: bool = false,
        cursor_closed: bool = false,
    };
    const MockCursor = struct {
        shared: *Shared,

        pub fn close(self: *@This()) void {
            self.shared.cursor_closed = true;
        }
        pub fn first(self: *@This()) !?Entry {
            if (self.shared.aborted) return error.TransactionClosed;
            return .{ .key = "key", .value = "value" };
        }
        pub fn last(_: *@This()) !?Entry {
            return null;
        }
        pub fn next(_: *@This()) !?Entry {
            return null;
        }
        pub fn prev(_: *@This()) !?Entry {
            return null;
        }
        pub fn seekAtOrAfter(self: *@This(), key: []const u8) !?Entry {
            return if (std.mem.eql(u8, key, "key")) self.first() else null;
        }
        pub fn seekAtOrBefore(_: *@This(), _: []const u8) !?Entry {
            return null;
        }
    };
    const MockRead = struct {
        shared: *Shared,

        pub fn abort(self: *@This()) void {
            self.shared.aborted = true;
        }
        pub fn get(_: *@This(), _: []const u8) ![]const u8 {
            return error.NotFound;
        }
        pub fn openCursor(self: *@This()) !MockCursor {
            return .{ .shared = self.shared };
        }
    };

    var shared = Shared{};
    var txn = try readTxnFrom(std.testing.allocator, MockRead{ .shared = &shared });
    var cursor = try txn.openCursor();
    txn.abort();

    try std.testing.expect(!shared.aborted);
    try std.testing.expectEqualStrings("key", (try cursor.first()).?.key);
    cursor.close();
    try std.testing.expect(shared.cursor_closed);
    try std.testing.expect(shared.aborted);

    // Backends without a native scope use bounded cursor-owned copies while
    // retaining the same parent snapshot, including after owner abort.
    shared = .{};
    var scoped_txn = try readTxnFrom(std.testing.allocator, MockRead{ .shared = &shared });
    var scope = try scoped_txn.openReadScope(std.testing.allocator);
    scoped_txn.abort();
    try std.testing.expect(!shared.aborted);
    const value = try scope.get("key");
    try std.testing.expectError(error.NotFound, scope.get("missing"));
    try std.testing.expectEqualStrings("value", value);
    scope.close();
    try std.testing.expect(shared.cursor_closed);
    try std.testing.expect(shared.aborted);
}

test "erased write transaction rejects commit while cursor retains snapshot" {
    const Shared = struct {
        committed: bool = false,
    };
    const MockCursor = struct {
        pub fn close(_: *@This()) void {}
        pub fn first(_: *@This()) !?Entry {
            return null;
        }
        pub fn last(_: *@This()) !?Entry {
            return null;
        }
        pub fn next(_: *@This()) !?Entry {
            return null;
        }
        pub fn prev(_: *@This()) !?Entry {
            return null;
        }
        pub fn seekAtOrAfter(_: *@This(), _: []const u8) !?Entry {
            return null;
        }
        pub fn seekAtOrBefore(_: *@This(), _: []const u8) !?Entry {
            return null;
        }
    };
    const MockWrite = struct {
        shared: *Shared,

        pub fn abort(_: *@This()) void {}
        pub fn commit(self: *@This()) !void {
            self.shared.committed = true;
        }
        pub fn get(_: *@This(), _: []const u8) ![]const u8 {
            return error.NotFound;
        }
        pub fn put(_: *@This(), _: []const u8, _: []const u8) !void {}
        pub fn delete(_: *@This(), _: []const u8) !void {}
        pub fn openCursor(_: *@This()) !MockCursor {
            return .{};
        }
    };

    var shared = Shared{};
    var txn = try writeTxnFrom(std.testing.allocator, MockWrite{ .shared = &shared });
    var cursor = try txn.openCursor();
    try std.testing.expectError(error.TransactionCursorActive, txn.commit());
    try std.testing.expect(!shared.committed);
    cursor.close();
    try txn.commit();
    try std.testing.expect(shared.committed);
}

fn TestForeignDispatch(comptime Interface: type) type {
    return struct {
        var calls: usize = 0;
        fn dispatch(contract: *const @import("antfly_runtime_abi").native_abi.CallContract, callback: *const anyopaque, args: *const anyopaque, output: ?*anyopaque) callconv(.c) @import("antfly_runtime_abi").error_abi.Status {
            calls += 1;
            const VTable = @typeInfo(@FieldType(Interface, "vtable")).pointer.child;
            return runtime_callback_abi.Boundary(VTable).local_dispatch(contract, callback, args, output);
        }
    };
}

test "erased read handles preserve missing-key errors through the owning dispatcher for row heap reads" {
    const Mock = struct {
        fn abort(_: Allocator, _: *anyopaque) void {}
        fn get(_: *anyopaque, _: []const u8) anyerror![]const u8 {
            return error.NotFound;
        }
        fn cursor(_: Allocator, _: *anyopaque) anyerror!Cursor {
            return error.NotFound;
        }
        fn fork(_: Allocator, _: *anyopaque) anyerror!ReadTxn {
            return error.NotFound;
        }
        fn scope(_: Allocator, _: *anyopaque) anyerror!ReadScope {
            return error.NotFound;
        }
    };
    const Foreign = TestForeignDispatch(ReadTxn);
    Foreign.calls = 0;
    var state: u8 = 0;
    var read: ReadTxn = .{ .allocator = std.testing.allocator, .ptr = &state, .vtable = &.{ .abort = Mock.abort, .get = Mock.get, .open_cursor = Mock.cursor, .fork_read = Mock.fork, .open_read_scope = Mock.scope }, .boundary_dispatch = Foreign.dispatch };
    defer read.abort();
    try std.testing.expectError(error.NotFound, read.get("missing"));
    var values: [1]?[]const u8 = undefined;
    try read.getManySorted(&.{"missing"}, &values);
    try std.testing.expect(values[0] == null);
    try std.testing.expectError(error.NotFound, read.openCursor());
    try std.testing.expectError(error.NotFound, read.forkRead());
    try std.testing.expectError(error.NotFound, read.openReadScope(std.testing.allocator));
    try std.testing.expectEqual(@as(usize, 5), Foreign.calls);
    const heap = @import("row_heap.zig").Reader.from(ReadTxn, &read);
    try std.testing.expectError(error.NotFound, heap.get("missing"));
    try std.testing.expectEqual(@as(usize, 6), Foreign.calls);

    const ProbeForeign = TestForeignDispatch(ProbeTxn);
    ProbeForeign.calls = 0;
    var probe: ProbeTxn = .{ .allocator = std.testing.allocator, .ptr = &state, .vtable = &.{ .abort = Mock.abort, .get = Mock.get, .get_leased = Mock.get }, .boundary_dispatch = ProbeForeign.dispatch };
    defer probe.abort();
    try std.testing.expectError(error.NotFound, probe.get("missing"));
    try std.testing.expectError(error.NotFound, probe.getLeased("missing"));
    try std.testing.expect(!try probe.contains("missing"));
    try std.testing.expectEqual(@as(usize, 3), ProbeForeign.calls);
    const probe_heap = @import("row_heap.zig").Reader.from(ProbeTxn, &probe);
    try std.testing.expectError(error.NotFound, probe_heap.get("missing"));
    try std.testing.expectEqual(@as(usize, 4), ProbeForeign.calls);
}

test "erased read scopes dispatch bounded reads and score operations by their exact method" {
    const Mock = struct {
        fn close(_: Allocator, _: *anyopaque) void {}
        fn get(_: *anyopaque, _: []const u8) anyerror![]const u8 {
            return error.NotFound;
        }
        fn reset(_: *anyopaque) anyerror!void {
            return error.NotFound;
        }
        fn column(_: *anyopaque, _: []const u8, _: []const []const u8, _: []f64) anyerror!usize {
            return error.NotFound;
        }
        fn into(_: *anyopaque, _: []const []const u8, _: []const []u8, _: []?[]const u8) anyerror!void {
            return error.NotFound;
        }
    };
    const Foreign = TestForeignDispatch(ReadScope);
    Foreign.calls = 0;
    var state: u8 = 0;
    var scope: ReadScope = .{ .allocator = std.testing.allocator, .ptr = &state, .vtable = &.{ .close = Mock.close, .get = Mock.get, .reset = Mock.reset, .begin_score_batch = Mock.reset, .reset_score_batch = Mock.reset, .read_sorted_score_column = Mock.column, .get_many_sorted_into = Mock.into }, .boundary_dispatch = Foreign.dispatch };
    defer scope.close();
    try std.testing.expectError(error.NotFound, scope.get("missing"));
    var bytes: [1]u8 = undefined;
    try std.testing.expectError(error.NotFound, scope.getInto("missing", &bytes));
    try std.testing.expectError(error.NotFound, scope.reset());
    try std.testing.expectError(error.NotFound, scope.beginScoreBatch());
    try std.testing.expectError(error.NotFound, scope.resetScoreBatch());
    var scores: [1]f64 = undefined;
    try std.testing.expectError(error.NotFound, scope.readSortedScoreColumn("score/", &.{"missing"}, &scores));
    var values: [1]?[]const u8 = undefined;
    try std.testing.expectError(error.NotFound, scope.getManySortedInto(&.{"missing"}, &.{&bytes}, &values));
    try std.testing.expectEqual(@as(usize, 7), Foreign.calls);
}

test "erased probes dispatch both batched read signatures and admission fallback" {
    const Mock = struct {
        fn abort(_: Allocator, _: *anyopaque) void {}
        fn get(_: *anyopaque, _: []const u8) anyerror![]const u8 {
            return error.TestUnexpectedResult;
        }
        fn many(_: *anyopaque, keys: []const []const u8, values: []?[]const u8) anyerror!void {
            try std.testing.expectEqual(@as(usize, 2), keys.len);
            try std.testing.expectEqualStrings("a", keys[0]);
            try std.testing.expectEqualStrings("missing", keys[1]);
            try std.testing.expect(values[0] == null and values[1] == null);
            values[0] = "value";
        }
        fn admitted(ptr: *anyopaque, keys: []const []const u8, values: []?[]const u8, admission: backend_types.Namespace.BlockCacheAdmission) anyerror!void {
            try std.testing.expectEqual(backend_types.Namespace.BlockCacheAdmission.transient, admission);
            try many(ptr, keys, values);
        }
    };
    const Foreign = TestForeignDispatch(ProbeTxn);
    Foreign.calls = 0;
    var state: u8 = 0;
    var vtable: ProbeTxn.VTable = .{ .abort = Mock.abort, .get = Mock.get, .get_many_sorted = Mock.many, .get_many_sorted_with_block_cache_admission = Mock.admitted };
    var probe: ProbeTxn = .{ .allocator = std.testing.allocator, .ptr = &state, .vtable = &vtable, .boundary_dispatch = Foreign.dispatch };
    defer probe.abort();
    var values: [2]?[]const u8 = .{ "stale", "stale" };
    try probe.getManySorted(&.{ "a", "missing" }, &values);
    try std.testing.expectEqualStrings("value", values[0].?);
    try std.testing.expect(values[1] == null);
    try probe.getManySortedWithBlockCacheAdmission(&.{ "a", "missing" }, &values, .transient);
    try std.testing.expectEqualStrings("value", values[0].?);
    try std.testing.expect(values[1] == null);
    vtable.get_many_sorted_with_block_cache_admission = null;
    try probe.getManySortedWithBlockCacheAdmission(&.{ "a", "missing" }, &values, .transient);
    try std.testing.expectEqualStrings("value", values[0].?);
    try std.testing.expect(values[1] == null);
    try std.testing.expectEqual(@as(usize, 3), Foreign.calls);
}

test "retained chunks fall back to the owning read when foreign snapshot forks are unsupported" {
    const Mock = struct {
        fn abort(_: Allocator, _: *anyopaque) void {}
        fn get(_: *anyopaque, key: []const u8) anyerror![]const u8 {
            try std.testing.expectEqualStrings(&@import("retained_effects.zig").chunkKey(7, 2), key);
            return "chunk";
        }
        fn cursor(_: Allocator, _: *anyopaque) anyerror!Cursor {
            return error.TestUnexpectedResult;
        }
        fn fork(_: Allocator, _: *anyopaque) anyerror!ReadTxn {
            return error.ReadSnapshotForkUnsupported;
        }
    };
    const Foreign = TestForeignDispatch(ReadTxn);
    Foreign.calls = 0;
    var state: u8 = 0;
    var read: ReadTxn = .{ .allocator = std.testing.allocator, .ptr = &state, .vtable = &.{ .abort = Mock.abort, .get = Mock.get, .open_cursor = Mock.cursor, .fork_read = Mock.fork }, .boundary_dispatch = Foreign.dispatch };
    defer read.abort();
    const source = @import("retained_effects.zig").chunkSource(&read);
    var bytes: [5]u8 = undefined;
    try std.testing.expectEqual(@as(usize, 5), try source.read_chunk(source.context, 7, 2, &bytes));
    try std.testing.expectEqualStrings("chunk", &bytes);
    try std.testing.expectEqual(@as(usize, 2), Foreign.calls);
}

test "score reads tolerate unsupported resets through the owning scope dispatcher" {
    const Mock = struct {
        resets: usize = 0,
        closes: usize = 0,
        raw: [8]u8 = .{ 0, 0, 0, 0, 0, 0, 8, 64 }, // 3.0, little endian
        fn abort(_: Allocator, _: *anyopaque) void {}
        fn get(ptr: *anyopaque, _: []const u8) anyerror![]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return &self.raw;
        }
        fn cursor(_: Allocator, _: *anyopaque) anyerror!Cursor {
            return error.TestUnexpectedResult;
        }
        fn scope(a: Allocator, ptr: *anyopaque) anyerror!ReadScope {
            return .{ .allocator = a, .ptr = ptr, .vtable = &.{ .close = close, .get = get, .reset = reset }, .boundary_dispatch = TestForeignDispatch(ReadScope).dispatch };
        }
        fn close(_: Allocator, ptr: *anyopaque) void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.closes += 1;
        }
        fn reset(ptr: *anyopaque) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.resets += 1;
            return error.ReadScopeResetUnsupported;
        }
    };
    const Foreign = TestForeignDispatch(ReadScope);
    Foreign.calls = 0;
    var state = Mock{};
    var read: ReadTxn = .{ .allocator = std.testing.allocator, .ptr = &state, .vtable = &.{ .abort = Mock.abort, .get = Mock.get, .open_cursor = Mock.cursor, .open_read_scope = Mock.scope }, .boundary_dispatch = TestForeignDispatch(ReadTxn).dispatch };
    defer read.abort();
    var scores: [3]?f64 = undefined;
    _ = try @import("../graph/score_read.zig").populate(std.testing.allocator, &read, &.{"p/"}, &.{ "b", "a", "b" }, &.{&scores});
    try std.testing.expectEqualSlices(?f64, &.{ 3, 3, 3 }, &scores);
    try std.testing.expectEqual(@as(usize, 1), state.resets);
    try std.testing.expectEqual(@as(usize, 1), state.closes);
    try std.testing.expect(Foreign.calls > 1);
}

test "foreign replay visitors preserve consumer failures and resume rejected entries" {
    const State = struct { fail_read: bool = false };
    const Mock = struct {
        fn deinit(_: Allocator, _: *anyopaque) void {}
        fn capabilities(_: *anyopaque) backend_types.Capabilities {
            return .{};
        }
        fn read(_: Allocator, _: *anyopaque) anyerror!ReadTxn {
            return error.Unsupported;
        }
        fn write(_: Allocator, _: *anyopaque) anyerror!WriteTxn {
            return error.Unsupported;
        }
        fn batch(_: Allocator, _: *anyopaque) anyerror!Batch {
            return error.Unsupported;
        }
        fn lane(ptr: *anyopaque, _: u8, from: u64, limit: usize, replay_visitor: Store.ReplayVisitor) anyerror!backend_types.ReplayLaneIterationStats {
            const state: *State = @ptrCast(@alignCast(ptr));
            if (state.fail_read) return error.OutOfMemory;
            var visitor = replay_visitor;
            var stats: backend_types.ReplayLaneIterationStats = .{ .scan_batches = 1 };
            var sequence = from;
            while (sequence <= 3) : (sequence += 1) {
                try Store.ReplayVisitor.consume(&visitor, sequence, "borrowed payload");
                stats.scanned_entries += 1;
                stats.matched_entries += 1;
                stats.last_sequence = sequence;
                if (limit != 0 and stats.matched_entries >= limit) break;
            }
            return stats;
        }
        fn all(ptr: *anyopaque, from: u64, visitor: Store.ReplayVisitor) anyerror!void {
            _ = try lane(ptr, internal_keys.replay_all_kind, from, 0, visitor);
        }
        fn matching(ptr: *anyopaque, from: u64, _: u8, visitor: Store.ReplayVisitor) anyerror!void {
            try all(ptr, from, visitor);
        }
    };
    const Consumer = struct {
        failure: ?anyerror,
        accepted: usize = 0,
        calls: usize = 0,
        next: u64 = 1,
        fn consume(self: *@This(), sequence: u64, payload: []const u8) anyerror!void {
            self.calls += 1;
            try std.testing.expectEqualStrings("borrowed payload", payload);
            if (sequence == 2) if (self.failure) |err| return err;
            self.accepted += 1;
            self.next = sequence + 1;
        }
    };
    const Foreign = TestForeignDispatch(Store);
    Foreign.calls = 0;
    var state = State{};
    var vtable: Store.VTable = .{
        .deinit = Mock.deinit,
        .capabilities = Mock.capabilities,
        .begin_read = Mock.read,
        .begin_write = Mock.write,
        .begin_batch = Mock.batch,
        .for_each_replay_from = Mock.all,
        .for_each_replay_from_matching_hint_mask = Mock.matching,
        .for_each_replay_lane_from = Mock.lane,
    };
    var store: Store = .{ .allocator = std.testing.allocator, .ptr = &state, .vtable = &vtable, .boundary_dispatch = Foreign.dispatch };
    // Nested erased wrappers must call the imported dispatcher rather than
    // invoking a foreign raw vtable and leaking local Zig errors into it.
    var wrapped = try storeFrom(std.testing.allocator, store);
    defer wrapped.deinit();
    wrapped.boundary_dispatch = Foreign.dispatch;
    for ([_]*Store{ &store, &wrapped }) |handle| {
        for ([_]anyerror{ error.StopReplayChunk, error.ConsumerPrivateFailure, error.OutOfMemory, error.Cancelled }) |failure| {
            for (0..4) |method| {
                var consumer = Consumer{ .failure = failure };
                const result: anyerror!void = switch (method) {
                    0 => handle.forEachReplayFrom(1, &consumer, Consumer.consume),
                    1 => handle.forEachReplayFromMatchingHintMask(1, 0, &consumer, Consumer.consume),
                    2 => blk: {
                        _ = handle.forEachReplayLaneFrom(internal_keys.replay_all_kind, 1, 0, &consumer, Consumer.consume) catch |err| break :blk err;
                        break :blk {};
                    },
                    3 => blk: {
                        const saved = vtable.for_each_replay_from_matching_hint_mask;
                        vtable.for_each_replay_from_matching_hint_mask = null;
                        defer vtable.for_each_replay_from_matching_hint_mask = saved;
                        break :blk handle.forEachReplayFromMatchingHintMask(1, 0, &consumer, Consumer.consume);
                    },
                    else => unreachable,
                };
                try std.testing.expectError(failure, result);
                try std.testing.expectEqual(@as(usize, 2), consumer.calls);
                try std.testing.expectEqual(@as(usize, 1), consumer.accepted);
                try std.testing.expectEqual(@as(u64, 2), consumer.next);
                consumer.failure = null;
                const stats = try handle.forEachReplayLaneFrom(internal_keys.replay_all_kind, consumer.next, 0, &consumer, Consumer.consume);
                try std.testing.expectEqual(@as(usize, 2), stats.matched_entries);
                try std.testing.expectEqual(@as(usize, 3), consumer.accepted);
            }
        }
        state.fail_read = true;
        var consumer = Consumer{ .failure = null };
        try std.testing.expectError(error.OutOfMemory, handle.forEachReplayLaneFrom(0, 1, 0, &consumer, Consumer.consume));
        try std.testing.expectEqual(@as(usize, 0), consumer.calls);
        state.fail_read = false;
    }
    try std.testing.expect(Foreign.calls > 0);
}

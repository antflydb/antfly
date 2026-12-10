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

//! Exact BF16 KV for a request with independent full and sliding page tables.
//! Each group has one contiguous plane per visit and K/V operand, indexed by
//! physical page then token. Only the staged suffix may be written.
const std = @import("std");
const buffer = @import("buffer.zig");
const CudaContext = @import("context.zig").CudaContext;
const match = @import("attention_match_pairs.zig");
const Control = @import("../../execution_control.zig").InferenceExecutionControl;
const metadata = @import("../../runtime/kv/hybrid_paged.zig");
const KvStorage = @import("../../runtime/kv/storage.zig");

const DeviceBuffer = buffer.DeviceBuffer;
pub const Group = metadata.Group;
pub const Layout = metadata.Layout;

pub const Config = metadata.BankConfig;
pub const Visit = metadata.Visit;

pub const Planes = match.Planes;

pub const StagedView = struct {
    planes: Planes,
    range: metadata.StagedRange,
    position_offset: u32 = 0,
};

fn view(parent: DeviceBuffer, offset: usize, len: usize) DeviceBuffer {
    std.debug.assert(offset <= parent.len and len <= parent.len - offset);
    return .{ .ptr = parent.ptr + offset, .len = len, .borrowed = true };
}

const Bank = struct {
    storage: KvStorage.KvStorage,
    device: DeviceBuffer,
    written: []bool,
    plane_bytes: usize,
    shared: bool = false,

    fn init(allocator: std.mem.Allocator, ctx: *CudaContext, config: Config, group: Group) !Bank {
        const bytes = try config.deviceBytes(group);
        const slot_count = config.slots(group);
        var storage = try KvStorage.initHost(allocator, .{
            .backend = .cuda,
            .dtype = .bf16,
            .page_size_tokens = config.layout.page_tokens,
            .num_layers_packed = slot_count,
            .num_kv_heads = config.kv_heads,
            .head_dim = config.head_dim,
            .store_cpu_bytes = false,
        });
        errdefer storage.deinit(allocator);
        storage.hostPool().?.setTargetMaxBlocks(try config.layout.pageCapacity(group));
        const written = try allocator.alloc(bool, slot_count);
        errdefer allocator.free(written);
        return .{
            .storage = storage,
            .device = try DeviceBuffer.allocWithPurpose(ctx, bytes, .kv_state),
            .written = written,
            .plane_bytes = bytes / (@as(usize, slot_count) * 2),
        };
    }

    fn deinit(self: *Bank, allocator: std.mem.Allocator, ctx: *CudaContext) void {
        self.device.free(ctx);
        self.storage.deinit(allocator);
        allocator.free(self.written);
    }

    fn planes(self: *const Bank, slot: usize) Planes {
        const offset = if (self.shared) 0 else slot * 2 * self.plane_bytes;
        return .{
            .key = view(self.device, offset, self.plane_bytes),
            .value = view(self.device, offset + self.plane_bytes, self.plane_bytes),
        };
    }
};

const Pending = struct {
    append: metadata.Append,
    remaining_slots: usize,
    submitted: bool = false,
    failed: bool = false,
};

const StagedWrite = struct {
    pending: *Pending,
    bank: *Bank,
    start: usize,
    end: usize,

    fn finish(self: StagedWrite, slot: usize) void {
        self.bank.written[slot] = true;
        self.pending.remaining_slots -= 1;
    }
};

const CopyDirection = enum { to_cache, from_cache };

pub const Usage = struct {
    full_pages: usize,
    sliding_pages: usize,
    device_bytes: usize,
};

/// Initialize in the caller's final storage. All payload work uses ctx's
/// ordered stream. Access, including use of borrowed device views, is serialized
/// by the request owner.
pub const Cache = struct {
    ctx: *CudaContext,
    sequence: metadata.Sequence,
    full: Bank,
    sliding: Bank,
    row_bytes: usize,
    pending: ?Pending = null,
    matching: ?match.Cache = null,

    pub fn init(self: *Cache, allocator: std.mem.Allocator, ctx: *CudaContext, config: Config) !void {
        const row_bytes = try config.rowBytes();
        var full = try Bank.init(allocator, ctx, config, .full);
        errdefer full.deinit(allocator, ctx);
        var sliding = try Bank.init(allocator, ctx, config, .sliding);
        errdefer sliding.deinit(allocator, ctx);
        self.* = .{ .ctx = ctx, .sequence = undefined, .full = full, .sliding = sliding, .row_bytes = row_bytes };
        self.sequence = try metadata.Sequence.init(allocator, config.layout, &self.full.storage, &self.sliding.storage);
    }

    /// Completion is scoped to the owning stream. The caller holds exclusive
    /// access and submits no work consuming these ranges before retirement.
    pub const Completion = struct {
        ctx: *CudaContext,

        pub fn wait(ctx: *CudaContext) !Completion {
            try ctx.synchronize();
            return .{ .ctx = ctx };
        }

        pub fn abort(done: Completion, cache: *Cache) void {
            std.debug.assert(cache.ctx == done.ctx);
            cache.discardPending();
        }

        /// Every member passed requireFullAppend before the stream fence.
        /// Committing the full staged suffix neither allocates nor fails.
        pub fn commitFull(done: Completion, cache: *Cache) void {
            std.debug.assert(cache.ctx == done.ctx);
            cache.pending.?.append.commit();
            cache.discardPending();
        }
    };

    /// A failed drain retains ownership. The caller can retry cleanup without
    /// releasing either bank or making pending destination pages reusable.
    pub fn deinit(self: *Cache) !void {
        self.deinitCompleted(try Completion.wait(self.ctx));
    }

    pub fn deinitCompleted(self: *Cache, done: Completion) void {
        done.abort(self);
        const allocator = self.sequence.allocator;
        self.sequence.deinit();
        self.sliding.deinit(allocator, self.ctx);
        self.full.deinit(allocator, self.ctx);
        if (self.matching) |*owner| owner.deinit();
    }

    pub fn compactFullHistory(self: *Cache, control: Control) !void {
        const owner = if (self.matching) |*m| m else return;
        // Full pages are private and allocated monotonically. Validate that the
        // active logical prefix is physically contiguous before consuming it.
        if (self.pending != null or owner.plan.prefix != self.committedTokens() or
            owner.plan.planeBytes() != self.full.plane_bytes) return error.InvalidKvShape;
        const pages = std.math.divCeil(usize, self.committedTokens(), self.sequence.layout.page_tokens) catch unreachable;
        for (0..pages) |i| if (self.sequence.pageId(.full, i) != @as(u32, @intCast(i))) {
            owner.deinit();
            self.matching = null;
            return;
        };
        for (0..self.full.written.len) |i| {
            try control.check();
            try owner.fit(@intCast(i), self.full.planes(i));
        }
        if (try owner.finish()) {
            _ = try self.full.device.freeChecked(self.ctx);
            if (owner.plan.mode != .snapkv) self.full.device = match.region(owner.workspace.ptr, owner.workspace.len);
            self.full.shared = true;
        }
    }

    pub fn committedTokens(self: *const Cache) usize {
        return self.sequence.committed_tokens;
    }

    pub fn usage(self: *Cache) Usage {
        return .{
            .full_pages = self.full.storage.hostPool().?.liveBlocks(),
            .sliding_pages = self.sliding.storage.hostPool().?.liveBlocks(),
            .device_bytes = self.sliding.device.allocation_bytes + if (self.full.shared)
                self.matching.?.retained_bytes + self.matching.?.workspace.allocation_bytes
            else
                self.full.device.allocation_bytes,
        };
    }

    fn bank(self: *Cache, group: Group) *Bank {
        return switch (group) {
            .full => &self.full,
            .sliding => &self.sliding,
        };
    }

    fn selectedHistory(self: *Cache, visit: Visit) ?*match.Cache {
        if (visit.group == .full and self.full.shared and self.matching.?.plan.mode == .snapkv) return &self.matching.?;
        return null;
    }

    fn writeView(self: *Cache, visit: Visit, append: *metadata.Append) !StagedView {
        var range = try append.stagedRange(visit.group);
        if (self.selectedHistory(visit)) |owner| {
            const offset = owner.plan.removed();
            range.visible_end -= offset;
            range.page_count = (range.visible_end - 1) / range.page_tokens + 1;
            range.physical_pages -= offset / range.page_tokens;
            return .{ .range = range, .planes = owner.snapPlanes(visit.slot), .position_offset = offset };
        }
        return .{ .range = range, .planes = self.bank(visit.group).planes(visit.slot) };
    }

    pub fn prepareAppend(self: *Cache, rows: usize) !void {
        const append = try self.sequence.prepareAppend(rows);
        @memset(self.full.written, false);
        @memset(self.sliding.written, false);
        self.pending = .{ .append = append, .remaining_slots = self.full.written.len + self.sliding.written.len };
    }

    fn prepareWrite(self: *Cache, visit: Visit, source: Planes) !StagedWrite {
        const pending = if (self.pending) |*value| value else return error.KvAppendMissing;
        if (pending.failed) return error.KvAppendFailed;
        const selected = self.bank(visit.group);
        if (visit.slot >= selected.written.len) return error.InvalidKvShape;
        if (selected.written[visit.slot]) return error.KvVisitAlreadyWritten;
        const start = self.committedTokens();
        const end = pending.append.next_tokens;
        const bytes = (end - start) * self.row_bytes;
        try buffer.validateRegions(3, .{ source.key, source.value, selected.device }, .{ bytes, bytes, selected.device.len }, .{ 2, 2, 2 }, 2);
        if (self.selectedHistory(visit)) |owner| {
            const dest = owner.snapPlanes(visit.slot);
            try buffer.validateRegions(4, .{ source.key, source.value, dest.key, dest.value }, .{ bytes, bytes, dest.key.len, dest.value.len }, .{ 2, 2, 2, 2 }, 2);
        }
        return .{ .pending = pending, .bank = selected, .start = start, .end = end };
    }

    fn fittedHistory(self: *Cache, visit: Visit) ?*match.Cache {
        if (visit.group != .full or !self.full.shared or self.matching.?.plan.mode == .snapkv) return null;
        return &self.matching.?;
    }

    /// Sources must stay live until the ordered batch is committed or aborted.
    /// Each visit supplies the entire staged suffix once.
    pub fn queueWrite(self: *Cache, visit: Visit, source: Planes) !void {
        const write = try self.prepareWrite(visit, source);
        write.pending.submitted = true;
        errdefer write.pending.failed = true;
        if (self.fittedHistory(visit)) |owner| {
            try owner.append(visit.slot, source, @intCast(write.start), @intCast(write.end - write.start), 0);
        } else if (write.bank.shared) {
            const dest = try self.writeView(visit, &write.pending.append);
            const offset = (write.start - dest.position_offset) * self.row_bytes;
            const n = (write.end - write.start) * self.row_bytes;
            try view(dest.planes.key, offset, n).copyFromDevice(self.ctx, source.key, n);
            try view(dest.planes.value, offset, n).copyFromDevice(self.ctx, source.value, n);
        } else try self.copyRows(write.bank.planes(visit.slot), source, visit.group, write.start, write.end, &write.pending.append, .to_cache);
        write.finish(visit.slot);
    }

    /// Scatter the entire staged suffix using this group's published page IDs.
    pub fn queueWriteWithPages(self: *Cache, visit: Visit, source: Planes, device_page_ids: DeviceBuffer, program: anytype) !StagedView {
        const write = try self.prepareWrite(visit, source);
        const destination = try self.writeView(visit, &write.pending.append);
        write.pending.submitted = true;
        errdefer write.pending.failed = true;
        if (self.fittedHistory(visit)) |owner| {
            // Publish the packed suffix first, then expand it with the prefix
            // into the same dense view used by attention.
            try owner.append(visit.slot, source, @intCast(write.start), @intCast(write.end - write.start), 0);
            try owner.expand(visit.slot, @intCast(write.end), 0);
        } else try program.appendStaged(self.ctx, destination, device_page_ids, source, write.start - destination.position_offset, self.row_bytes);
        write.finish(visit.slot);
        return destination;
    }

    /// Queue a read of committed rows on the same stream. Callers own the
    /// destination until the stream completes.
    pub fn queueRead(self: *Cache, visit: Visit, start: usize, rows: usize, destination: Planes) !void {
        try self.queueReadRange(visit, start, rows, destination, null);
    }

    /// A visit can read its own K/V as soon as its writes are on the stream.
    /// The previous committed window is available throughout the append.
    pub fn queueStagedRead(self: *Cache, visit: Visit, start: usize, rows: usize, destination: Planes) !void {
        const pending = if (self.pending) |*value| value else return error.KvAppendMissing;
        if (pending.failed) return error.KvAppendFailed;
        const written = self.bank(visit.group).written;
        if (visit.slot >= written.len) return error.InvalidKvRange;
        if (!written[visit.slot]) return error.KvVisitNotWritten;
        try self.queueReadRange(visit, start, rows, destination, &pending.append);
    }

    /// Publish the mapping shared by all visits in a group. The pending
    /// append owns these page IDs through the commit or abort fence.
    pub fn stagedPageIds(self: *Cache, group: Group, page_ids: []u32) !usize {
        const pending = if (self.pending) |*value| value else return error.KvAppendMissing;
        if (pending.failed) return error.KvAppendFailed;
        if (self.bank(group).shared) {
            // Both packed SnapKV and the expanded fitting workspace are dense.
            // Their row addresses are independent of recycled metadata page IDs.
            const rows = pending.append.next_tokens - self.matching.?.plan.removed();
            const count = (rows - 1) / self.sequence.layout.page_tokens + 1;
            if (page_ids.len < count) return error.KvCapacityTooSmall;
            for (page_ids[0..count], 0..) |*id, index| id.* = @intCast(index);
            return count;
        }
        return pending.append.stagedPageIds(group, page_ids);
    }

    /// Borrow a visit's staged planes. The caller uses the page table for the
    /// same group and pending append on this CUDA stream.
    pub fn stagedBinding(self: *Cache, visit: Visit) !StagedView {
        const pending = if (self.pending) |*value| value else return error.KvAppendMissing;
        const selected = self.bank(visit.group);
        if (visit.slot >= selected.written.len) return error.InvalidKvRange;
        if (pending.failed) return error.KvAppendFailed;
        if (!selected.written[visit.slot]) return error.KvVisitNotWritten;
        if (self.fittedHistory(visit)) |owner| {
            errdefer pending.failed = true;
            try owner.expand(visit.slot, @intCast(pending.append.next_tokens), 0);
        }
        return self.writeView(visit, &pending.append);
    }

    /// Bounds for capture. The replay kernels derive the live range and
    /// rolling page origin from the device position supplied for each append.
    pub fn replayBinding(self: *Cache, visit: Visit, end: u32) !StagedView {
        const layout = self.sequence.layout;
        const pending = self.pending orelse return error.KvAppendMissing;
        if (pending.append.next_tokens != self.committedTokens() + 1 or
            end < pending.append.next_tokens or end > layout.max_tokens)
            return error.InvalidKvShape;
        const selected = self.bank(visit.group);
        if (visit.slot >= selected.written.len) return error.InvalidKvRange;
        if (selected.shared) return error.InvalidKvShape;
        const last = end - 1;
        const start = if (visit.group == .sliding) last -| layout.window_tokens else 0;
        const first_page = start / layout.page_tokens;
        return .{
            .planes = selected.planes(visit.slot),
            .range = .{
                .first_page = first_page,
                .page_count = last / layout.page_tokens + 1 - first_page,
                .physical_pages = try layout.pageCapacity(visit.group),
                .page_tokens = layout.page_tokens,
                .visible_start = start,
                .visible_end = end,
            },
        };
    }

    /// Publish a submitted replay which writes every visit once. The same
    /// stream fence used by eager appends protects the staged pages.
    pub fn markReplaySubmitted(self: *Cache) !void {
        const pending = if (self.pending) |*value| value else return error.KvAppendMissing;
        if (pending.failed or pending.remaining_slots != self.full.written.len + self.sliding.written.len or
            pending.append.next_tokens != self.committedTokens() + 1) return error.InvalidKvShape;
        @memset(self.full.written, true);
        @memset(self.sliding.written, true);
        pending.remaining_slots = 0;
        pending.submitted = true;
    }

    /// Borrow a staged visit and populate its logical-to-physical mapping.
    pub fn stagedView(self: *Cache, visit: Visit, page_ids: []u32) !StagedView {
        const binding = try self.stagedBinding(visit);
        _ = try self.stagedPageIds(visit.group, page_ids);
        return binding;
    }

    fn queueReadRange(self: *Cache, visit: Visit, start: usize, rows: usize, destination: Planes, append: ?*metadata.Append) !void {
        const end = try std.math.add(usize, start, rows);
        const oldest = if (visit.group == .sliding) self.committedTokens() -| self.sequence.layout.window_tokens else 0;
        const available_end = if (append) |staged| staged.next_tokens else self.committedTokens();
        const selected = self.bank(visit.group);
        if (visit.slot >= selected.written.len or start < oldest or end > available_end) return error.InvalidKvRange;
        const bytes = rows * self.row_bytes;
        try buffer.validateRegions(4, .{ self.full.device, self.sliding.device, destination.key, destination.value }, .{ self.full.device.len, self.sliding.device.len, bytes, bytes }, .{ 2, 2, 2, 2 }, 2);
        if (selected.shared) {
            if (rows == 0) return;
            const owner = &self.matching.?;
            var row = start;
            const src = if (owner.plan.mode == .snapkv) blk: {
                if (end > match.protected_rows) {
                    if (start < match.protected_rows + 2 * owner.plan.pairs) return error.InvalidKvRange;
                    row -= owner.plan.removed();
                }
                break :blk owner.snapPlanes(visit.slot);
            } else blk: {
                try owner.expand(visit.slot, @intCast(end), 0);
                break :blk owner.planes();
            };
            try buffer.validateRegions(4, .{ src.key, src.value, destination.key, destination.value }, .{ src.key.len, src.value.len, bytes, bytes }, .{ 2, 2, 2, 2 }, 2);
            try destination.key.copyFromDevice(self.ctx, view(src.key, row * self.row_bytes, bytes), bytes);
            try destination.value.copyFromDevice(self.ctx, view(src.value, row * self.row_bytes, bytes), bytes);
            return;
        }
        try self.copyRows(selected.planes(visit.slot), destination, visit.group, start, end, append, .from_cache);
    }

    fn copyRows(self: *Cache, bank_planes: Planes, linear: Planes, group: Group, start: usize, end: usize, append: ?*metadata.Append, direction: CopyDirection) !void {
        var spans = try metadata.RowSpans.init(&self.sequence, append, group, start, end);
        while (try spans.next()) |span| {
            const bytes = span.rows * self.row_bytes;
            const offset = span.physical_row * self.row_bytes;
            const linear_offset = span.linear_row * self.row_bytes;
            const keys = view(bank_planes.key, offset, bytes);
            const values = view(bank_planes.value, offset, bytes);
            const linear_keys = view(linear.key, linear_offset, bytes);
            const linear_values = view(linear.value, linear_offset, bytes);
            if (direction == .to_cache) {
                try keys.copyFromDevice(self.ctx, linear_keys, bytes);
                try values.copyFromDevice(self.ctx, linear_values, bytes);
            } else {
                try linear_keys.copyFromDevice(self.ctx, keys, bytes);
                try linear_values.copyFromDevice(self.ctx, values, bytes);
            }
        }
    }

    pub fn commit(self: *Cache) !void {
        const pending = self.pending orelse return error.KvAppendMissing;
        try self.commitPrefix(pending.append.next_tokens - self.committedTokens());
    }

    fn completeWriteSet(self: *Cache) !*Pending {
        const pending = if (self.pending) |*value| value else return error.KvAppendMissing;
        if (pending.failed) return error.KvAppendFailed;
        if (pending.remaining_slots != 0) return error.IncompleteKvWriteSet;
        return pending;
    }

    pub fn requireFullAppend(self: *Cache, rows: usize) !void {
        const pending = try self.completeWriteSet();
        if (!pending.append.active or rows == 0 or rows != pending.append.next_tokens - self.committedTokens())
            return error.InvalidKvRange;
    }

    pub fn commitPrefix(self: *Cache, rows: usize) !void {
        const pending = try self.completeWriteSet();
        errdefer pending.failed = true;
        try self.ctx.synchronize();
        try pending.append.commitPrefix(rows);
        self.discardPending();
    }

    /// Decoder work can reference the staged pages before the first K/V write.
    pub fn abortSubmitted(self: *Cache) !void {
        if (self.pending == null) return;
        const done = try Completion.wait(self.ctx);
        done.abort(self);
    }

    pub fn abort(self: *Cache) !void {
        if (self.pending) |*pending| {
            if (pending.submitted) {
                pending.failed = true;
                try self.ctx.synchronize();
            }
            self.discardPending();
        }
    }

    fn discardPending(self: *Cache) void {
        if (self.pending) |*pending| pending.append.abort();
        self.pending = null;
    }
};

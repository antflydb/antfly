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

//! Checkpoint-owned ownership ledger. Commits append changed counters and
//! retirement events; periodic metadata checkpoints bound replay and write
//! amplification. Data and values are never rewritten to replenish free space.
//! A hierarchical bitmap locates free runs without scanning the page table.
const std = @import("std");
const stable_sort = @import("../../common/stable_sort.zig");
const Allocator = std.mem.Allocator;
const ledger_digest = @import("ledger_digest.zig");
pub const free: u32 = 0x80000000;
pub const max_references: u32 = free - 1;
pub const max_pending_objects = 1024 * 1024;
pub const collector_reserve = 4096; // 64 levels × 63 siblings, plus publication metadata.

fn ceil(n: u64, divisor: usize) u64 {
    return n / divisor + @intFromBool(n % divisor != 0);
}

pub fn snapshotPages(payload: usize, covered: u64, pending: usize) u64 {
    return 1 +| @max(@as(u64, 1), ceil(covered -| 1, (payload - 24) / 4)) +| ceil(pending, (payload - 16) / 48);
}

/// Capacity for a full metadata checkpoint, bounded DFS expansion, and two
/// recovery-slot advances. Uses scalar ledger sizes, never a graph/page scan.
/// Include counters for reserve pages themselves to reach the small fixed point.
pub fn retirementReservePages(payload: usize, covered: u64, pending: usize) u64 {
    const counters = (payload - 24) / 4;
    const events = (payload - 16) / 48;
    const advance = serviceJournalPages(payload, 1);
    const queue_pages = ceil(@as(u64, pending) +| collector_reserve, events);
    var reserve: u64 = 0;
    while (true) {
        const next = 1 +| ceil((covered -| 1) +| reserve, counters) +| queue_pages +| (2 *| advance);
        if (next == reserve) return reserve;
        reserve = next;
    }
}

/// Upper bound for a service journal: one index may release every key, a value
/// may discover 64 children, and housekeeping promotes the preceding batch's
/// completed pages. Allocation of journal pages also changes free counters.
pub fn serviceJournalPages(payload: usize, work: usize) u64 {
    const per_page = (payload - 16) / 56;
    const entries = @as(u64, work) *| (4 * (payload / 18 + 2) + 64 + 16) +| 32;
    var pages: u64 = 1;
    while (true) {
        const next = 1 +| ceil(entries +| pages, per_page);
        if (next == pages) return pages;
        pages = next;
    }
}
pub const Kind = enum(u8) { record, index, value, metadata, page, allocator_chain };
pub const Retirement = struct {
    id: u64 = 0,
    epoch: u64,
    page: u64,
    length: u64 = 0,
    kind: Kind,
    previous: u64 = 0,
    next: u64 = 0,
};
pub const Root = struct {
    snapshot: u64 = 0,
    pending: u64 = 0,
    deltas: u64 = 0,
    next_id: u64 = 1,
    covered_pages: u64 = 1,
    delta_bytes: u64 = 0,
    delta_stop: u64 = 0,
    build_snapshot: u64 = 0,
    build_pending: u64 = 0,
    build_end: u64 = 0,
    build_cursor: u64 = 0,
    build_limit: u64 = 0,
    build_boundary: u64 = 0,
    build_delta_bytes: u64 = 0,
};
pub const IO = struct {
    context: *anyopaque,
    allocate: *const fn (*anyopaque) anyerror!u64,
    read: *const fn (*anyopaque, Allocator, u64) anyerror![]u8,
    write: *const fn (*anyopaque, u64, []const u8) anyerror!void,
    payload_bytes: usize,
    cancel_requested: ?*const std.atomic.Value(bool) = null,
    fn checkCancel(self: IO) !void {
        if (self.cancel_requested) |flag| if (flag.load(.acquire)) return error.MaintenanceCanceled;
    }
};

const Heap = std.PriorityQueue(Retirement, void, order);
fn order(_: void, a: Retirement, b: Retirement) std.math.Order {
    const epoch = std.math.order(a.epoch, b.epoch);
    return if (epoch == .eq) std.math.order(b.id, a.id) else epoch;
}

/// `pending`'s keys are already-well-distributed page/object ids, not
/// strings or composite records, so `AutoContext(u64)`'s default (a full
/// Wyhash pass over 8 bytes -- the same streaming byte-mixing algorithm used
/// for arbitrary-length buffers) is more work than this key shape needs. A
/// single avalanche-finalizer multiply/shift round (the splitmix64/MurmurHash3
/// finalizer) gives the same good bucket distribution for a fixed 8-byte key
/// at a fraction of the cost, with no change to what gets stored or how
/// retirement/rehash logic reasons about it. Zero-sized, so every plain
/// (non-Context-suffixed) HashMapUnmanaged method keeps working unchanged;
/// only the one explicit-context `rehash` call needs updating to match.
const FastU64Context = struct {
    pub fn hash(self: @This(), key: u64) u64 {
        _ = self;
        var x = key;
        x ^= x >> 33;
        x *%= 0xff51afd7ed558ccd;
        x ^= x >> 33;
        x *%= 0xc4ceb9fe1a85ec53;
        x ^= x >> 33;
        return x;
    }
    pub fn eql(self: @This(), a: u64, b: u64) bool {
        _ = self;
        return a == b;
    }
};

pub const State = struct {
    allocator: Allocator,
    counts: std.ArrayList(u32) = .empty,
    // Level 0 covers 64 physical pages; higher levels summarize nonempty words.
    bitmap: [8]std.ArrayList(u64) = @splat(.empty),
    free_pages: u64 = 0,
    data_pending: u64 = 0,
    pending: std.HashMapUnmanaged(u64, Retirement, FastU64Context, std.hash_map.default_max_load_percentage) = .empty,
    pending_removals_since_rehash: usize = 0,
    stale_heap_items: usize = 0,
    heap: Heap,
    metadata_heap: Heap,
    chains_heap: Heap,
    pending_limit: usize = max_pending_objects,
    changes: std.AutoHashMapUnmanaged(u64, u32) = .empty,
    added: std.ArrayList(Retirement) = .empty,
    completed: std.ArrayList(u64) = .empty,
    metadata: std.ArrayList(u64) = .empty,
    builder_metadata: std.ArrayList(u64) = .empty,
    first_pending: u64 = 0,
    last_pending: u64 = 0,
    incremental: bool = false,
    root: Root = .{},
    root_page: u64 = 0,
    allocations: u64 = 0,
    collected: u64 = 0,
    /// Unpublished data-page releases; harvested only at owner publication.
    released_data_pages: u64 = 0,
    retired_inline_bytes: u64 = 0,
    checkpointing: bool = false,
    force_checkpoint: bool = false,
    digest_cache: ?DigestCache = null,

    const counter_chunk_items = 256;
    const pending_chunk_items = 64;
    const DigestCache = struct {
        counters: ledger_digest.Tree = .{},
        pending: ledger_digest.Tree = .{},
        dirty_counters: std.AutoHashMapUnmanaged(u64, void) = .empty,
        dirty_pending: std.AutoHashMapUnmanaged(u64, void) = .empty,
        chunk_hashes: u64 = 0,
        fn deinit(self: *@This(), a: Allocator) void {
            self.counters.deinit(a);
            self.pending.deinit(a);
            self.dirty_counters.deinit(a);
            self.dirty_pending.deinit(a);
        }

        fn clone(self: *const @This(), a: Allocator) !@This() {
            var copy: @This() = .{ .chunk_hashes = self.chunk_hashes };
            errdefer copy.deinit(a);
            copy.counters = try self.counters.clone(a);
            copy.pending = try self.pending.clone(a);
            copy.dirty_counters = try self.dirty_counters.clone(a);
            copy.dirty_pending = try self.dirty_pending.clone(a);
            return copy;
        }
    };

    /// Deep copy of a clean ledger (no unpersisted deltas). Both owners keep
    /// independent caches. The copy carries no authority: callers rebase and
    /// authenticate it exactly as they would a transferred cache.
    pub fn clone(self: *const State, a: Allocator) !State {
        // Update this copy when State gains a field.
        comptime std.debug.assert(std.meta.fieldNames(State).len == 29);
        if (self.changes.count() != 0 or self.added.items.len != 0 or self.completed.items.len != 0)
            return invalidAllocator(@src());
        var copy = State.init(a);
        errdefer copy.deinit();
        copy.counts = try self.counts.clone(a);
        for (&copy.bitmap, &self.bitmap) |*target, *source| target.* = try source.clone(a);
        copy.pending = try self.pending.clone(a);
        copy.heap = try cloneHeap(a, &self.heap);
        copy.metadata_heap = try cloneHeap(a, &self.metadata_heap);
        copy.chains_heap = try cloneHeap(a, &self.chains_heap);
        copy.metadata = try self.metadata.clone(a);
        copy.builder_metadata = try self.builder_metadata.clone(a);
        if (self.digest_cache) |*cache| copy.digest_cache = try cache.clone(a);
        copy.free_pages = self.free_pages;
        copy.data_pending = self.data_pending;
        copy.pending_removals_since_rehash = self.pending_removals_since_rehash;
        copy.stale_heap_items = self.stale_heap_items;
        copy.pending_limit = self.pending_limit;
        copy.first_pending = self.first_pending;
        copy.last_pending = self.last_pending;
        copy.incremental = self.incremental;
        copy.root = self.root;
        copy.root_page = self.root_page;
        copy.allocations = self.allocations;
        copy.collected = self.collected;
        copy.released_data_pages = self.released_data_pages;
        copy.retired_inline_bytes = self.retired_inline_bytes;
        copy.checkpointing = self.checkpointing;
        copy.force_checkpoint = self.force_checkpoint;
        return copy;
    }

    fn cloneHeap(a: Allocator, source: *const Heap) !Heap {
        var copy = Heap.initContext({});
        copy.items = try a.dupe(Retirement, source.items);
        copy.cap = copy.items.len;
        return copy;
    }

    /// Initialize once for a loaded ledger. Steady commits retain these trees;
    /// clean() only clears persistence deltas, never fingerprint dirtiness.
    pub fn prepareDigest(self: *State) !void {
        return self.prepareDigestWithCancel(null);
    }

    pub fn prepareDigestWithCancel(self: *State, cancel: ?*const std.atomic.Value(bool)) !void {
        if (self.digest_cache != null) return;
        if (cancel) |flag| if (flag.load(.acquire)) return error.MaintenanceCanceled;
        self.digest_cache = .{};
        errdefer {
            self.digest_cache.?.deinit(self.allocator);
            self.digest_cache = null;
        }
        var entries: std.ArrayList(ledger_digest.Tree.Entry) = .empty;
        defer entries.deinit(self.allocator);
        const chunks = (self.counts.items.len + counter_chunk_items - 1) / counter_chunk_items;
        for (0..chunks) |chunk| {
            if (cancel) |flag| if (flag.load(.acquire)) return error.MaintenanceCanceled;
            try entries.append(self.allocator, .{ .key = @intCast(chunk), .value = self.counterValueDigest(@intCast(chunk)) });
        }
        self.digest_cache.?.counters = try ledger_digest.Tree.fromSortedWithCancel(self.allocator, entries.items, cancel);
        entries.clearRetainingCapacity();
        var ids = self.pending.keyIterator();
        while (ids.next()) |id| {
            if (cancel) |flag| if (flag.load(.acquire)) return error.MaintenanceCanceled;
            try self.digest_cache.?.dirty_pending.put(self.allocator, id.* / pending_chunk_items, {});
        }
        const keys = try self.allocator.alloc(u64, self.digest_cache.?.dirty_pending.count());
        defer self.allocator.free(keys);
        var pending_chunks = self.digest_cache.?.dirty_pending.keyIterator();
        for (keys) |*key| key.* = pending_chunks.next().?.*;
        stable_sort.sort(u64, keys, {}, std.sort.asc(u64));
        for (keys) |chunk| {
            if (cancel) |flag| if (flag.load(.acquire)) return error.MaintenanceCanceled;
            try entries.append(self.allocator, .{ .key = chunk, .value = (try self.pendingValueDigest(chunk)).? });
        }
        self.digest_cache.?.pending = try ledger_digest.Tree.fromSortedWithCancel(self.allocator, entries.items, cancel);
        self.digest_cache.?.dirty_pending.clearRetainingCapacity();
    }

    fn counterValueDigest(self: *State, chunk: u64) ledger_digest.Digest {
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("Antfly allocator counter chunk v2");
        var key: [8]u8 = undefined;
        std.mem.writeInt(u64, &key, chunk, .little);
        hash.update(&key);
        var bytes: [counter_chunk_items * 4]u8 = @splat(0);
        const start: usize = @intCast(chunk * counter_chunk_items);
        const end = @min(start + counter_chunk_items, self.counts.items.len);
        for (self.counts.items[start..end], 0..) |value, i| std.mem.writeInt(u32, bytes[i * 4 ..][0..4], value, .little);
        hash.update(&bytes);
        var digest: ledger_digest.Digest = undefined;
        hash.final(&digest);
        self.digest_cache.?.chunk_hashes +|= 1;
        return digest;
    }

    fn refreshCounterDigest(self: *State, chunk: u64) !void {
        try self.digest_cache.?.counters.put(self.allocator, chunk, self.counterValueDigest(chunk));
    }

    fn pendingValueDigest(self: *State, chunk: u64) !?ledger_digest.Digest {
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("Antfly allocator pending chunk v2");
        var key: [8]u8 = undefined;
        std.mem.writeInt(u64, &key, chunk, .little);
        hash.update(&key);
        var present = false;
        for (0..pending_chunk_items) |offset| {
            const id = chunk * pending_chunk_items + offset;
            if (self.pending.get(id)) |item| {
                if (item.id != id) return invalidAllocator(@src());
                hash.update(&.{1});
                var encoded: [40]u8 = @splat(0);
                std.mem.writeInt(u64, encoded[0..8], id, .little);
                std.mem.writeInt(u64, encoded[8..16], item.epoch, .little);
                std.mem.writeInt(u64, encoded[16..24], item.page, .little);
                std.mem.writeInt(u64, encoded[24..32], item.length, .little);
                encoded[32] = @backingInt(item.kind);
                hash.update(&encoded);
                present = true;
            } else hash.update(&.{0});
        }
        self.digest_cache.?.chunk_hashes +|= 1;
        if (!present) return null;
        var digest: ledger_digest.Digest = undefined;
        hash.final(&digest);
        return digest;
    }

    fn refreshPendingDigest(self: *State, chunk: u64) !void {
        if (try self.pendingValueDigest(chunk)) |digest| {
            try self.digest_cache.?.pending.put(self.allocator, chunk, digest);
        } else _ = self.digest_cache.?.pending.remove(self.allocator, chunk);
    }

    fn flushDigest(self: *State) !void {
        var counters = self.digest_cache.?.dirty_counters.keyIterator();
        while (counters.next()) |chunk| try self.refreshCounterDigest(chunk.*);
        self.digest_cache.?.dirty_counters.clearRetainingCapacity();
        var pending = self.digest_cache.?.dirty_pending.keyIterator();
        while (pending.next()) |chunk| try self.refreshPendingDigest(chunk.*);
        self.digest_cache.?.dirty_pending.clearRetainingCapacity();
    }

    pub fn fingerprint(self: *State) !ledger_digest.Digest {
        try self.prepareDigest();
        return self.incrementalFingerprint();
    }

    pub fn incrementalFingerprint(self: *State) !ledger_digest.Digest {
        std.debug.assert(self.digest_cache != null);
        try self.flushDigest();
        var hash = std.crypto.hash.Blake3.init(.{});
        hash.update("Antfly checked allocator Merkle v2");
        var root: [128]u8 = undefined;
        encodeRoot(self.root, &root);
        hash.update(&root);
        var sizes: [32]u8 = undefined;
        std.mem.writeInt(u64, sizes[0..8], self.counts.items.len, .little);
        std.mem.writeInt(u64, sizes[8..16], self.pending.count(), .little);
        std.mem.writeInt(u64, sizes[16..24], self.first_pending, .little);
        std.mem.writeInt(u64, sizes[24..32], self.last_pending, .little);
        hash.update(&sizes);
        hash.update(&self.digest_cache.?.counters.digest());
        hash.update(&self.digest_cache.?.pending.digest());
        var result: ledger_digest.Digest = undefined;
        hash.final(&result);
        return result;
    }

    /// Admission checks the complete loaded state independently of any cache
    /// left by earlier use. Only trusted mutations use the incremental path.
    pub fn rebuildFingerprint(self: *State) !ledger_digest.Digest {
        return self.rebuildFingerprintWithCancel(null);
    }

    pub fn rebuildFingerprintWithCancel(self: *State, cancel: ?*const std.atomic.Value(bool)) !ledger_digest.Digest {
        if (self.digest_cache) |*cache| cache.deinit(self.allocator);
        self.digest_cache = null;
        try self.prepareDigestWithCancel(cancel);
        return self.incrementalFingerprint();
    }

    pub fn digestWork(self: *const State) u64 {
        const cache = self.digest_cache orelse return 0;
        return cache.chunk_hashes + cache.counters.hashes + cache.pending.hashes;
    }

    fn dirtyCounter(self: *State, page: u64) !void {
        if (self.digest_cache) |*cache| try cache.dirty_counters.put(self.allocator, page / counter_chunk_items, {});
    }

    fn dirtyPending(self: *State, id: u64) !void {
        if (self.digest_cache) |*cache| try cache.dirty_pending.put(self.allocator, id / pending_chunk_items, {});
    }

    pub fn init(a: Allocator) State {
        return .{ .allocator = a, .heap = Heap.initContext({}), .metadata_heap = Heap.initContext({}), .chains_heap = Heap.initContext({}) };
    }
    pub fn deinit(self: *State) void {
        if (self.digest_cache) |*cache| cache.deinit(self.allocator);
        self.counts.deinit(self.allocator);
        for (&self.bitmap) |*level| level.deinit(self.allocator);
        self.pending.deinit(self.allocator);
        self.heap.deinit(self.allocator);
        self.metadata_heap.deinit(self.allocator);
        self.chains_heap.deinit(self.allocator);
        self.changes.deinit(self.allocator);
        self.added.deinit(self.allocator);
        self.completed.deinit(self.allocator);
        self.metadata.deinit(self.allocator);
        self.builder_metadata.deinit(self.allocator);
        self.* = undefined;
    }
    fn ensure(self: *State, page: u64) !void {
        const needed = std.math.cast(usize, std.math.add(u64, page, 1) catch return invalidAllocator(@src())) orelse return invalidAllocator(@src());
        if (needed <= self.counts.items.len) return;
        const old = self.counts.items.len;
        try self.counts.resize(self.allocator, needed);
        @memset(self.counts.items[old..], 0);
        if (self.digest_cache != null) {
            const first = old / counter_chunk_items;
            const end = (needed + counter_chunk_items - 1) / counter_chunk_items;
            for (first..end) |chunk| try self.digest_cache.?.dirty_counters.put(self.allocator, @intCast(chunk), {});
        }
        var words = (needed + 63) / 64;
        for (&self.bitmap) |*level| {
            const before = level.items.len;
            if (words > before) {
                try level.resize(self.allocator, words);
                @memset(level.items[before..], 0);
            }
            words = (words + 63) / 64;
        }
    }
    pub fn reserveTail(self: *State, page: u64) !void {
        try self.ensure(page);
        if (self.count(page) != 0) return invalidAllocator(@src());
    }
    fn setBitmap(self: *State, page: u64, available: bool) void {
        var index: usize = @intCast(page);
        var present = available;
        for (&self.bitmap) |*level| {
            const word = &level.items[index / 64];
            const mask = @as(u64, 1) << @as(u6, @intCast(index % 64));
            const before = word.* != 0;
            if (present) word.* |= mask else word.* &= ~mask;
            present = word.* != 0;
            if (before == present) break;
            index /= 64;
        }
    }
    fn set(self: *State, page: u64, references: u32, journal: bool) !void {
        if (page == 0 or (references >= free and references != free)) return invalidAllocator(@src());
        try self.ensure(page);
        const previous = self.counts.items[@intCast(page)];
        if (journal) try self.changes.put(self.allocator, page, references);
        if (previous != references) try self.dirtyCounter(page);
        if (previous == free) self.free_pages -= 1;
        if (references == free) self.free_pages += 1;
        self.counts.items[@intCast(page)] = references;
        self.setBitmap(page, references == free);
    }
    pub fn count(self: *const State, page: u64) u32 {
        return if (page < self.counts.items.len) self.counts.items[@intCast(page)] else 0;
    }
    /// True for a page this ledger owns as part of its own on-disk
    /// bookkeeping (the current free-map root, or any page on the active
    /// snapshot/pending/delta chains, tracked via `metadata`/
    /// `builder_metadata` rather than through `counts`) -- the same
    /// "self-describing, legitimately uncounted" exemption
    /// `validateIndexedOwnership` already grants a `.metadata`/
    /// `.allocator_chain` retirement candidate (`page == state.root_page
    /// or current_metadata.contains(page)`). A caller that finds such a
    /// page at `count() == 0` must not read that as "nothing has ever
    /// retained this, it is free to claim" -- `preparePersist`'s own
    /// rotation is about to retire exactly these pages in this same
    /// persist cycle, and retaining one first double-books it (counted
    /// as both live and pending retirement at once).
    pub fn isSelfDescribingPage(self: *const State, page: u64) bool {
        if (page == self.root_page) return true;
        for (self.metadata.items) |p| if (p == page) return true;
        for (self.builder_metadata.items) |p| if (p == page) return true;
        return false;
    }
    pub fn retain(self: *State, page: u64) !void {
        const current = self.count(page);
        if (current == free or current == max_references) return invalidAllocator(@src());
        try self.set(page, current + 1, true);
    }
    /// Only the last removed ownership can retire children of a shared value.
    pub fn release(self: *State, page: u64) !bool {
        const current = self.count(page);
        if (current == 0 or current >= free) return invalidAllocator(@src());
        try self.set(page, if (current == 1) free else current - 1, true);
        return current == 1;
    }
    /// A retired object's bytes can still be required by the rollback/fallback
    /// allocator queue. Removing ownership does not make that object reusable
    /// until its completion has crossed both recovery slots.
    pub fn releaseDeferred(self: *State, page: u64) !bool {
        const current = self.count(page);
        if (current == 0 or current >= free) return invalidAllocator(@src());
        try self.set(page, current - 1, true);
        return current == 1;
    }
    pub fn releaseMetadata(self: *State, page: u64) !void {
        if (self.count(page) != 0) return invalidAllocator(@src());
        try self.set(page, free, true);
    }
    pub fn allocate(self: *State) !?u64 {
        if (self.free_pages == 0) return null;
        var index: usize = 0;
        var level: usize = self.bitmap.len;
        while (level > 0) {
            level -= 1;
            if (index >= self.bitmap[level].items.len) return invalidAllocator(@src());
            const word = self.bitmap[level].items[index];
            if (word == 0) return invalidAllocator(@src());
            index = index * 64 + @as(usize, @intCast(@ctz(word)));
        }
        if (self.count(index) != free) return invalidAllocator(@src());
        try self.set(index, 0, true);
        self.allocations +|= 1;
        return index;
    }
    fn queue(self: *State, kind: Kind) *Heap {
        return switch (kind) {
            .metadata => &self.metadata_heap,
            .allocator_chain => &self.chains_heap,
            else => &self.heap,
        };
    }
    pub fn retire(self: *State, item: Retirement) !void {
        if (self.pending.count() >= self.pending_limit) return error.LiteRetirementBacklogExceeded;
        return self.retireCollected(item);
    }
    pub fn retireCollected(self: *State, item: Retirement) !void {
        // Bound owner metadata debt independently of reader lifetime. The caller
        // can keep reads available and report pressure when this limit is hit.
        if (self.pending.count() >= self.pending_limit + collector_reserve) return error.LiteRetirementBacklogExceeded;
        var owned = item;
        owned.id = self.root.next_id;
        try self.dirtyPending(owned.id);
        self.root.next_id = try std.math.add(u64, owned.id, 1);
        try self.added.append(self.allocator, owned);
        owned.previous = self.last_pending;
        try self.pending.put(self.allocator, owned.id, owned);
        if (self.last_pending != 0) self.pending.getPtr(self.last_pending).?.next = owned.id else self.first_pending = owned.id;
        self.last_pending = owned.id;
        try self.queue(owned.kind).push(self.allocator, owned);
        if (owned.kind != .metadata and owned.kind != .allocator_chain) self.data_pending += 1;
    }
    pub fn oldest(self: *State, frontier: u64) ?Retirement {
        return self.eligible(frontier, frontier);
    }
    pub fn eligible(self: *State, data_frontier: u64, metadata_frontier: u64) ?Retirement {
        for ([_]*Heap{ &self.metadata_heap, &self.chains_heap, &self.heap }, [_]u64{ metadata_frontier, metadata_frontier, data_frontier }) |q, frontier| {
            self.pruneHeap(q);
            if (q.peek()) |item| if (item.epoch <= frontier) return item;
        }
        return null;
    }
    pub fn eligibleWork(self: *State, data_frontier: u64, metadata_frontier: u64) ?Retirement {
        self.pruneHeap(&self.chains_heap);
        self.pruneHeap(&self.heap);
        if (self.chains_heap.peek()) |item| if (item.epoch <= metadata_frontier) return item;
        if (self.heap.peek()) |item| if (item.epoch <= data_frontier) return item;
        return null;
    }
    pub fn complete(self: *State, item: Retirement) !void {
        try self.completed.append(self.allocator, item.id);
        const first = self.queue(item.kind).pop() orelse return invalidAllocator(@src());
        if (first.id != item.id) return invalidAllocator(@src());
        const linked = self.pending.get(item.id) orelse return invalidAllocator(@src());
        try self.dirtyPending(item.id);
        if (linked.previous != 0) self.pending.getPtr(linked.previous).?.next = linked.next else self.first_pending = linked.next;
        if (linked.next != 0) self.pending.getPtr(linked.next).?.previous = linked.previous else self.last_pending = linked.previous;
        if (self.root.build_cursor == item.id) self.root.build_cursor = linked.next;
        _ = self.removePending(item.id);
        self.pruneHeap(self.queue(item.kind));
        self.collected +|= 1;
        if (item.kind != .metadata and item.kind != .allocator_chain) self.data_pending -= 1;
    }
    /// Private-image publication discards all earlier private recovery roots.
    /// Rebase pending epochs and checkpoint the queue at that final boundary.
    pub fn rebaseEpochs(self: *State, epoch: u64, cancel_requested: ?*const std.atomic.Value(bool)) !void {
        self.stale_heap_items = 0;
        self.heap.clearRetainingCapacity();
        self.metadata_heap.clearRetainingCapacity();
        self.chains_heap.clearRetainingCapacity();
        var items = self.pending.valueIterator();
        while (items.next()) |item| {
            if (cancel_requested) |flag| if (flag.load(.acquire)) return error.MaintenanceCanceled;
            if (item.epoch > epoch) try self.dirtyPending(item.id);
            item.epoch = @min(item.epoch, epoch);
            try self.queue(item.kind).push(self.allocator, item.*);
        }
        self.force_checkpoint = true;
    }

    fn removePending(self: *State, id: u64) bool {
        if (!self.pending.remove(id)) return false;
        self.pending_removals_since_rehash +|= 1;
        // Both a collector turn and journal replay can remove thousands of
        // entries before persistence cleanup. Neither caller retains a map
        // entry pointer across this removal.
        self.rehashPendingIfNeeded();
        return true;
    }

    fn pruneHeap(self: *State, q: *Heap) void {
        while (q.peek()) |item| {
            if (self.pending.contains(item.id)) return;
            _ = q.pop();
            self.stale_heap_items -= 1;
        }
    }

    /// Advance a trusted in-memory ledger over a bounded immutable journal
    /// suffix. A completed snapshot rotation uses the full loader. Partial
    /// builders continue from their authenticated root cursors and journal.
    /// False leaves state unchanged; on error the caller must discard it.
    pub fn rebase(self: *State, io: IO, root_page: u64, max_pages: usize) !bool {
        if (self.digest_cache == null or self.changes.count() != 0 or self.added.items.len != 0 or
            self.completed.items.len != 0) return false;
        const raw = try io.read(io.context, self.allocator, root_page);
        defer self.allocator.free(raw);
        const next = try decodeRoot(raw);
        if (get64(raw, 56) < 2) return false;
        if (next.snapshot != self.root.snapshot or next.pending != self.root.pending or
            next.delta_stop != self.root.delta_stop or next.covered_pages < self.root.covered_pages or
            next.next_id < self.root.next_id) return false;
        var deltas: std.ArrayList(u64) = .empty;
        defer deltas.deinit(self.allocator);
        var page = next.deltas;
        while (page != self.root.deltas) {
            try io.checkCancel();
            if (page == 0 or page == next.delta_stop or deltas.items.len >= max_pages) return false;
            if (page >= next.covered_pages) return invalidAllocator(@src());
            for (deltas.items) |seen| if (seen == page) return invalidAllocator(@src());
            try deltas.append(self.allocator, page);
            const payload = try io.read(io.context, self.allocator, page);
            defer self.allocator.free(payload);
            if (payload.len < 16 or !std.mem.eql(u8, payload[0..4], "L4DL") or (payload.len - 16) % 56 != 0) return invalidAllocator(@src());
            page = get64(payload, 8);
        }
        try self.ensure(next.covered_pages - 1);
        var i = deltas.items.len;
        while (i != 0) {
            i -= 1;
            try io.checkCancel();
            const payload = try io.read(io.context, self.allocator, deltas.items[i]);
            defer self.allocator.free(payload);
            var offset: usize = 16;
            while (offset < payload.len) : (offset += 56) {
                const entry = payload[offset..][0..56];
                switch (entry[0]) {
                    1 => {
                        const changed = get64(entry, 8);
                        if (changed >= next.covered_pages) return invalidAllocator(@src());
                        try self.set(changed, std.math.cast(u32, get64(entry, 16)) orelse return invalidAllocator(@src()), false);
                    },
                    2 => {
                        var item = try decodeRetirement(entry[8..][0..48]);
                        if (item.id < self.root.next_id or item.id >= next.next_id or item.page == 0 or self.pending.contains(item.id) or
                            self.pending.count() >= max_pending_objects + collector_reserve) return invalidAllocator(@src());
                        try self.dirtyPending(item.id);
                        item.previous = self.last_pending;
                        try self.pending.put(self.allocator, item.id, item);
                        if (self.last_pending != 0) self.pending.getPtr(self.last_pending).?.next = item.id else self.first_pending = item.id;
                        self.last_pending = item.id;
                        try self.queue(item.kind).push(self.allocator, item);
                        if (item.kind != .metadata and item.kind != .allocator_chain) self.data_pending += 1;
                    },
                    3 => {
                        const id = get64(entry, 8);
                        const item = self.pending.get(id) orelse return invalidAllocator(@src());
                        try self.dirtyPending(id);
                        if (item.previous != 0) self.pending.getPtr(item.previous).?.next = item.next else self.first_pending = item.next;
                        if (item.next != 0) self.pending.getPtr(item.next).?.previous = item.previous else self.last_pending = item.previous;
                        _ = self.removePending(id);
                        self.stale_heap_items += 1;
                        if (item.kind != .metadata and item.kind != .allocator_chain) self.data_pending -= 1;
                    },
                    else => return invalidAllocator(@src()),
                }
            }
        }
        self.root = next;
        self.root_page = root_page;
        if (root_page >= next.covered_pages or self.count(root_page) == free) return invalidAllocator(@src());
        for (deltas.items) |metadata_page| if (self.count(metadata_page) == free) return invalidAllocator(@src());
        if (next.build_cursor != 0 and !self.pending.contains(next.build_cursor)) return invalidAllocator(@src());
        self.pruneHeap(&self.heap);
        self.pruneHeap(&self.metadata_heap);
        self.pruneHeap(&self.chains_heap);
        // Bound lazy deletions, amortizing an occasional rebuild over removals.
        if (self.stale_heap_items > @max(@as(usize, 128), self.pending.count())) {
            self.heap.clearRetainingCapacity();
            self.metadata_heap.clearRetainingCapacity();
            self.chains_heap.clearRetainingCapacity();
            var items = self.pending.valueIterator();
            while (items.next()) |item| try self.queue(item.kind).push(self.allocator, item.*);
            self.stale_heap_items = 0;
        }
        // These lists are transient traversal inventories, never ownership.
        // A builder continues from Root's durable heads/cursors; retirement
        // follows those chains, not the inventory of pages seen by this owner.
        self.metadata.clearRetainingCapacity();
        self.builder_metadata.clearRetainingCapacity();
        try self.metadata.append(self.allocator, root_page);
        try self.metadata.appendSlice(self.allocator, deltas.items);
        return true;
    }

    fn rehashPendingIfNeeded(self: *State) void {
        // Monotonic retirement IDs eventually leave no genuinely empty hash
        // buckets, even when very few objects remain. Missing-key lookups then
        // scan the entire retained capacity. Rehash without allocating at safe
        // boundaries; the linear sweep is amortized over prior removals.
        if (self.pending_removals_since_rehash >= @max(@as(usize, 64), @as(usize, self.pending.capacity()) / 16)) {
            self.pending.rehash(FastU64Context{});
            self.pending_removals_since_rehash = 0;
        }
    }

    pub fn clean(self: *State) void {
        self.rehashPendingIfNeeded();
        self.changes.clearRetainingCapacity();
        self.added.clearRetainingCapacity();
        self.completed.clearRetainingCapacity();
    }

    pub fn encodeRoot(root: Root, out: *[128]u8) void {
        @memset(out, 0);
        @memcpy(out[0..8], "AFL4ALOC");
        put64(out, 8, root.snapshot);
        put64(out, 16, root.pending);
        put64(out, 24, root.deltas);
        put64(out, 32, root.next_id);
        put64(out, 40, root.covered_pages);
        put64(out, 48, root.delta_bytes);
        put64(out, 56, 2);
        inline for (.{ "delta_stop", "build_snapshot", "build_pending", "build_end", "build_cursor", "build_limit", "build_boundary", "build_delta_bytes" }, 0..) |name, i| put64(out, 64 + i * 8, @field(root, name));
    }
    pub fn decodeRoot(raw: []const u8) !Root {
        if (raw.len != 64 and raw.len != 128 and raw.len != 192) return invalidAllocator(@src());
        const version = get64(raw, 56);
        if (!std.mem.eql(u8, raw[0..8], "AFL4ALOC") or version < 1 or version > 3 or
            (version == 2 and raw.len != 128) or (version == 3 and raw.len != 192)) return invalidAllocator(@src());
        var root: Root = .{ .snapshot = get64(raw, 8), .pending = get64(raw, 16), .deltas = get64(raw, 24), .next_id = get64(raw, 32), .covered_pages = get64(raw, 40), .delta_bytes = get64(raw, 48) };
        if (version >= 2) inline for (.{ "delta_stop", "build_snapshot", "build_pending", "build_end", "build_cursor", "build_limit", "build_boundary", "build_delta_bytes" }, 0..) |name, i| {
            @field(root, name) = get64(raw, 64 + i * 8);
        };
        if (root.next_id == 0 or root.covered_pages == 0 or root.snapshot == 0) return invalidAllocator(@src());
        for ([_]u64{ root.snapshot, root.pending, root.deltas, root.build_snapshot, root.build_pending }) |page|
            if (page >= root.covered_pages) return invalidAllocator(@src());
        if (root.delta_stop >= root.covered_pages or root.build_boundary >= root.covered_pages) return invalidAllocator(@src());
        if (root.build_limit == 0) {
            if (root.build_snapshot != 0 or root.build_pending != 0 or root.build_end != 0 or root.build_cursor != 0 or root.build_boundary != 0 or root.build_delta_bytes != 0) return invalidAllocator(@src());
        } else if (root.build_limit > root.next_id or root.build_end == 0 or root.build_end > root.covered_pages or root.build_cursor >= root.next_id or root.build_snapshot == 0) return invalidAllocator(@src());
        return root;
    }

    pub fn load(a: Allocator, io: IO, root_page: u64) !State {
        try io.checkCancel();
        var self = State.init(a);
        errdefer self.deinit();
        const raw = try io.read(io.context, a, root_page);
        defer a.free(raw);
        self.root = try decodeRoot(raw);
        self.root_page = root_page;
        try self.ensure(self.root.covered_pages - 1);
        var visited: std.AutoHashMapUnmanaged(u64, void) = .empty;
        defer visited.deinit(a);
        var snapshot_first: u64 = 1;
        var page = self.root.snapshot;
        while (page != 0) {
            try io.checkCancel();
            try self.visit(page, &visited);
            const payload = try io.read(io.context, a, page);
            defer a.free(payload);
            if (payload.len < 24 or !std.mem.eql(u8, payload[0..4], "L4SS")) return invalidAllocator(@src());
            const first = get64(payload, 16);
            const n = (payload.len - 24) / 4;
            if ((payload.len - 24) % 4 != 0 or first != snapshot_first or first > self.root.covered_pages or n > self.root.covered_pages - first) return invalidAllocator(@src());
            for (0..n) |i| {
                try io.checkCancel();
                const value = std.mem.readInt(u32, payload[24 + i * 4 ..][0..4], .little);
                try self.set(first + i, value, false);
            }
            snapshot_first = first + n;
            page = get64(payload, 8);
        }
        page = self.root.pending;
        while (page != 0) {
            try io.checkCancel();
            try self.visit(page, &visited);
            const payload = try io.read(io.context, a, page);
            defer a.free(payload);
            if (payload.len < 16 or !std.mem.eql(u8, payload[0..4], "L4RQ") or (payload.len - 16) % 48 != 0) return invalidAllocator(@src());
            var offset: usize = 16;
            while (offset < payload.len) : (offset += 48) {
                try io.checkCancel();
                const item = try decodeRetirement(payload[offset..][0..48]);
                if (self.pending.contains(item.id) or self.pending.count() >= max_pending_objects + collector_reserve) return invalidAllocator(@src());
                try self.pending.put(a, item.id, item);
            }
            page = get64(payload, 8);
        }
        var deltas: std.ArrayList(u64) = .empty;
        defer deltas.deinit(a);
        page = self.root.deltas;
        var before_build_boundary = true;
        while (page != self.root.delta_stop) {
            if (page == 0) return invalidAllocator(@src());
            try io.checkCancel();
            try self.visit(page, &visited);
            if (page == self.root.build_boundary) before_build_boundary = false;
            if (self.root.build_limit != 0 and before_build_boundary) try self.builder_metadata.append(a, page);
            try deltas.append(a, page);
            const payload = try io.read(io.context, a, page);
            defer a.free(payload);
            if (payload.len < 16 or !std.mem.eql(u8, payload[0..4], "L4DL") or (payload.len - 16) % 56 != 0) return invalidAllocator(@src());
            page = get64(payload, 8);
        }
        var i = deltas.items.len;
        while (i > 0) {
            try io.checkCancel();
            i -= 1;
            const payload = try io.read(io.context, a, deltas.items[i]);
            defer a.free(payload);
            var offset: usize = 16;
            while (offset < payload.len) : (offset += 56) {
                try io.checkCancel();
                const entry = payload[offset..][0..56];
                switch (entry[0]) {
                    1 => {
                        const changed_page = get64(entry, 8);
                        if (changed_page >= self.root.covered_pages) return invalidAllocator(@src());
                        try self.set(changed_page, std.math.cast(u32, get64(entry, 16)) orelse return invalidAllocator(@src()), false);
                    },
                    2 => {
                        const item = try decodeRetirement(entry[8..][0..48]);
                        if (self.pending.get(item.id)) |existing| {
                            // The first builder batch can sample additions
                            // whose journal is published in that same batch.
                            if (get64(raw, 56) == 1 or existing.epoch != item.epoch or existing.page != item.page or existing.length != item.length or existing.kind != item.kind) return invalidAllocator(@src());
                        }
                        try self.pending.put(a, item.id, item);
                    },
                    3 => {
                        const id = get64(entry, 8);
                        if (id == 0 or id >= self.root.next_id) return invalidAllocator(@src());
                        if (!self.removePending(id) and get64(raw, 56) == 1) return invalidAllocator(@src());
                    },
                    else => return invalidAllocator(@src()),
                }
            }
        }
        if (self.pending.count() > max_pending_objects + collector_reserve) return invalidAllocator(@src());
        var ids: std.ArrayList(u64) = .empty;
        defer ids.deinit(a);
        var keys = self.pending.keyIterator();
        while (keys.next()) |id| try ids.append(a, id.*);
        stable_sort.sort(u64, ids.items, {}, std.sort.asc(u64));
        for (ids.items) |id| {
            try io.checkCancel();
            const item = self.pending.getPtr(id).?;
            item.previous = self.last_pending;
            if (self.last_pending != 0) self.pending.getPtr(self.last_pending).?.next = id else self.first_pending = id;
            self.last_pending = id;
            if (item.id >= self.root.next_id or item.page == 0) return invalidAllocator(@src());
            try self.queue(item.kind).push(a, item.*);
            if (item.kind != .metadata and item.kind != .allocator_chain) self.data_pending += 1;
        }
        // The stop page is a live sentinel, even though replay excludes its
        // payload. Reusing its ID could otherwise stop at an unrelated new page.
        if (self.root.delta_stop != 0) try self.visit(self.root.delta_stop, &visited);
        for ([_]u64{ self.root.build_snapshot, self.root.build_pending }, [_][]const u8{ "L4SS", "L4RQ" }) |head, magic| {
            page = head;
            while (page != 0) {
                try io.checkCancel();
                try self.visit(page, &visited);
                try self.builder_metadata.append(a, page);
                const payload = try io.read(io.context, a, page);
                defer a.free(payload);
                if (payload.len < 16 or !std.mem.eql(u8, payload[0..4], magic)) return invalidAllocator(@src());
                page = get64(payload, 8);
            }
        }
        if (self.root.build_cursor != 0 and !self.pending.contains(self.root.build_cursor)) return invalidAllocator(@src());
        for (self.metadata.items) |metadata_page| if (self.count(metadata_page) == free) return invalidAllocator(@src());
        if (self.count(root_page) == free) return invalidAllocator(@src());
        self.clean();
        return self;
    }
    fn visit(self: *State, page: u64, visited: *std.AutoHashMapUnmanaged(u64, void)) !void {
        if (page == 0 or page >= self.root.covered_pages or visited.contains(page)) return invalidAllocator(@src());
        try visited.put(self.allocator, page, {});
        try self.metadata.append(self.allocator, page);
    }

    /// Metadata snapshots amortize O(page count) work over at least twice their
    /// encoded size in counter changes. Snapshotting never touches value bytes.
    pub fn preparePersist(self: *State, epoch: u64, payload_bytes: usize) !void {
        if (self.root_page != 0) try self.retireCollected(.{ .epoch = epoch, .page = self.root_page, .kind = .metadata });
        const delta_size = self.deltaFootprint(payload_bytes);
        const threshold = @max(@as(u64, 256 * 1024), @as(u64, self.counts.items.len) * 8 + self.pending.count() * 96);
        self.checkpointing = self.root.snapshot == 0 or (!self.incremental and self.root.build_limit == 0 and self.root.delta_bytes +| delta_size >= threshold);
        // Small tables can checkpoint in one bounded publication without an
        // intermediate builder/journal generation. Larger owner tables always
        // use the resumable builder; private images may normalize in full.
        if (self.force_checkpoint and (!self.incremental or (self.root.build_limit == 0 and snapshotPages(payload_bytes, self.counts.items.len +| 8, self.pending.count() +| 4) <= 5))) self.checkpointing = true;
        if (self.checkpointing) {
            if (self.root.delta_stop != 0) try self.retireCollected(.{ .epoch = epoch, .page = self.root.delta_stop, .kind = .metadata });
            // These pages remain reachable from the fallback allocator root.
            for ([_]u64{ self.root.snapshot, self.root.pending, self.root.deltas }) |old| {
                if (old != 0 and old != self.root.delta_stop) try self.retireCollected(.{ .epoch = epoch, .page = old, .length = if (old == self.root.deltas) self.root.delta_stop else 0, .kind = .allocator_chain });
            }
        }
    }
    /// Reserve this many metadata pages BEFORE encoding counters. Allocation
    /// consumes free bits; serializing first would advertise its own pages free.
    /// Re-evaluate after reserving until the small fixed point is reached.
    fn deltaFootprint(self: *State, payload_bytes: usize) u64 {
        const entries = self.changes.count() + self.added.items.len + self.completed.items.len;
        const pages = std.math.divCeil(usize, entries, (payload_bytes - 16) / 56) catch unreachable;
        return @as(u64, pages) * payload_bytes;
    }
    pub fn pagesRequired(self: *State, payload_bytes: usize) usize {
        if (self.checkpointing) return @max(@as(usize, 1), std.math.divCeil(usize, self.counts.items.len -| 1, (payload_bytes - 24) / 4) catch unreachable) +
            (std.math.divCeil(usize, self.pending.count(), (payload_bytes - 16) / 48) catch unreachable);
        return std.math.divCeil(usize, self.changes.count() + self.added.items.len + self.completed.items.len, (payload_bytes - 16) / 56) catch unreachable;
    }
    pub fn persist(self: *State, io: IO, root_page: u64, covered: *u64) !void {
        try io.checkCancel();
        const delta_size = self.deltaFootprint(io.payload_bytes);
        if (self.checkpointing) {
            self.metadata.clearRetainingCapacity();
            self.root.snapshot = try self.writeCounts(io);
            self.root.pending = try self.writePending(io);
            self.root.deltas = 0;
            self.root.delta_bytes = 0;
            self.root.delta_stop = 0;
        } else {
            self.root.deltas = try self.writeDelta(io, self.root.deltas);
            self.root.delta_bytes +|= delta_size;
        }
        self.force_checkpoint = false;
        self.root.covered_pages = covered.*;
        try io.checkCancel();
        var payload: [128]u8 = undefined;
        encodeRoot(self.root, &payload);
        try io.write(io.context, root_page, &payload);
        self.root_page = root_page;
        self.clean();
    }
    pub fn checkpointDue(self: *const State) bool {
        // perf/lwa-reclaim-reconcile: `counts.items.len`/`pending.count()`
        // are ordinary array/hashmap sizes, bounded by real memory, but
        // `*`/`+` here were never saturating -- a store whose counter
        // table legitimately grows very large (a redo-log file's own
        // "allow_behind" lag lets `covered_pages`/`counts.items.len` run
        // ahead of `checkpoint.page_count` by design, see
        // `decodeFreeMapAlloc`'s own doc comment) could overflow this
        // threshold computation and panic a background maintenance turn
        // (`Store.maintenanceLoop` -> `retirementNeedsService` ->
        // `checkpointDue`) instead of just saturating to "always due."
        // Saturating arithmetic preserves the real invariant (a bigger
        // counter table only ever raises the threshold, never wraps it
        // negative) without changing behavior for any size that fits.
        const threshold = @max(@as(u64, 256 * 1024), (@as(u64, self.counts.items.len) *| 8) +| (@as(u64, self.pending.count()) *| 96));
        return self.root.build_limit != 0 or self.force_checkpoint or self.root.delta_bytes >= threshold;
    }

    /// One immutable snapshot page per call. Allocation must already have
    /// consumed its free bit. The caller publishes the builder roots together
    /// with the normal journal; foreground writers can run between calls.
    pub fn checkpointStep(self: *State, io: IO, page: u64, epoch: u64) !void {
        try io.checkCancel();
        if (self.root.build_limit == 0) {
            self.root.build_end = self.counts.items.len;
            self.root.build_cursor = self.first_pending;
            self.root.build_limit = self.root.next_id;
            self.root.build_boundary = self.root.deltas;
            self.root.build_delta_bytes = self.root.delta_bytes;
            self.builder_metadata.clearRetainingCapacity();
        }
        const payload = try self.allocator.alloc(u8, io.payload_bytes);
        defer self.allocator.free(payload);
        @memset(payload, 0);
        var used: usize = 0;
        if (self.root.build_end > 1) {
            const end: usize = @intCast(self.root.build_end);
            const start = @max(@as(usize, 1), end -| ((io.payload_bytes - 24) / 4));
            @memcpy(payload[0..4], "L4SS");
            put64(payload, 8, self.root.build_snapshot);
            put64(payload, 16, start);
            for (self.counts.items[start..end], 0..) |value, i| std.mem.writeInt(u32, payload[24 + i * 4 ..][0..4], value, .little);
            used = 24 + (end - start) * 4;
            try io.write(io.context, page, payload[0..used]);
            self.root.build_snapshot = page;
            self.root.build_end = start;
        } else {
            @memcpy(payload[0..4], "L4RQ");
            put64(payload, 8, self.root.build_pending);
            used = 16;
            while (self.root.build_cursor != 0 and self.root.build_cursor < self.root.build_limit and used + 48 <= payload.len) {
                const item = self.pending.get(self.root.build_cursor) orelse return invalidAllocator(@src());
                encodeRetirement(item, payload[used..][0..48]);
                used += 48;
                self.root.build_cursor = item.next;
            }
            try io.write(io.context, page, payload[0..used]);
            self.root.build_pending = page;
        }
        try self.metadata.append(self.allocator, page);
        try self.builder_metadata.append(self.allocator, page);
        if (self.root.build_end == 1 and (self.root.build_cursor == 0 or self.root.build_cursor >= self.root.build_limit)) {
            for ([_]u64{ self.root.snapshot, self.root.pending }) |old| {
                if (old != 0) try self.retireCollected(.{ .epoch = epoch, .page = old, .kind = .allocator_chain });
            }
            if (self.root.build_boundary != 0) {
                const boundary = try io.read(io.context, self.allocator, self.root.build_boundary);
                defer self.allocator.free(boundary);
                const next = get64(boundary, 8);
                if (next != 0 and next != self.root.delta_stop) try self.retireCollected(.{ .epoch = epoch, .page = next, .length = self.root.delta_stop, .kind = .allocator_chain });
                try self.builder_metadata.append(self.allocator, self.root.build_boundary);
            }
            if (self.root.delta_stop != 0 and self.root.delta_stop != self.root.build_boundary) try self.retireCollected(.{ .epoch = epoch, .page = self.root.delta_stop, .kind = .metadata });
            self.root.snapshot = self.root.build_snapshot;
            self.root.pending = self.root.build_pending;
            self.root.delta_stop = self.root.build_boundary;
            self.root.delta_bytes -|= self.root.build_delta_bytes;
            self.root.build_snapshot = 0;
            self.root.build_pending = 0;
            self.root.build_end = 0;
            self.root.build_cursor = 0;
            self.root.build_limit = 0;
            self.root.build_boundary = 0;
            self.root.build_delta_bytes = 0;
            std.mem.swap(std.ArrayList(u64), &self.metadata, &self.builder_metadata);
            self.builder_metadata.clearRetainingCapacity();
            self.force_checkpoint = false;
        }
    }

    fn writeCounts(self: *State, io: IO) !u64 {
        const per_page = (io.payload_bytes - 24) / 4;
        if (per_page == 0) return invalidAllocator(@src());
        var end = self.counts.items.len;
        var next: u64 = 0;
        while (end > 1) {
            try io.checkCancel();
            const start = @max(@as(usize, 1), end -| per_page);
            const payload = try self.allocator.alloc(u8, 24 + (end - start) * 4);
            defer self.allocator.free(payload);
            @memset(payload, 0);
            @memcpy(payload[0..4], "L4SS");
            put64(payload, 8, next);
            put64(payload, 16, start);
            for (self.counts.items[start..end], 0..) |value, i| std.mem.writeInt(u32, payload[24 + i * 4 ..][0..4], value, .little);
            const page = try io.allocate(io.context);
            try io.write(io.context, page, payload);
            try self.metadata.append(self.allocator, page);
            next = page;
            end = start;
        }
        // Empty files still have a canonical, nonzero snapshot identity.
        if (next == 0) {
            var payload: [28]u8 = @splat(0);
            @memcpy(payload[0..4], "L4SS");
            put64(&payload, 16, 1);
            const page = try io.allocate(io.context);
            try io.write(io.context, page, &payload);
            try self.metadata.append(self.allocator, page);
            next = page;
        }
        return next;
    }
    fn writePending(self: *State, io: IO) !u64 {
        const per_page = (io.payload_bytes - 16) / 48;
        var it = self.pending.valueIterator();
        var next: u64 = 0;
        const payload = try self.allocator.alloc(u8, 16 + per_page * 48);
        defer self.allocator.free(payload);
        while (it.next()) |first| {
            try io.checkCancel();
            @memset(payload, 0);
            @memcpy(payload[0..4], "L4RQ");
            put64(payload, 8, next);
            encodeRetirement(first.*, payload[16..][0..48]);
            var n: usize = 1;
            while (n < per_page) : (n += 1) {
                const item = it.next() orelse break;
                encodeRetirement(item.*, payload[16 + n * 48 ..][0..48]);
            }
            const page = try io.allocate(io.context);
            try io.write(io.context, page, payload[0 .. 16 + n * 48]);
            try self.metadata.append(self.allocator, page);
            next = page;
        }
        return next;
    }
    fn writeDelta(self: *State, io: IO, previous: u64) !u64 {
        const per_page = (io.payload_bytes - 16) / 56;
        const payload = try self.allocator.alloc(u8, 16 + per_page * 56);
        defer self.allocator.free(payload);
        var next = previous;
        var used: usize = 0;
        var changes = self.changes.iterator();
        while (changes.next()) |entry| {
            try io.checkCancel();
            var item: [56]u8 = @splat(0);
            item[0] = 1;
            put64(&item, 8, entry.key_ptr.*);
            put64(&item, 16, entry.value_ptr.*);
            try self.appendDelta(io, payload, &used, &next, &item);
        }
        for (self.added.items) |event| {
            try io.checkCancel();
            var item: [56]u8 = @splat(0);
            item[0] = 2;
            encodeRetirement(event, item[8..][0..48]);
            try self.appendDelta(io, payload, &used, &next, &item);
        }
        for (self.completed.items) |id| {
            try io.checkCancel();
            var item: [56]u8 = @splat(0);
            item[0] = 3;
            put64(&item, 8, id);
            try self.appendDelta(io, payload, &used, &next, &item);
        }
        if (used != 0) try self.flushDelta(io, payload, used, &next);
        return next;
    }
    fn appendDelta(self: *State, io: IO, payload: []u8, used: *usize, next: *u64, item: *const [56]u8) !void {
        if (16 + (used.* + 1) * 56 > payload.len) {
            try self.flushDelta(io, payload, used.*, next);
            used.* = 0;
        }
        @memcpy(payload[16 + used.* * 56 ..][0..56], item);
        used.* += 1;
    }
    fn flushDelta(self: *State, io: IO, payload: []u8, used: usize, next: *u64) !void {
        try io.checkCancel();
        @memset(payload[0..16], 0);
        @memcpy(payload[0..4], "L4DL");
        put64(payload, 8, next.*);
        const page = try io.allocate(io.context);
        try io.write(io.context, page, payload[0 .. 16 + used * 56]);
        try self.metadata.append(self.allocator, page);
        if (self.root.build_limit != 0) try self.builder_metadata.append(self.allocator, page);
        next.* = page;
    }
};
fn put64(raw: []u8, offset: usize, value: u64) void {
    std.mem.writeInt(u64, raw[offset..][0..8], value, .little);
}
fn get64(raw: []const u8, offset: usize) u64 {
    return std.mem.readInt(u64, raw[offset..][0..8], .little);
}
fn encodeRetirement(item: Retirement, raw: []u8) void {
    @memset(raw, 0);
    put64(raw, 0, item.id);
    put64(raw, 8, item.epoch);
    put64(raw, 16, item.page);
    put64(raw, 24, item.length);
    raw[32] = @backingInt(item.kind);
}
fn decodeRetirement(raw: []const u8) !Retirement {
    if (get64(raw, 0) == 0) return invalidAllocator(@src());
    for (raw[33..48]) |byte| if (byte != 0) return invalidAllocator(@src());
    return .{ .id = get64(raw, 0), .epoch = get64(raw, 8), .page = get64(raw, 16), .length = get64(raw, 24), .kind = std.enums.fromInt(Kind, raw[32]) orelse return invalidAllocator(@src()) };
}

const TestLedger = struct {
    state: *State,
    next: u64,
    pages: std.AutoHashMapUnmanaged(u64, []u8) = .empty,
    writes: usize = 0,
    cancel: ?*std.atomic.Value(bool) = null,
    cancel_after: ?usize = null,
    fn io(self: *TestLedger) IO {
        return .{ .context = self, .allocate = allocate, .read = read, .write = write, .payload_bytes = 128, .cancel_requested = self.cancel };
    }
    fn allocate(context: *anyopaque) !u64 {
        const self: *TestLedger = @ptrCast(@alignCast(context));
        const page = self.next;
        self.next += 1;
        try self.state.reserveTail(page);
        return page;
    }
    pub fn read(context: *anyopaque, a: Allocator, page: u64) ![]u8 {
        const self: *TestLedger = @ptrCast(@alignCast(context));
        return a.dupe(u8, self.pages.get(page) orelse return invalidAllocator(@src()));
    }
    fn write(context: *anyopaque, page: u64, payload: []const u8) !void {
        const self: *TestLedger = @ptrCast(@alignCast(context));
        const owned = try std.testing.allocator.dupe(u8, payload);
        errdefer std.testing.allocator.free(owned);
        if (try self.pages.fetchPut(std.testing.allocator, page, owned)) |old| std.testing.allocator.free(old.value);
        self.writes += 1;
        if (self.cancel_after) |limit| if (self.writes >= limit) self.cancel.?.store(true, .release);
    }
    fn publish(self: *TestLedger, epoch: u64) !void {
        const root = try allocate(self);
        try self.state.preparePersist(epoch, 128);
        try self.state.persist(self.io(), root, &self.next);
    }
    pub fn deinit(self: *TestLedger) void {
        var values = self.pages.valueIterator();
        while (values.next()) |bytes| std.testing.allocator.free(bytes.*);
        self.pages.deinit(std.testing.allocator);
    }
};

test "lite allocator v4 checked root extension retains canonical allocator fields" {
    const root: Root = .{ .snapshot = 1, .covered_pages = 10, .next_id = 2 };
    var raw: [192]u8 = @splat(0);
    State.encodeRoot(root, raw[0..128]);
    put64(&raw, 56, 3);
    @memset(raw[128..], 0x5a);
    try std.testing.expectEqual(root, try State.decodeRoot(&raw));
    try std.testing.expectError(error.InvalidNativeAllocator, State.decodeRoot(raw[0..128]));
    put64(&raw, 56, 4);
    try std.testing.expectError(error.InvalidNativeAllocator, State.decodeRoot(&raw));
}

test "lite allocator v4 bounded foreign journal rebase matches independent reload" {
    const a = std.testing.allocator;
    var state = State.init(a);
    defer state.deinit();
    var disk = TestLedger{ .state = &state, .next = 1001 };
    defer disk.deinit();
    for (1..1001) |page| try state.retain(page);
    try disk.publish(1);
    state.incremental = true;
    var cached = try State.load(a, disk.io(), state.root_page);
    defer cached.deinit();
    _ = try cached.fingerprint();
    for (0..100) |round| {
        try state.retain(10 + round);
        try state.retire(.{ .epoch = round + 1, .page = 500 + round, .kind = .page });
        if (round % 3 == 0) if (state.oldest(std.math.maxInt(u64))) |item| try state.complete(item);
        try disk.publish(round + 2);
        const before = try cached.fingerprint();
        try std.testing.expect(!try cached.rebase(disk.io(), state.root_page, 0));
        try std.testing.expectEqual(before, try cached.fingerprint());
        try std.testing.expect(try cached.rebase(disk.io(), state.root_page, 128));
        var independent = try State.load(a, disk.io(), state.root_page);
        defer independent.deinit();
        try std.testing.expectEqual(try independent.fingerprint(), try cached.fingerprint());
        try std.testing.expectEqual(independent.free_pages, cached.free_pages);
        try std.testing.expectEqual(independent.data_pending, cached.data_pending);
        try std.testing.expectEqualSlices(u32, independent.counts.items, cached.counts.items);
    }
    // A different snapshot anchor is a safe full-load fallback, not a suffix.
    state.force_checkpoint = true;
    state.incremental = false;
    try disk.publish(200);
    const before = try cached.fingerprint();
    try std.testing.expect(!try cached.rebase(disk.io(), state.root_page, 128));
    try std.testing.expectEqual(before, try cached.fingerprint());
}

test "lite allocator v4 incremental checkpoints reconcile mutations and resume after reopen" {
    const a = std.testing.allocator;
    var state = State.init(a);
    defer state.deinit();
    var disk = TestLedger{ .state = &state, .next = 1001 };
    defer disk.deinit();
    for (1..1001) |page| try state.retain(page);
    try state.retire(.{ .epoch = 1, .page = 10, .kind = .page });
    try disk.publish(1);
    state.incremental = true;
    try state.retain(500);
    try disk.publish(2);
    var cached = try State.load(a, disk.io(), state.root_page);
    defer cached.deinit();
    _ = try cached.fingerprint();
    state.force_checkpoint = true;
    var rounds: usize = 0;
    while (state.checkpointDue()) : (rounds += 1) {
        try std.testing.expect(rounds < 100);
        const before = disk.writes;
        const page = try TestLedger.allocate(&disk);
        try state.checkpointStep(disk.io(), page, rounds + 2);
        try std.testing.expectEqual(before + 1, disk.writes);
        if (rounds == 0) {
            const item = state.heap.peek().?;
            try state.complete(item);
            _ = try state.releaseDeferred(item.page);
            // The first counter chunk has already sampled this page.
            try state.retain(999);
            try state.retire(.{ .epoch = 1, .page = 20, .kind = .page });
        }
        try disk.publish(rounds + 2);
        if (!try cached.rebase(disk.io(), state.root_page, 128)) {
            cached.deinit();
            cached = try State.load(a, disk.io(), state.root_page);
        }
        const root = state.root_page;
        state.deinit();
        state = try State.load(a, disk.io(), root);
        try std.testing.expectEqual(try state.fingerprint(), try cached.fingerprint());
        state.incremental = true;
    }
    try std.testing.expect(rounds > 30);
    try std.testing.expectEqual(@as(u32, 2), state.count(999));
    try std.testing.expectEqual(@as(u32, 0), state.count(10));
    try std.testing.expectEqual(@as(u64, 1), state.data_pending);
    try std.testing.expect(state.root.delta_stop != 0);
}

test "lite allocator v4 canceled persistence leaves the durable root unchanged" {
    const a = std.testing.allocator;
    var state = State.init(a);
    defer state.deinit();
    var disk = TestLedger{ .state = &state, .next = 101 };
    defer disk.deinit();
    for (1..101) |page| try state.retain(page);
    try disk.publish(1);
    const root = state.root_page;
    var cancel = std.atomic.Value(bool).init(true);
    disk.cancel = &cancel;
    const writes = disk.writes;
    state.checkpointing = true;
    try std.testing.expectError(error.MaintenanceCanceled, state.persist(disk.io(), 999, &disk.next));
    try std.testing.expectEqual(writes, disk.writes);
    cancel.store(false, .release);
    disk.cancel_after = writes + 2;
    try std.testing.expectError(error.MaintenanceCanceled, state.persist(disk.io(), 999, &disk.next));
    try std.testing.expectEqual(writes + 2, disk.writes);
    cancel.store(false, .release);
    disk.cancel_after = null;
    var restored = try State.load(a, disk.io(), root);
    defer restored.deinit();
    try std.testing.expectEqual(@as(u32, 1), restored.count(100));
}

test "lite allocator v4 accepts version one roots and rejects unknown builder encodings" {
    const expected: Root = .{ .snapshot = 2, .next_id = 5, .covered_pages = 10 };
    var encoded: [128]u8 = undefined;
    State.encodeRoot(expected, &encoded);
    put64(&encoded, 56, 1);
    try std.testing.expectEqualDeep(expected, try State.decodeRoot(encoded[0..64]));
    put64(&encoded, 56, 3);
    try std.testing.expectError(error.InvalidNativeAllocator, State.decodeRoot(&encoded));
    State.encodeRoot(expected, &encoded);
    put64(&encoded, 88, 11); // A builder cannot scan outside the covered table.
    put64(&encoded, 104, 5);
    try std.testing.expectError(error.InvalidNativeAllocator, State.decodeRoot(&encoded));
}

test "lite allocator v4 free bitmap scales beyond one free-map page" {
    var state = State.init(std.testing.allocator);
    defer state.deinit();
    for (1..16385) |page| {
        try state.retain(page);
        try std.testing.expect(try state.release(page));
    }
    try std.testing.expectEqual(@as(u64, 16384), state.free_pages);
    for (1..16385) |page| try std.testing.expectEqual(@as(?u64, page), try state.allocate());
    try std.testing.expectEqual(@as(?u64, null), try state.allocate());
    try std.testing.expectEqual(@as(u64, 0), state.free_pages);
}
test "lite allocator v4 retirement preserves shared ownership and oldest epoch" {
    var state = State.init(std.testing.allocator);
    defer state.deinit();
    try state.retain(1);
    try state.retain(1);
    try std.testing.expect(!try state.release(1));
    try std.testing.expectEqual(@as(u32, 1), state.count(1));
    try state.retire(.{ .epoch = 10, .page = 1, .kind = .value });
    try state.retire(.{ .epoch = 3, .page = 2, .kind = .metadata });
    try std.testing.expect(state.oldest(2) == null);
    const oldest = state.oldest(3).?;
    try std.testing.expectEqual(@as(u64, 2), oldest.page);
    try state.complete(oldest);
    try std.testing.expect(state.oldest(9) == null);
    try std.testing.expectEqual(@as(u64, 1), state.oldest(10).?.page);
}

test "lite allocator v4 checkpointDue threshold tracks counts and pending without overflow" {
    // perf/lwa-reclaim-reconcile: `checkpointDue`'s own threshold used
    // non-saturating `*`/`+` over `counts.items.len`/`pending.count()`
    // (a background maintenance turn -- Store.maintenanceLoop ->
    // retirementNeedsService -> checkpointDue -- hit this live as a
    // panic rather than a correctness bug). Driving those fields all
    // the way to their true overflow point would need exabytes of real
    // entries, so this instead pins the formula's own observable
    // behavior at a size the fix must leave unchanged: the threshold is
    // the floor (256 KiB) until enough counters/pending entries exist to
    // raise it, and it strictly increases from there, matching
    // `@max(256*1024, counts.items.len*8 + pending.count()*96)` exactly.
    var state = State.init(std.testing.allocator);
    defer state.deinit();
    // 40_000 counter entries alone (*8 = 320_000) already clears the
    // 256 KiB floor, so the formula's own counts-driven term, not the
    // floor, governs everything below.
    for (1..40_001) |page| try state.retain(page);
    const base_threshold = @as(u64, state.counts.items.len) * 8;
    try std.testing.expect(base_threshold > 256 * 1024);
    state.root.delta_bytes = base_threshold - 1;
    try std.testing.expect(!state.checkpointDue());
    state.root.delta_bytes = base_threshold;
    try std.testing.expect(state.checkpointDue());
    try state.retire(.{ .epoch = 1, .page = 1, .kind = .page });
    state.root.delta_bytes = base_threshold;
    // One queued retirement raises `pending.count()` by one, which
    // raises the threshold by 96 -- the same `delta_bytes` that was
    // "due" against the pre-retire threshold must no longer be.
    try std.testing.expectEqual(@as(u32, 1), state.pending.count());
    try std.testing.expect(!state.checkpointDue());
    // The saturating ceiling itself: even a maximal delta still reports
    // due (never panics) once the queue/counter-driven threshold is
    // itself near u64's own ceiling.
    state.root.delta_bytes = std.math.maxInt(u64);
    try std.testing.expect(state.checkpointDue());
}

test "lite allocator v4 saturated admission preserves depth first collector space" {
    var state = State.init(std.testing.allocator);
    defer state.deinit();
    state.pending_limit = 8;
    for (1..9) |page| try state.retire(.{ .epoch = 1, .page = page, .kind = .value });
    try std.testing.expectError(error.LiteRetirementBacklogExceeded, state.retire(.{ .epoch = 1, .page = 9, .kind = .value }));
    const parent = state.oldest(1).?;
    try state.complete(parent);
    // Expand one full extent at a time. Newly discovered children must be
    // serviced before older siblings, including at the admission limit.
    for (0..63) |depth| {
        for (0..64) |child| try state.retireCollected(.{ .epoch = 1, .page = 1000 + depth * 64 + child, .kind = .value });
        const next = state.oldest(1).?;
        try std.testing.expectEqual(@as(u64, 1000 + depth * 64 + 63), next.page);
        try state.complete(next);
    }
    try std.testing.expect(state.pending.count() < state.pending_limit + collector_reserve);
    while (state.oldest(1)) |item| try state.complete(item);
    try std.testing.expectEqual(@as(u64, 0), state.data_pending);
    try state.retire(.{ .epoch = 2, .page = 1, .kind = .value });
}

test "lite allocator v4 checkpoints retire chains without queue bursts" {
    var state = State.init(std.testing.allocator);
    defer state.deinit();
    state.root_page = 1;
    state.root.snapshot = 2;
    state.root.pending = 3;
    state.root.deltas = 4;
    state.force_checkpoint = true;
    for (2..10000) |page| try state.metadata.append(std.testing.allocator, page);
    try state.preparePersist(5, 4080);
    try std.testing.expectEqual(@as(usize, 4), state.pending.count());
    try std.testing.expectEqual(@as(u64, 0), state.data_pending);
    try state.retire(.{ .epoch = 3, .page = 10000, .kind = .value });
    // A data reader at epoch 2 does not inspect allocator metadata. Recovery
    // slots at epoch 5 still protect every page that can be reused.
    const root = state.eligible(2, 5).?;
    try std.testing.expectEqual(Kind.metadata, root.kind);
    try state.complete(root);
    for (0..3) |_| {
        const chain = state.eligible(2, 5).?;
        try std.testing.expectEqual(Kind.allocator_chain, chain.kind);
        try state.complete(chain);
    }
    try std.testing.expect(state.eligible(2, 5) == null);
    try std.testing.expectEqual(Kind.value, state.eligible(3, 5).?.kind);
}

test "lite allocator v4 sparse journal pages count toward checkpoint threshold" {
    var state = State.init(std.testing.allocator);
    defer state.deinit();
    state.root.snapshot = 1;
    state.root.delta_bytes = 64 * 4080;
    try state.retain(2);
    try state.preparePersist(1, 4080);
    try std.testing.expect(state.checkpointing);
}

test "lite allocator v4 capacity reserve scales with snapshots and queue width" {
    const payload = 4080;
    const small = retirementReservePages(payload, 3, 0);
    const million = retirementReservePages(payload, 1_000_000, 0);
    const wide = retirementReservePages(payload, 1_000_000, max_pending_objects);
    try std.testing.expect(small < 128);
    try std.testing.expect(million < 1200);
    try std.testing.expect(wide < 15000);
    // The reserve covers a checkpoint even after the entire DFS reserve is
    // occupied and allocating its own pages grows the counter table.
    try std.testing.expect(wide >= snapshotPages(payload, 1_000_000 + wide, max_pending_objects + collector_reserve) + 2 * serviceJournalPages(payload, 1));
}

fn expectDigestMatchesRebuild(state: *State) !void {
    var rebuilt = State.init(std.testing.allocator);
    defer rebuilt.deinit();
    rebuilt.root = state.root;
    rebuilt.first_pending = state.first_pending;
    rebuilt.last_pending = state.last_pending;
    try rebuilt.counts.appendSlice(std.testing.allocator, state.counts.items);
    var pending = state.pending.iterator();
    while (pending.next()) |item| try rebuilt.pending.put(std.testing.allocator, item.key_ptr.*, item.value_ptr.*);
    try std.testing.expectEqualSlices(u8, &try rebuilt.fingerprint(), &try state.fingerprint());
}

test "lite allocator v4 Merkle fingerprints retain changes across persistence cleanup" {
    var state = State.init(std.testing.allocator);
    defer state.deinit();
    try state.ensure(257);
    _ = try state.fingerprint();
    try state.retain(255);
    try state.retain(256);
    try state.retain(600);
    for (0..130) |i| try state.retire(.{ .epoch = 7, .page = i + 1, .kind = .page });
    state.clean();
    try expectDigestMatchesRebuild(&state);
    for (0..65) |_| try state.complete(state.eligible(7, 7).?);
    state.clean();
    try expectDigestMatchesRebuild(&state);
    try state.rebaseEpochs(3, null);
    try expectDigestMatchesRebuild(&state);
    while (state.first_pending != 0) try state.complete(state.eligible(3, 3).?);
    try expectDigestMatchesRebuild(&state);
}

test "lite allocator v4 tiny certificate update work does not scan retained counters" {
    for ([_]usize{ 4096, 1024 * 1024 }) |pages| {
        var state = State.init(std.testing.allocator);
        defer state.deinit();
        try state.ensure(pages - 1);
        _ = try state.fingerprint();
        const before = state.digestWork();
        try state.retain(3);
        state.clean();
        _ = try state.fingerprint();
        try std.testing.expect(state.digestWork() - before <= 66);
        try expectDigestMatchesRebuild(&state);
    }
}

test "lite allocator v4 pending digest memory follows live chunks rather than historical IDs" {
    var state = State.init(std.testing.allocator);
    defer state.deinit();
    state.root.next_id = (@as(u64, 1) << 63) - 2;
    for (0..4) |i| try state.retire(.{ .epoch = 7, .page = i + 1, .kind = .page });
    _ = try state.fingerprint();
    try std.testing.expectEqual(@as(usize, 3), state.digest_cache.?.pending.nodes);
    try state.complete(state.eligible(7, 7).?);
    try expectDigestMatchesRebuild(&state);
}

test "lite allocator v4 retirement churn keeps absent pending lookups bounded" {
    for ([_]u32{ 256, 4096 }) |reserve| for ([_]bool{ false, true }) |persist_each| {
        var state = State.init(std.testing.allocator);
        defer state.deinit();
        try state.ensure(2);
        try state.pending.ensureTotalCapacity(state.allocator, reserve);
        // Keep one protected retirement alive while monotonically increasing
        // IDs are inserted and collected, as in a long maintenance drain.
        try state.retire(.{ .epoch = 1000, .page = 1, .kind = .page });
        const capacity = state.pending.capacity();
        for (0..@as(usize, capacity) * 16) |_| {
            try state.retire(.{ .epoch = 1, .page = 2, .kind = .page });
            try state.complete(state.eligible(1, 1).?);
            if (persist_each) state.clean();
        }
        if (!persist_each) {
            // Keep the entire turn's persistence deltas: hash maintenance
            // must not discard additions or completions before they persist.
            try std.testing.expectEqual(@as(usize, capacity) * 16 + 1, state.added.items.len);
            try std.testing.expectEqual(@as(usize, capacity) * 16, state.completed.items.len);
        }
        try std.testing.expectEqual(@as(usize, 1), state.pending.count());
        const absent = state.root.next_id;
        try std.testing.expect(state.pending.get(absent) == null);
        // Count the metadata probes made by an absent-key lookup. Timing is
        // deliberately excluded: a tombstone-filled table scans its retained
        // capacity despite containing just one live entry.
        const context: std.hash_map.AutoContext(u64) = .{};
        var index: usize = @intCast(context.hash(absent) & @as(u64, capacity - 1));
        var probes: usize = 1;
        while (!state.pending.metadata.?[index].isFree() and probes <= capacity) : (probes += 1)
            index = (index + 1) & (capacity - 1);
        try std.testing.expect(probes <= 16);
        try expectDigestMatchesRebuild(&state);
    };
}

test "lite allocator v4 canceled digest initialization retains no partial cache" {
    var state = State.init(std.testing.allocator);
    defer state.deinit();
    try state.ensure(1024);
    var canceled = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.MaintenanceCanceled, state.prepareDigestWithCancel(&canceled));
    try std.testing.expect(state.digest_cache == null);
    canceled.store(false, .release);
    try state.prepareDigestWithCancel(&canceled);
    try expectDigestMatchesRebuild(&state);
}

/// Reports which allocator check failed (diagnostics for multi-process runs).
fn invalidAllocator(src: std.builtin.SourceLocation) error{InvalidNativeAllocator} {
    std.log.warn("native allocator invalid: {s}:{d} in {s}", .{ src.file, src.line, src.fn_name });
    return error.InvalidNativeAllocator;
}

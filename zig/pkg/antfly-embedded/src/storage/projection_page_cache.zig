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

//! Node-wide optional clean-page cache. Keys identify an immutable open file
//! or the exact pinned sources and keys of a decoded projection. Readers
//! can copy the same page concurrently. A fill or eviction claims an idle
//! slot exclusively. Neither readers nor writers wait for a busy slot.
const std = @import("std");
const resources = @import("resource_manager.zig");
const testing = @import("builtin").is_test;
pub const page_size = 16 * 1024;
const slot_count = 2048; // 32 MiB by default. Pages are admitted lazily on reuse.

pub const Cache = struct {
    const Entry = struct {
        // A shared pin covers both borrowed file slices and short copies.
        // The exclusive sentinel also elects one allocator for a cold fill.
        // No waiter can be held up by a page fault, credit return or I/O.
        const exclusive = std.math.maxInt(usize);
        users: std.atomic.Value(usize) = .init(0),
        file: u64 = 0,
        offset: usize = 0,
        // A nonzero length distinguishes decoded mappings from file bytes.
        source_len: usize = 0,
        ordinal_window: ?u32 = null,
        probation_file: u64 = 0,
        probation_offset: usize = 0,
        exact_history: [4]u64 = @splat(0),
        bytes: ?[]u8 = null,
        valid: usize = 0,
        reservation: ?resources.Reservation = null,
        exact_hit: std.atomic.Value(bool) = .init(false),

        fn contains(slot: *const Entry, file: u64, offset: usize, within: usize, len: usize) bool {
            return slot.source_len == 0 and slot.file == file and slot.offset == offset and within <= slot.valid and len <= slot.valid - within;
        }

        fn tryPin(slot: *Entry) bool {
            var n = slot.users.load(.monotonic);
            while (n < exclusive - 1) {
                n = slot.users.cmpxchgWeak(n, n + 1, .acquire, .monotonic) orelse return true;
            }
            return false;
        }

        fn unpin(slot: *Entry) void {
            const previous = slot.users.fetchSub(1, .release);
            std.debug.assert(previous != 0 and previous != exclusive);
        }

        // A miss can upgrade its own pin only if it is the last reader.
        fn tryClaim(slot: *Entry, comptime held: u1) bool {
            return slot.users.cmpxchgStrong(held, exclusive, .acquire, .monotonic) == null;
        }

        fn publish(slot: *Entry) void {
            slot.users.store(0, .release);
        }
    };
    manager: *resources.ResourceManager,
    metadata: resources.Reservation,
    reclaimer: u64 = 0,
    // Diagnostics only. One exact, bounded observation per cache. These
    // bytes never authorize reuse and are never emitted in a trace.
    trace_lock: std.atomic.Mutex = .unlocked,
    trace_previous: [512]u8 = undefined,
    trace_len: usize = 0,
    trace_index_len: usize = 0,
    // Only the manager's serialized idle pass advances this hand.
    idle_hand: usize = 0,
    entries: [slot_count]Entry,
    extra: []Entry = &.{},
    test_mapping_slots: if (testing) ?usize else void = if (testing) null else {},

    hits: @import("antfly_platform").atomic.Value(u64) = .init(0),
    misses: @import("antfly_platform").atomic.Value(u64) = .init(0),
    resident: @import("antfly_platform").atomic.Value(u64) = .init(0),
    reclaimed: @import("antfly_platform").atomic.Value(u64) = .init(0),

    fn capacitySlots(self: *const Cache) usize {
        return slot_count + self.extra.len;
    }

    fn slotAt(self: *Cache, index: usize) *Entry {
        return if (index < slot_count) &self.entries[index] else &self.extra[index - slot_count];
    }

    // Exercise the mapping capacity boundary in a small database without
    // changing file page placement or limiting the reclaimer's coverage.
    fn mappingSlots(self: *const Cache) usize {
        if (testing) if (self.test_mapping_slots) |limit| {
            std.debug.assert(std.math.isPowerOfTwo(limit) and limit <= self.capacitySlots());
            return limit;
        };
        return self.capacitySlots();
    }

    fn mappingEntry(self: *Cache, hash: u64) *Entry {
        return self.slotAt(@intCast(hash & (self.mappingSlots() - 1)));
    }

    pub fn create(manager: *resources.ResourceManager) !*Cache {
        return createWithAdmission(manager, false);
    }

    pub fn createWithAdmission(manager: *resources.ResourceManager, comptime optional: bool) !*Cache {
        var reservation = if (optional)
            manager.tryReserveOptional(.hbc_node_metadata_cache, @sizeOf(Cache)) orelse return error.ResourceBudgetExceeded
        else
            try manager.reserveImmediate(.hbc_node_metadata_cache, @sizeOf(Cache));
        errdefer reservation.release();
        const self = try std.heap.page_allocator.create(Cache);
        errdefer std.heap.page_allocator.destroy(self);
        self.* = .{ .manager = manager, .metadata = reservation, .entries = undefined };
        // Copy a small block of typed defaults. Filling individual entries
        // is slower in Debug, and a full directory literal costs 320 KiB.
        const block_len = 64;
        const blocks: *[@divExact(slot_count, block_len)][block_len]Entry = @ptrCast(&self.entries);
        @memset(blocks, @splat(.{}));
        // File pages retain their original placement. Extra mapping slots
        // remain optional and are fully charged, including their directory.
        const extra_count: usize = if (manager.dense_snapshot_ordinal_windows and manager.dense_snapshot_ordinal_ranges)
            switch (manager.ordinal_mib) {
                64 => slot_count,
                128 => 3 * slot_count,
                else => 0,
            }
        else
            0;
        if (extra_count > 0 and reservation.tryGrowOptional(extra_count * @sizeOf(Entry))) {
            self.metadata = reservation;
            self.extra = try std.heap.page_allocator.alloc(Entry, extra_count);
            @memset(self.extra, .{});
        }
        errdefer if (self.extra.len != 0) std.heap.page_allocator.free(self.extra);
        self.reclaimer = try manager.registerReclaimerWithOptions(.hbc_node_metadata_cache, self, reclaim, .{ .trim = trimIdle });
        return self;
    }

    fn fingerprint(file: u64, offset: usize) u64 {
        var key: [16]u8 = undefined;
        std.mem.writeInt(u64, key[0..8], file, .little);
        std.mem.writeInt(u64, key[8..16], @intCast(offset), .little);
        return std.hash.Wyhash.hash(0, &key);
    }

    fn entry(self: *Cache, file: u64, offset: usize) *Entry {
        return &self.entries[@intCast(fingerprint(file, offset) & (slot_count - 1))];
    }

    pub const Lookup = enum { hit, miss, admit };
    pub const Lease = struct {
        slot: *Entry,
        bytes: []const u8,

        pub fn deinit(self: *Lease) void {
            self.slot.unpin();
            self.* = undefined;
        }
    };

    /// The caller retains the immutable file generation and this lease until
    /// its last use of the bytes. Pinned slots cannot be overwritten/reclaimed.
    pub fn borrow(self: *Cache, file: u64, offset: usize, within: usize, len: usize) ?Lease {
        const slot = self.entry(file, offset);
        if (!slot.tryPin()) return null;
        if (slot.bytes) |bytes| {
            if (slot.contains(file, offset, within, len)) {
                _ = self.hits.fetchAdd(1, .monotonic);
                return .{ .slot = slot, .bytes = bytes[within..][0..len] };
            }
        }
        slot.unpin();
        return null;
    }

    pub fn copy(self: *Cache, file: u64, offset: usize, within: usize, out: []u8) Lookup {
        return self.lookup(file, offset, within, out, false, null, null);
    }

    // Advisory only. A subsequent demand read must still pin, compare the
    // complete key and validate the payload. Do not advance probation here.
    pub fn hasExact(self: *Cache, file: u64, offset: usize, len: usize) bool {
        const slot = self.entry(file, offset);
        if (!slot.tryPin()) return false;
        defer slot.unpin();
        return slot.bytes != null and slot.contains(file, offset, 0, len);
    }

    pub fn copyExact(self: *Cache, file: u64, offset: usize, out: []u8) Lookup {
        return self.lookup(file, offset, 0, out, true, null, null);
    }

    /// A hash chooses placement and probation only. Compare the complete
    /// source key and selection before copying a single decoded ID.
    pub const Mapping = struct {
        hash: u64,
        source: []const u8,
        ordinals: []const u32,
        window: ?u32 = null,

        empty_only: bool = false,

        // 512 bytes of source identity, 240 bytes of validity bits and
        // 15,360 bytes of decoded IDs fit in one existing charged page.
        pub const width = 1920;
        const mask_len = width / 8;

        fn windowMatches(self: Mapping, slot: *const Entry, bytes: []const u8) bool {
            return slot.ordinal_window == self.window and slot.source_len == self.source.len and
                std.mem.eql(u8, bytes[0..self.source.len], self.source);
        }

        // Valid bits prove individual mappings, never document eligibility.
        // Only consult positions supplied by this request's current filter.
        fn readWindow(self: Mapping, bytes: []const u8, out: []u8) bool {
            const mask = bytes[self.source.len..][0..mask_len];
            const values = bytes[self.source.len + mask_len ..];
            for (self.ordinals) |ordinal| {
                const pos = ordinal % width;
                if (ordinal / width != self.window.?) return false;
                if (mask[pos / 8] & (@as(u8, 1) << @intCast(pos % 8)) == 0) return false;
            }
            for (self.ordinals, 0..) |ordinal, i| {
                const pos = ordinal % width;
                @memcpy(out[i * 8 ..][0..8], values[pos * 8 ..][0..8]);
            }
            return true;
        }

        fn fillWindow(self: Mapping, slot: *Entry, dest: []u8, ids: []const u8) void {
            const mask = dest[self.source.len..][0..mask_len];
            // A freshly allocated page or a different source must never
            // inherit validity from an evicted page, even on a hash collision.
            if (slot.bytes == null or !self.windowMatches(slot, dest)) {
                @memcpy(dest[0..self.source.len], self.source);
                @memset(mask, 0);
            }
            const values = dest[self.source.len + mask_len ..];
            for (self.ordinals, 0..) |ordinal, i| {
                const pos = ordinal % width;
                if (ordinal / width != self.window.?) continue;
                @memcpy(values[pos * 8 ..][0..8], ids[i * 8 ..][0..8]);
                mask[pos / 8] |= @as(u8, 1) << @intCast(pos % 8);
            }
            slot.file = 0;
            slot.offset = 0;
            slot.source_len = self.source.len;
            slot.ordinal_window = self.window;
            slot.valid = dest.len;
        }

        // Sample the whole filter once so common first ordinals don't
        // alias every page. Consecutive pages use consecutive slots.
        fn placement(source: []const u8, ordinals: []const u32) u64 {
            std.debug.assert(ordinals.len >= 2);
            const sample = [_]u32{ ordinals[0], ordinals[1], ordinals[ordinals.len / 2], ordinals[ordinals.len - 1] };
            return std.hash.Wyhash.hash(std.hash.Wyhash.hash(ordinals.len, std.mem.asBytes(&sample)), source);
        }

        fn matches(self: Mapping, slot: *const Entry, bytes: []const u8, out: []u8) bool {
            if (self.window != null) return self.windowMatches(slot, bytes) and self.readWindow(bytes, out);
            if (slot.ordinal_window != null) return false;
            const selection = std.mem.sliceAsBytes(self.ordinals);
            if (slot.source_len != self.source.len or slot.valid != self.source.len + selection.len + out.len) return false;
            if (!std.mem.eql(u8, bytes[0..self.source.len], self.source)) return false;
            if (!std.mem.eql(u8, bytes[self.source.len..][0..selection.len], selection)) return false;
            @memcpy(out, bytes[self.source.len + selection.len ..][0..out.len]);
            return true;
        }
    };

    // Count requested positions at the first lookup, before any partial
    // recovery. Classify under the same pin as the lookup. Never log keys,
    // ordinals or IDs. A different source can be a proof OR index change.
    pub const MappingStats = struct {
        hit: u64 = 0,
        empty: u64 = 0,
        busy: u64 = 0,
        different_source: u64 = 0,
        conflict: u64 = 0,
        incomplete: u64 = 0,

        fn record(self: *@This(), key: Mapping, slot: *const Entry, bytes: []const u8, hit: bool) void {
            const n = key.ordinals.len;
            if (hit) {
                self.hit += n;
            } else if (slot.source_len == 0) {
                self.conflict += n;
            } else if (slot.source_len != key.source.len or !std.mem.eql(u8, bytes[0..slot.source_len], key.source)) {
                self.different_source += n;
            } else if (key.window != null and key.window == slot.ordinal_window) {
                self.incomplete += n;
            } else {
                self.conflict += n;
            }
        }
    };

    /// One scan borrows the snapshot key and tracks reuse locally. A
    /// multi-page filter should update the shared counters only once.
    pub const MappingScan = struct {
        cache: *Cache,
        source: []const u8,
        base: u64,
        windows: bool = false,
        // Exclusive upper window for a partial scan. Page numbers alone
        // cannot prevent wrapping when an ordered selection contains gaps.
        window_end: usize = std.math.maxInt(usize),
        hits: u64 = 0,
        misses: u64 = 0,
        positions: MappingStats = .{},

        pub fn copy(self: *MappingScan, page: usize, ordinals: []const u32, ids: []u64) union(enum) { hit, miss, admit: Mapping } {
            // Visit each slot at most once. Wrapping can evict the scan's
            // own probation history before the next access.
            if (page >= self.cache.mappingSlots()) return .miss;
            const window = if (self.windows) ordinals[0] / Mapping.width else null;
            if (window) |w| {
                if (w >= self.window_end) return .miss;
                // A window must never conflate the same position in two ranges.
                if (ordinals[ordinals.len - 1] / Mapping.width != w) return .miss;
            }
            var key: Mapping = .{
                .hash = self.base +% (window orelse page),
                .source = self.source,
                .ordinals = ordinals,
                .window = window,
            };
            if (self.cache.manager.ordinal_two_way and self.cache.manager.dense_snapshot_ordinal_windows) {
                const alternate = key.hash ^ (self.cache.mappingSlots() / 2);
                const first = self.cache.mappingPriority(key.hash, key);
                if (first < 2 and self.cache.mappingPriority(alternate, key) > first)
                    key.hash = alternate;
            }
            const stats = if (self.cache.manager.trace_ordinal_io) &self.positions else null;
            const found = self.cache.lookup(0, 0, 0, std.mem.sliceAsBytes(ids), true, key, stats);
            if (found == .hit) {
                self.hits += 1;
                return .hit;
            }
            self.misses += 1;
            if (found == .admit) return .{ .admit = key };
            // A dense window has already paid for a batch of primary mappings.
            // Fill spare capacity once, keeping probation for replacements and
            // scattered selections. The slot can change during primary I/O.
            if (window != null and self.cache.manager.ordinal_first_fill and ordinals.len >= Mapping.width / 16) {
                const slot = self.cache.mappingEntry(key.hash);
                if (!slot.tryPin()) return .miss;
                defer slot.unpin();
                if (slot.bytes == null) {
                    key.empty_only = true;
                    return .{ .admit = key };
                }
            }
            return .miss;
        }

        pub fn finish(self: *MappingScan) void {
            if (self.hits != 0) _ = self.cache.hits.fetchAdd(self.hits, .monotonic);
            if (self.misses != 0) _ = self.cache.misses.fetchAdd(self.misses, .monotonic);
            self.* = undefined;
        }
    };

    // Placement depends on the proof. A new proof can point an entire
    // warmed scan at *empty* slots, so slot miss reasons alone cannot
    // identify invalidations. Compare consecutive observations separately.
    pub fn observeProof(self: *Cache, source: []const u8, index: []const u8) ?bool {
        if (!self.manager.trace_ordinal_io or source.len > self.trace_previous.len or
            !std.mem.endsWith(u8, source, index) or !self.trace_lock.tryLock()) return null;
        defer self.trace_lock.unlock();
        const previous = self.trace_previous[0..self.trace_len];
        const changed: ?bool = if (previous.len > 0 and self.trace_index_len == index.len and std.mem.endsWith(u8, previous, index))
            !std.mem.eql(u8, previous, source)
        else
            null;
        @memcpy(self.trace_previous[0..source.len], source);
        self.trace_len = source.len;
        self.trace_index_len = index.len;
        return changed;
    }

    pub fn mappingScan(self: *Cache, source: []const u8, ordinals: []const u32) MappingScan {
        return .{ .cache = self, .source = source, .base = Mapping.placement(source, ordinals) };
    }

    /// Use aligned ranges only for reasonably dense ordered scans that
    /// fit without wrapping. Keep compact selections for scattered keys.
    pub fn windowScan(self: *Cache, source: []const u8, ordinals: []const u32) MappingScan {
        const first = ordinals[0];
        const last = ordinals[ordinals.len - 1];
        const density_limit: usize = if (self.manager.ordinal_expand) 16 else 8;
        if ((last - first) / density_limit >= ordinals.len or source.len > 512)
            return self.mappingScan(source, ordinals);
        const end = first / Mapping.width + self.mappingSlots();
        // Keep compact mappings for wide, scattered filters. An aligned
        // prefix is eligible only when it covers a majority of positions.
        if (last / Mapping.width >= end and
            (!self.manager.ordinal_window_prefix or ordinals[ordinals.len / 2] / Mapping.width >= end))
            return self.mappingScan(source, ordinals);
        return .{ .cache = self, .source = source, .base = std.hash.Wyhash.hash(0, source), .windows = true, .window_end = end };
    }

    // Probe without changing probation. A race can only degrade placement.
    // The lookup revalidates the key and source under its own pin.
    fn mappingPriority(self: *Cache, hash: u64, key: Mapping) i8 {
        const slot = self.mappingEntry(hash);
        if (!slot.tryPin()) return -1;
        defer slot.unpin();
        const bytes = slot.bytes orelse return 1;
        if (!key.windowMatches(slot, bytes)) return 0;
        if (key.window != null) return 2;
        const selection = std.mem.sliceAsBytes(key.ordinals);
        if (slot.valid != key.source.len + 3 * selection.len) return 0;
        return if (std.mem.eql(u8, bytes[key.source.len..][0..selection.len], selection)) 2 else 0;
    }

    pub const Missing = std.StaticBitSet(Mapping.width);

    /// Return only positions actually proved by this window. No cache pin
    /// may cross a storage permit, a cursor seek or a blocking wait.
    pub fn available(self: *Cache, key: Mapping, ids: []u64, missing: *Missing) usize {
        const window = key.window orelse return 0;
        const slot = self.mappingEntry(key.hash);
        if (!slot.tryPin()) return 0;
        defer slot.unpin();
        const bytes = slot.bytes orelse return 0;
        if (!key.windowMatches(slot, bytes)) return 0;
        const mask = bytes[key.source.len..][0..Mapping.mask_len];
        const values = bytes[key.source.len + Mapping.mask_len ..];
        var found: usize = 0;
        missing.* = .empty;
        for (key.ordinals, ids, 0..) |ordinal, *id, i| {
            const pos = ordinal % Mapping.width;
            if (ordinal / Mapping.width != window or mask[pos / 8] & (@as(u8, 1) << @intCast(pos % 8)) == 0) {
                missing.set(i);
                continue;
            }
            @memcpy(std.mem.asBytes(id), values[pos * 8 ..][0..8]);
            found += 1;
        }
        return found;
    }

    fn copyMapping(self: *Cache, key: Mapping, ids: []u64) Lookup {
        std.debug.assert(key.source.len != 0 and key.ordinals.len == ids.len);
        return self.lookup(0, 0, 0, std.mem.sliceAsBytes(ids), true, key, null);
    }

    fn lookup(self: *Cache, file: u64, offset: usize, within: usize, out: []u8, comptime exact: bool, key: anytype, stats: ?*MappingStats) Lookup {
        const mapping = @TypeOf(key) == Mapping;
        const hash = if (mapping) key.hash else fingerprint(file, offset);
        const slot = if (mapping) self.mappingEntry(hash) else self.entry(file, offset);
        if (!slot.tryPin()) {
            if (mapping) if (stats) |s| {
                s.busy += key.ordinals.len;
            };
            return .miss;
        }
        if (slot.bytes) |bytes| {
            const hit = if (mapping) key.matches(slot, bytes, out) else slot.contains(file, offset, within, out.len);
            if (mapping) if (stats) |s| s.record(key, slot, bytes, hit);
            // A resident window with holes has already passed admission.
            // Refill it only after a successful authoritative lookup.
            if (mapping and !hit and key.window != null and key.windowMatches(slot, bytes)) {
                slot.unpin();
                return .admit;
            }
            if (hit) {
                if (!mapping) @memcpy(out, bytes[within..][0..out.len]);
                // Defer history reset to the next exclusive miss so hot
                // readers need no write to the page or its probation list.
                if (exact and slot.exact_history[0] != 0) slot.exact_hit.store(true, .monotonic);
                slot.unpin();
                if (!mapping) _ = self.hits.fetchAdd(1, .monotonic);
                return .hit;
            }
        } else if (mapping) {
            if (stats) |s| s.empty += key.ordinals.len;
        }
        if (!mapping) _ = self.misses.fetchAdd(1, .monotonic);
        // Different page keys can share a placement sample. Count repeat
        // accesses to the same key only, and hash the page only on misses.
        const cold_hash = if (mapping)
            if (key.window != null) hash else std.hash.Wyhash.hash(std.hash.Wyhash.hash(hash, key.source), std.mem.sliceAsBytes(key.ordinals))
        else
            hash;
        if (!slot.tryClaim(1)) {
            slot.unpin();
            return .miss;
        }
        defer slot.publish();
        if (exact) {
            if (slot.exact_hit.load(.monotonic)) {
                slot.exact_history = @splat(0);
                slot.exact_hit.store(false, .monotonic);
            }
            // A single probation key never admits alternating offsets. Remember
            // a short miss history until a hit protects the resident payload.
            // A hash collision can only invite a fill.
            const tag = if (cold_hash == 0) 1 else cold_hash;
            const repeated = std.mem.indexOfScalar(u64, &slot.exact_history, tag) != null;
            if (repeated) {
                slot.exact_history = @splat(0);
                return .admit;
            }
            const history = &slot.exact_history;
            std.mem.copyBackwards(u64, history[1..], history[0 .. history.len - 1]);
            history[0] = tag;
            return .miss;
        }
        const repeated = slot.probation_file == file and slot.probation_offset == offset;
        slot.probation_file = file;
        slot.probation_offset = offset;
        return if (repeated) .admit else .miss;
    }

    pub fn put(self: *Cache, file: u64, offset: usize, bytes: []const u8) void {
        self.putSized(file, offset, bytes, page_size, null);
    }

    // Exact reranks consume only the located bytes. On 4 KiB hosts a 768-D
    // float32 payload needs one physical page rather than four. Do not
    // undercharge hosts whose minimum allocation exceeds the slot budget.
    pub fn putExact(self: *Cache, file: u64, offset: usize, bytes: []const u8) void {
        if (bytes.len == 0 or bytes.len > page_size) return;
        self.putSized(file, offset, bytes, std.mem.alignForward(usize, bytes.len, std.heap.pageSize()), null);
    }

    pub fn putMapping(self: *Cache, key: Mapping, ids: []const u64) void {
        std.debug.assert(key.source.len != 0 and key.ordinals.len == ids.len);
        const len = if (key.window != null)
            key.source.len + Mapping.mask_len + Mapping.width * @sizeOf(u64)
        else
            key.source.len + ids.len * (@sizeOf(u32) + @sizeOf(u64));
        if (len > page_size) return;
        self.putSized(0, 0, std.mem.sliceAsBytes(ids), std.mem.alignForward(usize, len, std.heap.pageSize()), key);
    }

    fn fill(slot: *Entry, destination: []u8, file: u64, offset: usize, bytes: []const u8, key: anytype) void {
        var pos: usize = 0;
        if (@TypeOf(key) == Mapping) {
            if (key.window != null) return key.fillWindow(slot, destination, bytes);
            const selection = std.mem.sliceAsBytes(key.ordinals);
            @memcpy(destination[0..key.source.len], key.source);
            @memcpy(destination[key.source.len..][0..selection.len], selection);
            slot.source_len = key.source.len;
            pos = key.source.len + selection.len;
        } else slot.source_len = 0;
        @memcpy(destination[pos..][0..bytes.len], bytes);
        slot.ordinal_window = null;
        slot.file = file;
        slot.offset = offset;
        slot.valid = pos + bytes.len;
    }

    fn putSized(self: *Cache, file: u64, offset: usize, bytes: []const u8, capacity: usize, key: anytype) void {
        std.debug.assert(bytes.len <= capacity);
        if (capacity > page_size or std.heap.pageSize() > page_size) return;
        const mapping = @TypeOf(key) == Mapping;
        const slot = if (mapping) self.mappingEntry(key.hash) else self.entry(file, offset);
        if (!slot.tryClaim(0)) return;
        defer slot.publish();
        var reservation: resources.Reservation = undefined;
        if (slot.bytes) |old| {
            // A speculative fill cannot evict an intervening publication.
            if (mapping and key.empty_only) return;
            const needed = if (mapping) capacity else bytes.len;
            if (old.len >= needed) return fill(slot, old, file, offset, bytes, key);
            // Keep a smaller page if we cannot charge the difference.
            // Free it before allocating its replacement to bound residency.
            reservation = slot.reservation.?;
            if (mapping) {
                if (!reservation.tryGrowOptional(capacity - old.len)) return;
            } else {
                reservation.growBoundedOversized(capacity - old.len, 1) catch return;
            }
            std.heap.page_allocator.free(old);
            slot.bytes = null;
            slot.reservation = null;
            _ = self.resident.fetchSub(old.len, .monotonic);
        } else if (mapping) {
            reservation = self.manager.tryReserveOptional(.hbc_node_metadata_cache, capacity) orelse return;
        } else {
            reservation = self.manager.reserveImmediate(.hbc_node_metadata_cache, capacity) catch return;
        }
        const destination = std.heap.page_allocator.alloc(u8, capacity) catch {
            reservation.release();
            return;
        };
        fill(slot, destination, file, offset, bytes, key);
        slot.bytes = destination;
        slot.reservation = reservation;
        _ = self.resident.fetchAdd(capacity, .monotonic);
    }

    pub fn reclaim(ptr: *anyopaque, target: u64) u64 {
        return reclaimPages(ptr, target, false);
    }

    fn trimIdle(ptr: *anyopaque, target: u64) u64 {
        return reclaimPages(ptr, target, true);
    }

    fn reclaimPages(ptr: *anyopaque, target: u64, comptime idle: bool) u64 {
        const self: *Cache = @ptrCast(@alignCast(ptr));
        if (idle and self.resident.load(.monotonic) == 0) return 0;
        // Each idle chunk resumes where the last stopped. An empty slot
        // has no bytes to return and can still hold useful miss history.
        const start = if (idle) self.idle_hand else 0;
        var freed: u64 = 0;
        var visited: usize = 0;
        while (visited < self.capacitySlots() and freed < target) : (visited += 1) {
            const slot = self.slotAt((start + visited) % self.capacitySlots());
            if (!slot.tryClaim(0)) continue;
            if (idle and slot.bytes == null) {
                slot.publish();
                continue;
            }
            const bytes = slot.bytes;
            var reservation = slot.reservation;
            slot.bytes = null;
            slot.reservation = null;
            slot.probation_file = 0;
            slot.exact_history = @splat(0);
            slot.exact_hit.store(false, .monotonic);
            slot.publish();
            if (bytes) |owned| {
                std.heap.page_allocator.free(owned);
                reservation.?.release();
                freed += owned.len;
                _ = self.resident.fetchSub(owned.len, .monotonic);
            }
        }
        if (idle) self.idle_hand = (start + visited) % self.capacitySlots();
        _ = self.reclaimed.fetchAdd(freed, .monotonic);
        return freed;
    }

    pub fn deinit(self: *Cache) void {
        self.manager.unregisterReclaimer(self.reclaimer);
        _ = reclaim(self, std.math.maxInt(u64));
        std.debug.assert(self.resident.load(.monotonic) == 0);
        if (self.extra.len != 0) std.heap.page_allocator.free(self.extra);
        self.metadata.release();
        std.heap.page_allocator.destroy(self);
    }
};

test "projection page cache identity, probation, and pressure reclamation" {
    var manager = resources.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    const cache = try Cache.create(&manager);
    defer cache.deinit();
    var out: [3]u8 = undefined;
    try std.testing.expectEqual(.miss, cache.copy(1, 0, 0, &out));
    try std.testing.expectEqual(.admit, cache.copy(1, 0, 0, &out));
    cache.put(1, 0, "abcdef");
    try std.testing.expectEqual(.hit, cache.copy(1, 0, 2, &out));
    try std.testing.expectEqualStrings("cde", &out);
    try std.testing.expect(cache.copy(2, 0, 2, &out) != .hit);
    try std.testing.expect(cache.copy(1, 0, 5, &out) != .hit);
    try std.testing.expectEqual(@as(u64, page_size), Cache.reclaim(cache, 1));
    try std.testing.expectEqual(@as(u64, 0), cache.resident.load(.monotonic));
    try std.testing.expectEqual(.miss, cache.copy(1, 0, 0, &out));
}

test "projection page cache ordinal diagnostics distinguish conflicting selections and incomplete windows" {
    if (std.heap.pageSize() > page_size) return error.SkipZigTest;
    var manager = resources.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.trace_ordinal_io = true;
    manager.ordinal_two_way = false;
    const cache = try Cache.create(&manager);
    defer cache.deinit();
    try std.testing.expect(cache.observeProof("1/vec", "vec") == null);
    try std.testing.expect(!cache.observeProof("1/vec", "vec").?);
    try std.testing.expect(cache.observeProof("2/vec", "vec").?);
    try std.testing.expect(cache.observeProof("2/other", "other") == null);
    var scan = cache.windowScan("one", &.{ 0, 1 });
    defer scan.finish();
    var ids: [2]u64 = undefined;
    _ = scan.copy(0, &.{ 0, 1 }, &ids);
    cache.putMapping(.{ .source = "one", .window = 0, .ordinals = &.{0}, .hash = scan.base }, &.{100});
    try std.testing.expect(scan.copy(0, &.{ 0, 1 }, &ids) == .admit);
    try std.testing.expect(scan.copy(0, &.{0}, ids[0..1]) == .hit);
    const slot = cache.mappingEntry(scan.base);
    try std.testing.expect(slot.tryClaim(0));
    const busy = scan.copy(0, &.{ 0, 1 }, &ids);
    slot.publish();
    try std.testing.expect(busy == .miss);
    scan.source = "two";
    _ = scan.copy(0, &.{ 0, 1 }, &ids);
    scan.source = "one";
    scan.base -%= 1;
    _ = scan.copy(1, &.{ Cache.Mapping.width, Cache.Mapping.width + 1 }, &ids);
    try std.testing.expectEqualDeep(Cache.MappingStats{
        .empty = 2,
        .busy = 2,
        .hit = 1,
        .different_source = 2,
        .conflict = 2,
        .incomplete = 2,
    }, scan.positions);
}

test "projection page cache first fill reuses dense windows without displacing a racing publication" {
    if (std.heap.pageSize() > page_size) return error.SkipZigTest;
    var manager = resources.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.dense_snapshot_ordinal_windows = true;
    manager.ordinal_expand = true;
    manager.ordinal_first_fill = true;
    const cache = try Cache.create(&manager);
    defer cache.deinit();
    var ordinals: [Cache.Mapping.width / 16]u32 = undefined;
    var ids: [ordinals.len]u64 = undefined;
    for (&ordinals, &ids, 0..) |*ordinal, *id, i| {
        ordinal.* = @intCast(i * 16);
        id.* = 1000 + i;
    }
    var dst: [ids.len]u64 = undefined;
    var scan = cache.windowScan("source", &ordinals);
    defer scan.finish();
    try std.testing.expect(scan.windows);
    const key = (scan.copy(0, &ordinals, &dst)).admit;
    try std.testing.expect(key.empty_only);
    try std.testing.expectEqual(0, cache.resident.load(.monotonic));
    cache.putMapping(key, &ids);
    try std.testing.expect(scan.copy(0, &ordinals, &dst) == .hit);
    try std.testing.expectEqualSlices(u64, &ids, &dst);

    // A different snapshot hashed to the same slot must wait for probation.
    var next = cache.windowScan("restored", &ordinals);
    defer next.finish();
    next.base = scan.base;
    try std.testing.expect(next.copy(0, &ordinals, &dst) == .miss);
    const restored = next.copy(0, &ordinals, &dst).admit;
    try std.testing.expect(!restored.empty_only);
    var updated = ids;
    updated[0] = 555;
    cache.putMapping(restored, &updated);
    cache.putMapping(key, &ids);
    try std.testing.expect(next.copy(0, &ordinals, &dst) == .hit);
    try std.testing.expectEqualSlices(u64, &updated, &dst);

    // A sparse tail in an otherwise dense scan stays on probation.
    try std.testing.expect(next.copy(1, &.{Cache.Mapping.width}, dst[0..1]) == .miss);
    manager.ordinal_first_fill = false;
    var ordinary = cache.windowScan("ordinary", &ordinals);
    defer ordinary.finish();
    ordinary.base = scan.base +% 2;
    try std.testing.expect(ordinary.copy(0, &ordinals, &dst) == .miss);
}

test "projection page cache checks the whole mapping key across collisions and file leases" {
    if (std.heap.pageSize() > page_size) return error.SkipZigTest;
    var manager = resources.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    const cache = try Cache.create(&manager);
    defer cache.deinit();
    const key: Cache.Mapping = .{ .hash = Cache.fingerprint(0, 0), .source = "one", .ordinals = &.{ 1, 3 } };
    var ids: [2]u64 = @splat(0);
    cache.put(0, 0, "file");
    var pin = cache.borrow(0, 0, 0, 4).?;
    cache.putMapping(key, &.{ 51, 53 });
    try std.testing.expectEqualStrings("file", pin.bytes);
    pin.deinit();
    try std.testing.expectEqual(.miss, cache.copyMapping(key, &ids));
    try std.testing.expectEqual(.admit, cache.copyMapping(key, &ids));
    cache.putMapping(key, &.{ 51, 53 });
    try std.testing.expect(cache.borrow(0, 0, 0, 4) == null);
    var bytes: [4]u8 = undefined;
    try std.testing.expect(cache.copyExact(0, 0, &bytes) != .hit);
    var different = key;
    different.source = "two";
    try std.testing.expect(cache.copyMapping(different, &ids) != .hit);
    different = key;
    different.ordinals = &.{ 1, 4 };
    try std.testing.expect(cache.copyMapping(different, &ids) != .hit);
    try std.testing.expectEqualSlices(u64, &.{ 0, 0 }, &ids);
    try std.testing.expectEqual(.hit, cache.copyMapping(key, &ids));
    try std.testing.expectEqualSlices(u64, &.{ 51, 53 }, &ids);
    cache.put(0, 0, "next");
    try std.testing.expectEqual(.hit, cache.copyExact(0, 0, &bytes));
    try std.testing.expectEqualStrings("next", &bytes);
}

test "projection page cache shares a pinned mapping and skips busy replacements" {
    if (std.heap.pageSize() > page_size) return error.SkipZigTest;
    var manager = resources.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    const cache = try Cache.create(&manager);
    defer cache.deinit();
    const key: Cache.Mapping = .{ .hash = 7, .source = "one", .ordinals = &.{ 1, 3 } };
    cache.putMapping(key, &.{ 51, 53 });
    const slot = &cache.entries[7];
    var ids: [2]u64 = undefined;
    {
        // Hold the same pin as a copy paused inside matches().
        try std.testing.expect(slot.tryPin());
        defer slot.unpin();
        try std.testing.expectEqual(.hit, cache.copyMapping(key, &ids));
        try std.testing.expectEqualSlices(u64, &.{ 51, 53 }, &ids);
        cache.putMapping(key, &.{ 61, 63 });
        try std.testing.expectEqual(0, Cache.reclaim(cache, page_size));
        try std.testing.expectEqual(0, Cache.trimIdle(cache, page_size));
    }
    try std.testing.expectEqual(.hit, cache.copyMapping(key, &ids));
    try std.testing.expectEqualSlices(u64, &.{ 51, 53 }, &ids);
    {
        try std.testing.expect(slot.tryClaim(0));
        defer slot.publish();
        try std.testing.expectEqual(.miss, cache.copyMapping(key, &ids));
        try std.testing.expectEqual(0, Cache.reclaim(cache, page_size));
    }
    try std.testing.expectEqual(std.heap.pageSize(), Cache.reclaim(cache, page_size));
    var full: Cache.Entry = .{};
    full.users.store(Cache.Entry.exclusive - 1, .monotonic);
    try std.testing.expect(!full.tryPin());
    try std.testing.expectEqual(Cache.Entry.exclusive - 1, full.users.load(.monotonic));
}

test "projection page cache separates mapping probation for colliding dense selections" {
    if (std.heap.pageSize() > page_size) return error.SkipZigTest;
    var manager = resources.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    const cache = try Cache.create(&manager);
    defer cache.deinit();
    const ordinals = [_]u32{ 1, 2, 3, 6, 7, 8 };
    const key: Cache.Mapping = .{ .hash = Cache.Mapping.placement("one", &ordinals), .source = "one", .ordinals = &ordinals };
    var other = key;
    other.ordinals = &.{ 1, 3, 4, 6, 7, 8 };
    try std.testing.expect(Cache.Mapping.placement(other.source, other.ordinals) != key.hash);
    // Same placement sample with a different interior key.
    other.ordinals = &.{ 1, 2, 4, 6, 7, 8 };
    try std.testing.expectEqual(key.hash, Cache.Mapping.placement(other.source, other.ordinals));
    var source = key;
    source.source = "two";
    var ids: [6]u64 = undefined;
    try std.testing.expectEqual(.miss, cache.copyMapping(key, &ids));
    try std.testing.expectEqual(.miss, cache.copyMapping(other, &ids));
    try std.testing.expectEqual(.miss, cache.copyMapping(source, &ids));
    try std.testing.expectEqual(.admit, cache.copyMapping(key, &ids));
    cache.putMapping(key, &.{ 11, 12, 13, 16, 17, 18 });
    for (0..3) |_| {
        try std.testing.expectEqual(.miss, cache.copyMapping(other, &ids));
        try std.testing.expectEqual(.hit, cache.copyMapping(key, &ids));
    }
    try std.testing.expectEqual(.miss, cache.copyMapping(other, &ids));
    try std.testing.expectEqual(.admit, cache.copyMapping(other, &ids));
}

test "projection page cache preserves a small page when optional growth is declined" {
    const small = std.heap.pageSize();
    if (small >= page_size) return error.SkipZigTest;
    var manager = resources.ResourceManager.init(.{ .memory_budget = .{ .soft_limit_bytes = @sizeOf(Cache) + page_size } });
    defer manager.deinit(std.testing.allocator);
    const cache = try Cache.create(&manager);
    defer cache.deinit();
    const small_key: Cache.Mapping = .{ .hash = 2, .source = "small", .ordinals = &.{1} };
    cache.putMapping(small_key, &.{7});
    const identity = cache.entries[2].reservation.?.identity;
    const ordinals: [1280]u32 = @splat(1);
    const ids: [1280]u64 = @splat(77);
    const large_key: Cache.Mapping = .{ .hash = 2, .source = "large", .ordinals = &ordinals };
    var workspace = try manager.reserve(.dense_search_working_set, 1);
    defer workspace.release();
    cache.putMapping(large_key, &ids);
    try std.testing.expectEqual(small, cache.resident.load(.monotonic));
    workspace.release();
    {
        try std.testing.expect(manager.mutex.tryLock());
        defer manager.mutex.unlock();
        cache.putMapping(large_key, &ids);
    }
    var out: [ids.len]u64 = undefined;
    try std.testing.expectEqual(.hit, cache.copyMapping(small_key, out[0..1]));
    try std.testing.expectEqual(7, out[0]);
    cache.putMapping(large_key, &ids);
    try std.testing.expectEqual(identity, cache.entries[2].reservation.?.identity);
    try std.testing.expectEqual(.hit, cache.copyMapping(large_key, &out));
    try std.testing.expectEqualSlices(u64, &ids, &out);
    try std.testing.expectEqual(page_size, Cache.reclaim(cache, 1));
    try std.testing.expectEqual(@sizeOf(Cache), manager.snapshot().memory.used_bytes);
    try std.testing.expectEqual(0, manager.snapshot().memory.accounting_errors);
}

test "projection page cache batches mapping counts and skips pages past capacity" {
    if (std.heap.pageSize() > page_size) return error.SkipZigTest;
    var manager = resources.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    const cache = try Cache.create(&manager);
    defer cache.deinit();
    const ordinals = [_]u32{ 1, 3, 5, 7 };
    var scan = cache.mappingScan("source", &ordinals);
    var ids: [2]u64 = undefined;
    const key: Cache.Mapping = .{ .hash = scan.base, .source = scan.source, .ordinals = ordinals[0..2] };
    cache.putMapping(key, &.{ 11, 13 });
    try std.testing.expect(scan.copy(0, ordinals[0..2], &ids) == .hit);
    try std.testing.expectEqualSlices(u64, &.{ 11, 13 }, &ids);
    try std.testing.expect(scan.copy(1, ordinals[2..], &ids) == .miss);
    try std.testing.expect(scan.copy(slot_count, ordinals[0..2], &ids) == .miss);
    try std.testing.expectEqual(0, cache.hits.load(.monotonic));
    try std.testing.expectEqual(0, cache.misses.load(.monotonic));
    scan.finish();
    try std.testing.expectEqual(1, cache.hits.load(.monotonic));
    try std.testing.expectEqual(1, cache.misses.load(.monotonic));
}

test "projection page cache mapping admission stays below soft pressure without waiting" {
    if (std.heap.pageSize() > page_size) return error.SkipZigTest;
    var manager = resources.ResourceManager.init(.{ .memory_budget = .{ .soft_limit_bytes = @sizeOf(Cache) + page_size } });
    defer manager.deinit(std.testing.allocator);
    manager.dense_snapshot_ordinal_ranges = true;
    var workspace = try manager.reserve(.dense_search_working_set, page_size + 1);
    defer workspace.release();
    try std.testing.expect(manager.snapshotOrdinalCache() == null);
    workspace.shrink(1);
    const cache = manager.snapshotOrdinalCache().?;
    const key: Cache.Mapping = .{ .hash = 1, .source = "cut", .ordinals = &.{9} };
    cache.putMapping(key, &.{2});
    try std.testing.expectEqual(0, cache.resident.load(.monotonic));
    workspace.release();
    {
        try std.testing.expect(manager.mutex.tryLock());
        defer manager.mutex.unlock();
        cache.putMapping(key, &.{2});
        try std.testing.expectEqual(0, cache.resident.load(.monotonic));
    }
    cache.putMapping(key, &.{2});
    try std.testing.expect(cache.resident.load(.monotonic) > 0);
}

test "projection page cache idle trim preserves probation and resumes after a detached page" {
    if (std.heap.pageSize() > page_size) return error.SkipZigTest;
    var manager = resources.ResourceManager.init(.{ .memory_budget = .{ .soft_limit_bytes = @sizeOf(Cache) + page_size } });
    defer manager.deinit(std.testing.allocator);
    manager.post_ingest_reclaim = true;
    const cache = try Cache.create(&manager);
    defer cache.deinit();

    // The idle callback cannot recover the fixed metadata. A failed trim
    // must not turn a repeated mapped rerank into another first access.
    var workspace = try manager.reserve(.dense_apply_working_set, page_size + 1);
    defer workspace.release();
    var out: [1]u8 = undefined;
    try std.testing.expectEqual(.miss, cache.copyExact(1, 0, &out));
    try std.testing.expectEqual(.miss, cache.copy(2, 0, 0, &out));
    try std.testing.expectEqual(0, manager.trimAfterIdleForTest(1));
    try std.testing.expectEqual(.admit, cache.copyExact(1, 0, &out));
    try std.testing.expectEqual(.admit, cache.copy(2, 0, 0, &out));
    workspace.release();

    // Insert two pages in slot order. A new fill behind the hand must
    // survive the next chunk while the untouched second page is idle.
    var first: usize = 0;
    var second: usize = 1;
    while (cache.entry(3, first) == cache.entry(3, second)) second += 1;
    if (@intFromPtr(cache.entry(3, first)) > @intFromPtr(cache.entry(3, second)))
        std.mem.swap(usize, &first, &second);
    cache.put(3, first, "a");
    cache.put(3, second, "b");
    for (2..4) |epoch| {
        try std.testing.expectEqual(page_size, manager.trimAfterIdleForTest(epoch));
        if (epoch == 2) cache.put(3, first, "c");
    }
    try std.testing.expectEqual(.hit, cache.copy(3, first, 0, &out));
    try std.testing.expectEqualStrings("c", &out);
    var borrowed = cache.borrow(3, first, 0, 1).?;
    defer borrowed.deinit();
    try std.testing.expectEqual(0, Cache.trimIdle(cache, page_size));
    try std.testing.expectEqualStrings("c", borrowed.bytes);
}

test "projection page leases prevent overwrite and reclamation until the last reader" {
    var manager = resources.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    const cache = try Cache.create(&manager);
    defer cache.deinit();
    cache.put(1, 0, "abcdef");
    var first = cache.borrow(1, 0, 1, 3).?;
    var second = cache.borrow(1, 0, 0, 6).?;
    try std.testing.expect(cache.borrow(2, 0, 0, 3) == null);
    try std.testing.expect(cache.borrow(1, 0, 5, 3) == null);
    cache.put(1, 0, "changed");
    try std.testing.expectEqualStrings("bcd", first.bytes);
    try std.testing.expectEqual(@as(u64, 0), Cache.reclaim(cache, page_size));
    first.deinit();
    try std.testing.expectEqual(@as(u64, 0), Cache.reclaim(cache, page_size));
    try std.testing.expectEqualStrings("abcdef", second.bytes);
    second.deinit();
    try std.testing.expectEqual(@as(u64, page_size), Cache.reclaim(cache, page_size));
    try std.testing.expect(cache.borrow(1, 0, 0, 3) == null);
}

test "projection page cache grows an exact slot only after readers finish" {
    if (std.heap.pageSize() > page_size) return error.SkipZigTest;
    var manager = resources.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    const cache = try Cache.create(&manager);
    defer cache.deinit();
    const vector: [3072]u8 = @splat(1);
    const full: [page_size]u8 = @splat(2);
    cache.putExact(1, 0, &vector);
    try std.testing.expectEqual(std.mem.alignForward(usize, vector.len, std.heap.pageSize()), cache.resident.load(.monotonic));
    var reader = cache.borrow(1, 0, 0, vector.len).?;
    cache.put(1, 0, &full);
    try std.testing.expectEqualSlices(u8, &vector, reader.bytes);
    try std.testing.expectEqual(0, Cache.reclaim(cache, 1));
    reader.deinit();
    cache.put(1, 0, &full);
    try std.testing.expectEqual(page_size, cache.resident.load(.monotonic));
    var last: [1]u8 = undefined;
    try std.testing.expectEqual(.hit, cache.copy(1, 0, page_size - 1, &last));
    try std.testing.expectEqual(2, last[0]);
    try std.testing.expectEqual(page_size, Cache.reclaim(cache, 1));
    try std.testing.expectEqual(0, cache.resident.load(.monotonic));
}

test "projection page cache repeated exact reranks survive probation collisions" {
    if (std.heap.pageSize() > page_size) return error.SkipZigTest;
    var manager = resources.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    const cache = try Cache.create(&manager);
    defer cache.deinit();
    // 32 fixed queries with 124 distinct 1536-D candidates apiece. Replay
    // identical addresses with legacy single-key and exact probation.
    const candidates = 32 * 124;
    var legacy: usize = 0;
    var revised: usize = 0;
    var vector: [1536 * 4]u8 = @splat(0);
    var out: [vector.len]u8 = undefined;
    inline for (.{ false, true }) |exact| {
        for (0..4) |pass| {
            var hits: usize = 0;
            for (0..candidates) |id| {
                const offset = id * vector.len;
                std.mem.writeInt(u64, vector[0..8], id, .little);
                switch (if (exact) cache.copyExact(1, offset, &out) else cache.copy(1, offset, 0, &out)) {
                    .hit => {
                        try std.testing.expectEqualSlices(u8, &vector, &out);
                        hits += 1;
                    },
                    .miss => {},
                    .admit => {
                        try std.testing.expect(pass != 0);
                        cache.putExact(1, offset, &vector);
                    },
                }
            }
            if (pass == 3) {
                if (exact) revised = hits else legacy = hits;
            }
        }
        const used = cache.resident.load(.monotonic);
        try std.testing.expect(used <= slot_count * page_size);
        try std.testing.expectEqual(used, Cache.reclaim(cache, std.math.maxInt(u64)));
        try std.testing.expectEqual(.miss, cache.copyExact(1, 0, &out));
        _ = Cache.reclaim(cache, std.math.maxInt(u64));
    }
    std.debug.print("exact rerank cache candidates={d} legacy_hits={d} revised_hits={d}\n", .{ candidates, legacy, revised });
    try std.testing.expect(revised > 2 * legacy);
}

test "projection page cache exact probation protects hot offsets and replaces stale occupants" {
    if (std.heap.pageSize() > page_size) return error.SkipZigTest;
    var manager = resources.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    const cache = try Cache.create(&manager);
    defer cache.deinit();
    var other: usize = 1;
    while (cache.entry(1, other) != cache.entry(1, 0)) : (other += 1) {}
    var out: [1]u8 = undefined;
    try std.testing.expectEqual(.miss, cache.copyExact(1, 0, &out));
    try std.testing.expectEqual(.miss, cache.copyExact(1, other, &out));
    try std.testing.expectEqual(.admit, cache.copyExact(1, 0, &out));
    cache.putExact(1, 0, "a");
    try std.testing.expect(cache.hasExact(1, 0, 1));
    try std.testing.expect(!cache.hasExact(2, 0, 1));
    try std.testing.expect(!cache.hasExact(1, 0, 2));
    for (0..4) |_| {
        try std.testing.expectEqual(.miss, cache.copyExact(1, other, &out));
        try std.testing.expectEqual(.hit, cache.copyExact(1, 0, &out));
        try std.testing.expectEqualStrings("a", &out);
    }
    try std.testing.expectEqual(.miss, cache.copyExact(1, other, &out));
    try std.testing.expectEqual(.admit, cache.copyExact(1, other, &out));
    cache.putExact(1, other, "b");
    try std.testing.expectEqual(.miss, cache.copyExact(1, 0, &out));
    try std.testing.expectEqual(.hit, cache.copyExact(1, other, &out));
    try std.testing.expectEqualStrings("b", &out);
}

test "projection page cache ordinal validity survives partial fills and expires on reuse" {
    if (std.heap.pageSize() > page_size) return error.SkipZigTest;
    var manager = resources.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    const cache = try Cache.create(&manager);
    defer cache.deinit();
    const width = Cache.Mapping.width;
    const key: Cache.Mapping = .{ .hash = 7, .source = "one", .ordinals = &.{ 0, width - 1 }, .window = 0 };
    cache.putMapping(key, &.{ 0, 98 });
    const resident = cache.resident.load(.monotonic);
    try std.testing.expectEqual(page_size, resident);
    var out: [2]u64 = .{ 71, 72 };
    var other = key;
    other.ordinals = &.{ 0, 7 };
    try std.testing.expectEqual(.admit, cache.copyMapping(other, &out));
    try std.testing.expectEqualSlices(u64, &.{ 71, 72 }, &out);
    const slot = &cache.entries[7];
    try std.testing.expect(slot.tryPin());
    cache.putMapping(other, &.{ 0, 88 });
    try std.testing.expectEqual(0, Cache.reclaim(cache, page_size));
    slot.unpin();
    try std.testing.expectEqual(.admit, cache.copyMapping(other, &out));
    cache.putMapping(other, &.{ 0, 88 });
    try std.testing.expectEqual(resident, cache.resident.load(.monotonic));
    other.ordinals = &.{ 7, width - 1 };
    try std.testing.expectEqual(.hit, cache.copyMapping(other, &out));
    try std.testing.expectEqualSlices(u64, &.{ 88, 98 }, &out);
    other.source = "two";
    cache.putMapping(other, &.{ 7, 99 });
    try std.testing.expect(cache.copyMapping(key, &out) != .hit);
    other.ordinals = key.ordinals;
    try std.testing.expect(cache.copyMapping(other, &out) != .hit);
    other.window = 1;
    other.ordinals = &.{ width, width + 1 };
    cache.putMapping(other, &.{ 24, 25 });
    try std.testing.expectEqual(.hit, cache.copyMapping(other, &out));
    try std.testing.expectEqualSlices(u64, &.{ 24, 25 }, &out);
    try std.testing.expectEqual(resident, Cache.reclaim(cache, page_size));
    other.ordinals = &.{ width + 1, width + 2 };
    cache.putMapping(other, &.{ 25, 26 });
    other.ordinals = &.{ width, width + 1 };
    try std.testing.expect(cache.copyMapping(other, &out) != .hit);
    // Reuse of a range slot by the original compact format and file
    // pages must clear the type tag in both directions.
    cache.putMapping(key, &.{ 0, 98 });
    var compact = key;
    compact.window = null;
    cache.putMapping(compact, &.{ 100, 101 });
    try std.testing.expect(cache.copyMapping(key, &out) != .hit);
    try std.testing.expectEqual(.hit, cache.copyMapping(compact, &out));
    try std.testing.expectEqualSlices(u64, &.{ 100, 101 }, &out);
}

test "projection page cache ordinal prefix cannot evict a window through a sparse suffix" {
    if (std.heap.pageSize() > page_size) return error.SkipZigTest;
    var manager = resources.ResourceManager.init(.{});
    defer manager.deinit(std.testing.allocator);
    manager.ordinal_expand = true;
    manager.ordinal_window_prefix = false;
    const cache = try Cache.create(&manager);
    defer cache.deinit();
    const width = Cache.Mapping.width;
    const rows = try std.testing.allocator.alloc(u32, cache.capacitySlots() * width / 16 + 1);
    defer std.testing.allocator.free(rows);
    for (rows, 0..) |*row, j| row.* = @intCast(17 * width + j * 16);
    const tail = rows[rows.len - 1 ..];
    try std.testing.expect(!cache.windowScan("proof", rows).windows);
    manager.ordinal_window_prefix = true;
    var scan = cache.windowScan("proof", rows);
    defer scan.finish();
    try std.testing.expect(scan.windows);
    try std.testing.expectEqual(tail[0] / width, scan.window_end);
    var ids: [1]u64 = undefined;
    const key: Cache.Mapping = .{ .source = scan.source, .ordinals = rows[0..1], .hash = scan.base +% 17, .window = 17 };
    cache.putMapping(key, &.{392});
    for (0..4) |_| try std.testing.expect(scan.copy(1, tail, &ids) == .miss);
    try std.testing.expect(scan.copy(0, rows[0..1], &ids) == .hit);
    try std.testing.expectEqual(392, ids[0]);
    // A majority outside the first span still gets compact pages.
    @memset(rows[rows.len / 2 ..], tail[0]);
    try std.testing.expect(!cache.windowScan("proof", rows).windows);
}

test "projection page cache two ways keep colliding mappings and charge expanded directories" {
    if (std.heap.pageSize() > page_size) return error.SkipZigTest;
    for ([_]u64{ 32, 64, 128 }) |mib| {
        var manager = resources.ResourceManager.init(.{});
        defer manager.deinit(std.testing.allocator);
        manager.dense_snapshot_ordinal_windows = true;
        manager.ordinal_mib = mib;
        manager.ordinal_two_way = true;
        const cache = try Cache.create(&manager);
        defer cache.deinit();
        try std.testing.expectEqual(mib * 1024 * 1024, cache.capacitySlots() * page_size);
        const selection = [_]u32{ 1, 2, 40, 100 };
        var a = cache.mappingScan("A", &selection);
        var b = cache.mappingScan("B", &selection);
        a.base = cache.capacitySlots() - 1;
        b.base = a.base;
        var result: [4]u64 = undefined;
        for ([_]*Cache.MappingScan{ &a, &b }, 0..) |scan, j| {
            try std.testing.expect(scan.copy(0, &selection, &result) == .miss);
            const add = scan.copy(0, &selection, &result);
            try std.testing.expect(add == .admit);
            cache.putMapping(add.admit, &.{ j, 2, 40, 100 });
        }
        for ([_]*Cache.MappingScan{ &a, &b }, 0..) |scan, j| {
            try std.testing.expect(scan.copy(0, &selection, &result) == .hit);
            try std.testing.expectEqual(j, result[0]);
            scan.finish();
        }
        try std.testing.expectEqual(2 * std.heap.pageSize(), Cache.reclaim(cache, std.math.maxInt(u64)));
        try std.testing.expectEqual(0, manager.snapshot().memory.accounting_errors);
        try std.testing.expect(!cache.windowScan("A", &selection).windows);
        manager.ordinal_expand = true;
        try std.testing.expect(cache.windowScan("A", &.{ 1, 2, 40, 60 }).windows);
        try std.testing.expect(!cache.windowScan("A", &selection).windows);
    }
}

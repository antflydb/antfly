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

//! Persistent AVL index over immutable, committed WAL transaction buffers.
//! Extending a view copies only changed search paths, never previous payloads.
//! Version keys preserve reads at an older source boundary in a leading view.
const std = @import("std");
const Allocator = std.mem.Allocator;
const wal = @import("antfly_vectorindex").vector_block_wal;
pub const Record = wal.Record;

const Memory = @import("resource_manager.zig").ServingWalMemory;

/// A serving WAL chain owns its own node pages. Path copies can outlive
/// the transaction that allocated them, so recycle slots across appends,
/// but only after the final reader of a node releases it. Checkpointing
/// starts a fresh chain. No global pool survives the last reader.
const NodePool = struct {
    // Leave space for the link and allocator header inside 64 KiB.
    const capacity = (64 * 1024 - 64) / @sizeOf(Node);
    const Page = struct { next: ?*Page, slots: [capacity]Node };
    const vtable: Allocator.VTable = .{
        .alloc = take,
        .resize = Allocator.noResize,
        .remap = Allocator.noRemap,
        .free = give,
    };

    // Like the retained transaction chunks, the original parent must
    // outlive the chain. Use only for extensions by the serving owner.
    parent: Allocator,
    account: *Memory,
    mutex: std.atomic.Mutex = .unlocked,
    refill_denied: bool = false,
    pages: ?*Page = null,
    filled: usize = capacity,
    recycled: ?*Node = null,
    refs: usize = 1, // builders plus live nodes

    fn lock(self: *NodePool) void {
        @import("antfly_platform").sync.lockYielding(&self.mutex);
    }

    fn acquire(parent: Allocator, account: *Memory, base: ?*Node, n: usize) ?*NodePool {
        if (base) |node| {
            if (node.alloc.vtable == &vtable) {
                const pool: *NodePool = @ptrCast(@alignCast(node.alloc.ptr));
                if (pool.account == account) {
                    pool.lock();
                    pool.refs += 1;
                    pool.refill_denied = false;
                    pool.mutex.unlock();
                    return pool;
                }
            }
        }
        if (n < capacity / 2) return null;
        return init(parent, account);
    }

    fn init(parent: Allocator, account: *Memory) ?*NodePool {
        const pool = parent.create(NodePool) catch return null;
        pool.* = .{ .parent = parent, .account = account };
        _ = account.pool.fetchAdd(@sizeOf(NodePool), .monotonic);
        return pool;
    }

    fn allocator(self: *NodePool) Allocator {
        return .{ .ptr = self, .vtable = &vtable };
    }

    fn take(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, _: usize) ?[*]u8 {
        const self: *NodePool = @ptrCast(@alignCast(ctx));
        if (len != @sizeOf(Node) or alignment.toByteUnits() > @alignOf(Node)) return null;
        self.lock();
        while (self.filled == capacity and self.recycled == null) {
            // Defer growth retries until the next builder. Readers can
            // still return slots for this append to reuse.
            if (self.refill_denied) {
                self.mutex.unlock();
                return null;
            }
            // A parent can synchronously reclaim readers. Never call it under
            // the free-list lock. Another builder can win the refill race.
            self.mutex.unlock();
            const page = self.parent.create(Page) catch {
                self.lock();
                self.refill_denied = true;
                continue;
            };
            self.lock();
            if (self.filled == capacity and self.recycled == null) {
                page.next = self.pages;
                self.pages = page;
                self.filled = 0;
                _ = self.account.pool.fetchAdd(@sizeOf(Page), .monotonic);
            } else {
                self.mutex.unlock();
                self.parent.destroy(page);
                self.lock();
            }
        }
        const slot = if (self.recycled) |item| blk: {
            self.recycled = item.left;
            break :blk item;
        } else blk: {
            const item = &self.pages.?.slots[self.filled];
            self.filled += 1;
            break :blk item;
        };
        self.refs += 1;
        self.mutex.unlock();
        _ = self.account.pooled_nodes.fetchAdd(@sizeOf(Node), .monotonic);
        return @ptrCast(slot);
    }

    fn give(ctx: *anyopaque, buf: []u8, _: std.mem.Alignment, _: usize) void {
        const self: *NodePool = @ptrCast(@alignCast(ctx));
        _ = self.account.pooled_nodes.fetchSub(@sizeOf(Node), .monotonic);
        self.release(@ptrCast(@alignCast(buf.ptr)));
    }

    fn release(self: *NodePool, slot: ?*Node) void {
        self.lock();
        if (slot) |item| {
            item.left = self.recycled;
            self.recycled = item;
        }
        self.refs -= 1;
        const last = self.refs == 0;
        self.mutex.unlock();
        if (!last) return;
        var bytes: u64 = @sizeOf(NodePool);
        while (self.pages) |page| {
            self.pages = page.next;
            self.parent.destroy(page);
            bytes += @sizeOf(Page);
        }
        _ = self.account.pool.fetchSub(bytes, .monotonic);
        self.parent.destroy(self);
    }
};

const Chunk = struct {
    memory: ?*Memory = null,
    alloc: Allocator,
    refs: std.atomic.Value(usize) = .init(1),
    bytes: []u8,

    fn copy(alloc: Allocator, bytes: []const u8, memory: ?*Memory) !*Chunk {
        const self = try alloc.create(Chunk);
        errdefer alloc.destroy(self);
        self.* = .{ .alloc = alloc, .bytes = try alloc.dupe(u8, bytes), .memory = memory };
        if (memory) |m| _ = m.chunks.fetchAdd(@sizeOf(Chunk) + bytes.len, .monotonic);
        return self;
    }
    fn retain(self: *Chunk) void {
        _ = self.refs.fetchAdd(1, .monotonic);
    }
    fn release(self: *Chunk) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        const alloc = self.alloc;
        if (self.memory) |m| _ = m.chunks.fetchSub(@sizeOf(Chunk) + self.bytes.len, .monotonic);
        alloc.free(self.bytes);
        alloc.destroy(self);
    }
};

pub const Node = struct {
    alloc: Allocator,
    refs: std.atomic.Value(usize) = .init(1),
    chunk: *Chunk,
    record: Record,
    left: ?*Node,
    right: ?*Node,
    height: u8,
    // A committed WAL is bounded to 512 MiB. Keep bitmap GC admission
    // constant-time under the source lock, including after checkpoint cuts.
    upsert_count: u32,
    min_batch: u64,
    max_batch: u64,

    pub fn retain(self: *Node) *Node {
        _ = self.refs.fetchAdd(1, .monotonic);
        return self;
    }
    pub fn release(self: *Node) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        if (self.left) |node| node.release();
        if (self.right) |node| node.release();
        if (self.chunk.memory) |m| if (self.alloc.vtable != &NodePool.vtable) {
            _ = m.nodes.fetchSub(@sizeOf(Node), .monotonic);
        };
        self.chunk.release();
        self.alloc.destroy(self);
    }
    fn h(node: ?*Node) u8 {
        return if (node) |n| n.height else 0;
    }
    fn create(alloc: Allocator, chunk: *Chunk, record: Record, left: ?*Node, right: ?*Node) !*Node {
        var owner = alloc;
        const node = alloc.create(Node) catch |err| fallback: {
            if (alloc.vtable != &NodePool.vtable) return err;
            // A full page may exceed the remaining allocation budget.
            const pool: *NodePool = @ptrCast(@alignCast(alloc.ptr));
            owner = pool.parent;
            break :fallback try owner.create(Node);
        };
        node.* = .{
            .alloc = owner,
            .chunk = chunk,
            .record = record,
            .left = if (left) |n| n.retain() else null,
            .right = if (right) |n| n.retain() else null,
            .height = @max(h(left), h(right)) + 1,
            .upsert_count = @as(u32, @intFromBool(record.kind == .upsert)) +
                (if (left) |n| n.upsert_count else 0) + (if (right) |n| n.upsert_count else 0),
            .min_batch = @min(record.batch_id, @min(if (left) |n| n.min_batch else record.batch_id, if (right) |n| n.min_batch else record.batch_id)),
            .max_batch = @max(record.batch_id, @max(if (left) |n| n.max_batch else record.batch_id, if (right) |n| n.max_batch else record.batch_id)),
        };
        if (chunk.memory) |m| if (owner.vtable != &NodePool.vtable) {
            _ = m.nodes.fetchAdd(@sizeOf(Node), .monotonic);
        };
        chunk.retain();
        return node;
    }
    fn balanced(alloc: Allocator, chunk: *Chunk, record: Record, left: ?*Node, right: ?*Node) !*Node {
        if (@as(i16, h(left)) - h(right) > 1) {
            const l = left.?;
            if (h(l.left) >= h(l.right)) {
                const r = try create(alloc, chunk, record, l.right, right);
                defer r.release();
                return create(alloc, l.chunk, l.record, l.left, r);
            }
            const middle = l.right.?;
            const a = try create(alloc, l.chunk, l.record, l.left, middle.left);
            defer a.release();
            const b = try create(alloc, chunk, record, middle.right, right);
            defer b.release();
            return create(alloc, middle.chunk, middle.record, a, b);
        }
        if (@as(i16, h(right)) - h(left) > 1) {
            const r = right.?;
            if (h(r.right) >= h(r.left)) {
                const l = try create(alloc, chunk, record, left, r.left);
                defer l.release();
                return create(alloc, r.chunk, r.record, l, r.right);
            }
            const middle = r.left.?;
            const a = try create(alloc, chunk, record, left, middle.left);
            defer a.release();
            const b = try create(alloc, r.chunk, r.record, middle.right, r.right);
            defer b.release();
            return create(alloc, middle.chunk, middle.record, a, b);
        }
        return create(alloc, chunk, record, left, right);
    }
    fn put(alloc: Allocator, root: ?*Node, chunk: *Chunk, record: Record) Allocator.Error!*Node {
        const old = root orelse return create(alloc, chunk, record, null, null);
        switch (order(record, old.record)) {
            .eq => return create(alloc, chunk, record, old.left, old.right),
            .lt => {
                const child = try put(alloc, old.left, chunk, record);
                defer child.release();
                return balanced(alloc, old.chunk, old.record, child, old.right);
            },
            .gt => {
                const child = try put(alloc, old.right, chunk, record);
                defer child.release();
                return balanced(alloc, old.chunk, old.record, old.left, child);
            },
        }
    }

    pub fn lookup(root: ?*Node, key: []const u8, hash: u64, sequence: u64) ?Record {
        var cursor = root;
        var found: ?Record = null;
        while (cursor) |node| {
            const cmp = keyOrder(node.record, hash, key);
            if (cmp == .gt or (cmp == .eq and node.record.source_sequence > sequence)) {
                cursor = node.left;
            } else {
                if (cmp == .eq) found = node.record;
                cursor = node.right;
            }
        }
        return found;
    }

    /// Join arbitrary-height AVL subtrees; checkpoint filtering can remove
    /// many levels at once, unlike a single insertion/deletion rotation.
    fn join(alloc: Allocator, left: ?*Node, pivot: *Node, right: ?*Node) Allocator.Error!*Node {
        if (@as(i16, h(left)) > @as(i16, h(right)) + 1) {
            const l = left.?;
            const child = try join(alloc, l.right, pivot, right);
            defer child.release();
            return balanced(alloc, l.chunk, l.record, l.left, child);
        }
        if (@as(i16, h(right)) > @as(i16, h(left)) + 1) {
            const r = right.?;
            const child = try join(alloc, left, pivot, r.left);
            defer child.release();
            return balanced(alloc, r.chunk, r.record, child, r.right);
        }
        return create(alloc, pivot.chunk, pivot.record, left, right);
    }

    fn withoutMin(alloc: Allocator, root: *Node) Allocator.Error!?*Node {
        const left = root.left orelse return if (root.right) |r| r.retain() else null;
        const child = try withoutMin(alloc, left);
        defer if (child) |n| n.release();
        return try balanced(alloc, root.chunk, root.record, child, root.right);
    }

    /// Retain only committed transactions after an exact checkpoint receipt.
    /// Use the batch identity to preserve same-sequence tail mutations.
    /// A tiny suffix must not pin a whole pre-checkpoint pool. When trimming
    /// a pooled chain, copy surviving nodes into a fresh pool, sharing the
    /// payloads. Fall back to normal subtree sharing under memory pressure.
    pub fn afterBatch(alloc: Allocator, root: ?*Node, batch: u64) Allocator.Error!?*Node {
        const node = root orelse return null;
        if (node.max_batch <= batch) return null;
        if (node.min_batch > batch) return node.retain();
        if (node.alloc.vtable == &NodePool.vtable) {
            const old: *NodePool = @ptrCast(@alignCast(node.alloc.ptr));
            if (NodePool.init(alloc, old.account)) |pool| {
                defer pool.release(null);
                if (filterBatch(pool.allocator(), node, batch)) |tail| return tail else |_| {}
            }
        }
        return filterBatch(alloc, node, batch);
    }

    fn filterBatch(alloc: Allocator, root: ?*Node, batch: u64) Allocator.Error!?*Node {
        const node = root orelse return null;
        if (node.max_batch <= batch) return null;
        if (node.min_batch > batch and alloc.vtable != &NodePool.vtable) return node.retain();
        const left = try filterBatch(alloc, node.left, batch);
        defer if (left) |n| n.release();
        const right = try filterBatch(alloc, node.right, batch);
        defer if (right) |n| n.release();
        if (node.record.batch_id > batch) return try join(alloc, left, node, right);
        if (left == null) return if (right) |r| r.retain() else null;
        var pivot = right orelse return left.?.retain();
        while (pivot.left) |l| pivot = l;
        const rest = try withoutMin(alloc, right.?);
        defer if (rest) |n| n.release();
        return try join(alloc, left, pivot, rest);
    }

    pub fn collectByShard(root: ?*Node, alloc: Allocator, shards: []std.ArrayListUnmanaged(Record)) Allocator.Error!void {
        const node = root orelse return;
        try collectByShard(node.left, alloc, shards);
        const shard: usize = @intCast(node.record.key_hash & (shards.len - 1));
        const rows = &shards[shard];
        if (rows.items.len != 0 and keyOrder(rows.items[rows.items.len - 1], node.record.key_hash, node.record.key) == .eq) {
            rows.items[rows.items.len - 1] = node.record;
        } else try rows.append(alloc, node.record);
        try collectByShard(node.right, alloc, shards);
    }
};

fn keyOrder(record: Record, hash: u64, key: []const u8) std.math.Order {
    const hashes = std.math.order(record.key_hash, hash);
    return if (hashes == .eq) std.mem.order(u8, record.key, key) else hashes;
}
fn order(a: Record, b: Record) std.math.Order {
    const keys = keyOrder(a, b.key_hash, b.key);
    if (keys != .eq) return keys;
    const sequences = std.math.order(a.source_sequence, b.source_sequence);
    if (sequences != .eq) return sequences;
    const revisions = std.math.order(a.revision, b.revision);
    return if (revisions != .eq) revisions else std.math.order(a.batch_id, b.batch_id);
}

/// Build the first published tree directly from a validated replay's sorted
/// mutation offsets. Equal versions within a transaction use the last record,
/// as in put(). The original allocation remains with the caller on error.
pub fn adoptReplay(alloc: Allocator, bytes: *[]u8, records: []const Record, sorted: []const usize) !?*Node {
    if (sorted.len == 0) {
        alloc.free(bytes.*);
        bytes.* = &.{};
        return null;
    }
    var unique: usize = 1;
    for (sorted[1..], sorted[0 .. sorted.len - 1]) |next, prev| {
        if (order(records[prev], records[next]) != .eq) unique += 1;
    }
    const chunk = try alloc.create(Chunk);
    chunk.* = .{ .alloc = alloc, .bytes = &.{} };
    defer chunk.release();
    var cursor: usize = 0;
    const root = try buildReplayTree(alloc, chunk, records, sorted, &cursor, unique);
    std.debug.assert(cursor == sorted.len);
    chunk.bytes = bytes.*;
    bytes.* = &.{};
    return root;
}

fn buildReplayTree(alloc: Allocator, chunk: *Chunk, records: []const Record, sorted: []const usize, cursor: *usize, count: usize) Allocator.Error!?*Node {
    if (count == 0) return null;
    const half = count / 2;
    const left = try buildReplayTree(alloc, chunk, records, sorted, cursor, half);
    defer if (left) |node| node.release();
    const first = records[sorted[cursor.*]];
    cursor.* += 1;
    while (cursor.* < sorted.len and order(first, records[sorted[cursor.*]]) == .eq) cursor.* += 1;
    const latest = records[sorted[cursor.* - 1]];
    const right = try buildReplayTree(alloc, chunk, records, sorted, cursor, count - half - 1);
    defer if (right) |node| node.release();
    return try Node.create(alloc, chunk, latest, left, right);
}

pub fn extend(alloc: Allocator, base: ?*Node, committed: []const u8) !?*Node {
    return extendServing(alloc, base, committed, null);
}

pub fn extendServing(alloc: Allocator, base: ?*Node, committed: []const u8, memory: ?*Memory) !?*Node {
    if (committed.len == 0) return if (base) |node| node.retain() else null;
    const chunk = try Chunk.copy(alloc, committed, memory);
    defer chunk.release();
    var parsed = try wal.Replay.parse(alloc, chunk.bytes);
    defer parsed.deinit();
    if (parsed.committed_bytes != committed.len) return error.UncommittedVectorWalView;
    const pool = if (memory != null and memory.?.pool_enabled)
        NodePool.acquire(alloc, memory.?, base, parsed.records.items.len)
    else
        null;
    defer if (pool) |p| p.release(null);
    const node_alloc = if (pool) |p| p.allocator() else alloc;
    var root = if (base) |node| node.retain() else null;
    errdefer if (root) |node| node.release();
    for (parsed.records.items) |record| {
        if (record.kind != .upsert and record.kind != .reference and record.kind != .tombstone) continue;
        const next = try Node.put(node_alloc, root, chunk, record);
        if (root) |node| node.release();
        root = next;
    }
    return root;
}

fn testVersionChain(alloc: Allocator, count: usize) !void {
    var root: ?*Node = null;
    defer if (root) |node| node.release();
    const hash = @import("antfly_vectorindex").vector_block.keyHash("ordered");
    // Same-key monotonic source versions exercise the pathological ordered
    // input of an ordinary BST and every persistent right-side rotation.
    for (0..count) |i| {
        var writer = wal.Writer.init(alloc);
        defer writer.deinit();
        try writer.appendUpsert(i + 1, i + 1, i + 1, "ordered", &.{@floatFromInt(i)});
        try writer.commit(i + 1, i + 1);
        const next = try extend(alloc, root, writer.bytes());
        if (root) |old| {
            try std.testing.expectEqual(@as(u64, i), Node.lookup(old, "ordered", hash, i + 1).?.source_sequence);
            old.release();
        }
        root = next;
    }
    try std.testing.expect(root.?.height < 2 * (std.math.log2_int(usize, count) + 1));
    for (0..count) |i| try std.testing.expectEqual(@as(u64, i + 1), Node.lookup(root, "ordered", hash, i + 1).?.source_sequence);
    var shards = @as([4]std.ArrayListUnmanaged(Record), @splat(.empty));
    defer for (&shards) |*shard| shard.deinit(alloc);
    try Node.collectByShard(root, alloc, &shards);
    try std.testing.expectEqual(@as(usize, 1), shards[hash & 3].items.len);
    try std.testing.expectEqual(@as(u64, count), shards[hash & 3].items[0].source_sequence);
}

fn verifyBalance(node: ?*Node) !void {
    const n = node orelse return;
    try std.testing.expect(@abs(@as(i16, Node.h(n.left)) - Node.h(n.right)) <= 1);
    try std.testing.expectEqual(@max(Node.h(n.left), Node.h(n.right)) + 1, n.height);
    try verifyBalance(n.left);
    try verifyBalance(n.right);
}

fn testCheckpointFilter(alloc: Allocator, count: usize) !void {
    var root: ?*Node = null;
    defer if (root) |n| n.release();
    for (0..count) |i| {
        var writer = wal.Writer.init(alloc);
        defer writer.deinit();
        var key_buf: [32]u8 = undefined;
        const key = try std.fmt.bufPrint(&key_buf, "key-{d}", .{(i * 17) % count});
        try writer.appendUpsert(i + 1, 7, 1, key, &.{@floatFromInt(i)});
        try writer.commit(i + 1, 7);
        const next = try extend(alloc, root, writer.bytes());
        if (root) |n| n.release();
        root = next;
    }
    for (0..count + 1) |floor| {
        const tail = try Node.afterBatch(alloc, root, floor);
        defer if (tail) |n| n.release();
        try verifyBalance(tail);
        try std.testing.expectEqual(count - floor, if (tail) |n| n.upsert_count else 0);
        for (0..count) |i| {
            var key_buf: [32]u8 = undefined;
            const key = try std.fmt.bufPrint(&key_buf, "key-{d}", .{(i * 17) % count});
            const hash = @import("antfly_vectorindex").vector_block.keyHash(key);
            const original = Node.lookup(root, key, hash, 7).?;
            const result = Node.lookup(tail, key, hash, 7);
            if (i < floor) {
                try std.testing.expect(result == null);
            } else {
                try std.testing.expectEqual(original.vector_bytes.ptr, result.?.vector_bytes.ptr);
                try std.testing.expectEqual(original.batch_id, result.?.batch_id);
            }
        }
    }
}

test "vector WAL checkpoint filtering shares payloads and preserves AVL balance" {
    try testCheckpointFilter(std.testing.allocator, 128);
}

test "vector WAL checkpoint filtering allocation failures preserve old leases" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, testCheckpointFilter, .{@as(usize, 9)});
}

test "vector WAL ordered versions remain balanced" {
    try testVersionChain(std.testing.allocator, 256);
}

test "vector WAL persistent path allocation failures preserve ownership" {
    try std.testing.checkAllAllocationFailures(std.testing.allocator, testVersionChain, .{@as(usize, 9)});
}

test "vector WAL views retain old revisions and payload ownership" {
    const alloc = std.testing.allocator;
    var first = wal.Writer.init(alloc);
    defer first.deinit();
    try first.appendUpsert(1, 1, 1, "key", &.{1});
    try first.commit(1, 1);
    const old = (try extend(alloc, null, first.bytes())).?;
    defer old.release();
    var second = wal.Writer.initAfterCommitted(alloc, 1, 1);
    defer second.deinit();
    try second.appendTombstone(2, 2, 2, "key");
    try second.commit(2, 2);
    const newer = (try extend(alloc, old, second.bytes())).?;
    defer newer.release();
    try std.testing.expectEqual(@as(u32, 1), newer.upsert_count);
    const hash = @import("antfly_vectorindex").vector_block.keyHash("key");
    try std.testing.expectEqual(wal.Kind.upsert, Node.lookup(old, "key", hash, 2).?.kind);
    try std.testing.expectEqual(wal.Kind.upsert, Node.lookup(newer, "key", hash, 1).?.kind);
    try std.testing.expectEqual(wal.Kind.tombstone, Node.lookup(newer, "key", hash, 2).?.kind);
    try std.testing.expectEqual(Node.lookup(old, "key", hash, 1).?.vector_bytes.ptr, Node.lookup(newer, "key", hash, 1).?.vector_bytes.ptr);
}

fn measuredTree(alloc: Allocator, memory: *Memory, bytes: []const u8) !void {
    const root = (try extendServing(alloc, null, bytes, memory)).?;
    defer root.release();
    const pinned = root.retain();
    defer pinned.release();
    const after_pin = memory.snapshot();
    try std.testing.expectEqual(@as(u64, @sizeOf(Chunk) + bytes.len), after_pin.chunks);
    try std.testing.expectEqual(@as(u64, (NodePool.capacity + 7) * @sizeOf(Node)), after_pin.nodes + after_pin.pooled_nodes);
    if (after_pin.pool != 0) {
        try std.testing.expect(after_pin.pool >= after_pin.pooled_nodes);
    }
    try verifyBalance(pinned);

    var writer = wal.Writer.initAfterCommitted(alloc, 1, 1);
    defer writer.deinit();
    try writer.appendTombstone(2, 2, 2, "id-0");
    try writer.commit(2, 2);
    const hash = @import("antfly_vectorindex").vector_block.keyHash("id-0");
    const second = (try extendServing(alloc, root, writer.bytes(), memory)).?;
    {
        defer second.release();
        const retained = memory.snapshot();
        try std.testing.expectEqual(after_pin.chunks + @sizeOf(Chunk) + writer.bytes().len, retained.chunks);
        try std.testing.expect(retained.nodes + retained.pooled_nodes > after_pin.nodes + after_pin.pooled_nodes);
        try std.testing.expectEqual(after_pin.pool, retained.pool);
        try std.testing.expectEqual(.tombstone, Node.lookup(second, "id-0", hash, 2).?.kind);
        try std.testing.expectEqual(.upsert, Node.lookup(second, "id-0", hash, 1).?.kind);
    }
    try std.testing.expectEqual(after_pin, memory.snapshot());
    try std.testing.expectEqual(.upsert, Node.lookup(pinned, "id-0", hash, 2).?.kind);
}

test "serving vector WAL memory charges immutable chunks once and releases pooled pages on final pin" {
    const alloc = std.testing.allocator;
    var writer = wal.Writer.init(alloc);
    defer writer.deinit();
    for (0..NodePool.capacity + 7) |i| {
        var buf: [32]u8 = undefined;
        const key = try std.fmt.bufPrint(&buf, "id-{d}", .{i});
        try writer.appendUpsert(1, 1, 1, key, &.{1.0});
    }
    try writer.commit(1, 1);
    for ([_]bool{ false, true }) |enabled| {
        var memory: Memory = .{ .pool_enabled = enabled };
        try measuredTree(alloc, &memory, writer.bytes());
        try std.testing.expectEqual(Memory.Snapshot{}, memory.snapshot());
        try std.testing.expectError(error.UncommittedVectorWalView, extendServing(alloc, null, writer.bytes()[0 .. writer.bytes().len - 1], &memory));
        try std.testing.expectEqual(0, memory.snapshot().retained());
    }
}

test "serving vector WAL pool frees every page on allocation failure" {
    const alloc = std.testing.allocator;
    var writer = wal.Writer.init(alloc);
    defer writer.deinit();
    for (0..NodePool.capacity + 7) |i| {
        var buf: [32]u8 = undefined;
        try writer.appendUpsert(1, 1, 1, try std.fmt.bufPrint(&buf, "id-{d}", .{i}), &.{1.0});
    }
    try writer.commit(1, 1);
    var memory: Memory = .{ .pool_enabled = true };
    // A failed optional pool setup can fall back to ordinary nodes.
    for (0..128) |i| {
        var failing = std.testing.FailingAllocator.init(alloc, .{ .fail_index = i });
        measuredTree(failing.allocator(), &memory, writer.bytes()) catch |e| switch (e) {
            error.OutOfMemory => {},
            else => return e,
        };
        try std.testing.expectEqual(Memory.Snapshot{}, memory.snapshot());
        try std.testing.expectEqual(failing.allocated_bytes, failing.freed_bytes);
        if (!failing.has_induced_failure) return;
    }
    return error.IncompleteFailureSweep;
}

test "serving vector WAL bounds refused page requests and retries growth on the next append" {
    const PageGate = struct {
        blocked: bool = false,
        denials: usize = 0,

        fn take(ctx: *anyopaque, len: usize, alignment: std.mem.Alignment, ra: usize) ?[*]u8 {
            const gate: *@This() = @ptrCast(@alignCast(ctx));
            if (gate.blocked and len == @sizeOf(NodePool.Page)) {
                gate.denials += 1;
                return null;
            }
            return std.testing.allocator.rawAlloc(len, alignment, ra);
        }

        fn give(_: *anyopaque, buf: []u8, alignment: std.mem.Alignment, ra: usize) void {
            std.testing.allocator.rawFree(buf, alignment, ra);
        }
    };
    var gate: PageGate = .{};
    const alloc: Allocator = .{ .ptr = &gate, .vtable = &.{
        .alloc = PageGate.take,
        .resize = Allocator.noResize,
        .remap = Allocator.noRemap,
        .free = PageGate.give,
    } };
    var memory: Memory = .{ .pool_enabled = true };
    defer std.testing.expectEqual(Memory.Snapshot{}, memory.snapshot()) catch unreachable;
    var first = wal.Writer.init(alloc);
    defer first.deinit();
    var second = wal.Writer.initAfterCommitted(alloc, 1, 1);
    defer second.deinit();
    const rows = NodePool.capacity / 2 + 3;
    for (0..rows) |i| {
        var buf: [32]u8 = undefined;
        const key = try std.fmt.bufPrint(&buf, "id-{d}", .{i});
        try first.appendUpsert(1, 1, 1, key, &.{1.0});
        try second.appendUpsert(2, 2, 2, key, &.{2.0});
    }
    try first.commit(1, 1);
    try second.commit(2, 2);
    const pin = (try extendServing(alloc, null, first.bytes(), &memory)).?;
    defer pin.release();
    const hash = @import("antfly_vectorindex").vector_block.keyHash("id-0");
    for ([_]bool{ true, false }) |blocked| {
        gate.blocked = blocked;
        const next = (try extendServing(alloc, pin, second.bytes(), &memory)).?;
        defer next.release();
        try verifyBalance(next);
        try std.testing.expectEqual(1, Node.lookup(pin, "id-0", hash, 2).?.batch_id);
        try std.testing.expectEqual(2, Node.lookup(next, "id-0", hash, 2).?.batch_id);
        try std.testing.expectEqual(blocked, memory.snapshot().nodes != 0);
        try std.testing.expectEqual(1, gate.denials);
    }
}

test "serving vector WAL reuses released paths and a checkpoint suffix releases the old pool" {
    const alloc = std.testing.allocator;
    var memory: Memory = .{ .pool_enabled = true };
    const rows = NodePool.capacity / 2 + 3;
    const batches = 10;
    var current: ?*Node = null;
    defer if (current) |n| n.release();
    var pin: ?*Node = null;
    defer if (pin) |n| n.release();
    const hash = @import("antfly_vectorindex").vector_block.keyHash("id-0");
    for (1..batches + 1) |batch| {
        var writer = wal.Writer.initAfterCommitted(alloc, batch - 1, batch - 1);
        defer writer.deinit();
        for (0..rows) |i| {
            var buf: [32]u8 = undefined;
            try writer.appendUpsert(batch, batch, 1, try std.fmt.bufPrint(&buf, "id-{d}", .{i}), &.{1.0});
        }
        try writer.commit(batch, batch);
        const next = (try extendServing(alloc, current, writer.bytes(), &memory)).?;
        if (current) |old| old.release();
        current = next;
        if (batch == 1) pin = next.retain();
        try std.testing.expectEqual(1, Node.lookup(pin, "id-0", hash, batch).?.batch_id);
        try std.testing.expectEqual(batch, Node.lookup(next, "id-0", hash, batch).?.batch_id);
    }
    const before = memory.snapshot();
    try std.testing.expectEqual(0, before.nodes);
    try std.testing.expect(before.pooled_nodes >= batches * rows * @sizeOf(Node));
    try std.testing.expectEqual(pin.?.alloc.ptr, current.?.alloc.ptr);
    // Each append pins the entire preceding root until publication. A batch
    // touching every key can copy paths across that whole tree. Bound the
    // high-water mark by both roots, the first pin and transient AVL paths.
    const live_bound = batches * rows + (batches - 1) * rows + rows + 4 * @as(usize, current.?.height);
    const page_bound = try std.math.divCeil(usize, live_bound, NodePool.capacity);
    try std.testing.expect(before.pool <= @sizeOf(NodePool) + page_bound * @sizeOf(NodePool.Page));
    const tail = (try Node.afterBatch(alloc, current, batches - 1)).?;
    defer tail.release();
    try verifyBalance(tail);
    try std.testing.expectEqual(rows, tail.upsert_count);
    try std.testing.expect(Node.lookup(tail, "id-0", hash, batches - 1) == null);
    try std.testing.expectEqual(Node.lookup(current, "id-0", hash, batches).?.vector_bytes.ptr, Node.lookup(tail, "id-0", hash, batches).?.vector_bytes.ptr);
    current.?.release();
    current = null;
    try std.testing.expect(memory.snapshot().pool > before.pool);
    try std.testing.expectEqual(1, Node.lookup(pin, "id-0", hash, batches).?.batch_id);
    const reader = try std.Thread.spawn(.{}, Node.release, .{pin.?});
    pin = null;
    reader.join();
    const after = memory.snapshot();
    try std.testing.expectEqual(@sizeOf(NodePool) + @sizeOf(NodePool.Page), after.pool);
    try std.testing.expectEqual(rows * @sizeOf(Node), after.pooled_nodes);
}

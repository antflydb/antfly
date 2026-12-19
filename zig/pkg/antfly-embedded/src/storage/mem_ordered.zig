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

//! Persistent ordered map used by the in-memory backend.
//!
//! Entries are keyed by `(namespace, key)` and kept in sort order (a null
//! namespace sorts before any named namespace, then by key bytes). The map is a
//! treap: a binary search tree on the key with a heap order on a hash-derived
//! priority, which keeps it balanced in expectation regardless of insertion
//! order without storing any per-tree RNG state.
//!
//! Crucially the tree is *persistent*: insert/delete copy only the O(log n)
//! nodes on the path and share every untouched subtree, so producing a new
//! version is O(log n) and taking a read snapshot is O(1) (retain the root).
//! Nodes are reference counted, so older snapshots stay valid until released.
//! This replaces an earlier sorted-array store whose every transaction cloned
//! the whole array (O(n) snapshots, O(n^2) ingest).

const std = @import("std");
const Allocator = std.mem.Allocator;
const Order = std.math.Order;

const priority_seed: u64 = 0x2545f4914f6cdd1d;

fn priorityFor(name: ?[]const u8, key: []const u8) u64 {
    var hasher = std.hash.Wyhash.init(priority_seed);
    if (name) |namespace| {
        hasher.update(&.{1});
        var namespace_len: [8]u8 = undefined;
        std.mem.writeInt(u64, &namespace_len, @intCast(namespace.len), .little);
        hasher.update(&namespace_len);
        hasher.update(namespace);
    } else {
        hasher.update(&.{0});
    }
    hasher.update(key);
    return hasher.final();
}

/// Order of `(a_name, a_key)` relative to `(b_name, b_key)`: a null namespace
/// sorts first, then namespaces compare by bytes, then keys compare by bytes.
pub fn compareKeys(a_name: ?[]const u8, a_key: []const u8, b_name: ?[]const u8, b_key: []const u8) Order {
    const namespace_order = if (a_name == null and b_name == null)
        Order.eq
    else if (a_name == null)
        Order.lt
    else if (b_name == null)
        Order.gt
    else
        std.mem.order(u8, a_name.?, b_name.?);
    if (namespace_order != .eq) return namespace_order;
    return std.mem.order(u8, a_key, b_key);
}

// Path copying changes links, not the catalog records they index. Keep the
// immutable bytes in one allocation independent of the links so rotations and
// long-lived snapshots share even multi-megabyte inline text segments.
const Payload = struct {
    refs: std.atomic.Value(usize) = .init(1),
    allocation_len: usize,
    // Only adopted records store their immutable value outside this block.
    adopted: []const u8 = &.{},

    fn retainRef(self: *Payload) void {
        _ = self.refs.fetchAdd(1, .monotonic);
    }

    fn releaseRef(self: *Payload, alloc: Allocator) void {
        if (self.refs.fetchSub(1, .acq_rel) != 1) return;
        const data: [*]align(@alignOf(Payload)) u8 = @ptrCast(self);
        alloc.free(self.adopted);
        alloc.free(data[0..self.allocation_len]);
    }
};

pub const min_lease_bytes: usize = 4096;

/// Pins one immutable value independently of the tree or its snapshots.
/// Release once with the allocator that owns the tree.
pub const ValueLease = struct {
    owner: *Payload,
    value: []const u8,

    pub fn bytes(self: ValueLease) []const u8 {
        return self.value;
    }

    pub fn release(self: ValueLease, alloc: Allocator) void {
        self.owner.releaseRef(alloc);
    }
};

const Node = struct {
    // Atomic: nodes are shared across snapshots, and the backend mutates these
    // refcounts off the backend mutex — a writer `retain`s shared path nodes
    // during an unlocked `put` while a concurrent reader `releaseNode`s the same
    // nodes on abort/commit. A non-atomic counter loses updates here, dropping
    // refs to zero early (use-after-free) or underflowing (the `-= 1` overflow
    // panic). The node *contents* stay immutable after makeNode (copy-on-write),
    // so only this counter needs synchronization.
    refs: usize,
    payload: *Payload,
    name: ?[]const u8,
    key: []const u8,
    value: []const u8,
    priority: u64,
    left: ?*Node = null,
    right: ?*Node = null,

    fn order(self: *const Node, name: ?[]const u8, key: []const u8) Order {
        return compareKeys(self.name, self.key, name, key);
    }
};

fn retain(node: ?*Node) ?*Node {
    // Monotonic suffices: a retain races only with other refcount ops, and the
    // caller already holds a live reference to `node`, so no ordering against the
    // node's contents is needed.
    if (node) |present| _ = @atomicRmw(usize, &present.refs, .Add, 1, .monotonic);
    return node;
}

fn releaseNode(alloc: Allocator, node: ?*Node) void {
    const present = node orelse return;
    // acq_rel on the decrement: the release half publishes this thread's prior
    // uses of the node before the drop, and the acquire half makes the thread
    // that wins the final decrement observe every other thread's uses before it
    // frees — so the destroy below can't race a still-in-flight reader.
    if (@atomicRmw(usize, &present.refs, .Sub, 1, .acq_rel) > 1) return;
    releaseNode(alloc, present.left);
    releaseNode(alloc, present.right);
    present.payload.releaseRef(alloc);
    alloc.destroy(present);
}

/// Builds a fresh node (refs = 1) owning copies of name/key/value and *taking
/// ownership* of the `left`/`right` child references — on both success and
/// failure those references are consumed, so callers pass owned (often freshly
/// `retain`ed) children and never release them afterwards.
fn makeNode(
    alloc: Allocator,
    name: ?[]const u8,
    key: []const u8,
    value: anytype,
    priority: u64,
    left: ?*Node,
    right: ?*Node,
) !*Node {
    errdefer {
        releaseNode(alloc, left);
        releaseNode(alloc, right);
    }
    const node = try alloc.create(Node);
    errdefer alloc.destroy(node);
    const name_len = if (name) |ns| ns.len else 0;
    const adopt = @TypeOf(value) == *[]u8;
    const total = @sizeOf(Payload) +| name_len +| key.len +| (if (adopt) 0 else value.len);
    const storage = try alloc.alignedAlloc(u8, .of(Payload), total);
    errdefer alloc.free(storage);
    const payload: *Payload = @ptrCast(storage.ptr);
    payload.* = .{ .allocation_len = storage.len };
    const data = storage[@sizeOf(Payload)..];
    if (name) |ns| @memcpy(data[0..name_len], ns);
    @memcpy(data[name_len..][0..key.len], key);
    const dest = data[name_len + key.len ..];
    if (adopt) {
        payload.adopted = value.*;
        value.* = &.{};
    } else if (comptime @TypeOf(value) == []const u8) {
        @memcpy(dest, value);
    } else {
        try value.readInto(dest);
    }
    node.* = .{
        .refs = 1,
        .payload = payload,
        .name = if (name != null) data[0..name_len] else null,
        .key = data[name_len..][0..key.len],
        .value = if (adopt) payload.adopted else dest,
        .priority = priority,
        .left = left,
        .right = right,
    };
    return node;
}

// Borrows the original and takes both child references, including on OOM.
// Never copy the original's node refcount, which concurrent readers mutate.
fn cloneNode(alloc: Allocator, original: *const Node, left: ?*Node, right: ?*Node) !*Node {
    errdefer {
        releaseNode(alloc, left);
        releaseNode(alloc, right);
    }
    const node = try alloc.create(Node);
    original.payload.retainRef();
    node.* = .{
        .refs = 1,
        .payload = original.payload,
        .name = original.name,
        .key = original.key,
        .value = original.value,
        .priority = original.priority,
        .left = left,
        .right = right,
    };
    return node;
}

// Consumes `node` on success; leaves it owned by the caller on error.
fn rotateRight(alloc: Allocator, node: *Node) !*Node {
    const left = node.left.?;
    const new_right = try cloneNode(alloc, node, retain(left.right), retain(node.right));
    const new_root = cloneNode(alloc, left, retain(left.left), new_right) catch |err| return err;
    releaseNode(alloc, node);
    return new_root;
}

// Consumes `node` on success; leaves it owned by the caller on error.
fn rotateLeft(alloc: Allocator, node: *Node) !*Node {
    const right = node.right.?;
    const new_left = try cloneNode(alloc, node, retain(node.left), retain(right.left));
    const new_root = cloneNode(alloc, right, new_left, retain(right.right)) catch |err| return err;
    releaseNode(alloc, node);
    return new_root;
}

const InsertResult = struct { root: *Node, added: bool };

// Borrows `node` (never consumes it); returns a new owned root sharing untouched
// subtrees, or an error after cleaning up any partial work.
fn insert(alloc: Allocator, node: ?*Node, name: ?[]const u8, key: []const u8, value: anytype, priority: u64) !InsertResult {
    const current = node orelse {
        const leaf = try makeNode(alloc, name, key, value, priority, null, null);
        return .{ .root = leaf, .added = true };
    };
    switch (compareKeys(name, key, current.name, current.key)) {
        .eq => {
            const updated = try makeNode(alloc, current.name, current.key, value, current.priority, retain(current.left), retain(current.right));
            return .{ .root = updated, .added = false };
        },
        .lt => {
            const child = try insert(alloc, current.left, name, key, value, priority);
            var new_node = cloneNode(alloc, current, child.root, retain(current.right)) catch |err| return err;
            if (new_node.left.?.priority > new_node.priority) {
                new_node = rotateRight(alloc, new_node) catch |err| {
                    releaseNode(alloc, new_node);
                    return err;
                };
            }
            return .{ .root = new_node, .added = child.added };
        },
        .gt => {
            const child = try insert(alloc, current.right, name, key, value, priority);
            var new_node = cloneNode(alloc, current, retain(current.left), child.root) catch |err| return err;
            if (new_node.right.?.priority > new_node.priority) {
                new_node = rotateLeft(alloc, new_node) catch |err| {
                    releaseNode(alloc, new_node);
                    return err;
                };
            }
            return .{ .root = new_node, .added = child.added };
        },
    }
}

// Consumes `left` and `right`; returns their treap merge (heap order preserved).
fn mergeTreaps(alloc: Allocator, left: ?*Node, right: ?*Node) !?*Node {
    const l = left orelse return right;
    const r = right orelse return left;
    if (l.priority >= r.priority) {
        const merged_right = mergeTreaps(alloc, retain(l.right), r) catch |err| {
            releaseNode(alloc, l);
            return err;
        };
        const node = cloneNode(alloc, l, retain(l.left), merged_right) catch |err| {
            releaseNode(alloc, l);
            return err;
        };
        releaseNode(alloc, l);
        return node;
    } else {
        const merged_left = mergeTreaps(alloc, l, retain(r.left)) catch |err| {
            releaseNode(alloc, r);
            return err;
        };
        const node = cloneNode(alloc, r, merged_left, retain(r.right)) catch |err| {
            releaseNode(alloc, r);
            return err;
        };
        releaseNode(alloc, r);
        return node;
    }
}

const RemoveResult = struct { root: ?*Node, removed: bool };

// Borrows `node`; returns a new owned root (sharing untouched subtrees).
fn removeKey(alloc: Allocator, node: ?*Node, name: ?[]const u8, key: []const u8) !RemoveResult {
    const current = node orelse return .{ .root = null, .removed = false };
    switch (compareKeys(name, key, current.name, current.key)) {
        .eq => {
            const merged = try mergeTreaps(alloc, retain(current.left), retain(current.right));
            return .{ .root = merged, .removed = true };
        },
        .lt => {
            const child = try removeKey(alloc, current.left, name, key);
            if (!child.removed) {
                releaseNode(alloc, child.root);
                return .{ .root = retain(current).?, .removed = false };
            }
            const new_node = cloneNode(alloc, current, child.root, retain(current.right)) catch |err| return err;
            return .{ .root = new_node, .removed = true };
        },
        .gt => {
            const child = try removeKey(alloc, current.right, name, key);
            if (!child.removed) {
                releaseNode(alloc, child.root);
                return .{ .root = retain(current).?, .removed = false };
            }
            const new_node = cloneNode(alloc, current, retain(current.left), child.root) catch |err| return err;
            return .{ .root = new_node, .removed = true };
        },
    }
}

pub const Entry = struct {
    name: ?[]const u8,
    key: []const u8,
    value: []const u8,
};

/// A persistent ordered map. Copying a `Tree` value is *not* a snapshot; use
/// `snapshot()`/`release()` to manage the shared root's lifetime.
pub const Tree = struct {
    root: ?*Node = null,
    len: usize = 0,

    pub const empty: Tree = .{};

    /// O(1) snapshot: shares the current root, kept alive until `release`.
    pub fn snapshot(self: Tree) Tree {
        return .{ .root = retain(self.root), .len = self.len };
    }

    pub fn release(self: *Tree, alloc: Allocator) void {
        releaseNode(alloc, self.root);
        self.* = .{};
    }

    pub fn count(self: Tree) usize {
        return self.len;
    }

    fn find(self: Tree, name: ?[]const u8, key: []const u8) ?*Node {
        var node = self.root;
        while (node) |present| {
            node = switch (present.order(name, key)) {
                .eq => return present,
                .gt => present.left,
                .lt => present.right,
            };
        }
        return null;
    }

    pub fn get(self: Tree, name: ?[]const u8, key: []const u8) ?[]const u8 {
        return (self.find(name, key) orelse return null).value;
    }

    /// Small values can be copied into caller staging buffers. Large values
    /// may outlive a transaction without keeping an entire tree snapshot.
    pub fn retainValue(self: Tree, name: ?[]const u8, key: []const u8) ?ValueLease {
        const node = self.find(name, key) orelse return null;
        if (node.value.len < min_lease_bytes) return null;
        node.payload.retainRef();
        return .{ .owner = node.payload, .value = node.value };
    }

    /// Returns a new tree with `key` set to `value`, sharing untouched subtrees
    /// with `self`. `self` remains valid (and must still be released).
    pub fn put(self: Tree, alloc: Allocator, name: ?[]const u8, key: []const u8, value: []const u8) !Tree {
        return self.putFrom(alloc, name, key, value);
    }

    /// Transfer a unique allocation from this tree's allocator. An empty slot
    /// indicates consumption even on error (path copying can fail afterwards).
    pub fn putOwned(self: Tree, alloc: Allocator, name: ?[]const u8, key: []const u8, value: *[]u8) !Tree {
        return self.putFrom(alloc, name, key, value);
    }

    /// Read directly into a fresh immutable payload. The synchronous reader
    /// supplies len, fills the entire slice and must not retain it. An error
    /// discards the incomplete node without changing any existing snapshot.
    pub fn putFrom(self: Tree, alloc: Allocator, name: ?[]const u8, key: []const u8, value: anytype) !Tree {
        const result = try insert(alloc, self.root, name, key, value, priorityFor(name, key));
        return .{ .root = result.root, .len = self.len + @intFromBool(result.added) };
    }

    /// Returns a new tree with `key` removed (or `self` re-shared when absent).
    pub fn remove(self: Tree, alloc: Allocator, name: ?[]const u8, key: []const u8) !Tree {
        const result = try removeKey(alloc, self.root, name, key);
        return .{ .root = result.root, .len = self.len - @intFromBool(result.removed) };
    }
};

/// Stack-based in-order cursor over a `Tree` snapshot. The cursor borrows the
/// tree's nodes, so the snapshot must outlive the cursor.
pub const Cursor = struct {
    const Direction = enum { forward, reverse };

    alloc: Allocator,
    stack: std.ArrayListUnmanaged(*Node) = .empty,
    current: ?*Node = null,
    tree: Tree = .empty,
    direction: ?Direction = null,

    pub fn init(alloc: Allocator) Cursor {
        return .{ .alloc = alloc };
    }

    pub fn deinit(self: *Cursor) void {
        self.stack.deinit(self.alloc);
        self.* = undefined;
    }

    fn reset(self: *Cursor, tree: Tree, direction: Direction) void {
        self.stack.clearRetainingCapacity();
        self.current = null;
        self.tree = tree;
        self.direction = direction;
    }

    fn pushLeftSpine(self: *Cursor, node: ?*Node) !void {
        var current = node;
        while (current) |present| {
            try self.stack.append(self.alloc, present);
            current = present.left;
        }
    }

    fn pushRightSpine(self: *Cursor, node: ?*Node) !void {
        var current = node;
        while (current) |present| {
            try self.stack.append(self.alloc, present);
            current = present.right;
        }
    }

    pub fn first(self: *Cursor, tree: Tree) !?Entry {
        self.reset(tree, .forward);
        try self.pushLeftSpine(tree.root);
        return self.settle();
    }

    pub fn last(self: *Cursor, tree: Tree) !?Entry {
        self.reset(tree, .reverse);
        try self.pushRightSpine(tree.root);
        return self.settleReverse();
    }

    /// Positions at the first entry whose key is >= `(name, key)`.
    pub fn seekAtOrAfter(self: *Cursor, tree: Tree, name: ?[]const u8, key: []const u8) !?Entry {
        self.reset(tree, .forward);
        var node = tree.root;
        while (node) |present| {
            if (present.order(name, key) != .lt) {
                try self.stack.append(self.alloc, present);
                node = present.left;
            } else {
                node = present.right;
            }
        }
        return self.settle();
    }

    /// Positions at the last entry whose key is <= `(name, key)`.
    pub fn seekAtOrBefore(self: *Cursor, tree: Tree, name: ?[]const u8, key: []const u8) !?Entry {
        self.reset(tree, .reverse);
        var node = tree.root;
        while (node) |present| {
            if (present.order(name, key) != .gt) {
                try self.stack.append(self.alloc, present);
                node = present.right;
            } else {
                node = present.left;
            }
        }
        return self.settleReverse();
    }

    fn settle(self: *Cursor) ?Entry {
        if (self.stack.items.len == 0) {
            self.current = null;
            return null;
        }
        self.current = self.stack.items[self.stack.items.len - 1];
        return entryOf(self.current.?);
    }

    fn settleReverse(self: *Cursor) ?Entry {
        return self.settle();
    }

    pub fn next(self: *Cursor) !?Entry {
        if (self.direction == .reverse) return try self.switchToForward();
        const node = self.popCurrent() orelse return null;
        try self.pushLeftSpine(node.right);
        if (self.settle()) |entry| return entry;
        self.stack.appendAssumeCapacity(node);
        self.current = node;
        return null;
    }

    pub fn prev(self: *Cursor) !?Entry {
        if (self.direction == .forward) return try self.switchToReverse();
        const node = self.popCurrent() orelse return null;
        try self.pushRightSpine(node.left);
        if (self.settleReverse()) |entry| return entry;
        self.stack.appendAssumeCapacity(node);
        self.current = node;
        return null;
    }

    fn switchToForward(self: *Cursor) !?Entry {
        const previous = self.current orelse return null;
        self.stack.clearRetainingCapacity();
        self.direction = .forward;

        var node = self.tree.root;
        while (node) |present| {
            switch (present.order(previous.name, previous.key)) {
                .gt => {
                    try self.stack.append(self.alloc, present);
                    node = present.left;
                },
                .eq, .lt => node = present.right,
            }
        }
        if (self.stack.items.len == 0) {
            self.stack.appendAssumeCapacity(previous);
            self.current = previous;
            return null;
        }
        return self.settle();
    }

    fn switchToReverse(self: *Cursor) !?Entry {
        const previous = self.current orelse return null;
        self.stack.clearRetainingCapacity();
        self.direction = .reverse;

        var node = self.tree.root;
        while (node) |present| {
            switch (present.order(previous.name, previous.key)) {
                .lt => {
                    try self.stack.append(self.alloc, present);
                    node = present.right;
                },
                .eq, .gt => node = present.left,
            }
        }
        if (self.stack.items.len == 0) {
            self.stack.appendAssumeCapacity(previous);
            self.current = previous;
            return null;
        }
        return self.settleReverse();
    }

    fn popCurrent(self: *Cursor) ?*Node {
        if (self.stack.items.len == 0) return null;
        return self.stack.pop();
    }
};

fn entryOf(node: *Node) Entry {
    return .{ .name = node.name, .key = node.key, .value = node.value };
}

const testing = std.testing;

test "priority encodes namespace and key boundaries unambiguously" {
    try testing.expect(priorityFor("a", "bc") != priorityFor("ab", "c"));
    try testing.expectEqual(priorityFor("a", "bc"), priorityFor("a", "bc"));
}

fn expectGet(tree: Tree, name: ?[]const u8, key: []const u8, expected: ?[]const u8) !void {
    const got = tree.get(name, key);
    if (expected) |want| {
        try testing.expect(got != null);
        try testing.expectEqualStrings(want, got.?);
    } else {
        try testing.expect(got == null);
    }
}

test "put/get/remove and update" {
    const alloc = testing.allocator;
    var tree: Tree = .empty;
    defer tree.release(alloc);

    var next_tree = try tree.put(alloc, null, "b", "2");
    tree.release(alloc);
    tree = next_tree;
    next_tree = try tree.put(alloc, null, "a", "1");
    tree.release(alloc);
    tree = next_tree;
    next_tree = try tree.put(alloc, null, "c", "3");
    tree.release(alloc);
    tree = next_tree;

    try testing.expectEqual(@as(usize, 3), tree.count());
    try expectGet(tree, null, "a", "1");
    try expectGet(tree, null, "b", "2");
    try expectGet(tree, null, "c", "3");
    try expectGet(tree, null, "z", null);

    // Update keeps count and replaces the value.
    next_tree = try tree.put(alloc, null, "b", "22");
    tree.release(alloc);
    tree = next_tree;
    try testing.expectEqual(@as(usize, 3), tree.count());
    try expectGet(tree, null, "b", "22");

    next_tree = try tree.remove(alloc, null, "b");
    tree.release(alloc);
    tree = next_tree;
    try testing.expectEqual(@as(usize, 2), tree.count());
    try expectGet(tree, null, "b", null);
    try expectGet(tree, null, "a", "1");
    try expectGet(tree, null, "c", "3");
}

test "path copies share large payloads and leases survive replacement and tree release" {
    const Check = struct {
        fn run(alloc: Allocator) !void {
            const payload: [min_lease_bytes]u8 = @splat(0xab);
            var base = try Tree.empty.put(alloc, "segments", "s", &payload);
            defer base.release(alloc);
            const lease = base.retainValue("segments", "s") orelse return error.MissingLease;
            defer lease.release(alloc);
            try testing.expect(base.retainValue(null, "s") == null);
            var sibling = try base.put(alloc, "meta", "s", "tiny");
            defer sibling.release(alloc);
            try testing.expect(sibling.retainValue("meta", "s") == null);
            try testing.expect(base.root != sibling.root);
            try testing.expect(lease.bytes().ptr == sibling.get("segments", "s").?.ptr);
            var pruned = try sibling.remove(alloc, "meta", "s");
            defer pruned.release(alloc);
            try testing.expect(lease.bytes().ptr == pruned.get("segments", "s").?.ptr);
            var changed = try pruned.put(alloc, "segments", "s", "replacement");
            defer changed.release(alloc);
            try expectGet(changed, "segments", "s", "replacement");
            try testing.expectEqualSlices(u8, &payload, base.get("segments", "s").?);
            base.release(alloc);
            sibling.release(alloc);
            pruned.release(alloc);
            try testing.expectEqualSlices(u8, &payload, lease.bytes());
        }
    };
    try testing.checkAllAllocationFailures(testing.allocator, Check.run, .{});
}

test "snapshots are isolated from later writes" {
    const alloc = testing.allocator;
    var base: Tree = .empty;
    defer base.release(alloc);
    {
        const t = try base.put(alloc, null, "k", "v1");
        base.release(alloc);
        base = t;
    }

    var snap = base.snapshot();
    defer snap.release(alloc);

    // Mutating forward does not change the retained snapshot.
    {
        const t = try base.put(alloc, null, "k", "v2");
        base.release(alloc);
        base = t;
    }
    try expectGet(snap, null, "k", "v1");
    try expectGet(base, null, "k", "v2");
}

test "namespaces order before keys and isolate lookups" {
    const alloc = testing.allocator;
    var tree: Tree = .empty;
    defer tree.release(alloc);
    const pairs = [_]struct { name: ?[]const u8, key: []const u8 }{
        .{ .name = null, .key = "z" },
        .{ .name = "ns1", .key = "a" },
        .{ .name = "ns2", .key = "a" },
        .{ .name = "ns1", .key = "b" },
    };
    for (pairs) |pair| {
        const t = try tree.put(alloc, pair.name, pair.key, "x");
        tree.release(alloc);
        tree = t;
    }
    try expectGet(tree, "ns1", "a", "x");
    try expectGet(tree, "ns2", "a", "x");
    try expectGet(tree, "ns1", "a", "x");
    try expectGet(tree, "nsX", "a", null);

    // In-order iteration: null namespace first, then ns1's keys, then ns2.
    var cursor = Cursor.init(alloc);
    defer cursor.deinit();
    var entry = try cursor.first(tree);
    var seen: usize = 0;
    var last_name: ?[]const u8 = null;
    var last_key: []const u8 = "";
    while (entry) |present| : (entry = try cursor.next()) {
        if (seen > 0) {
            try testing.expect(compareKeys(last_name, last_key, present.name, present.key) == .lt);
        }
        last_name = present.name;
        last_key = present.key;
        seen += 1;
    }
    try testing.expectEqual(@as(usize, 4), seen);
}

test "cursor seek and ranged forward scan" {
    const alloc = testing.allocator;
    var tree: Tree = .empty;
    defer tree.release(alloc);
    for (0..50) |i| {
        var buf: [8]u8 = undefined;
        const key = std.fmt.bufPrint(&buf, "k{d:0>3}", .{i}) catch unreachable;
        const t = try tree.put(alloc, null, key, "v");
        tree.release(alloc);
        tree = t;
    }
    var cursor = Cursor.init(alloc);
    defer cursor.deinit();
    var entry = try cursor.seekAtOrAfter(tree, null, "k010");
    try testing.expect(entry != null);
    try testing.expectEqualStrings("k010", entry.?.key);
    var count: usize = 0;
    while (entry) |present| : (entry = try cursor.next()) {
        try testing.expect(std.mem.order(u8, "k010", present.key) != .gt);
        count += 1;
    }
    try testing.expectEqual(@as(usize, 40), count);

    // seek past the end yields nothing.
    try testing.expect((try cursor.seekAtOrAfter(tree, null, "z")) == null);
}

test "cursor direction changes preserve ordered position" {
    const alloc = testing.allocator;
    var tree: Tree = .empty;
    defer tree.release(alloc);
    for (0..64) |i| {
        var buf: [8]u8 = undefined;
        const key = std.fmt.bufPrint(&buf, "k{d:0>3}", .{i}) catch unreachable;
        const next_tree = try tree.put(alloc, null, key, "v");
        tree.release(alloc);
        tree = next_tree;
    }

    var cursor = Cursor.init(alloc);
    defer cursor.deinit();

    try testing.expectEqualStrings("k000", (try cursor.first(tree)).?.key);
    try testing.expect((try cursor.prev()) == null);
    try testing.expectEqualStrings("k001", (try cursor.next()).?.key);

    try testing.expectEqualStrings("k063", (try cursor.last(tree)).?.key);
    try testing.expect((try cursor.next()) == null);
    try testing.expectEqualStrings("k062", (try cursor.prev()).?.key);

    try testing.expectEqualStrings("k000", (try cursor.first(tree)).?.key);
    try testing.expectEqualStrings("k001", (try cursor.next()).?.key);
    try testing.expectEqualStrings("k000", (try cursor.prev()).?.key);

    try testing.expectEqualStrings("k063", (try cursor.last(tree)).?.key);
    try testing.expectEqualStrings("k062", (try cursor.prev()).?.key);
    try testing.expectEqualStrings("k063", (try cursor.next()).?.key);
}

test "randomized operations match a reference map without leaking" {
    const alloc = testing.allocator;
    var reference = std.StringHashMapUnmanaged([]const u8).empty;
    defer {
        var it = reference.iterator();
        while (it.next()) |kv| {
            alloc.free(kv.key_ptr.*);
            alloc.free(kv.value_ptr.*);
        }
        reference.deinit(alloc);
    }
    var tree: Tree = .empty;
    defer tree.release(alloc);

    var prng = std.Random.DefaultPrng.init(0xC0FFEE);
    const rand = prng.random();
    for (0..4000) |_| {
        var key_buf: [4]u8 = undefined;
        const key = std.fmt.bufPrint(&key_buf, "{d:0>3}", .{rand.intRangeAtMost(u32, 0, 400)}) catch unreachable;
        if (rand.boolean()) {
            var value_buf: [8]u8 = undefined;
            const value = std.fmt.bufPrint(&value_buf, "v{d}", .{rand.int(u16)}) catch unreachable;
            const t = try tree.put(alloc, null, key, value);
            tree.release(alloc);
            tree = t;
            const gop = try reference.getOrPut(alloc, key);
            if (!gop.found_existing) gop.key_ptr.* = try alloc.dupe(u8, key) else alloc.free(gop.value_ptr.*);
            gop.value_ptr.* = try alloc.dupe(u8, value);
        } else {
            const t = try tree.remove(alloc, null, key);
            tree.release(alloc);
            tree = t;
            if (reference.fetchRemove(key)) |kv| {
                alloc.free(kv.key);
                alloc.free(kv.value);
            }
        }
    }

    try testing.expectEqual(reference.count(), tree.count());
    var it = reference.iterator();
    while (it.next()) |kv| {
        try expectGet(tree, null, kv.key_ptr.*, kv.value_ptr.*);
    }
}

// Regression: node refcounts are shared across snapshots and mutated off any
// lock — the backend `retain`s shared path nodes during an unlocked write while
// other threads release their own snapshots of the same nodes. A non-atomic
// counter loses updates under that interleaving and underflows on the next
// decrement (the `present.refs -= 1` overflow panic seen in derived-replay
// worker teardown). With an atomic refcount the snapshot/release churn below is
// clean; the GeneralPurposeAllocator's leak/double-free checks catch a refcount
// that drops early. The shared base stays read-only, so no data races on
// contents — only the counter is contended.
test "concurrent snapshot retain/release does not corrupt the refcount" {
    if (@import("builtin").single_threaded) return error.SkipZigTest;
    const alloc = testing.allocator;

    var base: Tree = .empty;
    defer base.release(alloc);
    var key_buf: [4]u8 = undefined;
    for (0..256) |i| {
        const key = std.fmt.bufPrint(&key_buf, "{d:0>3}", .{i}) catch unreachable;
        const t = try base.put(alloc, null, key, "v");
        base.release(alloc);
        base = t;
    }

    const Worker = struct {
        shared: *const Tree,
        gpa: Allocator,
        ok: bool = true,

        fn run(self: *@This()) void {
            // Each iteration takes an O(1) snapshot (retaining the shared root)
            // and releases it, racing every other worker on the same nodes'
            // refcounts. A lost update would either free a still-shared node
            // (allocator double-free) or wrap the counter (overflow panic).
            for (0..2000) |_| {
                var snap = self.shared.snapshot();
                if (snap.get(null, "128") == null) self.ok = false;
                snap.release(self.gpa);
            }
        }
    };

    var workers: [8]Worker = undefined;
    for (&workers) |*w| w.* = .{ .shared = &base, .gpa = alloc };
    var threads: [8]std.Io.Future(void) = undefined;
    var started_tasks: usize = 0;
    defer {
        for (threads[0..started_tasks]) |*task| task.await(std.testing.io);
    }
    for (&threads, &workers) |*t, *w| {
        t.* = try std.testing.io.concurrent(Worker.run, .{w});
        started_tasks += 1;
    }
    for (&threads) |*t| t.await(std.testing.io);

    for (&workers) |w| try testing.expect(w.ok);
    // The base must survive with exactly its original single reference: every
    // worker snapshot was released, so a corrupted count would have freed nodes
    // out from under `base` (caught by the allocator on the final release).
    try expectGet(base, null, "128", "v");
    try testing.expectEqual(@as(usize, 256), base.count());
}

test "native catalog reader fills the pinned payload and rolls back partial reads" {
    const a = std.testing.allocator;
    const Reader = struct {
        len: usize = min_lease_bytes,
        address: ?[*]const u8 = null,
        fail: bool = false,

        pub fn readInto(self: *@This(), dest: []u8) !void {
            self.address = dest.ptr;
            @memset(dest[0 .. dest.len / 2], 'a');
            if (self.fail) return error.InvalidNativeValueChain;
            @memset(dest[dest.len / 2 ..], 'b');
        }
    };
    var reader = Reader{};
    var original = try Tree.empty.putFrom(a, "segments", "key", &reader);
    defer original.release(a);
    const lease = original.retainValue("segments", "key").?;
    defer lease.release(a);
    try std.testing.expect(lease.bytes().ptr == reader.address.?);
    reader.fail = true;
    try std.testing.expectError(error.InvalidNativeValueChain, original.putFrom(a, "segments", "key", &reader));
    try std.testing.expectError(error.InvalidNativeValueChain, original.putFrom(a, "segments", "new", &reader));
    try std.testing.expectEqual(@as(usize, 1), original.count());
    var replacement = try original.put(a, "segments", "key", "replacement");
    defer replacement.release(a);
    original.release(a);
    try std.testing.expectEqual(@as(u8, 'a'), lease.bytes()[0]);
    try std.testing.expectEqual(@as(u8, 'b'), lease.bytes()[reader.len - 1]);
}

test "catalog adopted payload survives path copies and partial allocation failures" {
    const Check = struct {
        fn run(a: Allocator) !void {
            const empty = Tree{};
            var base = try empty.put(a, null, "a", "original");
            defer base.release(a);
            var bytes = try a.alloc(u8, min_lease_bytes);
            defer a.free(bytes);
            @memset(bytes, 42);
            const ptr = bytes.ptr;
            var adopted = try base.putOwned(a, null, "b", &bytes);
            defer adopted.release(a);
            try std.testing.expectEqual(@as(usize, 0), bytes.len);
            const pin = adopted.retainValue(null, "b").?;
            defer pin.release(a);
            try std.testing.expect(pin.bytes().ptr == ptr);
            var updated = try adopted.put(a, null, "b", "replacement");
            defer updated.release(a);
            try std.testing.expectEqualStrings("replacement", updated.get(null, "b").?);
            try std.testing.expect(std.mem.allEqual(u8, pin.bytes(), 42));
            try std.testing.expect(base.get(null, "b") == null);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Check.run, .{});
}

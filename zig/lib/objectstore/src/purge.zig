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

//! Physical deletion of everything under a prefix, for destructive cleanup
//! which must prove the prefix empty rather than only hide its current objects.

const std = @import("std");
const types = @import("types.zig");
const client_mod = @import("client.zig");
const parallel = @import("parallel.zig");
const platform = @import("antfly_platform");
const Allocator = std.mem.Allocator;

/// The longest soft-delete retention that Cloud Storage permits.
const max_retention_ms = 90 * std.time.ms_per_day;

pub const Options = struct {
    max_keys: u32 = 1000,
    max_rounds: usize = 8,
    cancellation: ?types.CancellationToken = null,
    /// List current names only, for backends without any object history.
    names_only: bool = false,
    /// Runs independent deletions concurrently when the provider supports it.
    /// The allocator must then be safe for concurrent use.
    io: ?std.Io = null,
    /// What an earlier attempt passed to `Observer.on_retention`.
    retained_until_ms: u64 = 0,
};

/// Called on the purging thread only.
pub const Observer = struct {
    ptr: *anyopaque,
    /// Reports each listed copy before its deletion. A current object which a
    /// versioned provider demotes is reported again with the same key and ID.
    on_copy: *const fn (*anyopaque, types.StoredCopy) anyerror!void,
    /// Soft delete may hold copies until this time. Some providers stop listing
    /// them once the policy is off, so a caller that retries must persist it.
    on_retention: ?*const fn (*anyopaque, u64) anyerror!void = null,
};

/// Deletes and relists until a complete listing is empty. Every listed key is
/// checked against `prefix` before anything is deleted. Fails with
/// `PrefixRetentionActive` when only soft-deleted copies can remain and
/// `PrefixNotQuiescent` when a writer keeps adding objects.
pub fn prefix(alloc: Allocator, store: *client_mod.Client, bucket: []const u8, object_prefix: []const u8, options: Options, observer: ?Observer) !void {
    if (options.max_keys == 0 or options.max_rounds == 0) return error.InvalidPageSize;
    // A bare name would also match its siblings.
    if (!std.mem.endsWith(u8, object_prefix, "/")) return error.InvalidArgument;
    var client = store.*;
    client.allocator = alloc;
    var retained_until_ms = options.retained_until_ms;
    var announced = false;
    // The extra round only looks: the last deletion still needs its proof.
    for (0..options.max_rounds + 1) |round| {
        var arena_state = std.heap.ArenaAllocator.init(alloc);
        defer arena_state.deinit();
        const arena = arena_state.allocator();
        const now_ms = platform.time.realtimeNs() / std.time.ns_per_ms;
        const found = try listAll(arena, &client, bucket, object_prefix, options);
        if (found.copies.len == 0) {
            if (found.retained) {
                if (found.soft_delete == .listed) try holdUntil(observer, &retained_until_ms, found.retained_until_ms orelse now_ms + max_retention_ms);
                return error.PrefixRetentionActive;
            }
            // The provider cannot see copies that an earlier policy still
            // holds, but this purge knows that it created some.
            if (found.soft_delete == .unavailable and retained_until_ms > now_ms) return error.PrefixRetentionActive;
            return;
        }
        if (round == options.max_rounds) return error.PrefixNotQuiescent;
        // Recorded first: the policy may be turned off before the next listing.
        if (found.soft_delete == .listed and !announced) {
            try holdUntil(observer, &retained_until_ms, now_ms + max_retention_ms);
            announced = true;
        }
        if (observer) |sink| for (found.copies) |copy| try sink.on_copy(sink.ptr, copy);
        try deleteCopies(arena, &client, bucket, object_prefix, found.copies, options);
    }
    unreachable;
}

fn holdUntil(observer: ?Observer, current: *u64, until_ms: u64) !void {
    if (current.* == until_ms) return;
    if (observer) |sink| if (sink.on_retention) |record| try record(sink.ptr, until_ms);
    current.* = until_ms;
}

/// Consecutive copies of one key. They are deleted in order by one worker.
const Group = struct { start: usize, end: usize };

const Deletion = struct {
    client: *const client_mod.Client,
    bucket: []const u8,
    copies: []const types.StoredCopy,
    groups: []const Group,

    pub fn run(self: *Deletion, index: usize, _: []u8, cancellation: ?types.CancellationToken) !void {
        var client = self.client.*;
        const group = self.groups[index];
        // Newest listed last: a base blob takes its snapshots with it.
        var at = group.end;
        while (at > group.start) {
            at -= 1;
            client.deleteStoredCopy(self.bucket, self.copies[at], cancellation) catch |err| switch (err) {
                error.FileNotFound, error.NoSuchKey, error.ObjectNotFound => {},
                else => return err,
            };
        }
    }
};

/// Hierarchical directories must be empty before they can be deleted, so names
/// which are parents of other names follow everything else, deepest first.
fn deleteCopies(arena: Allocator, client: *const client_mod.Client, bucket: []const u8, object_prefix: []const u8, copies: []const types.StoredCopy, options: Options) !void {
    var parents: std.StringHashMapUnmanaged(void) = .empty;
    for (copies) |copy| {
        var key: []const u8 = copy.key;
        while (std.mem.lastIndexOfScalar(u8, key, '/')) |slash| {
            if (slash < object_prefix.len) break;
            key = key[0..slash];
            if ((try parents.getOrPut(arena, key)).found_existing) break;
        }
    }
    var leaves: std.ArrayList(Group) = .empty;
    var branches: std.ArrayList(Group) = .empty;
    var start: usize = 0;
    for (copies, 0..) |copy, index| {
        if (index + 1 < copies.len and std.mem.eql(u8, copy.key, copies[index + 1].key)) continue;
        try (if (parents.contains(copy.key)) &branches else &leaves).append(arena, .{ .start = start, .end = index + 1 });
        start = index + 1;
    }
    var deletion: Deletion = .{ .client = client, .bucket = bucket, .copies = copies, .groups = leaves.items };
    try parallel.forEach(&deletion, .{ .alloc = client.allocator, .io = if (client.vtable.supports_concurrent_requests) options.io else null, .count = leaves.items.len, .cancellation = options.cancellation });
    // A parent sorts before its children, so reverse order is deepest first.
    std.mem.sort(Group, branches.items, copies, struct {
        fn deeper(all: []const types.StoredCopy, a: Group, b: Group) bool {
            return std.mem.order(u8, all[a.start].key, all[b.start].key) == .gt;
        }
    }.deeper);
    deletion.groups = branches.items;
    for (0..branches.items.len) |index| try deletion.run(index, &.{}, options.cancellation);
}

const Inventory = struct {
    /// Copies that can be deleted.
    copies: []const types.StoredCopy,
    /// Whether soft delete holds others, and until when if all of them say.
    retained: bool,
    retained_until_ms: ?u64,
    soft_delete: types.ListStoredCopiesResult.SoftDelete,
};

fn listAll(arena: Allocator, client: *client_mod.Client, bucket: []const u8, object_prefix: []const u8, options: Options) !Inventory {
    const alloc = client.allocator;
    var copies: std.ArrayList(types.StoredCopy) = .empty;
    var retained = false;
    var retained_until_ms: ?u64 = 0;
    var soft_delete: types.ListStoredCopiesResult.SoftDelete = .not_reported;
    var token: ?[]const u8 = null;
    while (true) {
        // Pages are released one at a time; only the copies are kept.
        const next: ?[]const u8 = if (options.names_only) names: {
            var page = try client.listObjects(bucket, .{ .prefix = object_prefix, .recursive = true, .continuation_token = token, .max_keys = options.max_keys, .cancellation = options.cancellation });
            defer page.deinit(alloc);
            for (page.entries) |entry| {
                try checkKey(object_prefix, entry.key);
                try copies.append(arena, .{ .key = try arena.dupe(u8, entry.key), .id = &.{}, .kind = .current });
            }
            break :names if (page.next_continuation_token) |value| try arena.dupe(u8, value) else null;
        } else stored: {
            var page = try client.listStoredCopies(bucket, .{ .prefix = object_prefix, .continuation_token = token, .max_keys = options.max_keys, .cancellation = options.cancellation });
            defer page.deinit(alloc);
            if (page.soft_delete != .not_reported) soft_delete = page.soft_delete;
            for (page.entries) |entry| {
                try checkKey(object_prefix, entry.key);
                if (entry.kind == .retained) {
                    retained = true;
                    retained_until_ms = if (retained_until_ms) |until| (if (entry.retained_until_ms) |value| @max(until, value) else null) else null;
                } else try copies.append(arena, .{ .key = try arena.dupe(u8, entry.key), .id = try arena.dupe(u8, entry.id), .kind = entry.kind });
            }
            break :stored if (page.next_continuation_token) |value| try arena.dupe(u8, value) else null;
        };
        if (next) |value| if (token) |previous| if (std.mem.eql(u8, previous, value)) return error.PrefixPaginationStalled;
        token = next orelse break;
    }
    return .{ .copies = copies.items, .retained = retained, .retained_until_ms = retained_until_ms, .soft_delete = soft_delete };
}

/// A backend violating the prefix contract must never cause a deletion outside
/// the authorized boundary. Listing completes before any deletion starts.
fn checkKey(object_prefix: []const u8, key: []const u8) !void {
    if (!std.mem.startsWith(u8, key, object_prefix)) return error.PrefixListingEscaped;
}

test "purge requires a directory prefix and leaves siblings" {
    const a = std.testing.allocator;
    var memory = @import("memory.zig").MemoryClient.init(a);
    defer memory.deinit();
    var client = memory.client();
    try client.makeBucket("bucket");
    for ([_][]const u8{ "p/a", "p/b/c", "p-other/a" }) |key| {
        var put = try client.putObject("bucket", key, "x", .{});
        put.deinit(a);
    }
    try std.testing.expectError(error.InvalidArgument, prefix(a, &client, "bucket", "p", .{}, null));
    // Without version support the strict listing cannot prove anything.
    try std.testing.expectError(error.ObjectVersionListingUnsupported, prefix(a, &client, "bucket", "p/", .{}, null));
    try prefix(a, &client, "bucket", "p/", .{ .names_only = true, .max_keys = 1 }, null);
    var left = try client.listObjects("bucket", .{ .recursive = true });
    defer left.deinit(a);
    try std.testing.expectEqual(@as(usize, 1), left.entries.len);
    try std.testing.expectEqualStrings("p-other/a", left.entries[0].key);
}

test "purge deletes concurrently with parents after their children" {
    const Tree = struct {
        const names = [_][]const u8{ "p/d", "p/d-x", "p/d/e", "p/d/e/1", "p/d/e/2", "p/d/f" };
        deleted: [names.len]std.atomic.Value(bool) = @splat(.init(false)),
        lists: usize = 0,
        caller: std.Thread.Id = 0,

        fn list(ptr: *anyopaque, alloc: Allocator, _: []const u8, _: types.ListStoredCopiesOptions) !types.ListStoredCopiesResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.lists += 1;
            var entries: std.ArrayList(types.StoredCopy) = .empty;
            for (names, &self.deleted) |name, *gone| if (!gone.load(.monotonic)) {
                try entries.append(alloc, .{ .key = try alloc.dupe(u8, name), .id = &.{}, .kind = .current });
            };
            return .{ .entries = try entries.toOwnedSlice(alloc) };
        }
        fn delete(ptr: *anyopaque, _: []const u8, copy: types.StoredCopy, _: ?types.CancellationToken) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            if (self.caller != 0 and std.Thread.getCurrentId() != self.caller) return error.UnexpectedConcurrency;
            for (names, &self.deleted) |name, *gone| {
                if (std.mem.eql(u8, name, copy.key)) gone.store(true, .release) else if (std.mem.startsWith(u8, name, copy.key) and name[copy.key.len] == '/' and !gone.load(.acquire)) return error.Conflict;
            }
        }
    };
    const a = std.testing.allocator;
    var memory = @import("memory.zig").MemoryClient.init(a);
    defer memory.deinit();
    var threaded = std.Io.Threaded.init(a, .{});
    defer threaded.deinit();
    var tree: Tree = .{};
    var client = memory.client();
    var vtable = client.vtable.*;
    vtable.list_stored_copies = Tree.list;
    vtable.delete_stored_copy = Tree.delete;
    client.vtable = &vtable;
    client.ptr = &tree;
    vtable.supports_concurrent_requests = true;
    try prefix(a, &client, "bucket", "p/", .{ .io = threaded.io() }, null);
    try std.testing.expectEqual(@as(usize, 2), tree.lists);

    // Other providers see one request at a time, on the caller's thread.
    tree = .{ .caller = std.Thread.getCurrentId() };
    vtable.supports_concurrent_requests = false;
    try prefix(a, &client, "bucket", "p/", .{ .io = threaded.io() }, null);
}

test "purge remembers soft delete after the provider stops listing it" {
    const Bucket = struct {
        /// What each listing reports, in order.
        steps: []const Step,
        next: usize = 0,
        holds: [2]u64 = @splat(0),
        hold_count: usize = 0,
        deletes: usize = 0,

        const Step = struct { live: bool = false, held_until_ms: ?u64 = null, soft_delete: types.ListStoredCopiesResult.SoftDelete };

        fn list(ptr: *anyopaque, alloc: Allocator, _: []const u8, _: types.ListStoredCopiesOptions) !types.ListStoredCopiesResult {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const step = self.steps[self.next];
            self.next += 1;
            var entries: std.ArrayList(types.StoredCopy) = .empty;
            if (step.live) try entries.append(alloc, .{ .key = try alloc.dupe(u8, "p/a"), .id = try alloc.dupe(u8, "1"), .kind = .version });
            if (step.held_until_ms) |until| try entries.append(alloc, .{ .key = try alloc.dupe(u8, "p/a"), .id = try alloc.dupe(u8, "1"), .kind = .retained, .retained_until_ms = until });
            return .{ .entries = try entries.toOwnedSlice(alloc), .soft_delete = step.soft_delete };
        }
        fn delete(ptr: *anyopaque, _: []const u8, _: types.StoredCopy, _: ?types.CancellationToken) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            // The hold is durable before the first deletion that needs it.
            if (self.steps[self.next - 1].soft_delete == .listed) try std.testing.expect(self.hold_count > 0);
            self.deletes += 1;
        }
        fn onCopy(_: *anyopaque, _: types.StoredCopy) !void {}
        fn onRetention(ptr: *anyopaque, until_ms: u64) !void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            self.holds[self.hold_count] = until_ms;
            self.hold_count += 1;
        }
        fn run(self: *@This(), retained_until_ms: u64) !void {
            const a = std.testing.allocator;
            var memory = @import("memory.zig").MemoryClient.init(a);
            defer memory.deinit();
            var client = memory.client();
            var vtable = client.vtable.*;
            vtable.list_stored_copies = list;
            vtable.delete_stored_copy = delete;
            client.vtable = &vtable;
            client.ptr = self;
            defer std.testing.expectEqual(self.steps.len, self.next) catch @panic("unexpected listing count");
            return prefix(a, &client, "bucket", "p/", .{ .retained_until_ms = retained_until_ms }, .{ .ptr = self, .on_copy = onCopy, .on_retention = onRetention });
        }
    };
    const now_ms = platform.time.realtimeNs() / std.time.ns_per_ms;
    const later = now_ms + std.time.ms_per_day;

    // The provider's own deletion time replaces the first, longest estimate.
    var active: Bucket = .{ .steps = &.{ .{ .live = true, .soft_delete = .listed }, .{ .held_until_ms = later, .soft_delete = .listed } } };
    try std.testing.expectError(error.PrefixRetentionActive, active.run(0));
    try std.testing.expectEqual(@as(usize, 2), active.hold_count);
    try std.testing.expect(active.holds[0] >= now_ms + max_retention_ms);
    try std.testing.expectEqual(later, active.holds[1]);

    // Turning the policy off hides the copies, on a retry or during a purge.
    var hidden: Bucket = .{ .steps = &.{.{ .soft_delete = .unavailable }} };
    try std.testing.expectError(error.PrefixRetentionActive, hidden.run(later));
    var switched: Bucket = .{ .steps = &.{ .{ .live = true, .soft_delete = .listed }, .{ .soft_delete = .unavailable } } };
    try std.testing.expectError(error.PrefixRetentionActive, switched.run(0));

    // An expired hold, a bucket that never had a policy and a listing that
    // shows nothing held are all proof.
    var expired: Bucket = .{ .steps = &.{.{ .soft_delete = .unavailable }} };
    try expired.run(now_ms - 1);
    var never: Bucket = .{ .steps = &.{ .{ .live = true, .soft_delete = .unavailable }, .{ .soft_delete = .unavailable } } };
    try never.run(0);
    try std.testing.expectEqual(@as(usize, 0), never.hold_count);
    var visible: Bucket = .{ .steps = &.{.{ .soft_delete = .listed }} };
    try visible.run(later);
}

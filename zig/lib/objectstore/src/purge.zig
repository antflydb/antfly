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
const Allocator = std.mem.Allocator;

pub const Options = struct {
    max_keys: u32 = 1000,
    max_rounds: usize = 8,
    cancellation: ?types.CancellationToken = null,
    /// List current names only, for backends without any object history.
    names_only: bool = false,
};

/// Reports each listed copy before its deletion. A current object which a
/// versioned provider demotes is reported again with the same key and ID.
pub const Observer = struct {
    ptr: *anyopaque,
    on_copy: *const fn (*anyopaque, types.StoredCopy) anyerror!void,
};

/// Deletes and relists until a complete listing is empty. Every listed key is
/// checked against `prefix` before anything is deleted. Fails with
/// `PrefixRetentionActive` when only soft-deleted copies remain and
/// `PrefixNotQuiescent` when a writer keeps adding objects.
pub fn prefix(alloc: Allocator, store: *client_mod.Client, bucket: []const u8, object_prefix: []const u8, options: Options, observer: ?Observer) !void {
    if (options.max_keys == 0 or options.max_rounds == 0) return error.InvalidPageSize;
    // A bare name would also match its siblings.
    if (!std.mem.endsWith(u8, object_prefix, "/")) return error.InvalidArgument;
    var client = store.*;
    client.allocator = alloc;
    for (0..options.max_rounds) |_| {
        if (try round(alloc, &client, bucket, object_prefix, options, observer)) return;
    }
    // The last round deleted something; only a clean listing is proof.
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const remaining = try listAll(arena_state.allocator(), client, bucket, object_prefix, options);
    if (remaining.len == 0) return;
    for (remaining) |copy| if (copy.kind != .retained) return error.PrefixNotQuiescent;
    return error.PrefixRetentionActive;
}

/// Returns true once the prefix is empty.
fn round(alloc: Allocator, client: *client_mod.Client, bucket: []const u8, object_prefix: []const u8, options: Options, observer: ?Observer) !bool {
    var arena_state = std.heap.ArenaAllocator.init(alloc);
    defer arena_state.deinit();
    const copies = try listAll(arena_state.allocator(), client.*, bucket, object_prefix, options);
    if (copies.len == 0) return true;
    var deleted = false;
    // Listings are ordered by name, so the reverse removes the contents of a
    // hierarchical directory before the directory itself.
    var index = copies.len;
    while (index > 0) {
        index -= 1;
        const copy = copies[index];
        if (copy.kind == .retained) continue;
        if (observer) |sink| try sink.on_copy(sink.ptr, copy);
        client.deleteStoredCopy(bucket, copy, options.cancellation) catch |err| switch (err) {
            error.FileNotFound, error.NoSuchKey, error.ObjectNotFound => {},
            else => return err,
        };
        deleted = true;
    }
    if (!deleted) return error.PrefixRetentionActive;
    return false;
}

fn listAll(arena: Allocator, store: client_mod.Client, bucket: []const u8, object_prefix: []const u8, options: Options) ![]types.StoredCopy {
    var client = store;
    client.allocator = arena;
    var copies: std.ArrayList(types.StoredCopy) = .empty;
    var token: ?[]const u8 = null;
    while (true) {
        const next: ?[]const u8 = if (options.names_only) names: {
            const page = try client.listObjects(bucket, .{ .prefix = object_prefix, .recursive = true, .continuation_token = token, .max_keys = options.max_keys, .cancellation = options.cancellation });
            for (page.entries) |entry| try copies.append(arena, .{ .key = entry.key, .id = &.{}, .kind = .current });
            break :names page.next_continuation_token;
        } else stored: {
            const page = try client.listStoredCopies(bucket, .{ .prefix = object_prefix, .continuation_token = token, .max_keys = options.max_keys, .cancellation = options.cancellation });
            try copies.appendSlice(arena, page.entries);
            break :stored page.next_continuation_token;
        };
        if (next) |value| if (token) |previous| if (std.mem.eql(u8, previous, value)) return error.PrefixPaginationStalled;
        token = next orelse break;
    }
    // A backend violating the prefix contract must never cause a deletion
    // outside the authorized boundary.
    for (copies.items) |copy| if (!std.mem.startsWith(u8, copy.key, object_prefix)) return error.PrefixListingEscaped;
    return copies.items;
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

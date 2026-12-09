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

//! Durable physical input locks for a staged generated DAG publication.
const std = @import("std");
const Digest = [32]u8;
const TxnId = [16]u8;
const prefix = "\x00\x00__dag_publication_inputs__:";
const active_key = prefix ++ "active";
const owner_prefix = prefix ++ "owner:";
const lock_prefix = prefix ++ "key:";
const limits: @import("../../graph/dag_validation.zig").Limits = .{};
const maximum = limits.requests;

pub fn digest(key: []const u8) Digest {
    var result: Digest = undefined;
    std.crypto.hash.Blake3.hash(key, &result, .{});
    return result;
}

fn optionalGet(txn: anytype, key: []const u8) !?[]const u8 {
    return txn.get(key) catch |err| switch (@as(anyerror, err)) {
        error.NotFound => null,
        else => return err,
    };
}

fn activeCount(txn: anytype) !u64 {
    const raw = (try optionalGet(txn, active_key)) orelse return 0;
    if (raw.len != 8) return error.ArtifactCatalogCorrupt;
    const count = std.mem.readInt(u64, raw[0..8], .big);
    if (count == 0) return error.ArtifactCatalogCorrupt;
    return count;
}

pub fn checkMutation(txn: anytype, key: []const u8, active: *?bool) !void {
    if (std.mem.startsWith(u8, key, prefix)) return;
    const present = active.* orelse (try activeCount(txn) != 0);
    active.* = present;
    if (present and try optionalGet(txn, &(lock_prefix.* ++ digest(key))) != null)
        return error.GraphConstraintBusy;
}

pub fn stage(txn: anytype, id: TxnId, keys: []const Digest) !void {
    if (keys.len == 0) return error.InvalidBatchRequest;
    if (keys.len > maximum) return error.GraphConstraintCapacity;
    for (keys[1..], keys[0 .. keys.len - 1]) |key, previous| {
        if (std.mem.order(u8, &previous, &key) != .lt) return error.InvalidBatchRequest;
    }

    const owner = owner_prefix.* ++ id;
    if (try optionalGet(txn, &owner)) |existing| {
        if (!std.mem.eql(u8, existing, std.mem.sliceAsBytes(keys))) return error.GraphConstraintAttemptConflict;
        return;
    }
    const count = try activeCount(txn);
    var raw: [8]u8 = undefined;
    std.mem.writeInt(u64, &raw, std.math.add(u64, count, 1) catch return error.ArtifactCatalogCorrupt, .big);
    for (keys) |key| {
        const lock = lock_prefix.* ++ key;
        if (try optionalGet(txn, &lock) != null) return error.GraphConstraintBusy;
        try txn.put(&lock, &id);
    }
    try txn.put(&owner, std.mem.sliceAsBytes(keys));
    try txn.put(active_key, &raw);
}

pub fn requireSetDigest(txn: anytype, id: TxnId, expected: Digest) !void {
    const raw = (try optionalGet(txn, &(owner_prefix.* ++ id))) orelse return error.GraphConstraintNotReady;
    if (raw.len == 0 or raw.len % @sizeOf(Digest) != 0 or raw.len / @sizeOf(Digest) > maximum)
        return error.ArtifactCatalogCorrupt;
    if (!std.mem.eql(u8, &digest(raw), &expected)) return error.GraphConstraintRevisionChanged;
}

pub fn release(alloc: std.mem.Allocator, txn: anytype, id: TxnId) !void {
    const owner = owner_prefix.* ++ id;
    const raw = (try optionalGet(txn, &owner)) orelse return;
    if (raw.len == 0 or raw.len % @sizeOf(Digest) != 0 or raw.len / @sizeOf(Digest) > maximum)
        return error.ArtifactCatalogCorrupt;
    const keys = try alloc.dupe(u8, raw);
    defer alloc.free(keys);
    const count = try activeCount(txn);
    if (count == 0) return error.ArtifactCatalogCorrupt;
    var offset: usize = 0;
    while (offset < keys.len) : (offset += @sizeOf(Digest)) {
        const lock = lock_prefix.* ++ keys[offset..][0..@sizeOf(Digest)].*;
        const actual = (try optionalGet(txn, &lock)) orelse return error.ArtifactCatalogCorrupt;
        if (!std.mem.eql(u8, actual, &id)) return error.ArtifactCatalogCorrupt;
        try txn.delete(&lock);
    }
    try txn.delete(&owner);
    if (count == 1) {
        try txn.delete(active_key);
    } else {
        var updated: [8]u8 = undefined;
        std.mem.writeInt(u64, &updated, count - 1, .big);
        try txn.put(active_key, &updated);
    }
}

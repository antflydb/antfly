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

//! Private catalog transport for the durable transaction session projection.
const std = @import("std");
const record = @import("transaction_session_record.zig");
const erased = @import("antfly_local_sources").storage_backend_erased;
const A = std.mem.Allocator;
const base64 = std.base64.standard_no_pad;

// Account for base64 plus the tagged JSON envelope, including the catalog
// identity. The metadata HTTP request limit is smaller than the peer frame.
pub const max_compare_bytes = @min(record.max_bytes, (@import("antfly_local_sources").system_catalog_domain.max_command_bytes - 1024) / 4 * 3);
pub const max_read_response_bytes = base64.Encoder.calcSize(record.max_bytes + record.max_receipt_growth) + 2048;
pub const max_open_keys = 8;

pub const Identity = struct {
    group: u64,
    incarnation: [32]u8,
};

pub const Cut = struct {
    identity: Identity,
    epoch: u64,
};

pub const Read = struct {
    cut: ?Cut = null,
    selection: union(enum) {
        epoch,
        get: []const u8,
        open_keys: []const []const u8,
        prefix: struct { key: []const u8, length: u16 },
        prefix_page: PrefixPage,
        scan: Scan,
        count: []const u8,
    },
};

pub const PrefixPage = struct {
    prefix: []const u8,
    after: ?[]const u8,
    length: u16,
};

pub const Scan = struct {
    start: ?[]const u8 = null,
    upper: ?[]const u8 = null,
    reverse: bool = false,
    exclusive: bool = false,
    keys_only: bool = false,
};

pub const ReadResult = struct {
    cut: Cut,
    entry: ?Entry = null,
    count: ?u64 = null,
    page: ?[]const Entry = null,
    points: ?[]const Point = null,

    // Keep absence distinct from a zero-byte work index entry.
    pub const Point = struct { key: []const u8, value: ?[]const u8 };

    pub const Entry = struct {
        key: []const u8,
        value: []const u8,
    };
};

pub const Compare = struct {
    identity: Identity,
    frame: []const u8,
};

pub fn encodeBytes(a: A, value: []const u8) ![]const u8 {
    const encoded = try a.alloc(u8, base64.Encoder.calcSize(value.len));
    return base64.Encoder.encode(encoded, value);
}

pub fn decodeBytes(a: A, encoded: []const u8, limit: usize) ![]u8 {
    const size = base64.Decoder.calcSizeForSlice(encoded) catch return error.InvalidTransactionSessionRecord;
    if (size > limit) return error.TransactionTooLarge;
    const value = try a.alloc(u8, size);
    errdefer a.free(value);
    base64.Decoder.decode(value, encoded) catch return error.InvalidTransactionSessionRecord;
    return value;
}

pub fn read(a: A, txn: *erased.ReadTxn, identity: Identity, request: Read) ![]u8 {
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    const cut: Cut = .{ .identity = identity, .epoch = try record.readEpoch(txn, scratch, identity.group) };
    var result: ReadResult = .{ .cut = cut };
    if (request.cut) |expected| {
        if (!std.meta.eql(expected, cut)) {
            if (!std.meta.eql(expected.identity, identity)) return std.json.Stringify.valueAlloc(a, result, .{});
            const logical = switch (request.selection) {
                .get => |encoded| try decodeBytes(scratch, encoded, 512),
                .prefix => |probe| try decodeBytes(scratch, probe.key, 512),
                .scan => |range| point: {
                    // Only an inclusive forward seek bounded immediately
                    // after this key is a point observation. A wider scan
                    // could hide an intervening insertion or deletion.
                    if (!range.keys_only or range.reverse or range.exclusive or range.start == null or range.upper == null)
                        return std.json.Stringify.valueAlloc(a, result, .{});
                    const start = try decodeBytes(scratch, range.start.?, 512);
                    const upper = try decodeBytes(scratch, range.upper.?, 512);
                    if (upper.len != start.len + 1 or upper[start.len] != 0 or !std.mem.startsWith(u8, upper, start))
                        return std.json.Stringify.valueAlloc(a, result, .{});
                    break :point start;
                },
                else => return std.json.Stringify.valueAlloc(a, result, .{}),
            };
            if (!try record.unchangedPoint(txn, scratch, identity.group, logical, expected.epoch, cut.epoch))
                return std.json.Stringify.valueAlloc(a, result, .{});
            // The canonical value (including absence) is still the one at
            // the caller's original cut. Never advance the reader's epoch.
            result.cut = expected;
        }
    }
    switch (request.selection) {
        .epoch => {},
        .open_keys => |encoded_keys| {
            if (request.cut != null or encoded_keys.len == 0 or encoded_keys.len > max_open_keys)
                return error.InvalidTransactionSessionRecord;
            const points = try scratch.alloc(ReadResult.Point, encoded_keys.len);
            var remaining: usize = record.max_bytes;
            for (encoded_keys, points) |encoded, *point| {
                const key = try decodeBytes(scratch, encoded, 512);
                if (key.len == 0 or record.internalKey(key)) return error.InvalidTransactionSessionRecord;
                const physical = try record.keyAlloc(scratch, identity.group, key);
                point.* = .{ .key = encoded, .value = null };
                const bytes = txn.get(physical) catch |err| if (err == error.NotFound) continue else return err;
                if (bytes.len > remaining) return error.TransactionTooLarge;
                remaining -= bytes.len;
                point.value = try encodeBytes(scratch, bytes);
            }
            result.points = points;
        },
        .get => |encoded| {
            const key = try decodeBytes(scratch, encoded, 512);
            const physical = try record.keyAlloc(scratch, identity.group, key);
            if (txn.get(physical)) |value| {
                result.entry = .{ .key = encoded, .value = try encodeBytes(scratch, value) };
            } else |err| {
                if (err != error.NotFound) return err;
            }
        },
        .prefix => |probe| {
            // Read the canonical key and its prefix cache at the same cut as
            // the history proof. Never ask the gateway to scan cache markers
            // or to download the staged mutations to validate a session.
            if (probe.length == 0 or probe.length > record.cached_prefix_bytes) return error.InvalidTransactionSessionRecord;
            const key = try decodeBytes(scratch, probe.key, 512);
            if (record.internalKey(key)) return error.InvalidTransactionSessionRecord;
            const physical = try record.keyAlloc(scratch, identity.group, key);
            var scope = try txn.openReadScope(scratch);
            defer scope.close();
            const observed = if (std.mem.startsWith(u8, key, record.session_prefix))
                probeHeader(&scope, scratch, identity.group, physical, key, probe.length)
            else
                record.readRange(&scope, scratch, identity.group, physical, key, 0, probe.length, .ordinary);
            if (observed) |value| {
                result.entry = .{ .key = probe.key, .value = try encodeBytes(scratch, value) };
            } else |err| switch (err) {
                error.NotFound => {},
                // A present but short record is distinct from a missing key.
                error.EndOfStream => result.entry = .{ .key = probe.key, .value = "" },
                else => return err,
            }
        },
        .scan => |selection| result.entry = try scan(scratch, txn, identity.group, selection),
        .prefix_page => |page| result.page = try prefixPage(scratch, txn, identity.group, page),
        .count => |encoded| {
            const key = try decodeBytes(scratch, encoded, 512);
            result.count = try txn.countPrefix(try record.keyAlloc(scratch, identity.group, key));
        },
    }
    return std.json.Stringify.valueAlloc(a, result, .{});
}

fn probeHeader(scope: *erased.ReadScope, a: A, group: u64, physical: []const u8, logical: []const u8, length: usize) ![]const u8 {
    // The storage owner supports a bounded probe independently of its full
    // value range reader. A cold legacy header can use the normal SQL fallback.
    return scope.probePrefix(physical, length) catch |err| switch (err) {
        error.Unsupported => (try record.cachedRange(scope, a, group, logical, 0, length)) orelse error.EndOfStream,
        else => err,
    };
}

/// This is a range observation. It always requires the exact original epoch,
/// including when the reader asks for the next page of an existing scan.
fn prefixPage(a: A, txn: *erased.ReadTxn, group: u64, request: PrefixPage) ![]const ReadResult.Entry {
    if (request.length == 0 or request.length > record.cached_prefix_bytes) return error.InvalidTransactionSessionRecord;
    const logical = try decodeBytes(a, request.prefix, 512);
    if (!std.mem.startsWith(u8, logical, record.session_prefix)) return error.InvalidTransactionSessionRecord;
    const prefix = try record.keyAlloc(a, group, logical);
    const after = if (request.after) |encoded| try record.keyAlloc(a, group, try decodeBytes(a, encoded, 512)) else null;
    if (after) |key| if (!std.mem.startsWith(u8, key, prefix)) return error.InvalidTransactionSessionRecord;
    const Encoder = struct {
        alloc: A,
        namespace_len: usize,
        rows: std.ArrayList(ReadResult.Entry) = .empty,

        pub fn add(self: *@This(), key: []const u8, value: []const u8) !void {
            if (self.rows.items.len == record.PrefixPage.max_rows or key.len < self.namespace_len or key.len > self.namespace_len + 512 or value.len > record.cached_prefix_bytes) return error.InvalidTransactionSessionRecord;
            try self.rows.append(self.alloc, .{
                .key = try encodeBytes(self.alloc, key[self.namespace_len..]),
                .value = try encodeBytes(self.alloc, value),
            });
        }
    };
    var encoder: Encoder = .{ .alloc = a, .namespace_len = prefix.len - logical.len };
    if (txn.readPrefixPage(a, prefix, after, request.length)) |rows| {
        for (rows) |row| {
            if (!std.mem.startsWith(u8, row.key, prefix)) return error.InvalidTransactionSessionRecord;
            try encoder.add(row.key, row.value);
        }
    } else |err| {
        if (err != error.Unsupported) return err;
        var cursor = try txn.openCursor();
        defer cursor.close();
        cursor.setKeysOnly();
        var scope = try txn.openReadScope(a);
        defer scope.close();
        const page: record.PrefixPage = .{ .group = group, .prefix = prefix, .after = after, .length = request.length };
        try page.visit(a, &cursor, &scope, &encoder);
    }
    return encoder.rows.items;
}

fn scan(a: A, txn: *erased.ReadTxn, group: u64, request: Scan) !?ReadResult.Entry {
    var prefix_buffer: [96]u8 = undefined;
    const prefix = try record.prefixForGroup(&prefix_buffer, group);
    const group_end = try a.dupe(u8, prefix);
    group_end[group_end.len - 1] += 1; // The prefix ends in a colon.
    const start = if (request.start) |encoded|
        try record.keyAlloc(a, group, try decodeBytes(a, encoded, 512))
    else if (request.reverse)
        group_end
    else
        prefix;
    const upper = if (request.upper) |encoded|
        try record.keyAlloc(a, group, try decodeBytes(a, encoded, 512))
    else
        group_end;
    var cursor = try txn.openCursor();
    defer cursor.close();
    if (request.keys_only) cursor.setKeysOnly();
    const seek = if (request.reverse and std.mem.order(u8, start, upper) == .gt) upper else start;
    var entry = if (request.reverse) try cursor.seekAtOrBefore(seek) else try cursor.seekAtOrAfter(seek);
    if (entry) |value| {
        if ((request.exclusive and std.mem.eql(u8, value.key, start)) or
            (request.reverse and std.mem.eql(u8, value.key, upper)))
            entry = if (request.reverse) try cursor.prev() else try cursor.next();
    }
    const found = entry orelse return null;
    if (!std.mem.startsWith(u8, found.key, prefix) or std.mem.order(u8, found.key, upper) != .lt) return null;
    return .{
        .key = try encodeBytes(a, found.key[prefix.len..]),
        .value = if (request.keys_only) "" else try encodeBytes(a, found.value),
    };
}

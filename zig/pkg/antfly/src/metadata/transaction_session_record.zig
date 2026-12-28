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

//! Atomic, binary-safe session changes carried by metadata Raft.
const std = @import("std");
pub const count_key = "\x00session-count-v1";
pub const session_prefix = "\x00\x00__api_txn_sessions__:";
pub const prepared_session_header = "{\"session_format\":3,";
pub const bound_session_header = "{\"session_format\":2,";
fn frameVersion(changes: []const Change) u8 {
    for (changes) |change| if (change.value_is_splice) return 4;
    for (changes) |change| if (change.expected_is_digest) return 3;
    for (changes) |change| {
        if (!std.mem.startsWith(u8, change.key, session_prefix)) continue;
        if (change.value) |value| if (std.mem.startsWith(u8, value, bound_session_header) or std.mem.startsWith(u8, value, prepared_session_header)) return 2;
    }
    return 1;
}

pub const max_bytes = 32 << 20;
pub const max_receipt_growth = 64 << 10;
pub const max_operations = 4096;
pub const linear_lookup_limit = 32;
const Digest = std.crypto.hash.Blake3;
pub const Change = struct {
    key: []const u8,
    expected: ?[]const u8,
    value: ?[]const u8,
    expected_is_digest: bool = false,
    value_is_splice: bool = false,
    observation_only: bool = false, // Local writer state, never serialized.
};
pub const Record = struct { changes: []const Change, scan_epoch: ?u64 = null };
pub fn prefixForGroup(buf: []u8, group: u64) ![]const u8 {
    return std.fmt.bufPrint(buf, "\x00\x00__api_transaction_sessions__:{x:0>16}:", .{group});
}
pub fn keyAlloc(a: std.mem.Allocator, group: u64, key: []const u8) ![]u8 {
    var buf: [96]u8 = undefined;
    return std.mem.concat(a, u8, &.{ try prefixForGroup(&buf, group), key });
}
pub const epoch_key = "\x00epoch";
// Keep these physical keys inside the group's snapshot projection, outside
// its logical API. Old binaries advance epoch_key on every successful write.
// A discontinuity starts a new generation, invalidating every pre-gap prefix.
pub const cache_namespace = "\x00reader_v1/";
// Local issuers serialize their own writers. Forwarded compares and local
// maintenance can still apply in the same batch before either issuer reads
// its outcome. Keep the existing 17-byte head for Raft snapshots and the
// common fast path, plus a bounded window of session decisions, newest first.
// An unrelated catalog entry must not consume a slot.
pub const apply_result_key = cache_namespace ++ "last-apply-result";
const apply_window_key = cache_namespace ++ "apply-results-v1";
const result_bytes = 17;
const result_slots = 64;
const window_bytes = result_bytes * result_slots;

fn applyWindow(txn: anytype, key: []const u8) ![]const u8 {
    const bytes = (try optionalGet(txn, key)) orelse return &.{};
    if (bytes.len == 0 or bytes.len > window_bytes or bytes.len % result_bytes != 0)
        return error.InvalidTransactionSessionRecord;
    return bytes;
}

pub fn writeApplyResult(txn: anytype, a: std.mem.Allocator, group: u64, term: u64, index: u64, applied: bool) !void {
    const key = try keyAlloc(a, group, apply_result_key);
    defer a.free(key);
    const history = try keyAlloc(a, group, apply_window_key);
    defer a.free(history);
    var window: [window_bytes]u8 = undefined;
    const result = window[0..result_bytes];
    std.mem.writeInt(u64, result[0..8], term, .little);
    std.mem.writeInt(u64, result[8..16], index, .little);
    result[16] = @intFromBool(applied);
    const prior = try applyWindow(txn, history);
    var used: usize = result_bytes;
    if (prior.len != 0 and std.mem.readInt(u64, prior[8..16], .little) < index) {
        const retained = @min(prior.len, window_bytes - result_bytes);
        @memcpy(window[used..][0..retained], prior[0..retained]);
        used += retained;
    }
    try txn.put(history, window[0..used]);
    try txn.put(key, result);
}

pub fn readApplyResult(txn: anytype, a: std.mem.Allocator, group: u64, term: u64, index: u64) !bool {
    const key = try keyAlloc(a, group, apply_result_key);
    defer a.free(key);
    const result = (try optionalGet(txn, key)) orelse return error.SessionApplyResultUnavailable;
    if (result.len != result_bytes or result[16] > 1) return error.InvalidTransactionSessionRecord;
    const head = result[0..result_bytes].*;
    var position = std.mem.readInt(u64, head[8..16], .little);
    if (position == index and std.mem.readInt(u64, head[0..8], .little) == term) return head[16] == 1;
    if (position <= index) return error.SessionApplyResultUnavailable;

    // A snapshot or a writer that only supplied the head cannot prove a
    // previous outcome. Never infer success from the current session value.
    const history = try keyAlloc(a, group, apply_window_key);
    defer a.free(history);
    const window = try applyWindow(txn, history);
    if (window.len == 0 or !std.mem.eql(u8, &head, window[0..result_bytes]))
        return error.SessionApplyResultUnavailable;
    var offset: usize = result_bytes;
    while (offset < window.len) : (offset += result_bytes) {
        const entry = window[offset..][0..result_bytes];
        const previous = std.mem.readInt(u64, entry[8..16], .little);
        if (entry[16] > 1 or previous >= position) return error.InvalidTransactionSessionRecord;
        if (previous < index) break;
        if (previous == index and std.mem.readInt(u64, entry[0..8], .little) == term) return entry[16] == 1;
        position = previous;
    }
    return error.SessionApplyResultUnavailable;
}

const count_watermark = cache_namespace ++ "count-epoch";
const watermark_key = cache_namespace ++ "epoch";
const entry_prefix = cache_namespace ++ "record/";
pub const cached_prefix_bytes = 128;
pub fn internalKey(key: []const u8) bool {
    return std.mem.eql(u8, key, epoch_key) or std.mem.startsWith(u8, key, cache_namespace);
}

// A continuation may land on a replica that has applied unrelated
// sessions since the quorum read. Keep a bounded record of touched keys
// for point reads only. Missing epochs (including older writers), hash
// collisions and large batches all conservatively invalidate the proof.
const history_slots = 16;
const history_max_keys = 64;
const history_prefix = cache_namespace ++ "changes-v1/";

fn historyKey(a: std.mem.Allocator, group: u64, epoch: u64) ![]u8 {
    return keyAlloc(a, group, history_prefix ++ [_]u8{@intCast(epoch % history_slots)});
}

fn keyFingerprint(key: []const u8) [8]u8 {
    var digest: [Digest.digest_length]u8 = undefined;
    Digest.hash(key, &digest, .{});
    return digest[0..8].*;
}

fn writeHistory(txn: anytype, a: std.mem.Allocator, group: u64, epoch: u64, changes: []const Change) !void {
    if (changes.len > history_max_keys) return;
    const key = try historyKey(a, group, epoch);
    defer a.free(key);
    var bytes: [9 + 8 * history_max_keys]u8 = undefined;
    std.mem.writeInt(u64, bytes[0..8], epoch, .little);
    // Point observations are encoded as compare-and-put of identical
    // bytes. They check the writer's cut without changing the reader's.
    var count: usize = 0;
    for (changes) |change| {
        if (!change.expected_is_digest and !change.value_is_splice) {
            if (change.expected) |old| {
                if (change.value) |new| if (std.mem.eql(u8, old, new)) continue;
            } else if (change.value == null) continue;
        }
        bytes[9 + 8 * count ..][0..8].* = keyFingerprint(change.key);
        count += 1;
    }
    bytes[8] = @intCast(count);
    try txn.put(key, bytes[0 .. 9 + 8 * count]);
}

pub fn unchangedPoint(txn: anytype, a: std.mem.Allocator, group: u64, logical: []const u8, prior: u64, current: u64) !bool {
    if (prior >= current or current - prior > history_slots or internalKey(logical)) return false;
    const needle = keyFingerprint(logical);
    var epoch = prior;
    while (epoch < current) {
        epoch += 1;
        const key = try historyKey(a, group, epoch);
        defer a.free(key);
        const bytes = (try optionalGet(txn, key)) orelse return false;
        if (bytes.len < 9 or std.mem.readInt(u64, bytes[0..8], .little) != epoch) return false;
        const count: usize = bytes[8];
        if (count > history_max_keys or bytes.len != 9 + 8 * count) return false;
        for (0..count) |i| if (std.mem.eql(u8, bytes[9 + 8 * i ..][0..8], &needle)) return false;
    }
    return true;
}

fn cacheKey(a: std.mem.Allocator, group: u64, logical: []const u8) ![]u8 {
    var prefix: [96]u8 = undefined;
    return std.mem.concat(a, u8, &.{ try prefixForGroup(&prefix, group), entry_prefix, logical[session_prefix.len..] });
}

fn optionalGet(txn: anytype, key: []const u8) !?[]const u8 {
    return txn.get(key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
}

// Older metadata binaries still advance epoch_key. Never trust a count
// across an unobserved apply. The next capped BEGIN bootstraps from the
// actual session prefix under a scan fence.
pub fn countIsCurrent(txn: anytype, a: std.mem.Allocator, group: u64, epoch: u64) !bool {
    const key = try keyAlloc(a, group, count_watermark);
    defer a.free(key);
    const stamp = (try optionalGet(txn, key)) orelse return false;
    if (stamp.len != 8) return error.InvalidTransactionSessionRecord;
    return std.mem.readInt(u64, stamp[0..8], .little) == epoch;
}

fn generation(txn: anytype, marker_key: []const u8, epoch: u64) !?u64 {
    const marker = (try optionalGet(txn, marker_key)) orelse return null;
    if (marker.len != 16) return error.InvalidTransactionSessionRecord;
    if (std.mem.readInt(u64, marker[0..8], .little) != epoch) return null;
    return std.mem.readInt(u64, marker[8..16], .little);
}

pub const RangeRead = enum { ordinary, bounded_probe };

/// One bounded scan of a pinned session journal. Both the storage owner
/// and an in-process catalog use the same exclusive continuation and cache
/// generation. An unavailable prefix leaves the key visible to the reader.
pub const PrefixPage = struct {
    pub const max_rows = 64;
    group: u64,
    prefix: []const u8,
    after: ?[]const u8,
    length: usize,

    pub fn visit(self: PrefixPage, alloc: std.mem.Allocator, cursor: anytype, scope: anytype, sink: anytype) !void {
        var buffer: [96]u8 = undefined;
        const namespace = try prefixForGroup(&buffer, self.group);
        if (self.length > cached_prefix_bytes or !std.mem.startsWith(u8, self.prefix, namespace)) return error.InvalidTransactionSessionRecord;
        if (self.after) |key| if (!std.mem.startsWith(u8, key, self.prefix)) return error.InvalidTransactionSessionRecord;
        var entry = try cursor.seekAtOrAfter(self.after orelse self.prefix);
        if (self.after) |key| if (entry != null and std.mem.eql(u8, entry.?.key, key)) {
            entry = try cursor.next();
        };
        var checked_generation = false;
        var cache_generation: ?u64 = null;
        var count: usize = 0;
        while (entry) |row| {
            if (!std.mem.startsWith(u8, row.key, self.prefix)) break;
            const value = scope.getRange(row.key, 0, self.length) catch |err| switch (err) {
                error.EndOfStream, error.NotFound => &.{},
                error.Unsupported => cached: {
                    if (!checked_generation) {
                        cache_generation = try cachedPrefixGeneration(scope, alloc, self.group);
                        checked_generation = true;
                    }
                    const gen = cache_generation orelse break :cached &.{};
                    const cached = cachedRangeForGeneration(scope, alloc, self.group, row.key[namespace.len..], 0, self.length, gen) catch |cache_err| switch (cache_err) {
                        error.EndOfStream => null,
                        else => return cache_err,
                    };
                    break :cached cached orelse &.{};
                },
                else => return err,
            };
            try sink.add(row.key, value);
            count += 1;
            if (count == max_rows) break;
            entry = try cursor.next();
        }
    }
};

pub fn readRange(scope: anytype, a: std.mem.Allocator, group: u64, physical: []const u8, logical: []const u8, offset: u64, length: usize, mode: RangeRead) ![]const u8 {
    return scope.getRange(physical, offset, length) catch |err| switch (err) {
        error.Unsupported => {
            if (try cachedRange(scope, a, group, logical, offset, length)) |cached| return cached;
            if (mode == .bounded_probe) return error.EndOfStream;
            const full = try scope.get(physical);
            if (offset > full.len or length > full.len - offset) return error.EndOfStream;
            return full[@intCast(offset)..][0..length];
        },
        else => return err,
    };
}

test "replicated session bounded probe skips a full read on a cache miss" {
    const Fake = struct {
        physical: []const u8,
        full_reads: usize = 0,

        fn getRange(_: *@This(), _: []const u8, _: u64, _: usize) anyerror![]const u8 {
            return error.Unsupported;
        }

        fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
            if (!std.mem.eql(u8, key, self.physical)) return error.NotFound;
            self.full_reads += 1;
            return "header plus payload";
        }
    };
    const a = std.testing.allocator;
    const logical = session_prefix ++ "00112233445566778899aabbccddeeff";
    const physical = try keyAlloc(a, 7, logical);
    defer a.free(physical);
    var scope = Fake{ .physical = physical };
    try std.testing.expectError(error.EndOfStream, readRange(&scope, a, 7, physical, logical, 0, 6, .bounded_probe));
    try std.testing.expectEqual(@as(usize, 0), scope.full_reads);
    try std.testing.expectEqualStrings("header", try readRange(&scope, a, 7, physical, logical, 0, 6, .ordinary));
    try std.testing.expectEqual(@as(usize, 1), scope.full_reads);
}

pub fn cachedRange(scope: anytype, a: std.mem.Allocator, group: u64, key: []const u8, offset: u64, length: usize) !?[]const u8 {
    if (!std.mem.startsWith(u8, key, session_prefix) or offset > cached_prefix_bytes or length > cached_prefix_bytes - offset) return null;
    const gen = (try cachedPrefixGeneration(scope, a, group)) orelse return null;
    return cachedRangeForGeneration(scope, a, group, key, offset, length, gen);
}

pub fn cachedPrefixGeneration(scope: anytype, a: std.mem.Allocator, group: u64) !?u64 {
    const epoch_key_bytes = try keyAlloc(a, group, epoch_key);
    defer a.free(epoch_key_bytes);
    const epoch_bytes = (try optionalGet(scope, epoch_key_bytes)) orelse return null;
    if (epoch_bytes.len != 8) return error.InvalidTransactionSessionRecord;
    const epoch = std.mem.readInt(u64, epoch_bytes[0..8], .little);
    const marker_key = try keyAlloc(a, group, watermark_key);
    defer a.free(marker_key);
    return generation(scope, marker_key, epoch);
}

/// The caller must obtain the generation from this same immutable read cut.
pub fn cachedRangeForGeneration(scope: anytype, a: std.mem.Allocator, group: u64, key: []const u8, offset: u64, length: usize, gen: u64) !?[]const u8 {
    if (!std.mem.startsWith(u8, key, session_prefix) or offset > cached_prefix_bytes or length > cached_prefix_bytes - offset) return null;
    const entry_key = try cacheKey(a, group, key);
    defer a.free(entry_key);
    const entry = (try optionalGet(scope, entry_key)) orelse return null;
    if (entry.len < 8 or entry.len > 8 + cached_prefix_bytes) return error.InvalidTransactionSessionRecord;
    if (std.mem.readInt(u64, entry[0..8], .little) != gen) return null;
    const start: usize = @as(usize, @intCast(offset)) + 8;
    if (start + length > entry.len) return error.EndOfStream;
    return entry[start..][0..length];
}
fn appendInt(out: *std.ArrayList(u8), a: std.mem.Allocator, comptime T: type, value: T) !void {
    var bytes: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &bytes, value, .little);
    try out.appendSlice(a, &bytes);
}
fn appendBytes(out: *std.ArrayList(u8), a: std.mem.Allocator, bytes: ?[]const u8) !void {
    try appendInt(out, a, u32, if (bytes) |value| std.math.cast(u32, value.len) orelse return error.TransactionTooLarge else std.math.maxInt(u32));
    if (bytes) |value| try out.appendSlice(a, value);
}
pub fn encode(a: std.mem.Allocator, record: Record) ![]u8 {
    if (record.changes.len > max_operations) return error.TransactionTooLarge;
    var out: std.ArrayList(u8) = .empty;
    errdefer out.deinit(a);
    const version = frameVersion(record.changes);
    try out.append(a, version);
    try appendInt(&out, a, u64, record.scan_epoch orelse std.math.maxInt(u64));
    try appendInt(&out, a, u32, @intCast(record.changes.len));
    for (record.changes) |change| {
        if (change.key.len == 0 or change.key.len > 512 or internalKey(change.key)) return error.InvalidTransactionSessionRecord;
        const size = change.key.len +| (if (change.expected) |value| value.len else 0) +| (if (change.value) |value| value.len else 0);
        if (size +| out.items.len +| (if (version >= 3) @as(usize, 13) else 12) > max_bytes) return error.TransactionTooLarge;
        if (version >= 3) try out.append(a, @as(u8, @intFromBool(change.expected_is_digest)) | (@as(u8, @intFromBool(change.value_is_splice)) << 1));
        try appendBytes(&out, a, change.key);
        try appendBytes(&out, a, change.expected);
        try appendBytes(&out, a, change.value);
    }
    return out.toOwnedSlice(a);
}
const Decoder = struct {
    bytes: []const u8,
    pos: usize = 0,
    fn int(self: *@This(), comptime T: type) !T {
        if (self.bytes.len - self.pos < @sizeOf(T)) return error.InvalidTransactionSessionRecord;
        const result = std.mem.readInt(T, self.bytes[self.pos..][0..@sizeOf(T)], .little);
        self.pos += @sizeOf(T);
        return result;
    }
    fn slice(self: *@This()) !?[]const u8 {
        const size = try self.int(u32);
        if (size == std.math.maxInt(u32)) return null;
        if (size > self.bytes.len - self.pos) return error.InvalidTransactionSessionRecord;
        const result = self.bytes[self.pos..][0..size];
        self.pos += size;
        return result;
    }
};
pub fn decode(a: std.mem.Allocator, bytes: []const u8) !Record {
    if (bytes.len > max_bytes) return error.TransactionTooLarge;
    var reader: Decoder = .{ .bytes = bytes };
    const version = try reader.int(u8);
    if (version != 1 and version != 2 and version != 3 and version != 4) return error.InvalidTransactionSessionRecord;
    const epoch = try reader.int(u64);
    const count = try reader.int(u32);
    if (count > max_operations) return error.TransactionTooLarge;
    const changes = try a.alloc(Change, count);
    errdefer a.free(changes);
    // Validate large frames in linear expected time on every replica.
    var seen: std.StringHashMapUnmanaged(void) = .empty;
    defer seen.deinit(a);
    if (count > linear_lookup_limit) try seen.ensureTotalCapacity(a, count);
    for (changes, 0..) |*change, i| {
        const compare = if (version >= 3) try reader.int(u8) else 0;
        if (compare > (if (version == 4) @as(u8, 3) else 1)) return error.InvalidTransactionSessionRecord;
        const key = (try reader.slice()) orelse return error.InvalidTransactionSessionRecord;
        if (key.len == 0 or key.len > 512 or internalKey(key)) return error.InvalidTransactionSessionRecord;
        if (count > linear_lookup_limit) {
            if (seen.getOrPutAssumeCapacity(key).found_existing) return error.InvalidTransactionSessionRecord;
        } else {
            for (changes[0..i]) |previous| if (std.mem.eql(u8, key, previous.key)) return error.InvalidTransactionSessionRecord;
        }
        change.* = .{ .key = key, .expected = try reader.slice(), .value = try reader.slice(), .expected_is_digest = compare & 1 != 0, .value_is_splice = compare & 2 != 0 };
        if (change.expected_is_digest and (change.expected == null or change.expected.?.len != Digest.digest_length)) return error.InvalidTransactionSessionRecord;
        if (change.value_is_splice and (!change.expected_is_digest or change.value == null or change.value.?.len < 12 or !std.mem.startsWith(u8, key, session_prefix)))
            return error.InvalidTransactionSessionRecord;
    }
    if (version != frameVersion(changes) or reader.pos != bytes.len) return error.InvalidTransactionSessionRecord;
    return .{ .changes = changes, .scan_epoch = if (epoch == std.math.maxInt(u64)) null else epoch };
}
/// Reuse the largest unchanged portion of a sealed receipt's staged data
/// or execution plan. Validate the entire base value with the ordinary CAS.
pub fn receiptSplice(a: std.mem.Allocator, previous: []const u8, replacement: []const u8) !?[]const u8 {
    var old_offset: usize = 0;
    var new_offset: usize = 0;
    var shared: usize = 0;
    for ([_][]const u8{ ",\"staged\":", ",\"execution_plan\":" }) |anchor| {
        const old_start = std.mem.indexOf(u8, previous, anchor) orelse continue;
        const new_start = std.mem.indexOf(u8, replacement, anchor) orelse continue;
        const old = previous[old_start..];
        const new = replacement[new_start..];
        var same: usize = 0;
        while (same < @min(old.len, new.len) and old[same] == new[same]) : (same += 1) {}
        if (same > shared) {
            old_offset = old_start;
            new_offset = new_start;
            shared = same;
        }
    }
    if (shared <= 12 or replacement.len > max_bytes + max_receipt_growth) return null;
    var header: [12]u8 = undefined;
    std.mem.writeInt(u32, header[0..4], @intCast(old_offset), .little);
    std.mem.writeInt(u32, header[4..8], @intCast(new_offset), .little);
    std.mem.writeInt(u32, header[8..12], @intCast(shared), .little);
    return try std.mem.concat(a, u8, &.{ &header, replacement[0..new_offset], replacement[new_offset + shared ..] });
}

fn receiptSpliceParts(previous: []const u8, patch: []const u8) ![3][]const u8 {
    const old_offset: usize = std.mem.readInt(u32, patch[0..4], .little);
    const new_offset: usize = std.mem.readInt(u32, patch[4..8], .little);
    const shared: usize = std.mem.readInt(u32, patch[8..12], .little);
    const edits = patch[12..];
    if (old_offset > previous.len or shared > previous.len - old_offset or new_offset > edits.len or
        edits.len +| shared > max_bytes + max_receipt_growth) return error.InvalidTransactionSessionRecord;
    return .{ edits[0..new_offset], previous[old_offset..][0..shared], edits[new_offset..] };
}

pub fn readEpoch(txn: anytype, a: std.mem.Allocator, group: u64) !u64 {
    const key = try keyAlloc(a, group, epoch_key);
    defer a.free(key);
    return if (try optionalGet(txn, key)) |value| blk: {
        if (value.len != 8) return error.InvalidTransactionSessionRecord;
        break :blk std.mem.readInt(u64, value[0..8], .little);
    } else 0;
}

const ChangeSummary = struct {
    supplied_count: bool = false,
    writes_count: bool = false,
    membership_changed: bool = false,
};

fn match(txn: anytype, a: std.mem.Allocator, group: u64, record: Record, epoch: u64, comptime preview: bool) !?ChangeSummary {
    if (record.scan_epoch) |expected| if (expected != epoch) return null;
    var summary: ChangeSummary = .{};
    for (record.changes) |change| {
        const key = try keyAlloc(a, group, change.key);
        defer a.free(key);
        if (std.mem.eql(u8, change.key, count_key)) {
            summary.supplied_count = true;
            summary.writes_count = change.value != null;
        }
        if (std.mem.startsWith(u8, change.key, session_prefix) and (change.expected == null) != (change.value == null)) summary.membership_changed = true;
        // CAS always uses the canonical bytes, including on replicas whose
        // derived watermark was last maintained by a different binary.
        const actual = try optionalGet(txn, key);
        if (change.expected) |expected| {
            const current = actual orelse return null;
            if (change.expected_is_digest) {
                var digest: [Digest.digest_length]u8 = undefined;
                Digest.hash(current, &digest, .{});
                if (!std.mem.eql(u8, &digest, expected)) return null;
            } else if (!std.mem.eql(u8, current, expected)) return null;
            if (preview and change.value_is_splice) _ = try receiptSpliceParts(current, change.value.?);
        } else if (actual != null) return null;
    }
    return summary;
}

pub fn matches(txn: anytype, a: std.mem.Allocator, group: u64, record: Record) !bool {
    return (try match(txn, a, group, record, try readEpoch(txn, a, group), true)) != null;
}

pub fn apply(txn: anytype, a: std.mem.Allocator, group: u64, bytes: []const u8) !bool {
    const record = try decode(a, bytes);
    defer a.free(record.changes);
    const epoch = try readEpoch(txn, a, group);
    const summary = (try match(txn, a, group, record, epoch, false)) orelse return false;
    if (record.changes.len == 0) return true;
    const epoch_physical = try keyAlloc(a, group, epoch_key);
    defer a.free(epoch_physical);
    const next = std.math.add(u64, epoch, 1) catch return error.InvalidTransactionSessionRecord;
    const marker_key = try keyAlloc(a, group, watermark_key);
    defer a.free(marker_key);
    const gen = (try generation(txn, marker_key, epoch)) orelse next;
    const count_stamp = try keyAlloc(a, group, count_watermark);
    defer a.free(count_stamp);
    const carry_count = !summary.supplied_count and !summary.membership_changed and try countIsCurrent(txn, a, group, epoch);
    for (record.changes) |change| {
        const key = try keyAlloc(a, group, change.key);
        defer a.free(key);
        const expanded = if (change.value_is_splice)
            try std.mem.concat(a, u8, &(try receiptSpliceParts((try optionalGet(txn, key)) orelse return error.InvalidTransactionSessionRecord, change.value.?)))
        else
            null;
        defer if (expanded) |bytes_owned| a.free(bytes_owned);
        const replacement = if (expanded) |value| value else change.value;
        if (replacement) |value| try txn.put(key, value) else txn.delete(key) catch |err| {
            if (err != error.NotFound) return err;
        };
        if (std.mem.startsWith(u8, change.key, session_prefix)) {
            const entry_key = try cacheKey(a, group, change.key);
            defer a.free(entry_key);
            if (replacement) |value| {
                var entry: [8 + cached_prefix_bytes]u8 = undefined;
                std.mem.writeInt(u64, entry[0..8], gen, .little);
                const n = @min(value.len, cached_prefix_bytes);
                @memcpy(entry[8..][0..n], value[0..n]);
                try txn.put(entry_key, entry[0 .. 8 + n]);
            } else txn.delete(entry_key) catch |err| switch (err) {
                error.NotFound => {},
                else => return err,
            };
        }
    }
    var marker: [16]u8 = undefined;
    std.mem.writeInt(u64, marker[0..8], next, .little);
    std.mem.writeInt(u64, marker[8..16], gen, .little);
    try writeHistory(txn, a, group, next, record.changes);
    try txn.put(epoch_physical, marker[0..8]);
    try txn.put(marker_key, &marker);
    if (summary.writes_count or carry_count) try txn.put(count_stamp, marker[0..8]);
    return true;
}
test "replicated session records preserve binary values and reject malformed changes" {
    const a = std.testing.allocator;
    const input: Record = .{ .changes = &.{.{ .key = "session", .expected = null, .value = "\xff\x00\x80" }}, .scan_epoch = 7 };
    const bytes = try encode(a, input);
    defer a.free(bytes);
    const output = try decode(a, bytes);
    defer a.free(output.changes);
    try std.testing.expectEqualDeep(input, output);
    for (0..bytes.len) |end| try std.testing.expectError(error.InvalidTransactionSessionRecord, decode(a, bytes[0..end]));
}
const TestMap = struct {
    a: std.mem.Allocator,
    values: std.StringHashMapUnmanaged([]u8) = .empty,
    fn deinit(self: *@This()) void {
        var it = self.values.iterator();
        while (it.next()) |entry| {
            self.a.free(entry.key_ptr.*);
            self.a.free(entry.value_ptr.*);
        }
        self.values.deinit(self.a);
    }
    pub fn get(self: *@This(), key: []const u8) anyerror![]const u8 {
        return self.values.get(key) orelse error.NotFound;
    }
    pub fn put(self: *@This(), key: []const u8, value: []const u8) !void {
        const copy = try self.a.dupe(u8, value);
        errdefer self.a.free(copy);
        if (self.values.getPtr(key)) |old| {
            self.a.free(old.*);
            old.* = copy;
            return;
        }
        const owned_key = try self.a.dupe(u8, key);
        errdefer self.a.free(owned_key);
        try self.values.put(self.a, owned_key, copy);
    }
    pub fn delete(self: *@This(), key: []const u8) !void {
        if (self.values.fetchRemove(key)) |entry| {
            self.a.free(entry.key);
            self.a.free(entry.value);
        }
    }
};

test "replicated session results survive a concurrent apply and expire by decision count" {
    const a = std.testing.allocator;
    var map: TestMap = .{ .a = a };
    defer map.deinit();
    try writeApplyResult(&map, a, 7, 2, 9, false);
    try std.testing.expect(!try readApplyResult(&map, a, 7, 2, 9));
    try std.testing.expectError(error.SessionApplyResultUnavailable, readApplyResult(&map, a, 7, 2, 8));
    try writeApplyResult(&map, a, 7, 3, 10, true);
    try std.testing.expect(try readApplyResult(&map, a, 7, 3, 10));
    try std.testing.expect(!try readApplyResult(&map, a, 7, 2, 9));
    try std.testing.expectError(error.SessionApplyResultUnavailable, readApplyResult(&map, a, 7, 3, 9));
    try std.testing.expectError(error.SessionApplyResultUnavailable, readApplyResult(&map, a, 8, 3, 10));

    // Widely spaced log indexes do not evict either caller prematurely.
    for (2..result_slots) |i| try writeApplyResult(&map, a, 7, 3, i * 1024, false);
    try std.testing.expect(!try readApplyResult(&map, a, 7, 2, 9));
    try std.testing.expect(try readApplyResult(&map, a, 7, 3, 10));
    try writeApplyResult(&map, a, 7, 3, result_slots * 1024, false);
    try std.testing.expectError(error.SessionApplyResultUnavailable, readApplyResult(&map, a, 7, 2, 9));
    try std.testing.expect(try readApplyResult(&map, a, 7, 3, 10));
    const history = try keyAlloc(a, 7, apply_window_key);
    defer a.free(history);
    const latest = try keyAlloc(a, 7, apply_result_key);
    defer a.free(latest);
    try std.testing.expectEqual(window_bytes, (try map.get(history)).len);
    try std.testing.expectEqual(result_bytes, (try map.get(latest)).len);
    try std.testing.expectEqual(2, map.values.count());
    try std.testing.expect(internalKey(apply_window_key));

    // A different head cannot vouch for this retained window.
    map.values.get(history).?[0] ^= 1;
    try std.testing.expectError(error.SessionApplyResultUnavailable, readApplyResult(&map, a, 7, 3, 10));
    try map.put(history, "truncated");
    try std.testing.expectError(error.InvalidTransactionSessionRecord, readApplyResult(&map, a, 7, 3, 10));
    try map.delete(history);
    try std.testing.expect(!try readApplyResult(&map, a, 7, 3, result_slots * 1024));
    try std.testing.expectError(error.SessionApplyResultUnavailable, readApplyResult(&map, a, 7, 3, 10));
}

test "replicated session compare and set rejects lost updates and scan phantoms atomically" {
    const a = std.testing.allocator;
    var map: TestMap = .{ .a = a };
    defer map.deinit();
    const first = try encode(a, .{ .changes = &.{.{ .key = "receipt", .expected = null, .value = "pending" }} });
    defer a.free(first);
    try std.testing.expect(try apply(&map, a, 7, first));
    try std.testing.expect(!try apply(&map, a, 7, first));
    const key = try keyAlloc(a, 7, "receipt");
    defer a.free(key);
    const lost = try encode(a, .{ .changes = &.{ .{ .key = "other", .expected = null, .value = "must not appear" }, .{ .key = "receipt", .expected = "stale", .value = "committed" } } });
    defer a.free(lost);
    try std.testing.expect(!try apply(&map, a, 7, lost));
    var digest: [Digest.digest_length]u8 = undefined;
    Digest.hash("pending", &digest, .{});
    const compact = try encode(a, .{ .changes = &.{.{ .key = "receipt", .expected = &digest, .expected_is_digest = true, .value = "committed" }} });
    defer a.free(compact);
    try std.testing.expectEqual(@as(u8, 3), compact[0]);
    try std.testing.expect(try apply(&map, a, 7, compact));
    try std.testing.expect(!try apply(&map, a, 7, compact));
    try std.testing.expect(try unchangedPoint(&map, a, 7, "other", 0, 2));
    try std.testing.expect(!try unchangedPoint(&map, a, 7, "receipt", 1, 2));
    try std.testing.expect(!try unchangedPoint(&map, a, 7, epoch_key, 1, 2));
    try std.testing.expect(!try unchangedPoint(&map, a, 8, "other", 0, 2));
    // Missing or malformed history cannot validate a point read. An old
    // writer may have advanced the epoch without recording its changes.
    const gap = try historyKey(a, 7, 1);
    defer a.free(gap);
    try map.put(gap, "bad");
    try std.testing.expect(!try unchangedPoint(&map, a, 7, "other", 0, 2));
    try map.delete(gap);
    try std.testing.expect(!try unchangedPoint(&map, a, 7, "other", 0, 2));
    try std.testing.expect(try unchangedPoint(&map, a, 7, "other", 1, 2));
    const observed = try encode(a, .{ .changes = &.{.{ .key = "receipt", .expected = "committed", .value = "committed" }} });
    defer a.free(observed);
    try std.testing.expect(try apply(&map, a, 17, first));
    try std.testing.expect(try apply(&map, a, 17, compact));
    try std.testing.expect(try apply(&map, a, 17, observed));
    try std.testing.expect(try unchangedPoint(&map, a, 17, "receipt", 2, 3));
    try std.testing.expect(!try unchangedPoint(&map, a, 17, "receipt", 1, 3));
    const old_plan = "{\"id\":1,\"execution_plan\":\"retained plan that is longer than the splice header\"}";
    const new_plan = "{\"id\":1,\"execution_plan\":\"retained plan that is longer than the splice header\",\"terminal\":true}";
    Digest.hash(old_plan, &digest, .{});
    const patch = (try receiptSplice(a, old_plan, new_plan)).?;
    defer a.free(patch);
    const session_key = session_prefix ++ "splice";
    const physical_session_key = try keyAlloc(a, 7, session_key);
    defer a.free(physical_session_key);
    try map.put(physical_session_key, old_plan);
    const invalid_patch = @as([12]u8, @splat(0xff));
    const invalid_change: Change = .{ .key = session_key, .expected = &digest, .value = &invalid_patch, .expected_is_digest = true, .value_is_splice = true };
    try std.testing.expectError(error.InvalidTransactionSessionRecord, matches(&map, a, 7, .{ .changes = &.{invalid_change} }));
    const spliced = try encode(a, .{ .changes = &.{.{ .key = session_key, .expected = &digest, .value = patch, .expected_is_digest = true, .value_is_splice = true }} });
    defer a.free(spliced);
    try std.testing.expectEqual(@as(u8, 4), spliced[0]);
    try std.testing.expect(try apply(&map, a, 7, spliced));
    try std.testing.expectEqualStrings(new_plan, try map.get(physical_session_key));
    try std.testing.expect(!try apply(&map, a, 7, spliced));
    // Restore the fixture for the remaining epoch tests.
    try map.put(key, "pending");
    const other = try keyAlloc(a, 7, "other");
    defer a.free(other);
    try std.testing.expectError(error.NotFound, map.get(other));
    try std.testing.expectEqualStrings("pending", try map.get(key));
    const phantom = try encode(a, .{ .scan_epoch = 0, .changes = &.{.{ .key = "receipt", .expected = "pending", .value = "committed" }} });
    defer a.free(phantom);
    try std.testing.expect(!try apply(&map, a, 7, phantom));
    const committed = try encode(a, .{ .scan_epoch = 3, .changes = &.{.{ .key = "receipt", .expected = "pending", .value = "committed" }} });
    defer a.free(committed);
    try std.testing.expect(try apply(&map, a, 7, committed));
    try std.testing.expectEqualStrings("committed", try map.get(key));
    try std.testing.expect(try apply(&map, a, 8, first));

    const session = session_prefix ++ "abc";
    const create = try encode(a, .{ .changes = &.{.{ .key = session, .expected = null, .value = "original header and payload" }} });
    defer a.free(create);
    try std.testing.expect(try apply(&map, a, 9, create));
    // A cache hit may only use small projection keys, even on a backend with
    // no range-read method. An unrelated write preserves the session's entry.
    const PrefixOnly = struct {
        map: *TestMap,
        full: []const u8,
        pub fn get(self: *@This(), k: []const u8) ![]const u8 {
            if (std.mem.eql(u8, k, self.full)) return error.UnexpectedFullRead;
            return self.map.get(k);
        }
    };
    const full = try keyAlloc(a, 9, session);
    defer a.free(full);
    var scoped: PrefixOnly = .{ .map = &map, .full = full };
    try std.testing.expect(try apply(&map, a, 9, first));
    try std.testing.expectEqualStrings("header", (try cachedRange(&scoped, a, 9, session, 9, 6)).?);
    const epoch = try keyAlloc(a, 9, epoch_key);
    defer a.free(epoch);
    // Simulate an old apply binary rewriting the canonical record and epoch.
    try map.put(full, "legacy replacement");
    try map.put(epoch, &std.mem.toBytes(std.mem.nativeToLittle(u64, 3)));
    try std.testing.expect((try cachedRange(&scoped, a, 9, session, 0, 7)) == null);
    const other_session = try encode(a, .{ .changes = &.{.{ .key = session_prefix ++ "def", .expected = null, .value = "other" }} });
    defer a.free(other_session);
    try std.testing.expect(try apply(&map, a, 9, other_session));
    try std.testing.expect((try cachedRange(&scoped, a, 9, session, 0, 7)) == null);
    const replace = try encode(a, .{ .changes = &.{.{ .key = session, .expected = "legacy replacement", .value = "current" }} });
    defer a.free(replace);
    try std.testing.expect(try apply(&map, a, 9, replace));
    try std.testing.expectEqualStrings("current", (try cachedRange(&scoped, a, 9, session, 0, 7)).?);
    try std.testing.expectError(error.EndOfStream, cachedRange(&scoped, a, 9, session, 0, 8));
    const remove = try encode(a, .{ .changes = &.{.{ .key = session, .expected = "current", .value = null }} });
    defer a.free(remove);
    try std.testing.expect(try apply(&map, a, 9, remove));
    try std.testing.expect((try cachedRange(&scoped, a, 9, session, 0, 7)) == null);
    // A pre-counter writer can change membership, and a pre-counter apply
    // binary can advance the epoch without touching the count watermark.
    const one = std.mem.toBytes(std.mem.nativeToLittle(u64, 1));
    const bootstrap = try encode(a, .{ .changes = &.{.{ .key = count_key, .expected = null, .value = &one }} });
    defer a.free(bootstrap);
    try std.testing.expect(try apply(&map, a, 9, bootstrap));
    const physical_count = try keyAlloc(a, 9, count_key);
    defer a.free(physical_count);
    const before = std.mem.readInt(u64, (try map.get(epoch))[0..8], .little);
    try std.testing.expect(try countIsCurrent(&map, a, 9, before));
    try std.testing.expect(try apply(&map, a, 9, create));
    try std.testing.expect(!try countIsCurrent(&map, a, 9, before + 1));
    try std.testing.expectEqualSlices(u8, &one, try map.get(physical_count));
    // Repair uses the same raw CAS on followers with and without a watermark.
    const two = std.mem.toBytes(std.mem.nativeToLittle(u64, 2));
    const repair = try encode(a, .{ .scan_epoch = before + 1, .changes = &.{.{ .key = count_key, .expected = &one, .value = &two }} });
    defer a.free(repair);
    try std.testing.expect(try apply(&map, a, 9, repair));
    try std.testing.expect(try countIsCurrent(&map, a, 9, before + 2));
    const legacy_epoch = std.mem.toBytes(std.mem.nativeToLittle(u64, 100));
    try map.put(epoch, &legacy_epoch);
    try std.testing.expect(!try countIsCurrent(&map, a, 9, 100));
}

test "large replicated batches reject duplicate keys across the entire frame" {
    const a = std.testing.allocator;
    var keys: [max_operations][4]u8 = undefined;
    const changes = try a.alloc(Change, max_operations);
    defer a.free(changes);
    for (changes, 0..) |*change, i| {
        std.mem.writeInt(u32, &keys[i], @intCast(i), .little);
        change.* = .{ .key = &keys[i], .expected = null, .value = "x" };
    }
    const bytes = try encode(a, .{ .changes = changes, .scan_epoch = null });
    defer a.free(bytes);
    const decoded = try decode(a, bytes);
    defer a.free(decoded.changes);
    try std.testing.expectEqual(max_operations, decoded.changes.len);
    changes[max_operations - 1].key = changes[0].key;
    const duplicate = try encode(a, .{ .changes = changes, .scan_epoch = null });
    defer a.free(duplicate);
    try std.testing.expectError(error.InvalidTransactionSessionRecord, decode(a, duplicate));
}

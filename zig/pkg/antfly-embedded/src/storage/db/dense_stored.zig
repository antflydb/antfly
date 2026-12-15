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

//! Compact projection rows in the same MVCC transaction as the primary.
//! Each covered read validates the primary content certificate in the same
//! snapshot. An absent or stale certificate requires ordinary hydration.
const std = @import("std");
const keys = @import("../internal_keys.zig");
const revision = @import("../document_mutation_revision.zig");
const query = @import("document_query.zig");
const store = @import("../docstore.zig");
const A = std.mem.Allocator;
const namespace = keys.globalReplayPrefix(.dense_stored_fields);
const max_row = 16 * 1024;
const max_batch = 8 * 1024 * 1024;
pub threadlocal var test_hits: usize = 0;

pub fn readBudget(ids: []const []const u8) u64 {
    var total: u64 = 8192;
    for (ids) |id| total +|= max_row + 1024 +| id.len *| 6;
    return total;
}

pub fn valid(value: std.json.Value) bool {
    if (value != .array) return false;
    const fields = value.array.items;
    if (fields.len == 0 or fields.len > 32) return false;
    for (fields, 0..) |v, i| {
        if (v != .string or v.string.len == 0 or v.string.len > 128 or !std.ascii.isAlphabetic(v.string[0])) return false;
        for (v.string) |c| if (!std.ascii.isAlphanumeric(c) and c != '_') return false;
        for (fields[0..i]) |p| if (std.mem.eql(u8, p.string, v.string)) return false;
    }
    return true;
}

fn indexPrefix(name: []const u8) [35]u8 {
    var prefix: [35]u8 = undefined;
    prefix[0..3].* = namespace;
    std.crypto.hash.sha2.Sha256.hash(name, prefix[3..35], .{});
    return prefix;
}

/// Called after durable retirement has fenced same-name admission.
pub fn retire(a: A, primary: *store.DocStore, name: []const u8) !void {
    const prefix = indexPrefix(name);
    while (true) {
        var page = std.heap.ArenaAllocator.init(a);
        defer page.deinit();
        const batch = try primary.scanPrefixKeysPage(page.allocator(), &prefix, null, 512);
        if (batch.len == 0) break;
        try primary.putBatch(&.{}, batch);
        if (batch.len < 512) break;
    }
}

const Plan = struct {
    prefix: [67]u8,
    fields: []const []const u8,

    fn init(a: A, cfg: anytype) !Plan {
        const parsed = try std.json.parseFromSliceLeaky(std.json.Value, a, cfg.config_json, .{});
        const v = parsed.object.get("stored_fields") orelse return error.InvalidIndexConfig;
        if (!valid(v)) return error.InvalidIndexConfig;
        const fields = try a.alloc([]const u8, v.array.items.len);
        for (fields, v.array.items) |*dst, item| dst.* = item.string;
        var prefix: [67]u8 = undefined;
        prefix[0..35].* = indexPrefix(cfg.name);
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        var header: [16]u8 = undefined;
        std.mem.writeInt(u64, header[0..8], cfg.name.len, .little);
        std.mem.writeInt(u64, header[8..16], cfg.coverage_generation, .little);
        hash.update(&header);
        hash.update(cfg.name);
        hash.update(cfg.config_json);
        hash.final(prefix[35..67]);
        return .{ .prefix = prefix, .fields = fields };
    }

    fn covers(self: Plan, requested: []const []const u8) bool {
        if (requested.len == 0 or requested.len > self.fields.len) return false;
        for (requested) |name| {
            for (self.fields) |field| {
                if (std.mem.eql(u8, name, field)) break;
            } else return false;
        }
        return true;
    }
};

fn encode(a: A, data: []const u8, plan: *const query.SpanProjectionPlan) ![]const u8 {
    // Empty values invalidate an earlier covering row, including when a
    // document changes shape or grows past the per-row storage budget.
    if (data.len == 0 or data[0] != '{' or data.len > 4 * 1024 * 1024) return "";
    var scratch = std.heap.ArenaAllocator.init(@import("antfly_platform").allocator.reclaimingScratch(a));
    defer scratch.deinit();
    const tmp = scratch.allocator();
    const result = query.lookupJsonWithPlan(tmp, tmp, data, plan) catch return "";
    if (result.json.len > max_row) return "";
    const row = try a.alloc(u8, 32 + result.json.len);
    std.crypto.hash.sha2.Sha256.hash(data, row[0..32], .{});
    @memcpy(row[32..], result.json);
    return row;
}

pub fn stage(alloc: A, a: A, cfg: anytype, writes: *std.ArrayListUnmanaged(store.KVPair), deletes: []const []const u8) !void {
    const base = writes.items.len;
    const plan = try Plan.init(a, cfg);
    const head = try a.dupe(u8, &plan.prefix);
    var prepared = (try query.SpanProjectionPlan.init(a, .{ .fields = plan.fields, .preserve_json_numbers = true })) orelse return error.InvalidIndexConfig;
    defer prepared.deinit();
    var size: usize = 0;
    for (0..base) |i| {
        const kv = writes.items[i];
        if (!keys.isPrimaryDocumentKey(kv.key)) continue;
        const key = try std.mem.concat(a, u8, &.{ head, kv.key });
        const value = if (size < max_batch) try encode(a, kv.value, &prepared) else "";
        size += value.len;
        try writes.append(alloc, .{ .key = key, .value = value });
    }
    for (deletes) |id| {
        if (!keys.isPrimaryDocumentKey(id)) continue;
        try writes.append(alloc, .{ .key = try std.mem.concat(a, u8, &.{ head, id }), .value = "" });
    }
}

pub fn load(a: A, txn: anytype, cfg: anytype, fields: []const []const u8, ids: []const []const u8) !?[]const []const u8 {
    if (ids.len == 0 or ids.len > 512) return null;
    const plan = try Plan.init(a, cfg);
    if (!plan.covers(fields)) return null;
    const Request = struct {
        key: []const u8,
        slot: usize,
        fn less(_: void, l: @This(), r: @This()) bool {
            return std.mem.lessThan(u8, l.key, r.key);
        }
    };
    const requests = try a.alloc(Request, 2 * ids.len);
    for (ids, 0..) |id, i| {
        const primary = try keys.documentKeyAlloc(a, id);
        if (!keys.isPrimaryDocumentKey(primary)) return null;
        const proof = try a.create(revision.Key);
        proof.* = revision.keyForPhysical(primary) orelse return null;
        requests[i + ids.len] = .{ .key = proof, .slot = i + ids.len };
        requests[i] = .{ .key = try std.mem.concat(a, u8, &.{ &plan.prefix, primary }), .slot = i };
    }
    std.mem.sort(Request, requests, {}, Request.less);
    const sorted = try a.alloc([]const u8, requests.len);
    for (requests, sorted) |r, *key| key.* = r.key;
    const rows = try a.alloc(?[]const u8, requests.len);
    @memset(rows, null);
    try txn.getManySorted(sorted, rows);
    const result = try a.alloc([]const u8, requests.len);
    for (requests, rows) |r, raw| result[r.slot] = raw orelse return null;
    for (result[0..ids.len], result[ids.len..]) |*row, proof| {
        if (row.len <= 32 or row.len > max_row + 32) return null;
        const authority = revision.decodeCombined(proof) catch return null;
        const content = authority.content orelse return null;
        if (content.kind != keys.primary_kind or content.revision != authority.revision or
            !std.mem.eql(u8, &content.digest, row.*[0..32])) return null;
        row.* = row.*[32..];
    }
    return result[0..ids.len];
}

/// Install compact rows alongside each mapping page. Publication of an
/// older source can never authorize a different primary afterimage.
pub fn backfillPage(a: A, batch: anytype, cfg: anytype, items: anytype) !bool {
    var writes: std.ArrayListUnmanaged(store.KVPair) = .empty;
    for (items) |item| if (keys.isPrimaryDocumentKey(item.key)) {
        try writes.append(a, .{ .key = item.key, .value = item.value });
    };
    const n = writes.items.len;
    if (n == 0) return false;
    try stage(a, a, cfg, &writes, &.{});
    for (writes.items[n..]) |row| try batch.put(row.key, row.value);
    return true;
}

/// Shadow builds can scan embedding artifacts instead of document rows.
/// Bound fetched primary bodies per read and release them before publication.
pub fn rebuild(alloc: A, primary: *store.DocStore, source: *store.DocStore.Txn, cfg: anytype, items: anytype) !void {
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    const a = scratch.allocator();
    const plan = try Plan.init(a, cfg);
    var prepared = (try query.SpanProjectionPlan.init(a, .{ .fields = plan.fields, .preserve_json_numbers = true })) orelse return error.InvalidIndexConfig;
    defer prepared.deinit();
    var pos: usize = 0;
    while (pos < items.len) {
        var page = std.heap.ArenaAllocator.init(alloc);
        defer page.deinit();
        const b = page.allocator();
        var rows: std.ArrayListUnmanaged(store.KVPair) = .empty;
        var bytes: usize = 0;
        while (pos < items.len and rows.items.len < 256 and bytes < max_batch) {
            const item = items[pos];
            pos += 1;
            const id = if (@hasField(@TypeOf(item), "doc_key")) item.doc_key else item.key;
            if (keys.isInternalUserKey(id)) continue;
            const physical = try keys.documentKeyAlloc(b, id);
            if (!keys.isPrimaryDocumentKey(physical)) continue;
            const data = source.getOwnedScoped(alloc, physical) catch |e| switch (e) {
                error.NotFound => continue,
                else => return e,
            };
            defer alloc.free(data);
            const value = try encode(b, data, &prepared);
            bytes += value.len;
            try rows.append(b, .{ .key = try std.mem.concat(b, u8, &.{ &plan.prefix, physical }), .value = value });
        }
        if (rows.items.len != 0) try primary.putBatch(rows.items, &.{});
    }
}

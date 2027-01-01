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

//! Durable tenant search metadata. A generation belongs to exactly one
//! schema and tenant stream. No posting or statistic confers read access.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const S = []const u8;

pub const buckets = 32;
pub const inline_limit = 128;
pub const exact_limit = 128;
pub const max_candidates = 16384;
pub const max_bytes = 16 << 20;
pub const max_record = 2 << 20;
pub const Plan = enum { scan, inverted, angular, hybrid, full_text, hbc, hbc_hybrid };

pub const State = struct {
    generation: u64,
    schema: u32,
    complete: bool = false,
    through: S = "",
    documents: u64 = 0,
    labels: u64 = 0,
    vectors: u64 = 0,
    postings: u64 = 0,
    posting_bytes: u64 = 0,
    partitioned: bool = false,
    partitioned_lists: u64 = 0,
    maintenance_bytes: u64 = 0,
    maintenance_writes: u64 = 0,
    maintenance_ns: u64 = 0,

    pub fn valid(self: State, sequence: u64) bool {
        return self.generation > 0 and self.generation <= sequence and
            self.labels <= self.documents and self.vectors <= self.documents and
            (!self.complete or self.through.len == 0) and (self.partitioned or self.partitioned_lists == 0);
    }

    pub fn plan(self: State, schema: u32, text: bool, vector: bool, indexed: bool) Plan {
        if (!self.complete or self.schema != schema or (!text and !vector)) return .scan;
        if (vector) {
            // Approximate retrieval always requires explicit consent.
            if (!indexed or self.documents <= exact_limit) return .scan;
            return if (text) .hybrid else .angular;
        }
        // Exhaustive scoring requires a label on every document. Preserve
        // its error behavior for heterogeneous collections.
        if (!indexed and (self.labels != self.documents or !self.partitioned)) return .scan;
        return .inverted;
    }

    pub fn promote(self: *State, busy: bool) void {
        if (self.documents > exact_limit or busy) self.partitioned = true;
    }
};

pub const Reverse = struct {
    generation: u64,
    label: bool,
    vector: bool,
    terms: []const S,
};

// Page keys are stable across edits. The directory commits to their
// content, so a missing, stale or partially replicated page cannot silently
// turn into a smaller answer. Empty partitions have no page reference.
pub const Page = struct {
    bucket: u8,
    count: usize,
    bytes: usize,
    digest: S,

    pub fn init(a: std.mem.Allocator, slot: u8, count: usize, data: S) !Page {
        var sum: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(data, &sum, .{});
        return .{ .bucket = slot, .count = count, .bytes = data.len, .digest = try std.fmt.allocPrint(a, "{x}", .{&sum}) };
    }

    pub fn check(self: Page, data: S) !void {
        if (data.len != self.bytes) return error.VersionConflict;
        var sum: [32]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(data, &sum, .{});
        const hex = std.fmt.bytesToHex(sum, .lower);
        if (!std.mem.eql(u8, &hex, self.digest)) return error.VersionConflict;
    }
};

pub const Directory = struct {
    generation: u64,
    entries: []const S = &.{},
    pages: ?[]const Page = null,

    pub fn validate(self: Directory) !void {
        if (self.pages) |pages| {
            if (self.entries.len != 0 or pages.len > buckets) return error.VersionConflict;
            var seen: [buckets]bool = @splat(false);
            for (pages) |p| {
                if (p.bucket >= buckets or seen[p.bucket] or p.count == 0 or p.count > max_candidates or
                    p.bytes > max_record or p.digest.len != 64) return error.VersionConflict;
                seen[p.bucket] = true;
            }
        } else if (self.entries.len > inline_limit) return error.VersionConflict;
    }
};

pub fn bucket(id: S) u8 {
    var hash: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(id, &hash, .{});
    return hash[0] % buckets;
}

test "tenant partition selection needs current coverage and explicit ANN" {
    var state: State = .{ .schema = 2, .generation = 1, .documents = 257, .labels = 257 };
    state.promote(false);
    try std.testing.expectEqual(Plan.scan, state.plan(2, true, false, true));
    state.complete = true;
    try std.testing.expectEqual(Plan.scan, state.plan(3, false, true, true));
    try std.testing.expectEqual(Plan.scan, state.plan(2, false, true, false));
    try std.testing.expectEqual(Plan.inverted, state.plan(2, true, false, false));
    try std.testing.expectEqual(Plan.hybrid, state.plan(2, true, true, true));
    try std.testing.expectEqual(Plan.angular, state.plan(2, false, true, true));
    state.documents = exact_limit;
    try std.testing.expectEqual(Plan.scan, state.plan(2, false, true, true));
    try std.testing.expect(!state.valid(1));
    state.labels = exact_limit;
    try std.testing.expect(state.valid(1));
    state.partitioned = false;
    state.promote(true);
    try std.testing.expect(state.partitioned);
}

test "tenant partition pages reject stale content and duplicate references" {
    const a = std.testing.allocator;
    const p = try Page.init(a, 0, 1, "data");
    defer a.free(p.digest);
    try p.check("data");
    try std.testing.expectError(error.VersionConflict, p.check("stale"));
    try std.testing.expectError(error.VersionConflict, p.check("edit"));
    const directory: Directory = .{ .generation = 1, .pages = &.{ p, p } };
    try std.testing.expectError(error.VersionConflict, directory.validate());
}

pub const Change = struct { id: S, insert: bool };
const Set = std.StringArrayHashMapUnmanaged(void);
const PageData = struct { entries: []const S };

fn loadDirectory(io: anytype, key: S, generation: u64) !Directory {
    const empty = Directory{ .generation = generation };
    const raw = try io.read(key) orelse return empty;
    const dir = try record_reader.parseFromSliceLeaky(Directory, io.a, raw, .{});
    if (dir.generation < generation) return empty;
    if (dir.generation != generation) return error.VersionConflict;
    try dir.validate();
    return dir;
}

fn loadPage(io: anytype, key: S, page: Page) ![]const S {
    const raw = try io.read(key) orelse return error.VersionConflict;
    try page.check(raw);
    const data = try record_reader.parseFromSliceLeaky(PageData, io.a, raw, .{});
    if (data.entries.len != page.count) return error.VersionConflict;
    for (data.entries) |id| if (bucket(id) != page.bucket) return error.VersionConflict;
    return data.entries;
}

fn change(a: std.mem.Allocator, ids: *Set, edit: Change) !void {
    if (edit.insert) {
        if ((try ids.getOrPut(a, edit.id)).found_existing) return error.VersionConflict;
        if (ids.count() > max_candidates) return error.SqlProgramLimitExceeded;
    } else if (!ids.swapRemove(edit.id)) return error.VersionConflict;
}

fn pageKey(a: std.mem.Allocator, key: S, slot: usize) !S {
    return std.fmt.allocPrint(a, "{s}/{d}", .{ key, slot });
}

// Copy-on-write within the caller's existing multi-table transaction.
// Promotion reads a single small inline list. Subsequent updates rewrite
// only the changed buckets and their directory, never the entire posting.
pub fn apply(io: anytype, key: S, state: *State, edits: []const Change) !void {
    return applyWithLimits(io, key, state, edits, if (state.partitioned) 31 else inline_limit, 0);
}

// The lower watermark keeps a list at the promotion threshold from
// oscillating. Fold only a bounded directory, before staging any writes.
pub fn applyWithLimits(io: anytype, key: S, state: *State, edits: []const Change, promote_above: usize, fold_at: usize) !void {
    var dir = try loadDirectory(io, key, state.generation);
    if (fold_at != 0) if (dir.pages) |pages| {
        var count: usize = 0;
        for (pages) |page| count += page.count;
        if (count <= fold_at and count + edits.len <= promote_above) {
            if (state.partitioned_lists == 0) return error.VersionConflict;
            var entries: std.ArrayList(S) = .empty;
            for (pages) |page| {
                const address = try pageKey(io.a, key, page.bucket);
                try entries.appendSlice(io.a, try loadPage(io, address, page));
                try io.remove(address);
            }
            state.partitioned_lists -= 1;
            dir = .{ .generation = state.generation, .entries = entries.items };
        }
    };
    var by_slot: [buckets]std.ArrayList(Change) = @splat(.empty);
    if (dir.pages == null) {
        var ids: Set = .empty;
        for (dir.entries) |id| try change(io.a, &ids, .{ .id = id, .insert = true });
        for (edits) |edit| try change(io.a, &ids, edit);
        if (ids.count() == 0) return io.remove(key);
        if (ids.count() <= @min(inline_limit, promote_above)) {
            dir.entries = ids.keys();
            return io.write(key, try std.json.Stringify.valueAlloc(io.a, dir, .{}));
        }
        state.partitioned = true;
        state.partitioned_lists += 1;
        for (ids.keys()) |id| try by_slot[bucket(id)].append(io.a, .{ .id = id, .insert = true });
        dir.entries = &.{};
    } else {
        for (edits) |edit| try by_slot[bucket(edit.id)].append(io.a, edit);
    }
    var prior: [buckets]?Page = @splat(null);
    for (dir.pages orelse &.{}) |page| prior[page.bucket] = page;
    var pages: std.ArrayList(Page) = .empty;
    for (by_slot, 0..) |changes, slot| {
        if (changes.items.len == 0) {
            if (prior[slot]) |p| try pages.append(io.a, p);
            continue;
        }
        const address = try pageKey(io.a, key, slot);
        var ids: Set = .empty;
        if (prior[slot]) |p| {
            for (try loadPage(io, address, p)) |id| try change(io.a, &ids, .{ .id = id, .insert = true });
        }
        for (changes.items) |edit| try change(io.a, &ids, edit);
        if (ids.count() == 0) {
            try io.remove(address);
            continue;
        }
        const bytes = try std.json.Stringify.valueAlloc(io.a, PageData{ .entries = ids.keys() }, .{});
        try io.write(address, bytes);
        try pages.append(io.a, try Page.init(io.a, @intCast(slot), ids.count(), bytes));
    }
    if (pages.items.len == 0) {
        if (state.partitioned_lists == 0) return error.VersionConflict;
        state.partitioned_lists -= 1;
        return io.remove(key);
    }
    dir.pages = pages.items;
    try io.write(key, try std.json.Stringify.valueAlloc(io.a, dir, .{}));
}

pub fn collect(io: anytype, key: S, generation: u64, sink: anytype) !void {
    const dir = try loadDirectory(io, key, generation);
    if (dir.pages) |pages| {
        var total: usize = 0;
        for (pages) |p| total += p.count;
        if (total > max_candidates) return error.SqlProgramLimitExceeded;
        for (pages) |p| {
            for (try loadPage(io, try pageKey(io.a, key, p.bucket), p)) |id| try sink.add(id);
        }
    } else {
        for (dir.entries) |id| try sink.add(id);
    }
}

test "tenant partition promotion touches a single bucket after splitting and detects lost pages" {
    const Store = struct {
        a: std.mem.Allocator,
        values: std.StringHashMapUnmanaged(S) = .empty,
        ids: Set = .empty,
        written: usize = 0,
        fn read(self: *@This(), key: S) !?S {
            return self.values.get(key);
        }
        fn write(self: *@This(), key: S, raw: S) !void {
            self.written += 1;
            try self.values.put(self.a, key, raw);
        }
        fn remove(self: *@This(), key: S) !void {
            self.written += 1;
            if (!self.values.remove(key)) return error.VersionConflict;
        }
        fn add(self: *@This(), id: S) !void {
            try self.ids.put(self.a, id, {});
        }
    };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    var io = Store{ .a = arena.allocator() };
    var state: State = .{ .schema = 1, .generation = 1 };
    var edits: [129]Change = undefined;
    for (&edits, 0..) |*edit, i| edit.* = .{ .id = try std.fmt.allocPrint(io.a, "t/YQ/{d}", .{i}), .insert = true };
    try apply(&io, "p", &state, edits[0..128]);
    try std.testing.expectEqual(1, io.written);
    try apply(&io, "p", &state, edits[128..]);
    try std.testing.expect(state.partitioned);
    try std.testing.expectEqual(1, state.partitioned_lists);
    try collect(&io, "p", 1, &io);
    try std.testing.expectEqual(129, io.ids.count());
    io.ids.clearRetainingCapacity();
    io.written = 0;
    edits[0].insert = false;
    try apply(&io, "p", &state, edits[0..1]);
    try std.testing.expectEqual(2, io.written);
    try collect(&io, "p", 2, &io);
    try std.testing.expectEqual(0, io.ids.count());
    try collect(&io, "p", 1, &io);
    try std.testing.expectEqual(128, io.ids.count());
    try std.testing.expect(!io.ids.contains(edits[0].id));
    const address = try pageKey(io.a, "p", bucket(edits[1].id));
    const lost = io.values.fetchRemove(address).?;
    try std.testing.expectError(error.VersionConflict, collect(&io, "p", 1, &io));
    try io.write(address, lost.value);
    for (edits[1..]) |*item| item.insert = false;
    try apply(&io, "p", &state, edits[1..]);
    try std.testing.expectEqual(0, state.partitioned_lists);
    try std.testing.expectEqual(0, io.values.count());
    edits[0].insert = true;
    try applyWithLimits(&io, "p", &state, edits[0..1], 0, 0);
    try std.testing.expectEqual(1, state.partitioned_lists);
    edits[1].insert = true;
    try applyWithLimits(&io, "p", &state, edits[1..2], inline_limit, 64);
    try std.testing.expectEqual(0, state.partitioned_lists);
    try std.testing.expectEqual(1, io.values.count());
    io.ids.clearRetainingCapacity();
    try collect(&io, "p", 1, &io);
    try std.testing.expectEqual(2, io.ids.count());
}

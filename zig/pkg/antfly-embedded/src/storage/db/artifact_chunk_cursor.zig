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

//! Snapshot-bound logical chunk scan. Merge stream heads with legacy members
//! in logical-key order, seeking past shadowed scopes instead of walking their
//! old tails. Memory is bounded by one stream identity and one row per cursor.
const std = @import("std");
const keys = @import("../internal_keys.zig");
const generations = @import("artifact_chunk_generation.zig");
const Entry = @import("../backend_erased.zig").Entry;
const Budget = @import("artifact_scan_budget.zig").Budget;
const ScanPosition = @import("artifact_chunk_scan_position.zig").Position;

/// Match the stored members of a single chunk prefix without copying
/// their keys. Ordinary chunkers produce dense IDs. Only out-of-position
/// IDs need an index when a provider returns sparse or reordered chunks.
pub const DesiredMembers = struct {
    const Chunk = @import("../../chunking/chunk.zig").Chunk;
    chunks: []const Chunk,
    extra: std.AutoHashMapUnmanaged(u32, void) = .empty,

    pub fn init(a: std.mem.Allocator, chunks: []const Chunk) !@This() {
        var result = @This(){ .chunks = chunks };
        errdefer result.deinit(a);
        for (chunks, 0..) |chunk, i| {
            if (chunk.chunk_id != i) try result.extra.put(a, chunk.chunk_id, {});
        }
        return result;
    }

    pub fn deinit(self: *@This(), a: std.mem.Allocator) void {
        self.extra.deinit(a);
    }

    /// Null leaves rows belonging to other producers untouched. Unit and
    /// media members of an older recipe can remain under the same prefix.
    pub fn contains(self: *const @This(), key: []const u8, prefix_len: usize) ?bool {
        const suffix = key[prefix_len..];
        if (suffix.len == 5 and suffix[0] == keys.chunk_record_kind) {
            const id = std.mem.readInt(u32, suffix[1..5], .big);
            return (id < self.chunks.len and self.chunks[id].chunk_id == id) or self.extra.contains(id);
        }
        return if (keys.isChunkArtifactRecordKey(key)) false else null;
    }
};

/// Non-owning facade for runtime algorithms whose store is type-erased. The
/// caller pins and closes the read; logical chunk iteration owns only cursors.
pub const BorrowedRead = struct {
    read: *@import("../backend_erased.zig").ReadTxn,
    pub const CursorAdapter = @import("../backend_erased.zig").Cursor;
    pub fn get(self: *@This(), key: []const u8) ![]const u8 {
        return self.read.get(key);
    }
    pub fn openPhysicalCursorAdapter(self: *@This()) !CursorAdapter {
        return self.read.openCursor();
    }
};

pub fn Cursor(comptime Txn: type) type {
    return CursorImpl(Txn, false);
}

/// Inventory and retirement need member keys only. Head values still
/// select the generation and its count, including authoritative absence.
pub fn KeyCursor(comptime Txn: type) type {
    return CursorImpl(Txn, true);
}

fn CursorImpl(comptime Txn: type, comptime keys_only: bool) type {
    return struct {
        const Self = @This();
        const Generation = generations.View(Txn);
        alloc: std.mem.Allocator,
        txn: *Txn,
        legacy_prefix: []const u8 = "",
        head_prefix: []const u8 = "",
        head_kind_offset: usize = 0,
        single_stream: bool = false,
        legacy_cursor: ?Txn.CursorAdapter = null,
        head_cursor: ?Txn.CursorAdapter = null,
        legacy: ?Entry = null,
        advance_legacy: bool = false,
        view: ?Generation = null,
        members: ?Generation.Cursor = null,
        logical_key: []u8 = &.{},
        last_from_head: ?bool = null,

        pub fn open(alloc: std.mem.Allocator, txn: *Txn, document: []const u8) !Self {
            return openScoped(alloc, txn, document, null, null);
        }

        /// Index consumers seek directly into their producer's streams rather
        /// than decoding unrelated output sets and filtering their members.
        pub fn openNamed(alloc: std.mem.Allocator, txn: *Txn, document: []const u8, producer: []const u8) !Self {
            return openScoped(alloc, txn, document, producer, null);
        }

        /// A null unit selects only the producer's document-level chunks.
        pub fn openStream(alloc: std.mem.Allocator, txn: *Txn, document: []const u8, producer: []const u8, unit: ?[]const u8) !Self {
            return openScoped(alloc, txn, document, producer, .{ .unit = unit });
        }

        const Stream = struct { unit: ?[]const u8 };
        fn openScoped(alloc: std.mem.Allocator, txn: *Txn, document: []const u8, producer: ?[]const u8, stream: ?Stream) !Self {
            var self: Self = .{ .alloc = alloc, .txn = txn, .single_stream = stream != null };
            errdefer self.close();
            var suffix: std.ArrayList(u8) = .empty;
            defer suffix.deinit(alloc);
            if (stream) |scope| if (scope.unit) |unit| {
                try suffix.append(alloc, keys.document_unit_record_kind);
                try keys.appendEncodedComponent(&suffix, alloc, unit);
            };
            self.legacy_prefix = if (producer) |name|
                try keys.artifactNamedPrefixAlloc(alloc, document, "chunk", name)
            else
                try keys.artifactTypePrefixAlloc(alloc, document, "chunk");
            if (suffix.items.len != 0) {
                const scoped = try std.mem.concat(alloc, u8, &.{ self.legacy_prefix, suffix.items });
                alloc.free(self.legacy_prefix);
                self.legacy_prefix = scoped;
            }
            var prefix: std.ArrayListUnmanaged(u8) = .empty;
            defer prefix.deinit(alloc);
            try keys.appendDocumentPrefix(&prefix, alloc, document);
            self.head_kind_offset = prefix.items.len;
            try prefix.append(alloc, keys.producer_generation_head_kind);
            if (producer) |name| try keys.appendEncodedComponent(&prefix, alloc, name);
            try prefix.appendSlice(alloc, suffix.items);
            self.head_prefix = try prefix.toOwnedSlice(alloc);
            self.legacy_cursor = try txn.openPhysicalCursorAdapter();
            if (keys_only) self.legacy_cursor.?.setKeysOnly();
            self.head_cursor = try txn.openPhysicalCursorAdapter();
            const lower = if (self.single_stream) try std.mem.concat(alloc, u8, &.{ self.legacy_prefix, &.{keys.chunk_record_kind} }) else self.legacy_prefix;
            defer if (self.single_stream) alloc.free(lower);
            self.legacy = self.inLegacyRange(try self.legacy_cursor.?.seekAtOrAfter(lower));
            try self.loadHead(try self.head_cursor.?.seekAtOrAfter(self.head_prefix));
            return self;
        }

        pub fn close(self: *Self) void {
            self.clearHead();
            if (self.legacy_cursor) |*cursor| cursor.close();
            if (self.head_cursor) |*cursor| cursor.close();
            self.alloc.free(self.legacy_prefix);
            self.alloc.free(self.head_prefix);
            self.* = undefined;
        }

        fn clearHead(self: *Self) void {
            if (self.members) |*cursor| cursor.close();
            self.members = null;
            if (self.view) |*view| view.deinit();
            self.view = null;
            self.alloc.free(self.logical_key);
            self.logical_key = &.{};
        }

        fn inLegacyRange(self: *const Self, entry: ?Entry) ?Entry {
            const row = entry orelse return null;
            if (!std.mem.startsWith(u8, row.key, self.legacy_prefix)) return null;
            if (self.single_stream and (row.key.len <= self.legacy_prefix.len or row.key[self.legacy_prefix.len] != keys.chunk_record_kind)) return null;
            return row;
        }

        fn loadHead(self: *Self, entry: ?Entry) !void {
            self.clearHead();
            const row = entry orelse return;
            if (!std.mem.startsWith(u8, row.key, self.head_prefix) or (self.single_stream and row.key.len != self.head_prefix.len)) return;
            const scope = try self.alloc.dupe(u8, row.key);
            defer self.alloc.free(scope);
            scope[self.head_kind_offset] = keys.producer_stream_manifest_kind;
            var plan = try generations.Plan.init(self.alloc, scope, try generations.Spec.decode(row.value));
            errdefer plan.deinit();
            // Preserve escaped components without per-member decode/re-encode.
            const suffix = row.key[self.head_prefix.len..];
            const logical = try self.alloc.alloc(u8, self.legacy_prefix.len + suffix.len + 5);
            @memcpy(logical[0..self.legacy_prefix.len], self.legacy_prefix);
            @memcpy(logical[self.legacy_prefix.len..][0..suffix.len], suffix);
            logical[logical.len - 5] = keys.chunk_record_kind;
            @memset(logical[logical.len - 4 ..], 0);
            self.logical_key = logical;
            self.view = .{ .txn = self.txn, .plan = plan };
        }

        /// Resume exclusively after a canonical logical member. Seeks directly
        /// to its stream and ordinal; never walks the preceding generation or
        /// a shadowed legacy tail. A caller crossing snapshots must separately
        /// fence the producer/work revision: a key is not a completion proof.
        pub fn seekAfter(self: *Self, after: []const u8) !void {
            if (!keys.isChunkArtifactRecordKey(after) or !std.mem.startsWith(u8, after, self.legacy_prefix)) return error.InvalidBatchRequest;
            // `after` may be the key borrowed from this cursor's last next().
            const lower = try self.alloc.dupe(u8, after);
            defer self.alloc.free(lower);
            const head = (try @import("artifact_chunk_manifest.zig").keyForMemberAlloc(self.alloc, lower)).?;
            defer self.alloc.free(head);
            head[self.head_kind_offset] = keys.producer_generation_head_kind;
            const ordinal = std.mem.readInt(u32, lower[lower.len - 4 ..][0..4], .big);
            var lower_len = lower.len;
            if (ordinal == std.math.maxInt(u32)) {
                lower_len -= 4;
                lower[lower_len - 1] += 1;
            } else std.mem.writeInt(u32, lower[lower.len - 4 ..][0..4], ordinal + 1, .big);
            self.advance_legacy = false;
            self.legacy = self.inLegacyRange(try self.legacy_cursor.?.seekAtOrAfter(lower[0..lower_len]));
            const entry = try self.head_cursor.?.seekAtOrAfter(head);
            const same_scope = if (entry) |row| std.mem.eql(u8, row.key, head) else false;
            try self.loadHead(entry);
            if (same_scope) {
                try self.skipLegacyScope();
                try self.openMembers(ordinal +| 1);
            }
        }

        fn openMembers(self: *Self, ordinal: u32) !void {
            self.members = try self.view.?.openCursor(self.alloc, ordinal);
            if (keys_only) {
                if (self.members.?.physical) |*cursor| cursor.setKeysOnly();
            }
        }

        fn skipLegacyScope(self: *Self) !void {
            const scope_prefix = self.logical_key[0 .. self.logical_key.len - 4];
            if (self.legacy) |old| if (std.mem.startsWith(u8, old.key, scope_prefix)) {
                scope_prefix[scope_prefix.len - 1] += 1;
                defer scope_prefix[scope_prefix.len - 1] -= 1;
                self.legacy = self.inLegacyRange(try self.legacy_cursor.?.seekAtOrAfter(scope_prefix));
            };
        }

        pub fn checkpointAlloc(self: *const Self, alloc: std.mem.Allocator) ![]u8 {
            return self.checkpointPosition().encodeAlloc(alloc);
        }

        fn checkpointPosition(self: *const Self) ScanPosition {
            return (ScanPosition{
                .head = if (self.view) |view| view.plan.head_key else "",
                .legacy = if (self.legacy) |row| row.key else "",
                .ordinal = if (self.members) |cursor| cursor.ordinal else 0,
                .members_open = self.members != null,
                .advance_legacy = self.advance_legacy,
            });
        }

        /// The merge may prefetch a logical member while returning an older
        /// output. Retain the position BEFORE that member, not after it.
        pub fn checkpointBeforeReturnedAlloc(self: *const Self, alloc: std.mem.Allocator) ![]u8 {
            var position = self.checkpointPosition();
            if (self.last_from_head orelse return error.InvalidBatchRequest) position.ordinal -= 1 else position.advance_legacy = false;
            return position.encodeAlloc(alloc);
        }

        /// Only use with an unchanged owner/input witness across snapshots.
        /// Exact physical identities reject cross-producer or vanished rows.
        pub fn resumeFrom(self: *Self, raw: []const u8) !void {
            const position = try ScanPosition.decode(raw);
            if ((position.head.len != 0 and !std.mem.startsWith(u8, position.head, self.head_prefix)) or
                (position.legacy.len != 0 and !std.mem.startsWith(u8, position.legacy, self.legacy_prefix))) return error.InvalidBatchRequest;
            const head = if (position.head.len != 0) try self.head_cursor.?.seekAtOrAfter(position.head) else null;
            if (position.head.len != 0 and (head == null or !std.mem.eql(u8, head.?.key, position.head))) return error.EnrichmentSourceChanged;
            try self.loadHead(head);
            if (position.members_open) {
                if (position.ordinal > self.view.?.plan.spec.output.count) return error.ArtifactCatalogCorrupt;
                try self.openMembers(position.ordinal);
            }
            self.legacy = if (position.legacy.len != 0) self.inLegacyRange(try self.legacy_cursor.?.seekAtOrAfter(position.legacy)) else null;
            if (position.legacy.len != 0 and (self.legacy == null or !std.mem.eql(u8, self.legacy.?.key, position.legacy))) return error.EnrichmentSourceChanged;
            self.advance_legacy = position.advance_legacy;
        }

        pub const Step = union(enum) { row: Entry, yielded, end };

        /// Key and value are borrowed until the next cursor operation. A head
        /// owns every ordinal in its scope, even when it declares zero members.
        pub fn next(self: *Self) !?Entry {
            var budget: Budget = .{ .max_visits = std.math.maxInt(usize), .max_bytes = std.math.maxInt(usize) };
            return switch (try self.poll(&budget)) {
                .row => |row| row,
                .end => null,
                .yielded => unreachable,
            };
        }

        pub fn nextControlled(self: *Self, control: @import("../../search/execution_control.zig").ExecutionControl) !?Entry {
            while (true) {
                try control.check();
                var budget: Budget = .{ .deadline_ns = control.deadline_ns };
                switch (try self.poll(&budget)) {
                    .row => |row| {
                        try control.check();
                        return row;
                    },
                    .yielded => continue,
                    .end => {
                        try control.check();
                        return null;
                    },
                }
            }
        }

        pub fn poll(self: *Self, budget: *Budget) !Step {
            self.last_from_head = null;
            while (true) {
                if (self.view == null and self.legacy == null) return .end;
                if (budget.exhausted()) return .yielded;
                if (self.members) |*cursor| {
                    if (try cursor.next()) |row| {
                        std.mem.writeInt(u32, self.logical_key[self.logical_key.len - 4 ..][0..4], row.ordinal, .big);
                        budget.visit(self.logical_key.len +| row.value.len);
                        self.last_from_head = true;
                        return .{ .row = .{ .key = self.logical_key, .value = row.value } };
                    }
                    budget.visit(self.view.?.plan.head_key.len);
                    try self.loadHead(try self.head_cursor.?.next());
                    continue;
                }
                if (self.advance_legacy) {
                    self.legacy = self.inLegacyRange(try self.legacy_cursor.?.next());
                    self.advance_legacy = false;
                }
                if (self.view != null and (self.legacy == null or std.mem.order(u8, self.logical_key, self.legacy.?.key) != .gt)) {
                    // The leaf-kind successor preserves neighboring units.
                    try self.skipLegacyScope();
                    try self.openMembers(0);
                    budget.visit(self.view.?.plan.head_key.len);
                    continue;
                }
                const row = self.legacy orelse return .end;
                self.advance_legacy = true;
                budget.visit(row.key.len +| row.value.len);
                if (keys.isChunkArtifactRecordKey(row.key)) {
                    self.last_from_head = false;
                    return .{ .row = row };
                }
            }
        }
    };
}

test "producer readiness local receipt migration reads generation heads and skips chunk payloads" {
    const a = std.testing.allocator;
    const chunks = @import("artifact_chunk_manifest.zig");
    const scope = try chunks.scopedKeyAlloc(a, "doc", "chunks", "page");
    defer a.free(scope);
    var builder = chunks.Builder.init();
    try builder.append(0, "replacement");
    const spec = try generations.Spec.init(.{ .namespace = @splat(1), .epoch = 1, .catalog_digest = @splat(2) }, scope, @splat(3), builder.finish(), 1);
    var plan = try generations.Plan.init(a, scope, spec);
    defer plan.deinit();
    const logical = try keys.documentUnitChunkArtifactKeyAlloc(a, "doc", "chunks", "page", 0);
    defer a.free(logical);
    const encoded = spec.encode();
    const Txn = struct {
        head: Entry,
        legacy: []const u8,
        opened: usize = 0,
        const Owner = @This();

        pub const CursorAdapter = struct {
            owner: *Owner,
            kind: enum { legacy, head, member },
            keys_only: bool = false,
            pub fn setKeysOnly(self: *@This()) void {
                self.keys_only = true;
            }
            pub fn close(_: *@This()) void {}
            pub fn seekAtOrAfter(self: *@This(), key: []const u8) !?Entry {
                if (self.kind == .head) return if (self.keys_only) error.MissingHead else self.owner.head;
                if (!self.keys_only) return error.UnexpectedPayload;
                if (self.kind == .member) return .{ .key = key, .value = "" };
                return if (std.mem.order(u8, self.owner.legacy, key) == .lt) null else .{ .key = self.owner.legacy, .value = "" };
            }
            pub fn next(_: *@This()) !?Entry {
                return null;
            }
        };
        pub fn openPhysicalCursorAdapter(self: *Owner) !CursorAdapter {
            self.opened += 1;
            return .{ .owner = self, .kind = switch (self.opened) {
                1 => .legacy,
                2 => .head,
                3 => .member,
                else => return error.UnexpectedCursor,
            } };
        }
    };
    var txn = Txn{ .head = .{ .key = plan.head_key, .value = &encoded }, .legacy = logical };
    var cursor = try KeyCursor(Txn).openNamed(a, &txn, "doc", "chunks");
    defer cursor.close();
    try std.testing.expectEqualSlices(u8, logical, (try cursor.next()).?.key);
    try std.testing.expect(try cursor.next() == null);
    try std.testing.expectEqual(@as(usize, 3), txn.opened);
}

test "ordered artifact inventory empty generation skips legacy scope with one seek and no member walk" {
    const alloc = std.testing.allocator;
    const chunks = @import("artifact_chunk_manifest.zig");
    const scope = try chunks.scopedKeyAlloc(alloc, "doc", "chunks", null);
    defer alloc.free(scope);
    const spec = try generations.Spec.init(.{ .namespace = @splat(1), .epoch = 1, .catalog_digest = @splat(2) }, scope, @splat(3), chunks.Builder.init().finish(), 1);
    var plan = try generations.Plan.init(alloc, scope, spec);
    defer plan.deinit();
    const legacy = try keys.chunkArtifactKeyAlloc(alloc, "doc", "chunks", 0);
    defer alloc.free(legacy);
    const encoded = spec.encode();
    const Txn = struct {
        legacy: Entry,
        head: Entry,
        opened: usize = 0,
        legacy_seeks: usize = 0,
        head_nexts: usize = 0,
        pub const CursorAdapter = struct {
            txn: *Owner,
            is_head: bool,
            pub fn close(_: *@This()) void {}
            pub fn seekAtOrAfter(self: *@This(), key: []const u8) !?Entry {
                if (self.is_head) return self.txn.head;
                self.txn.legacy_seeks += 1;
                return if (std.mem.order(u8, self.txn.legacy.key, key) == .lt) null else self.txn.legacy;
            }
            pub fn next(self: *@This()) !?Entry {
                if (!self.is_head) return error.LegacyTailWalk;
                self.txn.head_nexts += 1;
                return null;
            }
        };
        const Owner = @This();
        pub fn openPhysicalCursorAdapter(self: *@This()) !CursorAdapter {
            self.opened += 1;
            if (self.opened > 2) return error.UnexpectedMemberCursor;
            return .{ .txn = self, .is_head = self.opened == 2 };
        }
    };
    var txn: Txn = .{ .legacy = .{ .key = legacy, .value = "obsolete" }, .head = .{ .key = plan.head_key, .value = &encoded } };
    var cursor = try Cursor(Txn).open(alloc, &txn, "doc");
    defer cursor.close();
    try std.testing.expect((try cursor.next()) == null);
    try std.testing.expectEqual(@as(usize, 2), txn.legacy_seeks);
    try std.testing.expectEqual(@as(usize, 1), txn.head_nexts);
}

test "optional numeric range controlled chunk cursor yields across skipped records" {
    const alloc = std.testing.allocator;
    const Txn = struct {
        skipped: usize = 0,
        checks: usize = 0,
        prefix: []const u8,
        const Owner = @This();

        fn canceled(raw: *const anyopaque) bool {
            const self: *Owner = @ptrCast(@alignCast(@constCast(raw)));
            self.checks += 1;
            return self.checks >= 2;
        }

        pub const CursorAdapter = struct {
            txn: *Owner,
            pub fn close(_: *@This()) void {}
            pub fn next(self: *@This()) !?Entry {
                self.txn.skipped += 1;
                if (self.txn.skipped == 512) return null;
                return .{ .key = self.txn.prefix, .value = "" };
            }
            pub fn seekAtOrAfter(_: *@This(), _: []const u8) !?Entry {
                return null;
            }
        };
        pub fn openPhysicalCursorAdapter(self: *Owner) !CursorAdapter {
            return .{ .txn = self };
        }
    };
    const prefix = try keys.artifactNamedPrefixAlloc(alloc, "doc", "chunk", "chunks");
    var txn: Txn = .{ .prefix = prefix };
    var cursor: Cursor(Txn) = .{
        .alloc = alloc,
        .txn = &txn,
        .legacy_prefix = prefix,
        .legacy_cursor = .{ .txn = &txn },
        .legacy = .{ .key = prefix, .value = "" },
    };
    defer cursor.close();
    try std.testing.expectError(error.Canceled, cursor.nextControlled(.{
        .cancellation = .{ .ptr = &txn, .is_cancelled_fn = Txn.canceled },
    }));
    try std.testing.expect(txn.skipped > 0 and txn.skipped < 512);
}

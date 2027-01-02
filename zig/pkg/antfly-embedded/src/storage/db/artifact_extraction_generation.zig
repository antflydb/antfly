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

//! Immutable named outputs over the shared staged-generation lifecycle.
//! Name and ordinal indexes commit with payload progress. Enumeration and GC
//! read metadata only; point lookup reads one index entry and one payload.
//! Producer authorization and semantic output validation belong to the ordered
//! caller. This module alone is not permission to publish an extraction head.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const generations = @import("artifact_chunk_generation.zig");
const scopes = @import("artifact_generation_scope.zig");
const manifest = @import("artifact_chunk_manifest.zig");
const publication = @import("artifact_publication.zig");
const keys = @import("../internal_keys.zig");
const Digest = publication.Digest;

pub const Entry = struct {
    name: []const u8,
    value: []const u8,
    // Check a retained entry as part of its normal encoding pass.
    expected_digest: ?Digest = null,
};
const max_name_bytes = 1024 * 1024;

/// Typed directory names cannot alias roots, navigation blocks, or unit IDs
/// containing separators. The immutable scope already owns doc/producer IDs.
pub fn unitNameAlloc(alloc: std.mem.Allocator, unit: []const u8) ![]u8 {
    if (unit.len == 0 or unit.len >= max_name_bytes) return error.InvalidBatchRequest;
    const name = try alloc.alloc(u8, unit.len + 1);
    name[0] = 1;
    @memcpy(name[1..], unit);
    return name;
}

pub fn headKeyAlloc(alloc: std.mem.Allocator, document: []const u8, producer: []const u8) ![]u8 {
    const head = try scopes.extractionKeyAlloc(alloc, document, producer);
    head[keys.findComponentTerminator(head, 1).? + 2] = keys.extraction_generation_head_kind;
    return head;
}

/// Resolve a root or unit through the selected generation, including
/// authoritative absence. Only a missing head permits physical-row fallback.
/// Returned bytes borrow the pinned transaction; the input owns its head guard.
pub fn captureInput(alloc: std.mem.Allocator, txn: anytype, logical: []const u8) !generations.Input {
    // Only assets participate in named extraction generations. Resolution,
    // summary, vector and control records retain their physical read contract;
    // the shared reader below also selects chunk generations where applicable.
    // Sending these families through the public ArtifactRef decoder rejects
    // valid internal records (notably a resolver's own output precondition).
    if (!keys.isAssetArtifactKey(logical) and !keys.isDocumentUnitArtifactRecordKey(logical))
        return generations.captureInput(alloc, txn, logical);
    const ids = @import("artifact_ids.zig");
    var ref = (try ids.decodeArtifactRefAlloc(alloc, logical)) orelse return generations.captureInput(alloc, txn, logical);
    defer ref.deinit(alloc);
    if (ref.kind != .asset or ref.chunk_id != null) return generations.captureInput(alloc, txn, logical);
    var input: generations.Input = .{ .alloc = alloc, .require_absence_proof = true };
    errdefer input.deinit();
    input.head_key = try headKeyAlloc(alloc, ref.document_id, ref.name);
    input.head_value = txn.get(input.head_key.?) catch |err| if (err == error.NotFound) null else return err;
    if (input.head_value) |raw| {
        const scope = try scopes.extractionKeyAlloc(alloc, ref.document_id, ref.name);
        defer alloc.free(scope);
        var view = try View(@TypeOf(txn.*)).fromHead(alloc, txn, scope, raw);
        defer view.deinit();
        if (ref.unit_id) |unit| {
            const name = try unitNameAlloc(alloc, unit);
            defer alloc.free(name);
            input.value = try view.get(alloc, name);
        } else input.value = try view.get(alloc, "root");
    } else input.value = txn.get(logical) catch |err| if (err == error.NotFound) null else return err;
    return input;
}

/// Unit payloads are borrowed from the caller's transaction. Once a
/// generation is selected, absence there supersedes any older physical row.
pub fn readUnit(alloc: std.mem.Allocator, txn: anytype, key: []const u8) !?[]const u8 {
    var input = try captureInput(alloc, txn, key);
    defer input.deinit();
    return input.value;
}

/// Resolve the selected directory once per document. The root and directory
/// belong to the snapshot, while page bytes, keys and decoded data live only
/// until the next call to nextPage. The caller retains the transaction.
pub const UnitReader = struct {
    const Txn = @import("../docstore.zig").DocStore.Txn;
    const Scope = @import("../backend_erased.zig").ReadScope;

    txn: *Txn,
    selected: ?View(Txn),
    scope: ?Scope = null,
    scratch: std.heap.ArenaAllocator,

    /// Read physical metadata or use a caller-authenticated staged plan.
    /// Select a producer before reading logical units by name.
    pub fn init(alloc: std.mem.Allocator, txn: *Txn) UnitReader {
        return .{
            .txn = txn,
            .selected = null,
            .scratch = std.heap.ArenaAllocator.init(@import("antfly_platform").allocator.reclaimingScratch(alloc)),
        };
    }

    pub fn open(alloc: std.mem.Allocator, txn: *Txn, doc: []const u8, producer: []const u8) !UnitReader {
        var reader = init(alloc, txn);
        errdefer reader.deinit();
        try reader.select(doc, producer);
        return reader;
    }

    /// Switch consecutive producer groups without reopening the snapshot
    /// or its page scratch. The previous page cannot outlive this call.
    pub fn select(self: *UnitReader, doc: []const u8, producer: []const u8) !void {
        const a = self.scratch.child_allocator;
        const directory = try scopes.extractionKeyAlloc(a, doc, producer);
        defer a.free(directory);
        // Only the owned plan escapes. Keep head and progress reads out
        // of the parent transaction's arena on long multi-producer scans.
        const page = try self.nextPage();
        const next = try View(Scope).open(a, page.scope, directory);
        if (self.selected) |*view| view.deinit();
        self.selected = if (next) |view| .{ .txn = self.txn, .plan = view.plan } else null;
    }

    /// Readers of the public inventory must use its units. Before
    /// protocol 30, a full physical seed could replace that inventory
    /// without retiring the old immutable directory. Check the root
    /// descriptor once per producer, never the prior page bodies. Only
    /// callers enumerating authenticated inventory keys may use .seed.
    pub fn bindPublished(self: *UnitReader, doc: []const u8, producer: []const u8) !enum { current, retired, seed } {
        const selected = if (self.selected) |*view| view else return .current;
        const page = try self.nextPage();
        const a = page.alloc;
        const key = try keys.artifactNamedPrefixAlloc(a, doc, "asset", producer);
        const raw = page.scope.get(key) catch |err| if (err == error.NotFound) return .retired else return err;
        if (selected.plan.core.spec.output.count == 0) return .current;
        const directory = View(Scope){ .txn = page.scope, .plan = selected.plan };
        const descriptor = try directory.findDescriptor(a, "root") orelse return error.ArtifactCatalogCorrupt;
        const digest = try entryDigest(.{ .name = "root", .value = raw });
        if (std.mem.eql(u8, &digest, &descriptor.digest)) return .current;

        const completion = @import("enrichment/document_extraction_completion.zig");
        const header = completion.parseHeader(a, raw) catch |err| switch (err) {
            error.InvalidDocumentExtractionManifest => return .current,
            else => return err,
        };
        defer header.deinit();
        const h = &header.value;
        if (h.generation == 0 or h.reprocess_sequence != 0 or h.mergeState() != .complete or
            h.source_fingerprint.len == 0 or !std.mem.eql(u8, h._parent_doc_key, doc) or
            !std.mem.eql(u8, h._artifact_name, producer)) return .current;
        const records = @import("artifact_seed_chunks.zig");
        if (!records.protectsExtractionHeader(h, null)) {
            const marker = try records.extractionKeyAlloc(a, doc, producer);
            const binding = page.scope.get(marker) catch |err| if (err == error.NotFound) return .current else return err;
            if (!records.protectsExtractionHeader(h, binding)) return .current;
        }
        selected.deinit();
        self.selected = null;
        return .seed;
    }

    /// Navigation metadata remains physical. Release its bytes before
    /// the next metadata lookup or payload, including on pinned graphs.
    pub fn metadata(self: *UnitReader, key: []const u8) !?[]const u8 {
        const page = try self.nextPage();
        return page.scope.get(key) catch |err| if (err == error.NotFound) return null else return err;
    }

    pub fn deinit(self: *UnitReader) void {
        if (self.scope) |*scope| scope.close();
        self.scratch.deinit();
        if (self.selected) |*view| view.deinit();
    }

    pub fn root(self: *const UnitReader, physical: []const u8) !?[]const u8 {
        if (self.selected) |*view| return view.get(self.scratch.child_allocator, "root");
        return self.txn.get(physical) catch |err| if (err == error.NotFound) return null else return err;
    }

    pub const Page = struct {
        alloc: std.mem.Allocator,
        scope: *Scope,
        plan: ?*const Plan,

        pub fn get(self: Page, physical: []const u8, id: []const u8) !?[]const u8 {
            if (self.plan) |plan| {
                const view: View(Scope) = .{ .txn = self.scope, .plan = plan.* };
                return view.get(self.alloc, try unitNameAlloc(self.alloc, id));
            }
            return self.scope.get(physical) catch |err| if (err == error.NotFound) return null else return err;
        }
    };

    pub fn nextPage(self: *UnitReader) !Page {
        if (self.scope) |*scope| {
            scope.reset() catch |err| {
                if (err != error.ReadScopeResetUnsupported) return err;
                const next = try self.txn.openReadScope(self.scratch.child_allocator);
                scope.close();
                scope.* = next;
            };
            if (!self.scratch.reset(.{ .retain_with_limit = 256 * 1024 })) _ = self.scratch.reset(.free_all);
        } else self.scope = try self.txn.openReadScope(self.scratch.child_allocator);
        return .{
            .alloc = self.scratch.allocator(),
            .scope = &self.scope.?,
            .plan = if (self.selected) |*view| &view.plan else null,
        };
    }
};

pub fn containsUnit(batch: []const []const u8) bool {
    // Skip encoded primary and relational keys without decoding the document.
    for (batch) |key| if (key.len != 0 and key[key.len - 1] == 0 and keys.isDocumentUnitArtifactRecordKey(key)) return true;
    return false;
}

/// Ordinary point and batch reads follow the public inventory in one
/// pinned snapshot. Producer and privacy witnesses must keep using
/// captureInput: the previous private head cannot certify a newer seed.
pub fn readPublished(alloc: std.mem.Allocator, txn: *UnitReader.Txn, key: []const u8) !?[]const u8 {
    if (try keys.parseAssetArtifactKeyAlloc(alloc, key)) |ref| {
        defer alloc.free(ref.doc_key);
        defer alloc.free(ref.artifact_name);
        var reader = try UnitReader.open(alloc, txn, ref.doc_key, ref.artifact_name);
        defer reader.deinit();
        if (try reader.bindPublished(ref.doc_key, ref.artifact_name) == .retired) return null;
        return reader.root(key);
    }
    return readPublishedMember(alloc, txn, key);
}

pub fn readPublishedMember(alloc: std.mem.Allocator, txn: *UnitReader.Txn, key: []const u8) !?[]const u8 {
    if (keys.isDocumentUnitArtifactRecordKey(key)) {
        var units: PublishedUnits = .{};
        defer units.deinit();
        try units.select(alloc, txn, key, true);
        return units.get(key, null);
    }
    return generations.readMember(alloc, txn, key);
}

/// Select once per consecutive producer, including authoritative
/// absence. The key buffer and snapshot must outlive the selection.
/// Only a legacy replacement needs a physical membership index.
pub const PublishedUnits = struct {
    prefix: []const u8 = "",
    reader: ?UnitReader = null,
    physical: ?PhysicalMembership = null,

    pub fn deinit(self: *@This()) void {
        if (self.reader) |*reader| reader.deinit();
        if (self.physical) |*physical| physical.arena.deinit();
        self.* = .{};
    }

    pub fn matches(self: *const @This(), key: []const u8) bool {
        return self.prefix.len != 0 and std.mem.startsWith(u8, key, self.prefix);
    }

    pub fn select(self: *@This(), alloc: std.mem.Allocator, txn: *UnitReader.Txn, key: []const u8, consume: bool) !void {
        self.deinit();
        errdefer self.deinit();
        const a = @import("antfly_platform").allocator.reclaimingScratch(alloc);
        var ref = (try @import("artifact_ids.zig").decodeArtifactRefAlloc(a, key)) orelse return error.InvalidInternalUserKey;
        defer ref.deinit(a);
        self.prefix = key[0..keys.documentUnitIdOffset(ref.document_id, "asset", ref.name)];
        if (consume) try self.bind(a, txn, ref.document_id, ref.name);
    }

    fn bind(self: *@This(), a: std.mem.Allocator, txn: *UnitReader.Txn, doc: []const u8, producer: []const u8) !void {
        self.reader = try UnitReader.open(a, txn, doc, producer);
        const reader = &self.reader.?;
        switch (try reader.bindPublished(doc, producer)) {
            .current => {},
            .retired => {
                reader.deinit();
                self.reader = null;
            },
            .seed => {
                self.physical = try PhysicalMembership.open(a, try reader.nextPage(), self.prefix);
                if (self.physical.?.names == null) return error.InvalidDocumentExtractionState;
            },
        }
    }

    pub fn authoritative(self: *const @This()) bool {
        return self.reader == null or self.reader.?.selected != null or self.physical != null;
    }

    pub fn unlisted(self: *const @This(), key: []const u8) bool {
        return self.reader == null or (self.physical != null and self.physical.?.retired(key));
    }

    pub fn retiredOnMiss(self: *@This(), page: UnitReader.Page, key: []const u8) !bool {
        const reader = if (self.reader) |*r| r else return true;
        if (reader.selected != null) return true;
        if (self.physical == null) self.physical = try PhysicalMembership.open(reader.scratch.child_allocator, page, self.prefix);
        return self.physical.?.retired(key);
    }

    /// Presence checks share a key-only cursor. A complete directory
    /// authenticates the name and ordinal. Check its backing key as well,
    /// without pulling either a stale physical body or the selected page.
    pub fn present(self: *@This(), key: []const u8, cursor: *UnitReader.Txn.CursorAdapter) !bool {
        if (self.unlisted(key)) return false;
        const reader = &self.reader.?;
        const physical = if (reader.selected) |*selected| blk: {
            const page = try reader.nextPage();
            const directory = View(UnitReader.Scope){ .txn = page.scope, .plan = selected.plan };
            const found = try directory.findUnit(page.alloc, key[self.prefix.len..]) orelse return false;
            break :blk try numberedKey(page.alloc, selected.plan.core.row_prefix, found.ordinal);
        } else key;
        if (try cursor.seekAtOrAfter(physical)) |row| {
            if (std.mem.eql(u8, row.key, physical)) return true;
        }
        if (reader.selected != null) return error.ArtifactCatalogCorrupt;
        if (self.physical != null) return error.InvalidDocumentExtractionState;
        return false;
    }

    /// Batch values, unlike a page cursor, must survive producer changes.
    /// Borrow them from the transaction, with only temporary name storage.
    pub fn get(self: *@This(), key: []const u8, preloaded: ?struct { value: ?[]const u8 }) !?[]const u8 {
        if (self.unlisted(key)) return null;
        const reader = &self.reader.?;
        if (reader.selected) |*view| {
            const a = reader.scratch.child_allocator;
            const found = try view.findUnit(a, key[self.prefix.len..]) orelse return null;
            return try view.readEntry(a, found);
        }
        const raw = if (preloaded) |loaded| loaded.value else reader.txn.get(key) catch |err| if (err == error.NotFound) null else return err;
        if (raw == null and self.physical != null) return error.InvalidDocumentExtractionState;
        return raw;
    }
};

/// Member cursors sort by logical key, not extraction ordinal. Both key
/// spaces encode the ID identically after their one-byte unit tag. Seek
/// directly into the selected name index, or the physical unit prefix
/// for a legacy inventory. A sealed posting list only needs point seeks.
/// No unit bodies or preceding pages are retained during enumeration.
pub fn memberKeysPage(
    alloc: std.mem.Allocator,
    txn: *UnitReader.Txn,
    doc: []const u8,
    producer: []const u8,
    root: []const u8,
    after: ?[]const u8,
    limit: usize,
    candidates: ?[]const []const u8,
    control: @import("../../search/execution_control.zig").ExecutionControl,
) ![][]u8 {
    if (limit == 0) return &.{};
    try control.check();
    const a = @import("antfly_platform").allocator.reclaimingScratch(alloc);
    const logical = try std.mem.concat(a, u8, &.{ root, &.{keys.document_unit_record_kind} });
    defer a.free(logical);
    var units: PublishedUnits = .{ .prefix = logical };
    defer units.deinit();
    try units.bind(a, txn, doc, producer);
    const reader = if (units.reader) |*active| active else return &.{};
    const names = if (reader.selected) |*view| try std.mem.concat(a, u8, &.{ view.plan.names, "\x01" }) else null;
    defer if (names) |prefix| a.free(prefix);
    const prefix = names orelse logical;
    const lower = if (after) |key| if (std.mem.startsWith(u8, key, logical)) key[logical.len..] else null else null;
    var cursor = try txn.openPhysicalKeyCursorAdapter();
    defer cursor.close();
    var result: std.ArrayList([]u8) = .empty;
    errdefer {
        for (result.items) |key| alloc.free(key);
        result.deinit(alloc);
    }
    var seek: std.ArrayList(u8) = .empty;
    defer seek.deinit(a);
    try seek.appendSlice(a, prefix);
    if (candidates) |matches| {
        // The caller has already advanced past the exclusive cursor.
        for (matches) |key| {
            if (!std.mem.startsWith(u8, key, logical)) break;
            try control.check();
            if (units.unlisted(key)) continue;
            seek.shrinkRetainingCapacity(prefix.len);
            try seek.appendSlice(a, key[logical.len..]);
            const row = (try cursor.seekAtOrAfter(seek.items)) orelse break;
            if (!std.mem.eql(u8, row.key, seek.items)) continue;
            try result.ensureUnusedCapacity(alloc, 1);
            result.appendAssumeCapacity(try alloc.dupe(u8, key));
            if (result.items.len == limit) break;
        }
    } else {
        if (lower) |suffix| try seek.appendSlice(a, suffix);
        var row = try cursor.seekAtOrAfter(seek.items);
        while (row) |entry| : (row = try cursor.next()) {
            if (!std.mem.startsWith(u8, entry.key, prefix)) break;
            try control.check();
            const suffix = entry.key[prefix.len..];
            if (lower) |exclusive| if (std.mem.eql(u8, suffix, exclusive)) continue;
            if (names == null) {
                // Derived vectors can extend a physical unit key.
                if (!keys.isDocumentUnitArtifactRecordKey(entry.key) or units.unlisted(entry.key)) continue;
            } else if (suffix.len <= 2 or (keys.findComponentTerminator(suffix, 0) orelse return error.ArtifactCatalogCorrupt) != suffix.len - 2)
                return error.ArtifactCatalogCorrupt;
            try result.ensureUnusedCapacity(alloc, 1);
            result.appendAssumeCapacity(try std.mem.concat(alloc, u8, &.{ logical, suffix }));
            if (result.items.len == limit) break;
        }
    }
    return result.toOwnedSlice(alloc);
}

/// An earlier journal window may see a newer physical seed before it
/// reaches the replacement's deletes. On a miss or when a prior head
/// still hides physical rows, authenticate that directory once in the
/// same snapshot and retain just its member names.
/// A missing member payload or an incomplete publication must still wait.
const PhysicalMembership = struct {
    const Names = std.StringHashMapUnmanaged(void);
    arena: std.heap.ArenaAllocator,
    names: ?Names,

    fn open(alloc: std.mem.Allocator, page: UnitReader.Page, prefix: []const u8) !@This() {
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const names = load(arena.allocator(), page, prefix) catch |err| switch (err) {
            error.NotFound, error.InvalidDocumentExtractionState, error.InvalidDocumentExtractionManifest => null,
            else => return err,
        };
        return .{ .arena = arena, .names = names };
    }

    fn retired(self: *const @This(), key: []const u8) bool {
        return !(self.names orelse return false).contains(key);
    }

    fn load(owned: std.mem.Allocator, page: UnitReader.Page, prefix: []const u8) !?Names {
        const doc_identity = @import("doc_identity.zig");
        const completion = @import("enrichment/document_extraction_completion.zig");
        const navigation = @import("../hierarchy_navigation.zig");
        const a = page.alloc;
        const root_key = prefix[0 .. prefix.len - 1];
        const ref = (try @import("artifact_ids.zig").decodeArtifactRefAlloc(a, root_key)) orelse return error.InvalidInternalUserKey;
        const doc = ref.document_id;
        if (try doc_identity.lookupOrdinalTxn(a, page.scope, doc)) |ordinal| {
            if (try doc_identity.lookupStateTxn(page.scope, ordinal)) |state| if (!state.isLive()) return Names.empty;
        }
        const header = try completion.parseHeader(a, try page.scope.get(root_key));
        defer header.deinit();
        const h = &header.value;
        if (h.generation == 0 or h.mergeState() != .complete or !std.mem.eql(u8, h._parent_doc_key, doc) or
            !std.mem.eql(u8, h._artifact_name, ref.name) or h.source_fingerprint.len == 0) return null;
        const raw = try page.scope.get(try keys.assetStateKeyAlloc(a, doc, ref.name));
        const state = record_reader.parseFromSliceLeaky(struct {
            fingerprint: []const u8,
            unit_descriptors: []const @import("execution_resources.zig").DocumentExtractionUnitDescriptor,
        }, a, raw, .{ .ignore_unknown_fields = true }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return null,
        };
        const count = std.math.cast(u32, h.unit_count) orelse return null;
        if (count != state.unit_descriptors.len or !std.mem.eql(u8, h.source_fingerprint, state.fingerprint)) return null;
        const summary = try page.scope.get(try keys.documentUnitNavigationSummaryKeyAlloc(a, doc, ref.name));
        const digest = try navigation.artifactDigestAlloc(a, state.unit_descriptors);
        if (!try navigation.summaryMatches(a, summary, h.generation, digest, navigation.blockCount(count), count)) return null;

        var names: Names = .empty;
        try names.ensureTotalCapacity(owned, count);
        for (state.unit_descriptors) |unit| {
            try @import("execution_resources.zig").DocumentExtractionPreviousState.checkUnitKey(prefix, unit.key, unit.key);
            names.putAssumeCapacity(try owned.dupe(u8, unit.key), {});
        }
        if (names.count() != count) return null;
        return names;
    }
};

/// A resumable position, not proof that a producer or consumer completed.
pub const Position = struct {
    generation: Digest,
    next_ordinal: u32,
    pub fn encode(self: Position) [72]u8 {
        var raw: [72]u8 = undefined;
        @memcpy(raw[0..4], "AEP1");
        @memcpy(raw[4..36], &self.generation);
        std.mem.writeInt(u32, raw[36..40], self.next_ordinal, .little);
        std.crypto.hash.sha2.Sha256.hash(raw[0..40], raw[40..72], .{});
        return raw;
    }
    pub fn decode(raw: []const u8) !Position {
        if (raw.len != 72 or !std.mem.eql(u8, raw[0..4], "AEP1")) return error.ArtifactCatalogCorrupt;
        var digest: Digest = undefined;
        std.crypto.hash.sha2.Sha256.hash(raw[0..40], &digest, .{});
        if (!std.mem.eql(u8, &digest, raw[40..72])) return error.ArtifactCatalogCorrupt;
        return .{ .generation = raw[4..36].*, .next_ordinal = std.mem.readInt(u32, raw[36..40], .little) };
    }
};

/// The logical name participates in the output digest, not just its lookup
/// index. Reordering or renaming identical values changes the generation.
fn entryHeader(entry: Entry) ![16]u8 {
    if (entry.name.len == 0 or entry.name.len > max_name_bytes or entry.value.len > publication.max_payload_bytes or entry.name.len +| entry.value.len +| 48 > publication.max_payload_bytes) return error.InvalidBatchRequest;
    var raw: [16]u8 = undefined;
    @memcpy(raw[0..4], "AER1");
    std.mem.writeInt(u32, raw[4..8], @intCast(entry.name.len), .little);
    std.mem.writeInt(u64, raw[8..16], entry.value.len, .little);
    return raw;
}

/// Verify bytes against a staged ordinal without copying the whole body.
pub fn entryDigest(entry: Entry) !Digest {
    var hash = std.crypto.hash.sha2.Sha256.init(.{});
    hash.update(&try entryHeader(entry));
    hash.update(entry.name);
    hash.update(entry.value);
    return hash.finalResult();
}

pub fn encodeEntry(alloc: std.mem.Allocator, entry: Entry) ![]u8 {
    const header = try entryHeader(entry);
    const raw = try alloc.alloc(u8, 48 + entry.name.len + entry.value.len);
    errdefer alloc.free(raw);
    @memcpy(raw[0..16], &header);
    @memcpy(raw[16 .. 16 + entry.name.len], entry.name);
    @memcpy(raw[16 + entry.name.len .. raw.len - 32], entry.value);
    std.crypto.hash.sha2.Sha256.hash(raw[0 .. raw.len - 32], raw[raw.len - 32 ..][0..32], .{});
    if (entry.expected_digest) |digest| if (!std.mem.eql(u8, &digest, raw[raw.len - 32 ..])) return error.EnrichmentSourceChanged;
    return raw;
}

/// A full seed is already replicated. Transfer only the identity of
/// each retained unit when building an immutable directory from it.
/// This binary prefix cannot be a JSON unit. Only ordered protocol 30
/// may emit or resolve it. The digest covers both the unit ID and body.
pub const RetainedUnit = struct {
    const prefix = "\x00UR1";
    const physical_prefix = "\x00UP1";
    pub const Bytes = [40]u8;

    pub fn encode(encoded_entry: []const u8, physical: bool) Bytes {
        var ref: Bytes = undefined;
        @memcpy(ref[0..4], if (physical) physical_prefix else prefix);
        std.mem.writeInt(u32, ref[4..8], @intCast(encoded_entry.len), .little);
        @memcpy(ref[8..], encoded_entry[encoded_entry.len - 32 ..]);
        return ref;
    }

    pub fn fromPhysical(raw: []const u8) bool {
        return raw.len == @sizeOf(Bytes) and std.mem.startsWith(u8, raw, physical_prefix);
    }

    pub fn size(raw: []const u8) ?u32 {
        if (raw.len != @sizeOf(Bytes) or !(std.mem.startsWith(u8, raw, prefix) or fromPhysical(raw))) return null;
        return std.mem.readInt(u32, raw[4..8], .little);
    }

    pub fn resolve(raw: []const u8, name: []const u8, value: []const u8) !Entry {
        const len = size(raw) orelse return error.InvalidBatchRequest;
        if (len != 48 +| name.len +| value.len) return error.EnrichmentSourceChanged;
        return .{ .name = name, .value = value, .expected_digest = raw[8..40].* };
    }
};

pub fn decodeEntry(raw: []const u8) !Entry {
    if (raw.len < 48 or raw.len > publication.max_payload_bytes or !std.mem.eql(u8, raw[0..4], "AER1")) return error.ArtifactCatalogCorrupt;
    const name_bytes: usize = std.mem.readInt(u32, raw[4..8], .little);
    const value_bytes = std.mem.readInt(u64, raw[8..16], .little);
    if (name_bytes == 0 or name_bytes > max_name_bytes or name_bytes > raw.len - 48 or value_bytes != raw.len - 48 - name_bytes) return error.ArtifactCatalogCorrupt;
    var checksum: Digest = undefined;
    std.crypto.hash.sha2.Sha256.hash(raw[0 .. raw.len - 32], &checksum, .{});
    if (!std.mem.eql(u8, &checksum, raw[raw.len - 32 ..])) return error.ArtifactCatalogCorrupt;
    return .{ .name = raw[16 .. 16 + name_bytes], .value = raw[16 + name_bytes .. raw.len - 32] };
}

pub const Descriptor = struct {
    ordinal: u32,
    name: []const u8,
    digest: Digest,
    fn checksum(id: Digest, raw: []const u8) Digest {
        var hash = std.crypto.hash.sha2.Sha256.init(.{});
        hash.update("antfly:extraction-directory:v1:");
        hash.update(&id);
        hash.update(raw);
        var result: Digest = undefined;
        hash.final(&result);
        return result;
    }
    fn encode(self: Descriptor, alloc: std.mem.Allocator, id: Digest) ![]u8 {
        const raw = try alloc.alloc(u8, 76 + self.name.len);
        @memcpy(raw[0..4], "AED1");
        std.mem.writeInt(u32, raw[4..8], self.ordinal, .little);
        std.mem.writeInt(u32, raw[8..12], @intCast(self.name.len), .little);
        @memcpy(raw[12..44], &self.digest);
        @memcpy(raw[44 .. raw.len - 32], self.name);
        @memcpy(raw[raw.len - 32 ..], &checksum(id, raw[0 .. raw.len - 32]));
        return raw;
    }
    fn decode(raw: []const u8, id: Digest) !Descriptor {
        if (raw.len <= 76 or raw.len > 76 + max_name_bytes or !std.mem.eql(u8, raw[0..4], "AED1") or
            std.mem.readInt(u32, raw[8..12], .little) != raw.len - 76 or
            !std.mem.eql(u8, raw[raw.len - 32 ..], &checksum(id, raw[0 .. raw.len - 32]))) return error.ArtifactCatalogCorrupt;
        return .{ .ordinal = std.mem.readInt(u32, raw[4..8], .little), .name = raw[44 .. raw.len - 32], .digest = raw[12..44].* };
    }
};

pub const Plan = struct {
    core: generations.Plan,
    names: []const u8,
    ordinals: []const u8,
    progress: []const u8,

    pub fn init(alloc: std.mem.Allocator, scope: []const u8, spec: generations.Spec) !Plan {
        if (scopes.family(scope) != .extraction) return error.InvalidBatchRequest;
        var core = try generations.Plan.init(alloc, scope, spec);
        errdefer core.deinit();
        const owned = core.arena.allocator();
        const kind = keys.findComponentTerminator(scope, 1).? + 2;
        const names = try owned.dupe(u8, core.row_prefix);
        names[kind] = keys.extraction_generation_name_kind;
        const ordinals = try owned.dupe(u8, core.row_prefix);
        ordinals[kind] = keys.extraction_generation_ordinal_kind;
        const progress = try owned.dupe(u8, core.state_key);
        progress[kind] = keys.extraction_generation_directory_kind;
        return .{ .core = core, .names = names, .ordinals = ordinals, .progress = progress };
    }
    pub fn deinit(self: *Plan) void {
        self.core.deinit();
        self.* = undefined;
    }
    fn directoryProgress(self: *const Plan, txn: anytype) !manifest.Manifest {
        const raw = txn.get(self.progress) catch |err| if (err == error.NotFound) return error.ArtifactCatalogCorrupt else return err;
        return manifest.Manifest.decode(raw);
    }
    pub fn begin(self: *const Plan, txn: anytype) !bool {
        const changed = try self.core.begin(txn);
        if (changed) try txn.put(self.progress, &manifest.Builder.init().finish().encode()) else {
            if (!std.meta.eql(try self.directoryProgress(txn), (try self.core.load(txn)).progress)) return error.ArtifactCatalogCorrupt;
        }
        return changed;
    }
    /// Selection mirrors the root manifest at its public key. Authenticate
    /// that exact value against the private generation before preparing replay.
    /// The committing transaction must still fence state and directory progress.
    pub fn requireStagedRoot(self: *const Plan, alloc: std.mem.Allocator, txn: anytype, expected: []const u8) !void {
        const root = try self.stagedRoot(alloc, txn);
        if (!std.mem.eql(u8, root, expected)) return error.InvalidBatchRequest;
    }

    /// Borrow the authenticated root only while the staging snapshot is open.
    pub fn stagedRoot(self: *const Plan, alloc: std.mem.Allocator, txn: anytype) ![]const u8 {
        const state = self.core.load(txn) catch |err| if (err == error.NotFound) return error.ArtifactPublicationPending else return err;
        if (state.retiring) return error.EnrichmentSourceChanged;
        if (!std.meta.eql(state.progress, self.core.spec.output)) return error.ArtifactPublicationPending;
        if (!std.meta.eql(try self.directoryProgress(txn), state.progress)) return error.ArtifactCatalogCorrupt;
        const view: View(@TypeOf(txn.*)) = .{ .txn = txn, .plan = self.* };
        return (try view.get(alloc, "root")) orelse error.ArtifactCatalogCorrupt;
    }

    /// Verify both lookup directions without reading the unit payload. The
    /// entry digest covers the canonical unit name and its complete value.
    pub fn unitDescriptorAt(self: *const Plan, alloc: std.mem.Allocator, txn: anytype, ordinal: u32) !Descriptor {
        if (ordinal == 0 or ordinal >= self.core.spec.output.count) return error.InvalidBatchRequest;
        const reverse = try self.ordinalKey(alloc, ordinal);
        defer alloc.free(reverse);
        const raw = txn.get(reverse) catch |err| if (err == error.NotFound) return error.ArtifactCatalogCorrupt else return err;
        const descriptor = try Descriptor.decode(raw, self.core.spec.id());
        if (descriptor.ordinal != ordinal or descriptor.name.len < 2 or descriptor.name[0] != 1) return error.ArtifactCatalogCorrupt;
        const forward = try self.nameKey(alloc, descriptor.name);
        defer alloc.free(forward);
        const by_name = txn.get(forward) catch |err| if (err == error.NotFound) return error.ArtifactCatalogCorrupt else return err;
        if (!std.mem.eql(u8, raw, by_name)) return error.ArtifactCatalogCorrupt;
        return descriptor;
    }

    pub fn unitAt(self: *const Plan, alloc: std.mem.Allocator, txn: anytype, ordinal: u32) !struct { name: []const u8, value: []const u8, digest: Digest } {
        const descriptor = try self.unitDescriptorAt(alloc, txn, ordinal);
        const view: View(@TypeOf(txn.*)) = .{ .txn = txn, .plan = self.* };
        const value = try view.readEntry(alloc, descriptor);
        return .{ .name = descriptor.name[1..], .value = value, .digest = descriptor.digest };
    }

    pub fn publish(self: *const Plan, txn: anytype, expected_head: ?Digest, guard: anytype) !bool {
        if (!std.meta.eql(try self.directoryProgress(txn), self.core.spec.output)) return error.ArtifactPublicationPending;
        return self.core.publish(txn, expected_head, guard);
    }
    fn nameKey(self: *const Plan, alloc: std.mem.Allocator, name: []const u8) ![]u8 {
        if (name.len == 0 or name.len > max_name_bytes) return error.InvalidBatchRequest;
        var result: std.ArrayList(u8) = .empty;
        errdefer result.deinit(alloc);
        try result.appendSlice(alloc, self.names);
        try keys.appendEncodedComponent(&result, alloc, name);
        return result.toOwnedSlice(alloc);
    }
    fn ordinalKey(self: *const Plan, alloc: std.mem.Allocator, ordinal: u32) ![]u8 {
        return numberedKey(alloc, self.ordinals, ordinal);
    }
};

fn numberedKey(alloc: std.mem.Allocator, prefix: []const u8, ordinal: u32) ![]u8 {
    const key = try alloc.alloc(u8, prefix.len + 4);
    @memcpy(key[0..prefix.len], prefix);
    std.mem.writeInt(u32, key[prefix.len..][0..4], ordinal, .big);
    return key;
}

const IndexEntry = struct { name_key: []const u8, ordinal_key: []const u8, value: []const u8 };
pub const PreparedAppend = struct {
    core: generations.PreparedAppend,
    arena: std.heap.ArenaAllocator,
    entries: []const IndexEntry,

    pub fn init(alloc: std.mem.Allocator, plan: *const Plan, previous: generations.State, entries: []const Entry) !PreparedAppend {
        if (entries.len == 0 or entries.len > 128 or entries.len > plan.core.spec.output.count -| previous.progress.count) return error.InvalidBatchRequest;
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const a = arena.allocator();
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        const temporary = scratch.allocator();
        const payloads = try temporary.alloc([]const u8, entries.len);
        const indexes = try a.alloc(IndexEntry, entries.len);
        var seen: std.StringHashMapUnmanaged(void) = .empty;
        var bytes: usize = 0;
        for (entries, payloads, indexes, 0..) |entry, *payload, *index, offset| {
            if ((try seen.getOrPut(temporary, entry.name)).found_existing) return error.InvalidBatchRequest;
            payload.* = try encodeEntry(temporary, entry);
            const ordinal = previous.progress.count + @as(u32, @intCast(offset));
            const descriptor: Descriptor = .{ .ordinal = ordinal, .name = entry.name, .digest = payload.*[payload.len - 32 ..][0..32].* };
            index.* = .{ .name_key = try plan.nameKey(a, entry.name), .ordinal_key = try plan.ordinalKey(a, ordinal), .value = try descriptor.encode(a, plan.core.spec.id()) };
            bytes +|= payload.len +| plan.core.row_prefix.len +| 4;
            bytes +|= index.name_key.len +| index.ordinal_key.len +| (index.value.len *| 2);
            if (bytes > (if (entries.len == 1) publication.max_payload_bytes else @as(usize, 64 * 1024))) return error.InvalidBatchRequest;
        }
        return .{ .core = try generations.PreparedAppend.init(alloc, &plan.core, previous, payloads), .arena = arena, .entries = indexes };
    }
    pub fn deinit(self: *PreparedAppend) void {
        self.core.deinit();
        self.arena.deinit();
        self.* = undefined;
    }
    pub fn stage(self: *const PreparedAppend, plan: *const Plan, txn: anytype) !bool {
        // An old continuation can arrive before its first page or after
        // retirement. Match chunk staging's stale-generation rejection.
        const current = plan.core.load(txn) catch |err| if (err == error.NotFound) return error.EnrichmentSourceChanged else return err;
        if (!std.meta.eql(try plan.directoryProgress(txn), current.progress)) return error.ArtifactCatalogCorrupt;
        const fresh = std.meta.eql(current, self.core.previous);
        for (self.entries) |entry| {
            for ([_][]const u8{ entry.name_key, entry.ordinal_key }) |key| {
                const raw = txn.get(key) catch |err| if (err == error.NotFound) null else return err;
                if (fresh) {
                    if (raw != null) return error.InvalidBatchRequest;
                } else if (raw == null or !std.mem.eql(u8, raw.?, entry.value)) return error.EnrichmentSourceChanged;
            }
        }
        const changed = try self.core.stage(&plan.core, txn);
        if (!changed) return false;
        for (self.entries) |entry| {
            try txn.put(entry.name_key, entry.value);
            try txn.put(entry.ordinal_key, entry.value);
        }
        try txn.put(plan.progress, &self.core.next.progress.encode());
        return true;
    }
};

pub threadlocal var test_unit_payload_reads: ?*usize = null;

pub fn View(comptime Txn: type) type {
    return struct {
        txn: *Txn,
        plan: Plan,
        pub fn open(alloc: std.mem.Allocator, txn: *Txn, scope: []const u8) !?@This() {
            if (scopes.family(scope) != .extraction) return error.InvalidBatchRequest;
            const head = try alloc.dupe(u8, scope);
            defer alloc.free(head);
            head[keys.findComponentTerminator(head, 1).? + 2] = keys.extraction_generation_head_kind;
            const raw = txn.get(head) catch |err| if (err == error.NotFound) return null else return err;
            return try fromHead(alloc, txn, scope, raw);
        }
        fn fromHead(alloc: std.mem.Allocator, txn: *Txn, scope: []const u8, raw: []const u8) !@This() {
            var plan = try Plan.init(alloc, scope, try generations.Spec.decode(raw));
            errdefer plan.deinit();
            const state = try plan.core.load(txn);
            if (state.retiring or !std.meta.eql(state.progress, plan.core.spec.output) or !std.meta.eql(try plan.directoryProgress(txn), state.progress)) return error.ArtifactCatalogCorrupt;
            return .{ .txn = txn, .plan = plan };
        }
        pub fn deinit(self: *@This()) void {
            self.plan.deinit();
            self.* = undefined;
        }
        fn findDescriptor(self: *const @This(), alloc: std.mem.Allocator, name: []const u8) !?Descriptor {
            const index = try self.plan.nameKey(alloc, name);
            defer alloc.free(index);
            const raw = self.txn.get(index) catch |err| if (err == error.NotFound) return null else return err;
            const found = try Descriptor.decode(raw, self.plan.core.spec.id());
            if (!std.mem.eql(u8, found.name, name) or found.ordinal >= self.plan.core.spec.output.count) return error.ArtifactCatalogCorrupt;
            return found;
        }
        /// The already-encoded logical suffix includes its terminator.
        /// Append it verbatim after the unit tag, including escaped NULs.
        fn findUnit(self: *const @This(), alloc: std.mem.Allocator, suffix: []const u8) !?Descriptor {
            const index = try std.mem.concat(alloc, u8, &.{ self.plan.names, "\x01", suffix });
            defer alloc.free(index);
            const raw = self.txn.get(index) catch |err| if (err == error.NotFound) return null else return err;
            const found = try Descriptor.decode(raw, self.plan.core.spec.id());
            if (found.ordinal >= self.plan.core.spec.output.count or found.name.len < 2 or
                found.name[0] != 1 or !keys.componentEquals(suffix, 0, found.name[1..])) return error.ArtifactCatalogCorrupt;
            return found;
        }
        /// A seed written by a pre-30 replica could supersede the
        /// public root without retiring its old generation pointer.
        /// Distinguish that case from a broken immutable directory.
        pub fn matchesRoot(self: *const @This(), alloc: std.mem.Allocator, expected: []const u8) !bool {
            const root = (try self.get(alloc, "root")) orelse return error.ArtifactCatalogCorrupt;
            return std.mem.eql(u8, root, expected);
        }
        /// Membership discovery never materializes a unit body. Accepted
        /// publication of the complete directory is a separate requirement.
        pub fn contains(self: *const @This(), alloc: std.mem.Allocator, name: []const u8) !bool {
            return try self.findDescriptor(alloc, name) != null;
        }
        pub fn get(self: *const @This(), alloc: std.mem.Allocator, name: []const u8) !?[]const u8 {
            const found = (try self.findDescriptor(alloc, name)) orelse return null;
            return try self.readEntry(alloc, found);
        }
        fn readEntry(self: *const @This(), alloc: std.mem.Allocator, found: Descriptor) ![]const u8 {
            const name = found.name;
            if (@import("builtin").is_test and name[0] == 1) {
                if (test_unit_payload_reads) |reads| reads.* += 1;
            }
            const key = try numberedKey(alloc, self.plan.core.row_prefix, found.ordinal);
            defer alloc.free(key);
            const payload = self.txn.get(key) catch |err| if (err == error.NotFound) return error.ArtifactCatalogCorrupt else return err;
            const entry = try decodeEntry(payload);
            if (!std.mem.eql(u8, entry.name, name) or !std.mem.eql(u8, &found.digest, payload[payload.len - 32 ..])) return error.ArtifactCatalogCorrupt;
            return entry.value;
        }
        pub const Cursor = struct {
            alloc: std.mem.Allocator,
            physical: ?Txn.CursorAdapter,
            prefix: []const u8,
            start: []const u8,
            id: Digest,
            ordinal: u32,
            count: u32,
            started: bool = false,
            pub fn position(self: *const Cursor) Position {
                return .{ .generation = self.id, .next_ordinal = self.ordinal };
            }
            pub fn deinit(self: *Cursor) void {
                if (self.physical) |*value| value.close();
                self.alloc.free(self.start);
                self.* = undefined;
            }
            /// Borrowed metadata only, valid until the next cursor operation.
            pub fn next(self: *Cursor) !?Descriptor {
                if (self.ordinal >= self.count) return null;
                const row = (if (self.started) try self.physical.?.next() else try self.physical.?.seekAtOrAfter(self.start)) orelse return error.ArtifactCatalogCorrupt;
                self.started = true;
                if (row.key.len != self.prefix.len + 4 or !std.mem.startsWith(u8, row.key, self.prefix) or std.mem.readInt(u32, row.key[self.prefix.len..][0..4], .big) != self.ordinal) return error.ArtifactCatalogCorrupt;
                const descriptor = try Descriptor.decode(row.value, self.id);
                if (descriptor.ordinal != self.ordinal) return error.ArtifactCatalogCorrupt;
                self.ordinal += 1;
                return descriptor;
            }
        };
        pub fn openCursor(self: *const @This(), alloc: std.mem.Allocator, start: u32) !Cursor {
            const at_end = start >= self.plan.core.spec.output.count;
            const key = if (at_end) "" else try self.plan.ordinalKey(alloc, start);
            errdefer alloc.free(key);
            return .{ .alloc = alloc, .physical = if (at_end) null else try self.txn.openPhysicalCursorAdapter(), .prefix = self.plan.ordinals, .start = key, .id = self.plan.core.spec.id(), .ordinal = start, .count = self.plan.core.spec.output.count };
        }
        pub fn resumeCursor(self: *const @This(), alloc: std.mem.Allocator, after: ?Position) !Cursor {
            if (after) |position| {
                if (!std.mem.eql(u8, &position.generation, &self.plan.core.spec.id())) return error.EnrichmentSourceChanged;
                if (position.next_ordinal > self.plan.core.spec.output.count) return error.InvalidBatchRequest;
            }
            return self.openCursor(alloc, if (after) |position| position.next_ordinal else 0);
        }
    };
}

/// Reconstruct the logical unit inventory from one pinned read. Once a head
/// selects a generation, its directory is authoritative even when it contains
/// no units; obsolete physical rows must not be resurrected by recovery.
/// Only keys are retained, so generation payloads are never loaded here.
pub fn unitKeysAlloc(alloc: std.mem.Allocator, txn: anytype, document: []const u8, producer: []const u8) ![]const []const u8 {
    const scope = try scopes.extractionKeyAlloc(alloc, document, producer);
    defer alloc.free(scope);
    var result: std.ArrayList([]const u8) = .empty;
    errdefer {
        for (result.items) |key| alloc.free(key);
        result.deinit(alloc);
    }
    if (try View(@TypeOf(txn.*)).open(alloc, txn, scope)) |selected| {
        var view = selected;
        defer view.deinit();
        var cursor = try view.openCursor(alloc, 0);
        defer cursor.deinit();
        while (try cursor.next()) |descriptor| {
            if (descriptor.name[0] != 1) continue;
            if (descriptor.name.len == 1) return error.ArtifactCatalogCorrupt;
            const key = try keys.documentUnitArtifactKeyAlloc(alloc, document, producer, descriptor.name[1..]);
            result.append(alloc, key) catch |err| {
                alloc.free(key);
                return err;
            };
        }
    } else return physicalUnitKeysAlloc(alloc, txn, document, producer);
    return result.toOwnedSlice(alloc);
}

pub fn physicalUnitKeysAlloc(alloc: std.mem.Allocator, txn: anytype, document: []const u8, producer: []const u8) ![]const []const u8 {
    var result: std.ArrayList([]const u8) = .empty;
    errdefer {
        for (result.items) |key| alloc.free(key);
        result.deinit(alloc);
    }
    const prefix = try keys.artifactNamedPrefixAlloc(alloc, document, "asset", producer);
    defer alloc.free(prefix);
    var cursor = try txn.openPhysicalCursorAdapter();
    defer cursor.close();
    cursor.setKeysOnly();
    var row = try cursor.seekAtOrAfter(prefix);
    while (row) |entry| : (row = try cursor.next()) {
        if (!std.mem.startsWith(u8, entry.key, prefix)) break;
        if (!keys.isDocumentUnitArtifactRecordKey(entry.key)) continue;
        const key = try alloc.dupe(u8, entry.key);
        result.append(alloc, key) catch |err| {
            alloc.free(key);
            return err;
        };
    }
    return result.toOwnedSlice(alloc);
}

/// The document cleanup scan already passes each selected head before
/// its ordinal directory. Follow just those prefixes, ignoring staged and
/// retired generations. No additional snapshots, seeks or body reads.
pub const DeletedUnits = struct {
    const Directory = struct {
        producer: []const u8,
        id: Digest,
        count: u32,
        next: u32 = 0,
    };
    directories: std.StringHashMapUnmanaged(Directory) = .empty,
    arena: std.heap.ArenaAllocator,

    pub fn init(a: std.mem.Allocator) DeletedUnits {
        return .{ .arena = .init(a) };
    }

    pub fn deinit(self: *DeletedUnits) void {
        self.arena.deinit();
    }

    pub fn observe(self: *DeletedUnits, alloc: std.mem.Allocator, doc: []const u8, kind: usize, key: []const u8, value: []const u8) !?[]u8 {
        if (key.len <= kind) return null;
        if (key[kind] == keys.extraction_generation_head_kind and scopes.isHead(key)) {
            const a = self.arena.allocator();
            const spec = try generations.Spec.decode(value);
            const producer = try keys.decodeBodyAlloc(a, key[kind + 1 .. key.len - 2]);
            const scope = try scopes.extractionKeyAlloc(a, doc, producer);
            var plan = try Plan.init(a, scope, spec);
            defer plan.deinit();
            try self.directories.put(a, try a.dupe(u8, plan.ordinals), .{ .producer = producer, .id = spec.id(), .count = spec.output.count });
            return null;
        }
        if (key[kind] != keys.extraction_generation_ordinal_kind or key.len < 4) return null;
        const directory = self.directories.getPtr(key[0 .. key.len - 4]) orelse return null;
        const entry = try Descriptor.decode(value, directory.id);
        if (entry.ordinal != directory.next or entry.ordinal >= directory.count or entry.ordinal != std.mem.readInt(u32, key[key.len - 4 ..][0..4], .big)) return error.ArtifactCatalogCorrupt;
        directory.next += 1;
        if (entry.ordinal == 0) return null;
        if (entry.name.len < 2 or entry.name[0] != 1) return error.ArtifactCatalogCorrupt;
        return try keys.documentUnitArtifactKeyAlloc(alloc, doc, directory.producer, entry.name[1..]);
    }

    pub fn finish(self: *DeletedUnits) !void {
        var iter = self.directories.valueIterator();
        while (iter.next()) |dir| if (dir.next != dir.count) return error.ArtifactCatalogCorrupt;
    }
};

pub const PreparedRetirement = struct {
    core: generations.PreparedRetirement,
    arena: std.heap.ArenaAllocator,
    entries: []const IndexEntry,

    /// Directory names locate all three physical records without loading
    /// payloads. Both metadata and key bytes count toward the page budget.
    pub fn init(alloc: std.mem.Allocator, txn: anytype, plan: *const Plan, authority: publication.Authority, previous: generations.State, max_rows: u32) !PreparedRetirement {
        if (max_rows == 0 or max_rows > 128 or !previous.retiring or !std.meta.eql(previous.spec, plan.core.spec) or previous.retired_through > previous.progress.count) return error.InvalidBatchRequest;
        var arena = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const a = arena.allocator();
        var entries: std.ArrayList(IndexEntry) = .empty;
        var bytes: usize = 0;
        var ordinal = previous.retired_through;
        while (ordinal < previous.progress.count and entries.items.len < max_rows) : (ordinal += 1) {
            const reverse = try plan.ordinalKey(a, ordinal);
            const raw = txn.get(reverse) catch |err| if (err == error.NotFound) return error.ArtifactCatalogCorrupt else return err;
            const descriptor = try Descriptor.decode(raw, plan.core.spec.id());
            if (descriptor.ordinal != ordinal) return error.ArtifactCatalogCorrupt;
            const forward = try plan.nameKey(a, descriptor.name);
            const size = reverse.len +| forward.len +| raw.len +| plan.core.row_prefix.len +| 4;
            if (size > publication.max_payload_bytes) return error.ArtifactCatalogCorrupt;
            if (entries.items.len != 0 and size > 64 * 1024 -| bytes) break;
            try entries.append(a, .{ .name_key = forward, .ordinal_key = reverse, .value = try a.dupe(u8, raw) });
            bytes += size;
        }
        var core = try generations.PreparedRetirement.init(alloc, &plan.core, authority, previous, @intCast(@max(1, entries.items.len)));
        errdefer core.deinit();
        // The shared layer may impose a stricter physical-key budget.
        return .{ .core = core, .arena = arena, .entries = entries.items[0..core.keys.len] };
    }
    pub fn deinit(self: *PreparedRetirement) void {
        self.core.deinit();
        self.arena.deinit();
        self.* = undefined;
    }
    pub fn stage(self: *const PreparedRetirement, plan: *const Plan, txn: anytype) !bool {
        // A repeated/advanced GC page must not require already-deleted indexes.
        if (!try self.core.stage(&plan.core, txn)) return false;
        if (!std.meta.eql(try plan.directoryProgress(txn), self.core.previous.progress)) return error.ArtifactCatalogCorrupt;
        for (self.entries) |entry| {
            for ([_][]const u8{ entry.name_key, entry.ordinal_key }) |key| {
                const raw = txn.get(key) catch |err| if (err == error.NotFound) return error.ArtifactCatalogCorrupt else return err;
                if (!std.mem.eql(u8, raw, entry.value)) return error.ArtifactCatalogCorrupt;
                try txn.delete(key);
            }
        }
        if (self.core.next.retired_through == self.core.next.progress.count) try txn.delete(plan.progress);
        return true;
    }
};

test "ordered artifact inventory backfill selects only published asset text in the default index" {
    const a = std.testing.allocator;
    const db_mod = @import("antfly_source_root").antfly_sources.physical_db;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/asset-backfill", .{tmp.sub_path});
    defer a.free(path);
    var db = try db_mod.DB.open(a, path, .{ .primary_backend = .{ .lsm = .{} }, .start_optional_runtimes = false, .start_index_workers = false });
    defer db.close();
    try db.setSchemaJson(a, "{}");
    try db.addEnrichment(.{ .name = "caption", .kind = .asset, .field = "payload", .content_type = "application/json", .full_text_index = true });
    try db.addEnrichment(.{ .name = "transcript", .kind = .asset, .field = "text", .content_type = "text/plain", .full_text_index = true });
    try db.addEnrichment(.{ .name = "units", .kind = .asset, .field = "url", .producer_json = "{\"type\":\"document_extraction\"}", .full_text_index = true });
    try db.addEnrichment(.{ .name = "sibling", .kind = .asset, .field = "other", .content_type = "application/json" });
    try db.addIndex(.{ .name = "implicit", .kind = .full_text, .config_json = "{\"field\":\"text\"}" });
    try db.addIndex(.{ .name = "explicit", .kind = .full_text, .config_json = "{\"field\":\"text\",\"sources\":[{\"artifact\":\"sibling\"}]}" });
    const store = db.core.store;
    const doc = "doc\x00x";
    const caption = try keys.artifactNamedPrefixAlloc(a, doc, "asset", "caption");
    defer a.free(caption);
    const transcript = try keys.artifactNamedPrefixAlloc(a, doc, "asset", "transcript");
    defer a.free(transcript);
    const root = try keys.artifactNamedPrefixAlloc(a, doc, "asset", "units");
    defer a.free(root);
    const page = try keys.documentUnitArtifactKeyAlloc(a, doc, "units", "a");
    defer a.free(page);
    const sibling = try keys.artifactNamedPrefixAlloc(a, doc, "asset", "sibling");
    defer a.free(sibling);
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(caption, "{\"text\":\"selected caption\"}");
        try txn.put(transcript, "selected transcript");
        try txn.put(root, "{\"text\":\"excluded manifest\"}");
        try txn.put(page, "{\"text\":\"selected page\"}");
        try txn.put(sibling, "{\"text\":\"excluded sibling\"}");
        try txn.commit();
    }
    const implicit = &[_]@import("derived/derived_types.zig").DerivedTargetRef{.{ .kind = .full_text, .index_name = "implicit" }};
    _ = try db.derivedAsyncAppendDerivedBatchRecord(.{ .documents = &.{
        .{ .key = caption, .targets = implicit },
        .{ .key = transcript, .targets = implicit },
        .{ .key = page, .targets = implicit },
        .{ .key = sibling, .targets = &.{.{ .kind = .full_text, .index_name = "explicit" }} },
    } });
    try db.catchUpPendingDerivedReplay();
    for ([_]bool{ false, true }) |rebuild| {
        if (rebuild) try std.testing.expectEqual(3, try db.core.index_manager.resetFullTextIndexForArtifactRebuild(store, "implicit"));
        for ([_][]const u8{ "selected", "excluded" }, [_]u32{ 3, 0 }) |term, count| {
            var hits = try db.search(a, .{ .return_mode = .member, .index_name = "implicit", .full_text = .{ .match = .{ .field = "text", .text = term } }, .limit = 8 });
            defer hits.deinit();
            try std.testing.expectEqual(count, hits.total_hits);
        }
    }
}

test "ordered artifact inventory named extraction backfill selects only published text chunks across scopes" {
    const a = std.testing.allocator;
    const db_mod = @import("antfly_source_root").antfly_sources.physical_db;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/chunk-backfill", .{tmp.sub_path});
    defer a.free(path);
    var db = try db_mod.DB.open(a, path, .{ .primary_backend = .{ .lsm = .{} }, .start_optional_runtimes = false, .start_index_workers = false });
    defer db.close();
    try db.setSchemaJson(a, "{}");
    try db.addEnrichment(.{ .name = "chunks", .kind = .chunk, .field = "text", .chunk_size = 64 });
    try db.addEnrichment(.{ .name = "default_chunks", .kind = .chunk, .field = "text", .chunk_size = 64, .full_text_index = true });
    try db.addIndex(.{ .name = "implicit", .kind = .full_text, .config_json = "{\"field\":\"text\"}" });
    try db.addIndex(.{ .name = "parts", .kind = .full_text, .config_json = "{\"field\":\"text\",\"sources\":[{\"artifact\":\"chunks\"}]}" });
    const store = db.core.store;
    const doc = "doc\x00x";
    const authority: publication.Authority = .{ .namespace = @splat(1), .epoch = 1, .catalog_digest = @splat(2) };
    const rows = [_][]const u8{
        "{\"text\":\"selected first\",\"_mime_type\":\"text/plain\"}",
        "{\"text\":\"obsolete\",\"_mime_type\":\"image/png\"}",
        "{\"text\":\"selected last\",\"_mime_type\":\"text/plain\"}",
    };
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try @import("../source_authority.zig").bind(&txn, .native, authority.namespace);
        try publication.stageAuthority(&txn, .{ .mode = .activate, .namespace = authority.namespace, .authority_epoch = authority.epoch, .catalog_digest = authority.catalog_digest, .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0) });
        const included = try keys.chunkArtifactKeyAlloc(a, doc, "default_chunks", 0);
        defer a.free(included);
        try txn.put(included, rows[0]);
        const media = try keys.chunkArtifactKeyAlloc(a, doc, "default_chunks", 1);
        defer a.free(media);
        try txn.put(media, rows[1]);
        for ([_]?[]const u8{ null, "a\x00b", "empty", "legacy" }) |unit| {
            const stale = if (unit) |id| try keys.documentUnitChunkArtifactKeyAlloc(a, doc, "chunks", id, 10) else try keys.chunkArtifactKeyAlloc(a, doc, "chunks", 10);
            defer a.free(stale);
            const legacy = unit != null and std.mem.eql(u8, unit.?, "legacy");
            try txn.put(stale, if (legacy) rows[0] else "{\"text\":\"obsolete\"}");
            if (legacy) continue;
            const scope = try manifest.scopedKeyAlloc(a, doc, "chunks", unit);
            defer a.free(scope);
            const empty = unit != null and std.mem.eql(u8, unit.?, "empty");
            for (1..3) |incarnation| {
                var builder = manifest.Builder.init();
                if (!empty) for (rows, 0..) |row, i| try builder.append(@intCast(i), row);
                var plan = try generations.Plan.init(a, scope, try generations.Spec.init(authority, scope, @splat(3), builder.finish(), incarnation));
                defer plan.deinit();
                _ = try plan.begin(&txn);
                if (!empty) {
                    var append = try generations.PreparedAppend.init(a, &plan, try plan.load(&txn), &rows);
                    defer append.deinit();
                    _ = try append.stage(&plan, &txn);
                }
                if (incarnation == 1) _ = try plan.publish(&txn, null, struct {
                    pub fn validate(_: @This(), _: anytype) !void {}
                }{});
            }
        }
        try txn.commit();
    }
    // Journal projection coalesces all full-text consumers. Replaying
    // the explicit producer must not put its selected members into the
    // sibling default index, even though another producer opted in.
    {
        const left = try keys.chunkArtifactKeyAlloc(a, doc, "default_chunks", 0);
        defer a.free(left);
        const right = try keys.chunkArtifactKeyAlloc(a, doc, "chunks", 2);
        defer a.free(right);
        _ = try db.derivedAsyncAppendDerivedBatchRecord(.{ .documents = &.{
            .{ .key = left, .targets = &.{.{ .kind = .full_text, .index_name = "implicit" }} },
            .{ .key = right, .targets = &.{.{ .kind = .full_text, .index_name = "parts" }} },
        } });
        try db.catchUpPendingDerivedReplay();
        for ([_][]const u8{ "parts", "implicit" }, [_][]const u8{ "last", "first" }) |name, term| {
            var hits = try db.search(a, .{ .return_mode = .member, .index_name = name, .full_text = .{ .match = .{ .field = "text", .text = "selected" } }, .limit = 8 });
            defer hits.deinit();
            try std.testing.expectEqual(1, hits.total_hits);
            var expected = try db.search(a, .{ .return_mode = .member, .index_name = name, .full_text = .{ .match = .{ .field = "text", .text = term } }, .limit = 8 });
            defer expected.deinit();
            try std.testing.expectEqual(1, expected.total_hits);
        }
    }
    const count = try db.core.index_manager.resetFullTextIndexForArtifactRebuild(store, "parts");
    try std.testing.expectEqual(5, count);
    var result = try db.search(a, .{ .return_mode = .member, .index_name = "parts", .full_text = .{ .match = .{ .field = "text", .text = "selected" } }, .limit = 8 });
    defer result.deinit();
    try std.testing.expectEqual(5, result.total_hits);
    // Only default_chunks opted in, and its binary member is a text deletion.
    try std.testing.expectEqual(1, try db.core.index_manager.resetFullTextIndexForArtifactRebuild(store, "implicit"));
}

test "ordered artifact inventory named extraction backfill resumes inside the selected directory and ignores shadowed units" {
    const a = std.testing.allocator;
    const db_mod = @import("antfly_source_root").antfly_sources.physical_db;
    const manager_mod = @import("catalog/index_manager.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/unit-backfill", .{tmp.sub_path});
    defer a.free(path);
    var db = try db_mod.DB.open(a, path, .{ .primary_backend = .{ .lsm = .{} }, .start_optional_runtimes = false, .start_index_workers = false });
    defer db.close();
    try db.setSchemaJson(a, "{}");
    try db.addEnrichment(.{ .name = "units", .kind = .asset, .field = "url", .producer_json = "{\"type\":\"document_extraction\"}" });
    try db.addIndex(.{ .name = "pages", .kind = .full_text, .config_json = "{\"field\":\"text\",\"sources\":[{\"artifact\":\"units\"}]}" });
    const store = db.core.store;
    const manager = db.core.index_manager;
    const doc = "doc\x00x";
    const scope = try scopes.extractionKeyAlloc(a, doc, "units");
    defer a.free(scope);
    const authority: publication.Authority = .{ .namespace = @splat(1), .epoch = 1, .catalog_digest = @splat(2) };
    const root = try keys.artifactNamedPrefixAlloc(a, doc, "asset", "units");
    defer a.free(root);
    var parent_ordinal: u32 = undefined;
    const orphan = try keys.documentUnitArtifactKeyAlloc(a, doc, "units", "removed");
    defer a.free(orphan);
    const rows = [_]Entry{
        .{ .name = "root", .value = "{\"unit_count\":2}" },
        .{ .name = "\x01z", .value = "{\"text\":\"selected first\"}" },
        .{ .name = "\x01a\x00b", .value = "{\"text\":\"selected second\"}" },
    };
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try @import("../source_authority.zig").bind(&txn, .native, authority.namespace);
        try txn.commit();
    }
    {
        var txn = try store.beginWriteTxn();
        errdefer txn.abort();
        try txn.put(root, rows[0].value);
        try txn.put(orphan, "{\"text\":\"obsolete\"}");
        // Raw binary document IDs can coincide with an encoded member ID.
        // A parent filter must resolve both units to the source's ordinal.
        const first_key = try keys.documentUnitArtifactKeyAlloc(a, doc, "units", "z");
        defer a.free(first_key);
        for ([_][]const u8{ doc, first_key }, 0..) |id, i| {
            const primary = try keys.documentKeyAlloc(a, id);
            defer a.free(primary);
            try txn.put(primary, "{}");
            const identity = try @import("doc_identity.zig").ensureOrdinalForNamespaceTxn(a, &txn, db.core.identity_namespace, 1, id);
            if (i == 0) parent_ordinal = identity.ordinal;
        }
        try publication.stageAuthority(&txn, .{ .mode = .activate, .namespace = authority.namespace, .authority_epoch = authority.epoch, .catalog_digest = authority.catalog_digest, .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0) });
        for (1..3) |incarnation| {
            var staged = rows;
            if (incarnation == 2) staged[1] = .{ .name = "\x01future", .value = "{\"text\":\"staged\"}" };
            var builder = manifest.Builder.init();
            for (staged, 0..) |entry, ordinal| {
                const encoded = try encodeEntry(a, entry);
                defer a.free(encoded);
                try builder.append(@intCast(ordinal), encoded);
            }
            var plan = try Plan.init(a, scope, try generations.Spec.init(authority, scope, @splat(3), builder.finish(), incarnation));
            defer plan.deinit();
            _ = try plan.begin(&txn);
            var append = try PreparedAppend.init(a, &plan, try plan.core.load(&txn), &staged);
            defer append.deinit();
            _ = try append.stage(&plan, &txn);
            if (incarnation == 1) _ = try plan.publish(&txn, null, struct {
                pub fn validate(_: @This(), _: anytype) !void {}
            }{});
        }
        try txn.commit();
    }
    manager_mod.test_text_backfill_batch_size = 1;
    defer manager_mod.test_text_backfill_batch_size = null;
    const Yield = struct {
        fn requested(_: *anyopaque) bool {
            return true;
        }
    };
    var token: u8 = 0;
    {
        var read = try store.beginReadTxn();
        defer read.abort();
        var first = try manager.rebuildFullTextIndexFromReadTxnSlice(store, &read, "pages", null, .{ .yield_check = .{ .ptr = &token, .is_requested = Yield.requested } });
        defer first.deinit(a);
        try std.testing.expectEqual(1, first.rebuilt);
        const cursor = first.resume_key orelse return error.MissedYield;
        var rest = try manager.rebuildFullTextIndexFromReadTxnSlice(store, &read, "pages", cursor, .{});
        defer rest.deinit(a);
        try std.testing.expect(rest.resume_key == null);
        try std.testing.expectEqual(2, rest.rebuilt);
        const snapshot = manager.textIndexEntry("pages").?.persistent.acquireSnapshot();
        defer snapshot.release();
        for (0..2) |i| try std.testing.expectEqual(@as(?u32, parent_ordinal), try snapshot.docOrdinal(@intCast(i)));
    }
    try std.testing.expectEqual(2, try manager.resetFullTextIndexForArtifactRebuild(store, "pages"));
    var result = try db.search(a, .{ .return_mode = .member, .index_name = "pages", .full_text = .{ .match = .{ .field = "text", .text = "selected" } }, .limit = 3 });
    defer result.deinit();
    try std.testing.expectEqual(2, result.total_hits);
}

test "ordered artifact inventory named extraction directory resumes lookup enumeration and metadata-only retirement" {
    const alloc = std.testing.allocator;
    const db_mod = @import("antfly_source_root").antfly_sources.physical_db;
    const Guard = struct {
        pub fn validate(_: @This(), _: anytype) !void {}
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/named-extraction", .{tmp.sub_path});
    defer alloc.free(path);
    const options: db_mod.OpenOptions = .{ .primary_backend = .{ .lsm = .{} }, .start_index_workers = false, .start_optional_runtimes = false };
    const scope = try scopes.extractionKeyAlloc(alloc, "doc", "extract");
    defer alloc.free(scope);
    const authority: publication.Authority = .{ .namespace = @splat(1), .epoch = 1, .catalog_digest = @splat(2) };
    const unit_name = try unitNameAlloc(alloc, "unit\x00\xff");
    defer alloc.free(unit_name);
    const unit_key = try keys.documentUnitArtifactKeyAlloc(alloc, "doc", "extract", "unit\x00\xff");
    defer alloc.free(unit_key);
    const root_key = try keys.artifactNamedPrefixAlloc(alloc, "doc", "asset", "extract");
    defer alloc.free(root_key);
    const stale_key = try keys.documentUnitArtifactKeyAlloc(alloc, "doc", "extract", "stale");
    defer alloc.free(stale_key);
    const other_key = try keys.documentUnitArtifactKeyAlloc(alloc, "doc", "other", "unit\x00\xff");
    defer alloc.free(other_key);
    const entries = [_]Entry{ .{ .name = unit_name, .value = "first payload" }, .{ .name = "root", .value = "manifest" }, .{ .name = "unit\x00\xfe", .value = "third payload" } };
    var builder = manifest.Builder.init();
    for (entries, 0..) |entry, ordinal| {
        const raw = try encodeEntry(alloc, entry);
        defer alloc.free(raw);
        try builder.append(@intCast(ordinal), raw);
    }
    var plan = try Plan.init(alloc, scope, try generations.Spec.init(authority, scope, @splat(3), builder.finish(), 1));
    defer plan.deinit();
    {
        var db = try db_mod.DB.open(alloc, path, options);
        defer db.close();
        var txn = try db.core.store.beginWriteTxn();
        errdefer txn.abort();
        try @import("../source_authority.zig").bind(&txn, .native, authority.namespace);
        try publication.stageAuthority(&txn, .{ .mode = .activate, .namespace = authority.namespace, .authority_epoch = authority.epoch, .catalog_digest = authority.catalog_digest, .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0) });
        try txn.put(unit_key, "obsolete physical row");
        try txn.put(root_key, "obsolete physical root");
        try txn.put(stale_key, "obsolete extra unit");
        try txn.put(other_key, "unselected producer row");
        {
            const legacy_keys = try unitKeysAlloc(alloc, &txn, "doc", "extract");
            defer {
                for (legacy_keys) |key| alloc.free(key);
                alloc.free(legacy_keys);
            }
            try std.testing.expectEqual(@as(usize, 2), legacy_keys.len);
        }
        var physical = try captureInput(alloc, &txn, unit_key);
        defer physical.deinit();
        try std.testing.expect(physical.head_value == null);
        try std.testing.expectEqualStrings("obsolete physical row", physical.value.?);
        var physical_root = try captureInput(alloc, &txn, root_key);
        defer physical_root.deinit();
        try std.testing.expect(physical_root.head_value == null);
        try std.testing.expectEqualStrings("obsolete physical root", physical_root.value.?);
        _ = try plan.begin(&txn);
        var first = try PreparedAppend.init(alloc, &plan, try plan.core.load(&txn), entries[0..1]);
        defer first.deinit();
        _ = try first.stage(&plan, &txn);
        try std.testing.expectError(error.ArtifactPublicationPending, plan.stagedRoot(alloc, &txn));
        try std.testing.expectError(error.ArtifactPublicationPending, plan.publish(&txn, null, Guard{}));
        try txn.commit();
    }
    var db = try db_mod.DB.open(alloc, path, options);
    defer db.close();
    const old = read: {
        var txn = try db.core.store.beginReadTxn();
        defer txn.abort();
        break :read try plan.core.load(&txn);
    };
    const Check = struct {
        fn append(a: std.mem.Allocator, selected: *const Plan, previous: generations.State, rows: []const Entry) !void {
            var page = try PreparedAppend.init(a, selected, previous, rows);
            defer page.deinit();
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, Check.append, .{ &plan, old, @as([]const Entry, entries[1..]) });
    try std.testing.expectError(error.InvalidBatchRequest, PreparedAppend.init(alloc, &plan, old, &.{ entries[1], entries[1] }));
    {
        var duplicate = try PreparedAppend.init(alloc, &plan, old, entries[0..1]);
        defer duplicate.deinit();
        var txn = try db.core.store.beginWriteTxn();
        defer txn.abort();
        try std.testing.expectError(error.InvalidBatchRequest, duplicate.stage(&plan, &txn));
        try std.testing.expectEqualDeep(old, try plan.core.load(&txn));
    }
    var rest = try PreparedAppend.init(alloc, &plan, old, entries[1..]);
    defer rest.deinit();
    {
        var txn = try db.core.store.beginWriteTxn();
        errdefer txn.abort();
        _ = try rest.stage(&plan, &txn);
        try std.testing.expect(!try rest.stage(&plan, &txn));
        try std.testing.expectEqualStrings("manifest", try plan.stagedRoot(alloc, &txn));
        try std.testing.expectError(error.InvalidBatchRequest, plan.requireStagedRoot(alloc, &txn, "other"));
        _ = try plan.publish(&txn, null, Guard{});
        try txn.commit();
    }
    // Split after one retained payload, not one visited key. The first
    // position is retired, the next comes from the selected directory,
    // and the last from another producer's legacy physical row.
    const ReplayCheck = struct {
        fn run(a: std.mem.Allocator, owner: *db_mod.DB, stale: []const u8, selected: []const u8, other: []const u8) !void {
            const derived = @import("derived/derived_types.zig");
            const versions = @import("derived/text_replay_versions.zig").TextReplayVersions;
            const collectors = @import("document_collectors.zig");
            const targets = [_]derived.DerivedTargetRef{.{ .kind = .full_text, .index_name = "pages" }};
            var docs: [3]derived.DerivedDocument = undefined;
            for (&docs, [_][]const u8{ stale, selected, other }, 0..) |*doc, key, i| {
                doc.* = .{ .key = key, .targets = &targets, .sequence = 41 };
                doc.setTextPosition(@intCast(i + 6));
            }
            var offset: usize = 0;
            for ([_][]const u8{ "first payload", "unselected producer row" }, 0..) |expected, i| {
                var page = try collectors.collectTextDocumentWritesForIndex(a, owner.core.store, owner.core.index_manager, docs[offset..], "pages", true, .{ .start = "", .end = "" }, .{ .unit_page_bytes = 1 });
                defer page.deinit();
                try std.testing.expectEqual(@as(usize, 2) - i, page.consumed);
                try std.testing.expectEqual(0, page.missing_required);
                try std.testing.expectEqual(1, page.docs.items.len);
                try std.testing.expectEqualStrings(expected, page.docs.items[0].value);
                var source = try versions.init(a, .{ .sequence = 47, .documents = docs[offset..][0..page.consumed] }, page.docs.items, null);
                defer source.deinit();
                try std.testing.expectEqual(try @import("../persistent.zig").DocVersion.of(41, 7 + i), page.docs.items[0].doc_version.?);
                offset += page.consumed;
            }
            try std.testing.expectEqual(docs.len, offset);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, ReplayCheck.run, .{ &db, stale_key, unit_key, other_key });
    var pinned = try db.core.store.beginReadTxn();
    defer pinned.abort();
    const Selected = View(@import("../docstore.zig").DocStore.Txn);
    var view = (try Selected.open(alloc, &pinned, scope)).?;
    defer view.deinit();
    {
        const selected_keys = try unitKeysAlloc(alloc, &pinned, "doc", "extract");
        defer {
            for (selected_keys) |key| alloc.free(key);
            alloc.free(selected_keys);
        }
        try std.testing.expectEqual(@as(usize, 1), selected_keys.len);
        try std.testing.expectEqualStrings(unit_key, selected_keys[0]);
    }
    try std.testing.expectEqualStrings("first payload", (try readUnit(alloc, &pinned, unit_key)).?);
    try std.testing.expect(try readUnit(alloc, &pinned, stale_key) == null);
    try std.testing.expectEqualStrings("first payload", (try readPublishedMember(alloc, &pinned, unit_key)).?);
    const fetched = (try db.get(alloc, unit_key)) orelse return error.TestUnexpectedResult;
    defer alloc.free(fetched);
    try std.testing.expectEqualStrings("first payload", fetched);
    try std.testing.expect(try db.get(alloc, stale_key) == null);
    try std.testing.expectEqualStrings("manifest", (try readPublished(alloc, &pinned, root_key)).?);
    const PageCheck = struct {
        fn run(a: std.mem.Allocator, txn: *UnitReader.Txn, root_key_: []const u8, unit: []const u8, stale: []const u8) !void {
            var pages = try UnitReader.open(a, txn, "doc", "extract");
            defer pages.deinit();
            const root = (try pages.root(root_key_)).?;
            try std.testing.expectEqualStrings("first payload", (try (try pages.nextPage()).get(unit, "unit\x00\xff")).?);
            try std.testing.expect(try (try pages.nextPage()).get(stale, "stale") == null);
            // Advancing the page never releases the borrowed root.
            try std.testing.expectEqualStrings("manifest", root);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, PageCheck.run, .{ &pinned, root_key, unit_key, stale_key });
    var members = generations.MemberReader.init(alloc);
    defer members.deinit();
    try std.testing.expectEqualStrings("first payload", (try members.override(&pinned, unit_key, "obsolete physical row")).?);
    try std.testing.expect(try members.override(&pinned, stale_key, "obsolete extra unit") == null);
    const InventoryAllocationCheck = struct {
        fn run(a: std.mem.Allocator, txn: *@import("../docstore.zig").DocStore.Txn) !void {
            const selected_keys = try unitKeysAlloc(a, txn, "doc", "extract");
            defer {
                for (selected_keys) |key| a.free(key);
                a.free(selected_keys);
            }
            try std.testing.expectEqual(@as(usize, 1), selected_keys.len);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, InventoryAllocationCheck.run, .{&pinned});
    const CaptureCheck = struct {
        fn run(a: std.mem.Allocator, txn: *@import("../docstore.zig").DocStore.Txn, key: []const u8) !void {
            var input = try captureInput(a, txn, key);
            defer input.deinit();
            try std.testing.expectEqualStrings("first payload", input.value.?);
            try std.testing.expectEqualStrings(input.head_key.?, input.proofKey(key));
            try std.testing.expectEqualStrings(input.head_value.?, input.proofValue().?);
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, CaptureCheck.run, .{ &pinned, unit_key });
    {
        var selected_root = try captureInput(alloc, &pinned, root_key);
        defer selected_root.deinit();
        try std.testing.expectEqualStrings("manifest", selected_root.value.?);
        try std.testing.expectEqualStrings(plan.core.head_key, selected_root.proofKey(root_key));
    }
    const RootCaptureCheck = struct {
        fn run(a: std.mem.Allocator, txn: *@import("../docstore.zig").DocStore.Txn, key: []const u8) !void {
            var input = try captureInput(a, txn, key);
            defer input.deinit();
            try std.testing.expectEqualStrings("manifest", input.value.?);
            try std.testing.expectEqualStrings(input.head_key.?, input.proofKey(key));
        }
    };
    try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, RootCaptureCheck.run, .{ &pinned, root_key });
    const ids = @import("artifact_ids.zig");
    var identity = (try ids.decodeArtifactRefAlloc(alloc, unit_key)).?;
    defer identity.deinit(alloc);
    const public_id = try ids.artifactPublicIdAlloc(alloc, identity);
    defer alloc.free(public_id);
    {
        var public = (try db.getArtifact(alloc, public_id)).?;
        defer public.deinit(alloc);
        try std.testing.expectEqualStrings(entries[0].value, public.value);
    }
    var other = try captureInput(alloc, &pinned, other_key);
    defer other.deinit();
    try std.testing.expect(other.head_value == null);
    try std.testing.expectEqualStrings("unselected producer row", other.value.?);
    for (entries) |entry| try std.testing.expectEqualStrings(entry.value, (try view.get(alloc, entry.name)).?);
    try std.testing.expect(try view.get(alloc, "missing") == null);
    const LookupProbe = struct {
        txn: *@import("../docstore.zig").DocStore.Txn,
        calls: usize = 0,
        pub fn get(self: *@This(), key: []const u8) ![]const u8 {
            self.calls += 1;
            return self.txn.get(key);
        }
    };
    var lookup_probe: LookupProbe = .{ .txn = &pinned };
    var direct: View(LookupProbe) = .{ .txn = &lookup_probe, .plan = try Plan.init(alloc, scope, plan.core.spec) };
    defer direct.deinit();
    try std.testing.expectEqualStrings(entries[0].value, (try direct.get(alloc, entries[0].name)).?);
    try std.testing.expectEqual(@as(usize, 2), lookup_probe.calls);
    lookup_probe.calls = 0;
    try std.testing.expect(try direct.get(alloc, "absent") == null);
    try std.testing.expectEqual(@as(usize, 1), lookup_probe.calls);
    lookup_probe.calls = 0;
    try std.testing.expect(try direct.contains(alloc, entries[0].name));
    try std.testing.expectEqual(@as(usize, 1), lookup_probe.calls);
    try std.testing.expect(!try direct.contains(alloc, "absent"));
    try std.testing.expectEqual(@as(usize, 2), lookup_probe.calls);
    var cursor = try view.openCursor(alloc, 1);
    defer cursor.deinit();
    for (entries[1..], 1..) |entry, ordinal| {
        const descriptor = (try cursor.next()).?;
        try std.testing.expectEqual(ordinal, descriptor.ordinal);
        try std.testing.expectEqualStrings(entry.name, descriptor.name);
    }
    try std.testing.expect(try cursor.next() == null);
    const completed_position = cursor.position();
    var resumed = try view.resumeCursor(alloc, try Position.decode(&completed_position.encode()));
    defer resumed.deinit();
    try std.testing.expect(try resumed.next() == null);
    var empty = try Plan.init(alloc, scope, try generations.Spec.init(authority, scope, @splat(4), manifest.Builder.init().finish(), 2));
    defer empty.deinit();
    {
        var txn = try db.core.store.beginWriteTxn();
        errdefer txn.abort();
        _ = try empty.begin(&txn);
        _ = try empty.publish(&txn, plan.core.spec.id(), Guard{});
        _ = try plan.core.retire(&txn, authority, Guard{});
        try txn.commit();
    }
    {
        var current = try db.core.store.beginReadTxn();
        defer current.abort();
        const empty_keys = try unitKeysAlloc(alloc, &current, "doc", "extract");
        defer alloc.free(empty_keys);
        try std.testing.expectEqual(@as(usize, 0), empty_keys.len);
        var empty_root = try captureInput(alloc, &current, root_key);
        defer empty_root.deinit();
        try std.testing.expect(empty_root.head_value != null);
        try std.testing.expect(empty_root.value == null);
        const pinned_keys = try unitKeysAlloc(alloc, &pinned, "doc", "extract");
        defer {
            for (pinned_keys) |key| alloc.free(key);
            alloc.free(pinned_keys);
        }
        try std.testing.expectEqual(@as(usize, 1), pinned_keys.len);
    }
    const MetadataOnly = struct {
        txn: *@import("../docstore.zig").DocStore.Txn,
        payload_prefix: []const u8,
        pub fn get(self: *@This(), key: []const u8) ![]const u8 {
            try std.testing.expect(!std.mem.startsWith(u8, key, self.payload_prefix));
            return self.txn.get(key);
        }
        pub fn put(self: *@This(), key: []const u8, value: []const u8) !void {
            return self.txn.put(key, value);
        }
        pub fn delete(self: *@This(), key: []const u8) !void {
            return self.txn.delete(key);
        }
    };
    for (0..entries.len) |_| {
        var txn = try db.core.store.beginWriteTxn();
        errdefer txn.abort();
        const state = try plan.core.load(&txn);
        var probe: MetadataOnly = .{ .txn = &txn, .payload_prefix = plan.core.row_prefix };
        const AllocationCheck = struct {
            fn run(a: std.mem.Allocator, read: *MetadataOnly, selected: *const Plan, active: publication.Authority, previous: generations.State) !void {
                var page = try PreparedRetirement.init(a, read, selected, active, previous, 1);
                defer page.deinit();
            }
        };
        if (state.retired_through == 0) try @import("antfly_platform").allocator.checkAllAllocationFailures(alloc, AllocationCheck.run, .{ &probe, &plan, authority, state });
        var gc = try PreparedRetirement.init(alloc, &probe, &plan, authority, state, 1);
        defer gc.deinit();
        _ = try gc.stage(&plan, &probe);
        try std.testing.expect(!try gc.stage(&plan, &txn));
        try txn.commit();
    }
    for (entries) |entry| try std.testing.expectEqualStrings(entry.value, (try view.get(alloc, entry.name)).?);
    var current = try db.core.store.beginReadTxn();
    defer current.abort();
    try std.testing.expectError(error.NotFound, plan.core.load(&current));
    try std.testing.expectError(error.NotFound, current.get(plan.progress));
    for ([_][]const u8{ plan.names, plan.ordinals, plan.core.row_prefix }) |prefix| {
        var scan = try current.openPhysicalCursorAdapter();
        defer scan.close();
        if (try scan.seekAtOrAfter(prefix)) |row| try std.testing.expect(!std.mem.startsWith(u8, row.key, prefix));
    }
    var selected_empty = (try Selected.open(alloc, &current, scope)).?;
    defer selected_empty.deinit();
    try std.testing.expect(try selected_empty.get(alloc, entries[0].name) == null);
    try std.testing.expectError(error.EnrichmentSourceChanged, selected_empty.resumeCursor(alloc, completed_position));
    var absent = try captureInput(alloc, &current, unit_key);
    defer absent.deinit();
    try std.testing.expect(absent.head_value != null);
    try std.testing.expect(absent.value == null);
    try std.testing.expect(try db.getArtifact(alloc, public_id) == null);
    try std.testing.expectEqualStrings("obsolete physical row", try current.get(unit_key));
    try CaptureCheck.run(alloc, &pinned, unit_key);
    // A complete storage generation is not yet an accepted producer result.
    // Neither its bytes nor an old physical unit can authorize downstream work.
    var token: @import("artifact_producer_context.zig").Token = .{
        .arena = std.heap.ArenaAllocator.init(alloc),
        .namespace = authority.namespace,
        .epoch = authority.epoch,
        .catalog_digest = authority.catalog_digest,
        .producer_name = "downstream",
        .producer_kind = .enrichment,
        .producer_generation = 1,
        .artifact_name = "downstream",
        .source = .{ .document_key = "doc", .content_digest = @splat(0), .timestamp = 1, .input_position = null },
    };
    defer token.deinit();
    var observed = try captureInput(alloc, &pinned, unit_key);
    defer observed.deinit();
    try observed.observe(&token, &pinned, unit_key);
    try std.testing.expectEqual(@as(usize, 1), token.reads.items.len);
    try publication.validateArtifactSources(alloc, &pinned, authority.namespace, token.sources(), token.reads.items);
    try std.testing.expectError(error.EnrichmentSourceChanged, publication.validateArtifactSources(alloc, &current, authority.namespace, token.sources(), token.reads.items));
    const assets = @import("artifact_asset_publication.zig");
    try std.testing.expectError(error.ArtifactPublicationPending, assets.readUpstream(alloc, &token, &pinned, unit_key));
    try std.testing.expectError(error.ArtifactPublicationPending, assets.readUpstream(alloc, &token, &current, unit_key));
    const missing = try keys.documentUnitArtifactKeyAlloc(alloc, "doc", "unpublished", "missing");
    defer alloc.free(missing);
    try std.testing.expectError(error.ArtifactPublicationPending, assets.readUpstream(alloc, &token, &current, missing));
}

test "ordered artifact inventory named extraction codecs reject corruption and charge directory bytes" {
    const alloc = std.testing.allocator;
    const position: Position = .{ .generation = @splat(1), .next_ordinal = 9 };
    var position_bytes = position.encode();
    try std.testing.expectEqualDeep(position, try Position.decode(&position_bytes));
    for (0..position_bytes.len) |offset| {
        position_bytes[offset] ^= 1;
        try std.testing.expectError(error.ArtifactCatalogCorrupt, Position.decode(&position_bytes));
        position_bytes[offset] ^= 1;
        try std.testing.expectError(error.ArtifactCatalogCorrupt, Position.decode(position_bytes[0..offset]));
    }
    const encoded = try encodeEntry(alloc, .{ .name = "key\x00\xff", .value = "body\x80" });
    defer alloc.free(encoded);
    try std.testing.expectEqualStrings("body\x80", (try decodeEntry(encoded)).value);
    for (0..encoded.len) |offset| {
        encoded[offset] ^= 1;
        try std.testing.expectError(error.ArtifactCatalogCorrupt, decodeEntry(encoded));
        encoded[offset] ^= 1;
        try std.testing.expectError(error.ArtifactCatalogCorrupt, decodeEntry(encoded[0..offset]));
    }
    const descriptor = try (Descriptor{ .name = "key\x00\xff", .ordinal = 3, .digest = encoded[encoded.len - 32 ..][0..32].* }).encode(alloc, @splat(1));
    defer alloc.free(descriptor);
    try std.testing.expectEqual(@as(u32, 3), (try Descriptor.decode(descriptor, @splat(1))).ordinal);
    try std.testing.expectError(error.ArtifactCatalogCorrupt, Descriptor.decode(descriptor, @splat(2)));
    for (0..descriptor.len) |offset| {
        descriptor[offset] ^= 1;
        try std.testing.expectError(error.ArtifactCatalogCorrupt, Descriptor.decode(descriptor, @splat(1)));
        descriptor[offset] ^= 1;
    }
    const first = try alloc.alloc(u8, 20 * 1024);
    defer alloc.free(first);
    @memset(first, 'a');
    const second = try alloc.alloc(u8, first.len);
    defer alloc.free(second);
    @memset(second, 'b');
    const entries = [_]Entry{ .{ .name = first, .value = "x" }, .{ .name = second, .value = "y" } };
    var builder = manifest.Builder.init();
    for (entries, 0..) |entry, ordinal| {
        const raw = try encodeEntry(alloc, entry);
        defer alloc.free(raw);
        try builder.append(@intCast(ordinal), raw);
    }
    const scope = try scopes.extractionKeyAlloc(alloc, "doc", "producer");
    defer alloc.free(scope);
    var plan = try Plan.init(alloc, scope, try generations.Spec.init(.{ .namespace = @splat(1), .epoch = 1, .catalog_digest = @splat(2) }, scope, @splat(3), builder.finish(), 1));
    defer plan.deinit();
    const previous: generations.State = .{ .spec = plan.core.spec, .progress = manifest.Builder.init().finish() };
    // Payload envelopes alone fit, but their directory records do not.
    try std.testing.expect(builder.finish().payload_bytes < 64 * 1024);
    try std.testing.expectError(error.InvalidBatchRequest, PreparedAppend.init(alloc, &plan, previous, &entries));
    // One bounded large member can still make progress.
    var single = try PreparedAppend.init(alloc, &plan, previous, entries[0..1]);
    defer single.deinit();
}

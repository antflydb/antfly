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

const std = @import("std");
const record_reader = @import("antfly-json").records;
const Allocator = std.mem.Allocator;
const lsm = @import("../../lsm_backend/mod.zig");
const derived_log_mod = @import("derived_log.zig");
const derived_types = @import("derived_types.zig");
const internal_keys = @import("../../internal_keys.zig");
const resource_manager_mod = @import("../../resource_manager.zig");

pub const Journal = derived_log_mod.DerivedLog;
pub const StorageBackend = derived_log_mod.StorageBackend;
pub const OpenOptions = derived_log_mod.OpenOptions;

/// Open at the journal's final address. Replica owners may supply their
/// own independently wrapped journal key. Other durable journals inherit
/// the mounted primary's cipher policy and a distinct WAL and run key.
pub fn openForPrimary(
    journal: *Journal,
    alloc: Allocator,
    root: []const u8,
    options: OpenOptions,
    primary: ?*const lsm.WalProtection,
    row_wal_enabled: bool,
) !void {
    const path = try std.fmt.allocPrintSentinel(alloc, "{s}/change_journal", .{root}, 0);
    defer alloc.free(path);
    var opts = options;
    opts.lsm_options.wal_enabled = row_wal_enabled;
    opts.lsm_options.sql_unlogged = !row_wal_enabled;
    if (comptime @import("builtin").os.tag != .freestanding) {
        if (opts.backend == .lsm and opts.lsm_options.directory_key == null) {
            if (primary) |owner| {
                if (opts.lsm_options.wal_protection != null) return error.LsmProtectionModeMismatch;
                journal.inherited_scope = try lsm.IndexLsmScope.change_journal.deriveEnrolled(owner, lsm.IndexLsmScope.journal_name);
                errdefer journal.inherited_scope.?.deinit();
                opts.lsm_options.wal_protection = &journal.inherited_scope.?;
                journal.wal_impl = try Journal.openWal(path, opts);
                return;
            }
        }
    }
    journal.* = try Journal.open(path, opts);
}

pub const TargetHint = enum {
    enrichment,
    full_text,
    dense_vector,
    sparse_vector,
    graph,
    algebraic,
    // Appended (bit 6) so existing encoded hint masks stay compatible. Drives
    // the entity-resolution stage off changed extraction (asset) artifacts.
    resolution,
    // Appended (bit 7). Drives the promoter stage off changed resolution
    // artifacts (it upserts canonical entity documents into the entity table).
    promotion,
};

pub const Record = struct {
    version: u16 = 1,
    sequence: u64 = 0,
    changed_doc_keys: []const []const u8 = &.{},
    deleted_doc_keys: []const []const u8 = &.{},
    overwritten_doc_keys: []const []const u8 = &.{},
    changed_artifact_keys: []const []const u8 = &.{},
    target_hints: []const TargetHint = &.{},

    pub fn jsonStringify(self: Record, jw: anytype) !void {
        try jw.beginObject();
        try jw.objectField("sequence");
        try jw.write(self.sequence);
        if (self.version != 1) {
            try jw.objectField("version");
            try jw.write(self.version);
        }
        if (self.target_hints.len > 0) {
            try jw.objectField("target_hints");
            try jw.write(self.target_hints);
        }
        if (self.changed_doc_keys.len > 0) {
            try jw.objectField("changed_doc_keys");
            try jw.write(self.changed_doc_keys);
        }
        if (self.deleted_doc_keys.len > 0) {
            try jw.objectField("deleted_doc_keys");
            try jw.write(self.deleted_doc_keys);
        }
        if (self.overwritten_doc_keys.len > 0) {
            try jw.objectField("overwritten_doc_keys");
            try jw.write(self.overwritten_doc_keys);
        }
        if (self.changed_artifact_keys.len > 0) {
            try jw.objectField("changed_artifact_keys");
            try jw.write(self.changed_artifact_keys);
        }
        try jw.endObject();
    }
};

pub const DecodedRecord = struct {
    alloc: Allocator,
    record: Record,
    parsed: ?std.json.Parsed(Record) = null,

    pub fn deinit(self: *DecodedRecord) void {
        if (self.parsed) |*parsed| {
            parsed.deinit();
        } else {
            deinitRecord(self.alloc, &self.record);
        }
        self.* = undefined;
    }
};

pub const BorrowedBinaryRecord = struct {
    alloc: Allocator,
    record: Record,

    pub fn deinit(self: *BorrowedBinaryRecord) void {
        if (self.record.changed_doc_keys.len > 0) self.alloc.free(self.record.changed_doc_keys);
        if (self.record.deleted_doc_keys.len > 0) self.alloc.free(self.record.deleted_doc_keys);
        if (self.record.overwritten_doc_keys.len > 0) self.alloc.free(self.record.overwritten_doc_keys);
        if (self.record.changed_artifact_keys.len > 0) self.alloc.free(self.record.changed_artifact_keys);
        freeTargetHintsIfOwned(self.alloc, self.record.target_hints);
        self.* = undefined;
    }
};

pub const BorrowedBinaryRecordScratch = struct {
    changed_doc_keys: std.ArrayListUnmanaged([]const u8) = .empty,
    deleted_doc_keys: std.ArrayListUnmanaged([]const u8) = .empty,
    overwritten_doc_keys: std.ArrayListUnmanaged([]const u8) = .empty,
    changed_artifact_keys: std.ArrayListUnmanaged([]const u8) = .empty,
    target_hints: std.ArrayListUnmanaged(TargetHint) = .empty,

    pub fn deinit(self: *BorrowedBinaryRecordScratch, alloc: Allocator) void {
        self.changed_doc_keys.deinit(alloc);
        self.deleted_doc_keys.deinit(alloc);
        self.overwritten_doc_keys.deinit(alloc);
        self.changed_artifact_keys.deinit(alloc);
        self.target_hints.deinit(alloc);
        self.* = undefined;
    }

    pub fn retainedCapacityBytes(self: *const BorrowedBinaryRecordScratch) usize {
        return (self.changed_doc_keys.capacity + self.deleted_doc_keys.capacity +
            self.overwritten_doc_keys.capacity + self.changed_artifact_keys.capacity) * @sizeOf([]const u8) +
            self.target_hints.capacity * @sizeOf(TargetHint);
    }

    pub inline fn trimRetainedCapacity(self: *BorrowedBinaryRecordScratch, alloc: Allocator, max_bytes: usize) void {
        if (self.retainedCapacityBytes() <= max_bytes) return;
        self.trimOversizedBuffers(alloc, max_bytes);
    }

    noinline fn trimOversizedBuffers(self: *BorrowedBinaryRecordScratch, alloc: Allocator, max_bytes: usize) void {
        // Discard the largest buffers first, preserving ordinary-size scratch
        // after an exceptional record. Trimming never allocates or retains
        // more than the caller's aggregate capacity limit.
        while (self.retainedCapacityBytes() > max_bytes) {
            const capacities = [_]usize{
                self.changed_doc_keys.capacity * @sizeOf([]const u8),
                self.deleted_doc_keys.capacity * @sizeOf([]const u8),
                self.overwritten_doc_keys.capacity * @sizeOf([]const u8),
                self.changed_artifact_keys.capacity * @sizeOf([]const u8),
                self.target_hints.capacity * @sizeOf(TargetHint),
            };
            var largest: usize = 0;
            for (capacities, 0..) |bytes, i| if (bytes > capacities[largest]) {
                largest = i;
            };
            switch (largest) {
                0 => self.changed_doc_keys.clearAndFree(alloc),
                1 => self.deleted_doc_keys.clearAndFree(alloc),
                2 => self.overwritten_doc_keys.clearAndFree(alloc),
                3 => self.changed_artifact_keys.clearAndFree(alloc),
                4 => self.target_hints.clearAndFree(alloc),
                else => unreachable,
            }
        }
    }

    fn reset(self: *BorrowedBinaryRecordScratch) void {
        self.changed_doc_keys.clearRetainingCapacity();
        self.deleted_doc_keys.clearRetainingCapacity();
        self.overwritten_doc_keys.clearRetainingCapacity();
        self.changed_artifact_keys.clearRetainingCapacity();
        self.target_hints.clearRetainingCapacity();
    }
};

const binary_magic = "CJ2\x00";
const binary_header_size = binary_magic.len + @sizeOf(u16) + @sizeOf(u64) + 2;
const FieldMask = packed struct(u8) {
    changed_doc_keys: bool = false,
    deleted_doc_keys: bool = false,
    overwritten_doc_keys: bool = false,
    changed_artifact_keys: bool = false,
    _padding: u4 = 0,
};

pub fn deinitRecord(alloc: Allocator, record: *Record) void {
    for (record.changed_doc_keys) |key| alloc.free(key);
    if (record.changed_doc_keys.len > 0) alloc.free(record.changed_doc_keys);

    for (record.deleted_doc_keys) |key| alloc.free(key);
    if (record.deleted_doc_keys.len > 0) alloc.free(record.deleted_doc_keys);

    for (record.overwritten_doc_keys) |key| alloc.free(key);
    if (record.overwritten_doc_keys.len > 0) alloc.free(record.overwritten_doc_keys);

    for (record.changed_artifact_keys) |key| alloc.free(key);
    if (record.changed_artifact_keys.len > 0) alloc.free(record.changed_artifact_keys);

    freeTargetHintsIfOwned(alloc, record.target_hints);
    record.* = undefined;
}

fn appendUniqueStringIndexed(alloc: Allocator, list: *std.ArrayListUnmanaged([]const u8), seen: *std.StringHashMapUnmanaged(void), value: []const u8) !void {
    if (seen.contains(value)) return;
    const owned = try alloc.dupe(u8, value);
    errdefer alloc.free(owned);
    try seen.put(alloc, owned, {});
    errdefer _ = seen.remove(owned);
    try list.append(alloc, owned);
}

/// Metadata in the existing journal key list, outside the document and
/// artifact keyspaces. Older workers retain the ordinary document wake.
/// Older scoped records carried a document in every output key. New
/// records pair one producer list with each changed document, in order.
const producer_prefix = "\x00\x00__source_replay_v1__:";
const admission_prefix = "\x00\x00__index_replay_v1__:";
const selection_prefix = "\x00\x00__producer_replay_v2__:";
// Only explicit direct replay may replace a current provider result.
// Index/graph backfill shares the queue but never carries such authority.
const model_prefix = "\x00\x00__model_replay_v1__:";
const revisioned_model_prefix = "\x00\x00__model_replay_v2__:";
pub const ModelTarget = @import("../types.zig").ModelRotation.InvocationTarget;

fn isSelection(key: []const u8) bool {
    return std.mem.startsWith(u8, key, selection_prefix) or std.mem.startsWith(u8, key, model_prefix) or std.mem.startsWith(u8, key, revisioned_model_prefix);
}

pub fn isEnrichmentReplayKey(key: []const u8) bool {
    return internal_keys.isAssetReprocessReceiptKey(key) or isSelection(key) or
        std.mem.startsWith(u8, key, producer_prefix) or std.mem.startsWith(u8, key, admission_prefix);
}

pub const ReplayProducer = struct {
    document: []const u8,
    name: []const u8,
    // Only receipt recovery carries a consumer. Admission selects outputs but
    // retains normal generation and fingerprint checks for missing or stale data.
    index: ?[]const u8,

    pub fn decode(key: []const u8) !?ReplayProducer {
        const admission = std.mem.startsWith(u8, key, admission_prefix);
        if (!admission and !std.mem.startsWith(u8, key, producer_prefix)) return null;
        const raw = key[if (admission) admission_prefix.len else producer_prefix.len..];
        if (raw.len < 8) return error.InvalidBinaryRecord;
        const doc_size = std.mem.readInt(u32, raw[0..4], .little);
        const name_size = std.mem.readInt(u32, raw[4..8], .little);
        if (doc_size >= raw.len - 8 or name_size == 0) return error.InvalidBinaryRecord;
        const rest = raw[8 + @as(usize, doc_size) ..];
        if (if (admission) name_size != rest.len else name_size >= rest.len) return error.InvalidBinaryRecord;
        return .{ .document = raw[8..][0..doc_size], .name = rest[0..name_size], .index = if (admission) null else rest[name_size..] };
    }

    pub fn encode(self: ReplayProducer, alloc: Allocator) ![]u8 {
        var sizes: [8]u8 = undefined;
        std.mem.writeInt(u32, sizes[0..4], std.math.cast(u32, self.document.len) orelse return error.InvalidBatchRequest, .little);
        std.mem.writeInt(u32, sizes[4..8], std.math.cast(u32, self.name.len) orelse return error.InvalidBatchRequest, .little);
        if (self.name.len == 0) return error.InvalidBatchRequest;
        const index = self.index orelse return std.mem.concat(alloc, u8, &.{ admission_prefix, &sizes, self.document, self.name });
        if (index.len == 0) return error.InvalidBatchRequest;
        return std.mem.concat(alloc, u8, &.{ producer_prefix, &sizes, self.document, self.name, index });
    }
};

/// One scoped record has a single optional consumer. Each document has
/// a nonempty, length-delimited list of output names. No borrowed string
/// survives the journal callback.
pub const ReplaySelections = struct {
    cursor: BinaryCursor,
    index: ?[]const u8,
    // A page stores the producer, deployment and authority once. Only
    // the digest changes per document. Outputs borrow this scratch until
    // the next row, then retain a copy in their document group's arena.
    model: ?struct { name: []const u8, target: ModelTarget } = null,

    fn present(record: Record) bool {
        return record.changed_artifact_keys.len != 0 and isSelection(record.changed_artifact_keys[0]);
    }

    pub fn open(record: Record) !?ReplaySelections {
        if (!present(record)) return null;
        if (record.changed_artifact_keys.len != 1 or record.changed_doc_keys.len == 0) return error.InvalidBinaryRecord;
        const key = record.changed_artifact_keys[0];
        const revisioned = std.mem.startsWith(u8, key, revisioned_model_prefix);
        const direct = revisioned or std.mem.startsWith(u8, key, model_prefix);
        var cursor = BinaryCursor{ .raw = key, .index = if (direct) model_prefix.len else selection_prefix.len };
        if (direct) {
            const generation = try cursor.readInt(u64);
            const epoch = try cursor.readInt(u64);
            const revision = if (revisioned) try cursor.readInt(u64) else 0;
            if (revisioned and (epoch == 0 or revision == 0)) return error.InvalidBinaryRecord;
            const start = cursor.index;
            const name = try cursor.readBytes(try cursor.readInt(u32));
            // Epoch zero identifies a local deployment. It is never a
            // valid ordered command or an unversioned local selection.
            if ((epoch == 0 and generation == 0) or generation > std.math.maxInt(i64) or name.len == 0 or cursor.remaining() != record.changed_doc_keys.len *| 32) return error.InvalidBinaryRecord;
            return .{ .cursor = cursor, .index = null, .model = .{
                .name = key[start..cursor.index],
                .target = .{ .generation = generation, .epoch = epoch, .catalog_revision = revision, .digest = undefined },
            } };
        }
        const index = try cursor.readBytes(try cursor.readInt(u32));
        return .{ .cursor = cursor, .index = if (index.len == 0) null else index };
    }

    pub fn next(self: *@This(), doc: []const u8, last: bool) !Outputs {
        if (self.model) |*model| {
            model.target.digest = (try self.cursor.readBytes(32))[0..32].*;
            if (last != (self.cursor.remaining() == 0)) return error.InvalidBinaryRecord;
            return .{ .cursor = .{ .raw = model.name }, .document = doc, .index = null, .model = &model.target };
        }
        const bytes = try self.cursor.readBytes(try self.cursor.readInt(u32));
        if (bytes.len == 0 or last != (self.cursor.remaining() == 0)) return error.InvalidBinaryRecord;
        return .{ .cursor = .{ .raw = bytes }, .document = doc, .index = self.index };
    }

    pub const Outputs = struct {
        cursor: BinaryCursor,
        document: []const u8,
        index: ?[]const u8,
        model: ?*const ModelTarget = null,

        pub fn count(self: @This()) !u32 {
            var row = self;
            var n: u32 = 0;
            while (try row.next()) |_| n += 1;
            return n;
        }

        /// The map for a new row can borrow all names and its one owner
        /// from one allocation in the row's arena. The document stays
        /// borrowed only during iteration.
        pub fn retain(self: *@This(), a: Allocator) !void {
            if (self.model) |target| {
                const buf = try a.alignedAlloc(u8, .of(ModelTarget), @sizeOf(ModelTarget) + self.cursor.raw.len);
                const owned: *ModelTarget = @ptrCast(buf.ptr);
                owned.* = target.*;
                self.model = owned;
                const name = buf[@sizeOf(ModelTarget)..];
                @memcpy(name, self.cursor.raw);
                self.cursor.raw = name;
                return;
            }
            const header = self.index orelse "";
            const raw = try std.mem.concat(a, u8, &.{ header, self.cursor.raw });
            self.cursor.raw = raw[header.len..];
            if (self.index != null) self.index = raw[0..header.len];
        }

        pub fn next(self: *@This()) !?ReplayProducer {
            if (self.cursor.remaining() == 0) return null;
            const name = try self.cursor.readBytes(try self.cursor.readInt(u32));
            if (name.len == 0 or (self.model != null and self.cursor.remaining() != 0)) return error.InvalidBinaryRecord;
            return .{ .document = self.document, .name = name, .index = self.index };
        }
    };
};

/// Encode the selected keys before taking the writer. The replicated
/// request already validated uniqueness, key lengths and the page budget.
/// Only the local replay sequence is assigned under the apply lock.
pub fn prepareModelReplay(alloc: Allocator, name: []const u8, epoch: u64, page: @import("../artifact_publication.zig").InvocationPage) ![]u8 {
    const rows = page.rows;
    const revisioned = page.catalog_revision != 0;
    if (revisioned and epoch == 0) return error.InvalidBatchRequest;
    const header: usize = if (revisioned) 24 else 16;
    const selection_size = model_prefix.len + header + 4 + name.len + rows.len * 32;
    var size = binary_header_size + 4 + 8 + selection_size;
    for (rows) |row| size += 4 + row.document.len;
    var payload = try std.ArrayList(u8).initCapacity(alloc, size);
    errdefer payload.deinit(alloc);
    try encodeHeader(&payload, alloc, .{ .target_hints = &.{.enrichment} }, .{ .changed_doc_keys = true, .changed_artifact_keys = true });
    try appendInt(&payload, alloc, u32, @intCast(rows.len));
    for (rows) |row| {
        try appendInt(&payload, alloc, u32, @intCast(row.document.len));
        try payload.appendSlice(alloc, row.document);
    }
    try appendInt(&payload, alloc, u32, 1);
    try appendInt(&payload, alloc, u32, @intCast(selection_size));
    try payload.appendSlice(alloc, if (revisioned) revisioned_model_prefix else model_prefix);
    try appendInt(&payload, alloc, u64, page.generation);
    try appendInt(&payload, alloc, u64, epoch);
    if (revisioned) try appendInt(&payload, alloc, u64, page.catalog_revision);
    try appendInt(&payload, alloc, u32, @intCast(name.len));
    try payload.appendSlice(alloc, name);
    for (rows) |*row| try payload.appendSlice(alloc, &row.target);
    std.debug.assert(payload.items.len == size);
    return payload.toOwnedSlice(alloc);
}

/// Refs arrive grouped by primary row. Size the two lists before taking
/// the writer. Repeated outputs borrow the primary key, however long it is.
/// Ordinary vector catch-up retains its historical document-only payload.
pub fn prepareProducerReplay(arena: *std.heap.ArenaAllocator, refs: []const @import("../enrichment/enrichment_types.zig").GeneratedEnrichmentRef, scope: union(enum) { document, producers: ?[]const u8, model: *const ModelTarget }) ![]u8 {
    const alloc = arena.allocator();
    var previous: ?[]const u8 = null;
    const prefix = selection_prefix;
    const index: []const u8 = switch (scope) {
        .producers => |owner| owner orelse "",
        .model => |target| {
            if (refs.len != 1 or refs[0].kind != .asset or refs[0].doc_key.len > std.math.maxInt(u32)) return error.InvalidBatchRequest;
            const name = @import("../enrichment/enrichment_types.zig").generatedOutputName(refs[0]);
            if (name.len == 0 or name.len > 1024 * 1024) return error.InvalidBatchRequest;
            return prepareModelReplay(alloc, name, target.epoch, .{
                .generation = target.generation,
                .catalog_revision = target.catalog_revision,
                .rows = &.{.{ .document = refs[0].doc_key, .target = target.digest }},
            });
        },
        .document => "",
    };
    if (scope == .producers and scope.producers != null and index.len == 0) return error.InvalidBatchRequest;
    var count: usize = 0;
    var selection_size = prefix.len + @sizeOf(u32) +| index.len;
    var document_size: usize = binary_header_size + @sizeOf(u32);
    for (refs) |ref| {
        if (previous == null or !std.mem.eql(u8, previous.?, ref.doc_key)) {
            if (ref.doc_key.len > std.math.maxInt(u32)) return error.InvalidBatchRequest;
            previous = ref.doc_key;
            count += 1;
            document_size = try std.math.add(usize, document_size, @sizeOf(u32) +| ref.doc_key.len);
            selection_size +|= @sizeOf(u32);
        }
        if (scope == .document) continue;
        const name = @import("../enrichment/enrichment_types.zig").generatedOutputName(ref);
        if (name.len == 0) return error.InvalidBatchRequest;
        selection_size +|= @sizeOf(u32) +| name.len;
    }
    if (count == 0 or count > std.math.maxInt(u32)) return error.InvalidBatchRequest;
    const scoped = scope != .document;
    if (scoped and selection_size > std.math.maxInt(u32)) return error.InvalidBatchRequest;
    const size = try std.math.add(usize, document_size, if (scoped) 2 * @sizeOf(u32) +| selection_size else 0);
    var payload = try std.ArrayList(u8).initCapacity(alloc, size);
    try encodeHeader(&payload, alloc, .{ .target_hints = &.{.enrichment} }, .{ .changed_doc_keys = true, .changed_artifact_keys = scoped });
    try appendInt(&payload, alloc, u32, @intCast(count));
    // Fill both sections in a single pass over the refs. Reserving the
    // exact encoded lengths above keeps this document slice stable.
    var documents: std.Io.Writer = .fixed(try payload.addManyAsSlice(alloc, document_size - payload.items.len));
    if (scoped) {
        try appendInt(&payload, alloc, u32, 1);
        try appendInt(&payload, alloc, u32, @intCast(selection_size));
        try payload.appendSlice(alloc, prefix);
        try appendInt(&payload, alloc, u32, @intCast(index.len));
        try payload.appendSlice(alloc, index);
    }
    var i: usize = 0;
    while (i < refs.len) {
        const doc = refs[i].doc_key;
        try documents.writeInt(u32, @intCast(doc.len), .little);
        try documents.writeAll(doc);
        const pos = payload.items.len;
        if (scoped) try appendInt(&payload, alloc, u32, 0);
        while (i < refs.len and std.mem.eql(u8, refs[i].doc_key, doc)) : (i += 1) {
            if (!scoped) continue;
            const name = @import("../enrichment/enrichment_types.zig").generatedOutputName(refs[i]);
            try appendInt(&payload, alloc, u32, @intCast(name.len));
            try payload.appendSlice(alloc, name);
        }
        if (scoped) std.mem.writeInt(u32, payload.items[pos..][0..4], @intCast(payload.items.len - pos - 4), .little);
    }
    std.debug.assert(documents.end == documents.buffer.len);
    std.debug.assert(payload.items.len == size);
    return payload.items;
}

pub fn recordFromDerivedBatch(alloc: Allocator, batch: derived_types.DerivedBatch, sequence: u64) !Record {
    var changed_doc_keys_seen = std.StringHashMapUnmanaged(void).empty;
    defer changed_doc_keys_seen.deinit(alloc);
    var changed_doc_keys = std.ArrayListUnmanaged([]const u8).empty;
    errdefer {
        for (changed_doc_keys.items) |key| alloc.free(key);
        changed_doc_keys.deinit(alloc);
    }
    var deleted_doc_keys_seen = std.StringHashMapUnmanaged(void).empty;
    defer deleted_doc_keys_seen.deinit(alloc);
    var deleted_doc_keys = std.ArrayListUnmanaged([]const u8).empty;
    errdefer {
        for (deleted_doc_keys.items) |key| alloc.free(key);
        deleted_doc_keys.deinit(alloc);
    }
    var overwritten_doc_keys_seen = std.StringHashMapUnmanaged(void).empty;
    defer overwritten_doc_keys_seen.deinit(alloc);
    var overwritten_doc_keys = std.ArrayListUnmanaged([]const u8).empty;
    errdefer {
        for (overwritten_doc_keys.items) |key| alloc.free(key);
        overwritten_doc_keys.deinit(alloc);
    }
    var changed_artifact_keys_seen = std.StringHashMapUnmanaged(void).empty;
    defer changed_artifact_keys_seen.deinit(alloc);
    var changed_artifact_keys = std.ArrayListUnmanaged([]const u8).empty;
    errdefer {
        for (changed_artifact_keys.items) |key| alloc.free(key);
        changed_artifact_keys.deinit(alloc);
    }
    var target_hints = std.ArrayListUnmanaged(TargetHint).empty;
    errdefer target_hints.deinit(alloc);

    for (batch.documents) |doc| {
        if (doc.action == .upsert) try appendUniqueStringIndexed(alloc, &changed_doc_keys, &changed_doc_keys_seen, doc.key);
        if (doc.action == .upsert) {
            try appendUniqueHintAlloc(alloc, &target_hints, .dense_vector);
            try appendUniqueHintAlloc(alloc, &target_hints, .sparse_vector);
            try appendUniqueHintAlloc(alloc, &target_hints, .algebraic);
        }
        for (doc.targets) |target| {
            switch (target.kind) {
                .full_text => try target_hints.append(alloc, .full_text),
                .dense_vector => try target_hints.append(alloc, .dense_vector),
                .sparse_vector => try target_hints.append(alloc, .sparse_vector),
                .graph => try target_hints.append(alloc, .graph),
                .algebraic => try target_hints.append(alloc, .algebraic),
            }
        }
    }
    for (batch.deleted_keys) |key| try appendUniqueStringIndexed(alloc, &deleted_doc_keys, &deleted_doc_keys_seen, key);
    for (batch.overwritten_doc_keys) |key| try appendUniqueStringIndexed(alloc, &overwritten_doc_keys, &overwritten_doc_keys_seen, key);
    if (batch.deleted_keys.len > 0) {
        try appendUniqueHintAlloc(alloc, &target_hints, .full_text);
        try appendUniqueHintAlloc(alloc, &target_hints, .dense_vector);
        try appendUniqueHintAlloc(alloc, &target_hints, .sparse_vector);
        try appendUniqueHintAlloc(alloc, &target_hints, .algebraic);
        try appendUniqueHintAlloc(alloc, &target_hints, .graph);
    }
    if (batch.overwritten_doc_keys.len > 0) {
        try appendUniqueHintAlloc(alloc, &target_hints, .full_text);
        try appendUniqueHintAlloc(alloc, &target_hints, .dense_vector);
        try appendUniqueHintAlloc(alloc, &target_hints, .sparse_vector);
        try appendUniqueHintAlloc(alloc, &target_hints, .algebraic);
    }
    for (batch.changed_artifact_keys) |key| try appendUniqueStringIndexed(alloc, &changed_artifact_keys, &changed_artifact_keys_seen, key);
    for (batch.changed_artifact_keys) |key| {
        if (internal_keys.isGraphEdgeArtifactKey(key)) {
            try appendUniqueHintAlloc(alloc, &target_hints, .graph);
        } else if (internal_keys.isChunkArtifactRecordKey(key)) {
            try appendUniqueHintAlloc(alloc, &target_hints, .full_text);
            try appendUniqueHintAlloc(alloc, &target_hints, .graph);
        } else if (internal_keys.isAssetArtifactKey(key)) {
            try appendUniqueHintAlloc(alloc, &target_hints, .graph);
            try appendUniqueHintAlloc(alloc, &target_hints, .resolution);
            // Asset health is durable metadata for every serving consumer,
            // even when the manifest itself has no indexable rows/edges.
            try appendUniqueHintAlloc(alloc, &target_hints, .full_text);
            try appendUniqueHintAlloc(alloc, &target_hints, .dense_vector);
            try appendUniqueHintAlloc(alloc, &target_hints, .sparse_vector);
            try appendUniqueHintAlloc(alloc, &target_hints, .algebraic);
        } else if (internal_keys.isResolutionArtifactKey(key)) {
            // The resolution stage journals its output; wake the graph
            // materializer for doc->entity provenance edges and the promoter so
            // it upserts the canonical entity documents for the resolved
            // mentions. The resolution stage itself also re-consumes the key:
            // compositional event identity composes sibling canonical keys, so
            // a committed resolution re-drives the OTHER resolvers over the
            // same source artifact (byte-stable recomputes publish no new
            // resolution record, so the fan-back terminates).
            try appendUniqueHintAlloc(alloc, &target_hints, .graph);
            try appendUniqueHintAlloc(alloc, &target_hints, .promotion);
            try appendUniqueHintAlloc(alloc, &target_hints, .resolution);
        } else if (internal_keys.isEmbeddingArtifactKey(key) or internal_keys.isDerivedEmbeddingArtifactKey(key)) {
            try appendUniqueHintAlloc(alloc, &target_hints, .dense_vector);
            try appendUniqueHintAlloc(alloc, &target_hints, .sparse_vector);
        }
    }

    if (batch.dense_embeddings.len > 0) try appendUniqueHintAlloc(alloc, &target_hints, .dense_vector);
    for (batch.dense_embeddings) |embedding| {
        if (embedding.artifact_key) |artifact_key| try appendUniqueStringIndexed(alloc, &changed_artifact_keys, &changed_artifact_keys_seen, artifact_key);
    }

    if (batch.sparse_embeddings.len > 0) try appendUniqueHintAlloc(alloc, &target_hints, .sparse_vector);
    for (batch.sparse_embeddings) |embedding| {
        if (embedding.artifact_key) |artifact_key| try appendUniqueStringIndexed(alloc, &changed_artifact_keys, &changed_artifact_keys_seen, artifact_key);
    }

    if (batch.graph_doc_clears.len > 0 or batch.graph_writes.len > 0 or batch.graph_deletes.len > 0) {
        try appendUniqueHintAlloc(alloc, &target_hints, .graph);
    }
    // Only document upserts above supply primary rows. Graph replay reads
    // artifact identities, including tombstones for cleared edges. Adding
    // the owner here makes a sibling text upsert wait for a nonexistent row.
    for (batch.graph_writes) |write| {
        const artifact_key = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, if (write.owner_document.len > 0) write.owner_document else if (write.owner.len > 0) write.owner else write.source, write.index_name, write.edge_type, write.target, write.source, write.edge_id);
        defer alloc.free(artifact_key);
        try appendUniqueStringIndexed(alloc, &changed_artifact_keys, &changed_artifact_keys_seen, artifact_key);
    }
    for (batch.graph_deletes) |delete| {
        const artifact_key = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, if (delete.owner_document.len > 0) delete.owner_document else if (delete.owner.len > 0) delete.owner else delete.source, delete.index_name, delete.edge_type, delete.target, delete.source, delete.edge_id);
        defer alloc.free(artifact_key);
        try appendUniqueStringIndexed(alloc, &changed_artifact_keys, &changed_artifact_keys_seen, artifact_key);
    }

    if (batch.generated_enrichment_refs.len > 0) try appendUniqueHintAlloc(alloc, &target_hints, .enrichment);
    for (batch.generated_enrichment_refs) |ref| {
        try appendUniqueStringIndexed(alloc, &changed_doc_keys, &changed_doc_keys_seen, ref.doc_key);
    }

    // Transfer each list into a record that already has a cleanup owner.
    // Later shrinking allocations may fail after earlier fields transferred.
    var record: Record = .{ .sequence = sequence };
    errdefer deinitRecord(alloc, &record);
    record.changed_doc_keys = try changed_doc_keys.toOwnedSlice(alloc);
    record.deleted_doc_keys = try deleted_doc_keys.toOwnedSlice(alloc);
    record.overwritten_doc_keys = try overwritten_doc_keys.toOwnedSlice(alloc);
    record.changed_artifact_keys = try changed_artifact_keys.toOwnedSlice(alloc);
    record.target_hints = try target_hints.toOwnedSlice(alloc);
    return record;
}

/// Build the normal key lists from a derived batch while explicitly narrowing
/// which consumers should observe the record. The copied hint slice follows
/// `Record` ownership and is released by `deinitRecord`.
pub fn recordFromDerivedBatchWithTargetHints(
    alloc: Allocator,
    batch: derived_types.DerivedBatch,
    sequence: u64,
    target_hints: []const TargetHint,
) !Record {
    var record = try recordFromDerivedBatch(alloc, batch, sequence);
    errdefer deinitRecord(alloc, &record);
    freeTargetHintsIfOwned(alloc, record.target_hints);
    record.target_hints = &.{};
    record.target_hints = try alloc.dupe(TargetHint, target_hints);
    return record;
}

fn appendUniqueHintAlloc(alloc: Allocator, list: *std.ArrayListUnmanaged(TargetHint), hint: TargetHint) !void {
    for (list.items) |existing| {
        if (existing == hint) return;
    }
    try list.append(alloc, hint);
}

fn encodeHeader(payload: *std.ArrayListUnmanaged(u8), alloc: Allocator, record: Record, fields: FieldMask) !void {
    try payload.appendSlice(alloc, binary_magic);
    try appendInt(payload, alloc, u16, record.version);
    try appendInt(payload, alloc, u64, record.sequence);
    try payload.append(alloc, hintMask(record.target_hints));
    try payload.append(alloc, @bitCast(fields));
}

/// Exact encoded length for one nonempty list of changed documents.
pub fn changedDocumentsSize(count: usize, key_bytes: usize) usize {
    return binary_header_size + @sizeOf(u32) * (count + 1) + key_bytes;
}

pub fn encodeRecord(alloc: Allocator, record: Record) ![]u8 {
    var payload = std.ArrayListUnmanaged(u8).empty;
    errdefer payload.deinit(alloc);

    const field_mask = FieldMask{
        .changed_doc_keys = record.changed_doc_keys.len > 0,
        .deleted_doc_keys = record.deleted_doc_keys.len > 0,
        .overwritten_doc_keys = record.overwritten_doc_keys.len > 0,
        .changed_artifact_keys = record.changed_artifact_keys.len > 0,
    };

    try encodeHeader(&payload, alloc, record, field_mask);

    if (field_mask.changed_doc_keys) try encodeStringList(&payload, alloc, record.changed_doc_keys);
    if (field_mask.deleted_doc_keys) try encodeStringList(&payload, alloc, record.deleted_doc_keys);
    if (field_mask.overwritten_doc_keys) try encodeStringList(&payload, alloc, record.overwritten_doc_keys);
    if (field_mask.changed_artifact_keys) try encodeStringList(&payload, alloc, record.changed_artifact_keys);

    return try payload.toOwnedSlice(alloc);
}

pub fn decodeRecord(alloc: Allocator, raw: []const u8) !DecodedRecord {
    if (looksLikeBinaryRecord(raw)) {
        return .{
            .alloc = alloc,
            .record = try decodeBinaryRecord(alloc, raw),
            .parsed = null,
        };
    }
    const parsed = try record_reader.parseFromSlice(Record, alloc, raw, .{ .ignore_unknown_fields = true });
    return .{
        .alloc = alloc,
        .record = parsed.value,
        .parsed = parsed,
    };
}

/// Finalize an exclusively owned record prepared by encodeRecord(sequence=0).
/// Key-list allocation/encoding can precede the serialized commit section;
/// the reservation is assigned once, immediately before atomic persistence.
pub fn finalizePreparedRecordSequence(raw: []u8, sequence: u64) !void {
    const offset = binary_magic.len + @sizeOf(u16);
    if (sequence == 0 or raw.len < offset + @sizeOf(u64) + 2 or
        !std.mem.eql(u8, raw[0..binary_magic.len], binary_magic) or
        std.mem.readInt(u16, raw[binary_magic.len..][0..2], .little) != 1 or
        std.mem.readInt(u64, raw[offset..][0..8], .little) != 0) return error.InvalidBatchRequest;
    std.mem.writeInt(u64, raw[offset..][0..8], sequence, .little);
}

test "ordered artifact inventory prepared replay assigns sequence exactly once" {
    const alloc = std.testing.allocator;
    const raw = try encodeRecord(alloc, .{ .changed_artifact_keys = &.{"binary\xffkey"}, .target_hints = &.{.dense_vector} });
    defer alloc.free(raw);
    try finalizePreparedRecordSequence(raw, 9);
    var decoded = try decodeRecord(alloc, raw);
    defer decoded.deinit();
    try std.testing.expectEqual(@as(u64, 9), decoded.record.sequence);
    try std.testing.expectEqualStrings("binary\xffkey", decoded.record.changed_artifact_keys[0]);
    try std.testing.expectError(error.InvalidBatchRequest, finalizePreparedRecordSequence(raw, 10));
}

fn looksLikeEncodedRecord(raw: []const u8) bool {
    if (looksLikeBinaryRecord(raw)) return true;
    const trimmed = std.mem.trim(u8, raw, &std.ascii.whitespace);
    return trimmed.len > 0 and trimmed[0] == '{';
}

pub fn looksLikeBinaryRecord(raw: []const u8) bool {
    return raw.len >= binary_magic.len and std.mem.eql(u8, raw[0..binary_magic.len], binary_magic);
}

fn hintMask(hints: []const TargetHint) u8 {
    var mask: u8 = 0;
    for (hints) |hint| {
        const bit: u3 = @intCast(@backingInt(hint));
        mask |= (@as(u8, 1) << bit);
    }
    return mask;
}

pub fn singleHintMask(hint: TargetHint) u8 {
    const bit: u3 = @intCast(@backingInt(hint));
    return (@as(u8, 1) << bit);
}

pub fn encodedRecordHintMask(raw: []const u8) !u8 {
    var input = try LaneInput.init(std.heap.page_allocator, raw, 0);
    defer input.deinit(std.heap.page_allocator);
    return input.mask;
}

/// Binary records borrow the original bytes and need only a header read.
/// For legacy JSON, inspect the hints once. Normalize only when a selected
/// lane needs a payload, before admission measures its maximum encoded size.
pub const LaneInput = struct {
    mask: u8,
    bytes: []const u8,
    owned: bool = false,

    pub fn init(alloc: Allocator, raw: []const u8, project_mask: u8) !LaneInput {
        if (looksLikeBinaryRecord(raw)) {
            const offset = binary_magic.len + @sizeOf(u16) + @sizeOf(u64);
            if (raw.len <= offset) return error.EndOfStream;
            return .{ .mask = raw[offset], .bytes = raw };
        }
        var legacy = try decodeRecord(alloc, raw);
        defer legacy.deinit();
        const mask = hintMask(legacy.record.target_hints);
        if (mask & project_mask == 0) return .{ .mask = mask, .bytes = raw };
        return .{ .mask = mask, .bytes = try encodeRecord(alloc, legacy.record), .owned = true };
    }

    /// Opaque entries without readable hints belong to the all lane only.
    /// An allocation failure must never silently drop a valid record's hints.
    pub fn forAppend(alloc: Allocator, raw: []const u8, copy_lanes: bool) !LaneInput {
        const opaque_entry: LaneInput = .{ .mask = 0, .bytes = raw };
        if (!looksLikeEncodedRecord(raw)) return opaque_entry;
        return init(alloc, raw, if (copy_lanes) 0xff else 0) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return opaque_entry,
        };
    }

    pub fn deinit(self: *LaneInput, alloc: Allocator) void {
        if (self.owned) alloc.free(self.bytes);
        self.* = undefined;
    }
};

fn decodeHintMask(alloc: Allocator, mask: u8) ![]TargetHint {
    var count: usize = 0;
    if ((mask & (@as(u8, 1) << @backingInt(TargetHint.enrichment))) != 0) count += 1;
    if ((mask & (@as(u8, 1) << @backingInt(TargetHint.full_text))) != 0) count += 1;
    if ((mask & (@as(u8, 1) << @backingInt(TargetHint.dense_vector))) != 0) count += 1;
    if ((mask & (@as(u8, 1) << @backingInt(TargetHint.sparse_vector))) != 0) count += 1;
    if ((mask & (@as(u8, 1) << @backingInt(TargetHint.graph))) != 0) count += 1;
    if ((mask & (@as(u8, 1) << @backingInt(TargetHint.algebraic))) != 0) count += 1;
    if ((mask & (@as(u8, 1) << @backingInt(TargetHint.resolution))) != 0) count += 1;
    if ((mask & (@as(u8, 1) << @backingInt(TargetHint.promotion))) != 0) count += 1;
    if (count == 0) return &.{};

    const hints = try alloc.alloc(TargetHint, count);
    var index: usize = 0;
    if ((mask & (@as(u8, 1) << @backingInt(TargetHint.enrichment))) != 0) {
        hints[index] = .enrichment;
        index += 1;
    }
    if ((mask & (@as(u8, 1) << @backingInt(TargetHint.full_text))) != 0) {
        hints[index] = .full_text;
        index += 1;
    }
    if ((mask & (@as(u8, 1) << @backingInt(TargetHint.dense_vector))) != 0) {
        hints[index] = .dense_vector;
        index += 1;
    }
    if ((mask & (@as(u8, 1) << @backingInt(TargetHint.sparse_vector))) != 0) {
        hints[index] = .sparse_vector;
        index += 1;
    }
    if ((mask & (@as(u8, 1) << @backingInt(TargetHint.graph))) != 0) {
        hints[index] = .graph;
        index += 1;
    }
    if ((mask & (@as(u8, 1) << @backingInt(TargetHint.algebraic))) != 0) {
        hints[index] = .algebraic;
        index += 1;
    }
    if ((mask & (@as(u8, 1) << @backingInt(TargetHint.resolution))) != 0) {
        hints[index] = .resolution;
        index += 1;
    }
    if ((mask & (@as(u8, 1) << @backingInt(TargetHint.promotion))) != 0) {
        hints[index] = .promotion;
        index += 1;
    }
    return hints;
}

const enrichment_hint_slice = [_]TargetHint{.enrichment};
const full_text_hint_slice = [_]TargetHint{.full_text};
const dense_vector_hint_slice = [_]TargetHint{.dense_vector};
const sparse_vector_hint_slice = [_]TargetHint{.sparse_vector};
const graph_hint_slice = [_]TargetHint{.graph};
const algebraic_hint_slice = [_]TargetHint{.algebraic};
const resolution_hint_slice = [_]TargetHint{.resolution};
const promotion_hint_slice = [_]TargetHint{.promotion};

fn targetHintsAreStaticSingleton(target_hints: []const TargetHint) bool {
    if (target_hints.len != 1) return false;
    return target_hints.ptr == enrichment_hint_slice[0..].ptr or
        target_hints.ptr == full_text_hint_slice[0..].ptr or
        target_hints.ptr == dense_vector_hint_slice[0..].ptr or
        target_hints.ptr == sparse_vector_hint_slice[0..].ptr or
        target_hints.ptr == graph_hint_slice[0..].ptr or
        target_hints.ptr == algebraic_hint_slice[0..].ptr or
        target_hints.ptr == resolution_hint_slice[0..].ptr or
        target_hints.ptr == promotion_hint_slice[0..].ptr;
}

fn freeTargetHintsIfOwned(alloc: Allocator, target_hints: []const TargetHint) void {
    if (target_hints.len == 0 or targetHintsAreStaticSingleton(target_hints)) return;
    alloc.free(target_hints);
}

fn decodeHintMaskBorrowed(alloc: Allocator, mask: u8) ![]const TargetHint {
    if (mask == 0) return &.{};
    if (std.math.isPowerOfTwo(mask)) {
        return switch (mask) {
            singleHintMask(.enrichment) => enrichment_hint_slice[0..],
            singleHintMask(.full_text) => full_text_hint_slice[0..],
            singleHintMask(.dense_vector) => dense_vector_hint_slice[0..],
            singleHintMask(.sparse_vector) => sparse_vector_hint_slice[0..],
            singleHintMask(.graph) => graph_hint_slice[0..],
            singleHintMask(.algebraic) => algebraic_hint_slice[0..],
            singleHintMask(.resolution) => resolution_hint_slice[0..],
            singleHintMask(.promotion) => promotion_hint_slice[0..],
            else => return error.InvalidBinaryRecord,
        };
    }
    return try decodeHintMask(alloc, mask);
}

fn appendHintIfPresent(out: *std.ArrayListUnmanaged(TargetHint), hint: TargetHint, mask: u8) void {
    if ((mask & singleHintMask(hint)) == 0) return;
    out.appendAssumeCapacity(hint);
}

fn decodeHintMaskBorrowedScratch(
    alloc: Allocator,
    mask: u8,
    scratch: *BorrowedBinaryRecordScratch,
) ![]const TargetHint {
    if (mask == 0) return &.{};
    if (std.math.isPowerOfTwo(mask)) {
        return switch (mask) {
            singleHintMask(.enrichment) => enrichment_hint_slice[0..],
            singleHintMask(.full_text) => full_text_hint_slice[0..],
            singleHintMask(.dense_vector) => dense_vector_hint_slice[0..],
            singleHintMask(.sparse_vector) => sparse_vector_hint_slice[0..],
            singleHintMask(.graph) => graph_hint_slice[0..],
            singleHintMask(.algebraic) => algebraic_hint_slice[0..],
            singleHintMask(.resolution) => resolution_hint_slice[0..],
            singleHintMask(.promotion) => promotion_hint_slice[0..],
            else => return error.InvalidBinaryRecord,
        };
    }

    const count: usize = @popCount(mask);
    try scratch.target_hints.ensureTotalCapacity(alloc, count);
    appendHintIfPresent(&scratch.target_hints, .enrichment, mask);
    appendHintIfPresent(&scratch.target_hints, .full_text, mask);
    appendHintIfPresent(&scratch.target_hints, .dense_vector, mask);
    appendHintIfPresent(&scratch.target_hints, .sparse_vector, mask);
    appendHintIfPresent(&scratch.target_hints, .graph, mask);
    appendHintIfPresent(&scratch.target_hints, .algebraic, mask);
    appendHintIfPresent(&scratch.target_hints, .resolution, mask);
    appendHintIfPresent(&scratch.target_hints, .promotion, mask);
    return scratch.target_hints.items;
}

fn appendInt(payload: *std.ArrayListUnmanaged(u8), alloc: Allocator, comptime T: type, value: T) !void {
    var buf: [@sizeOf(T)]u8 = undefined;
    std.mem.writeInt(T, &buf, value, .little);
    try payload.appendSlice(alloc, &buf);
}

fn encodeStringList(payload: *std.ArrayListUnmanaged(u8), alloc: Allocator, values: []const []const u8) !void {
    try appendInt(payload, alloc, u32, @intCast(values.len));
    for (values) |value| {
        try appendInt(payload, alloc, u32, @intCast(value.len));
        try payload.appendSlice(alloc, value);
    }
}

const BinaryDecodeError = error{
    InvalidBinaryRecord,
    UnexpectedEndOfInput,
} || Allocator.Error;

const BinaryCursor = struct {
    raw: []const u8,
    index: usize = 0,

    fn remaining(self: BinaryCursor) usize {
        return self.raw.len - self.index;
    }

    fn readBytes(self: *BinaryCursor, len: usize) BinaryDecodeError![]const u8 {
        if (self.remaining() < len) return error.UnexpectedEndOfInput;
        const value = self.raw[self.index .. self.index + len];
        self.index += len;
        return value;
    }

    fn readInt(self: *BinaryCursor, comptime T: type) BinaryDecodeError!T {
        const bytes = try self.readBytes(@sizeOf(T));
        return std.mem.readInt(T, bytes[0..@sizeOf(T)], .little);
    }
};

fn decodeBinaryStringList(alloc: Allocator, cursor: *BinaryCursor) BinaryDecodeError![]const []const u8 {
    const count = try cursor.readInt(u32);
    if (count == 0) return &.{};

    const values = try alloc.alloc([]const u8, count);
    var initialized: usize = 0;
    errdefer {
        for (values[0..initialized]) |value| alloc.free(value);
        alloc.free(values);
    }

    var index: usize = 0;
    while (index < count) : (index += 1) {
        const len = try cursor.readInt(u32);
        const bytes = try cursor.readBytes(len);
        values[index] = try alloc.dupe(u8, bytes);
        initialized += 1;
    }
    return values;
}

fn decodeBinaryStringListBorrowed(alloc: Allocator, cursor: *BinaryCursor) BinaryDecodeError![]const []const u8 {
    const count = try cursor.readInt(u32);
    if (count == 0) return &.{};

    const values = try alloc.alloc([]const u8, count);
    errdefer alloc.free(values);

    var index: usize = 0;
    while (index < count) : (index += 1) {
        const len = try cursor.readInt(u32);
        values[index] = try cursor.readBytes(len);
    }
    return values;
}

fn decodeBinaryStringListBorrowedScratch(
    alloc: Allocator,
    cursor: *BinaryCursor,
    list: *std.ArrayListUnmanaged([]const u8),
) BinaryDecodeError![]const []const u8 {
    list.clearRetainingCapacity();
    const count = try cursor.readInt(u32);
    if (count == 0) {
        list.clearAndFree(alloc);
        return &.{};
    }

    if (count > cursor.remaining() / @sizeOf(u32)) return error.UnexpectedEndOfInput;
    const useful_capacity = std.ArrayListUnmanaged([]const u8).growCapacity(count);
    if (list.capacity > useful_capacity *| 2) list.clearAndFree(alloc);
    try list.ensureTotalCapacity(alloc, @intCast(count));
    var index: usize = 0;
    while (index < count) : (index += 1) {
        const len = try cursor.readInt(u32);
        list.appendAssumeCapacity(try cursor.readBytes(len));
    }
    return list.items;
}

// Check all list boundaries, including skipped fields, before any allocation
// derived from this record. Key payloads remain borrowed during the scan.
fn validateBinaryRecord(raw: []const u8) !void {
    _ = try scanBinaryRecord(raw, false, null, null);
}

/// Only a complete binary record with exactly the enrichment lane's
/// fields can pass through without decoding and copying the payload.
pub fn isEnrichmentProjection(raw: []const u8) bool {
    return scanBinaryRecord(raw, true, null, null) catch false;
}

fn scanBinaryRecord(raw: []const u8, comptime enrichment_only: bool, lists: ?*[4][]const u8, unit_docs: ?*bool) !bool {
    if (!looksLikeBinaryRecord(raw)) return error.InvalidBinaryRecord;
    var cursor: BinaryCursor = .{ .raw = raw, .index = binary_magic.len };
    _ = try cursor.readBytes(@sizeOf(u16) + @sizeOf(u64));
    const hints = try cursor.readInt(u8);
    const mask = try cursor.readInt(u8);
    if (enrichment_only) {
        const fields: FieldMask = @bitCast(mask);
        if (hints != singleHintMask(.enrichment) or fields.deleted_doc_keys or fields.overwritten_doc_keys) return false;
    }
    if (mask & 0xf0 != 0) return error.InvalidBinaryRecord;
    for (0..4) |bit| {
        if (mask & (@as(u8, 1) << @intCast(bit)) == 0) continue;
        const start = cursor.index;
        const count = try cursor.readInt(u32);
        if (count > cursor.remaining() / @sizeOf(u32)) return error.UnexpectedEndOfInput;
        for (0..count) |_| {
            const key = try cursor.readBytes(try cursor.readInt(u32));
            if (enrichment_only and bit == 3 and !isEnrichmentReplayKey(key)) return false;
            // A selection has one output group per input key. Never
            // separate those pairs when projecting a primary write.
            if (unit_docs) |found| {
                if (bit == 0 and !found.* and internal_keys.isDocumentUnitArtifactRecordKey(key)) found.* = true;
                if (bit == 3 and count == 1 and isSelection(key)) found.* = false;
            }
        }
        if (lists) |spans| {
            if (count != 0) spans[bit] = raw[start..cursor.index];
        }
    }
    if (cursor.remaining() != 0) return error.InvalidBinaryRecord;
    return true;
}

/// One validated view of the shared journal record. Borrow complete encoded
/// lists so a page-heavy publication only allocates space for the keys that
/// actually reach a consumer. Legacy JSON is normalized once per record.
pub const LaneProjection = struct {
    raw: []const u8,
    lists: [4][]const u8 = @splat(&.{}),
    unit_docs: bool = false,
    owns_raw: bool = false,

    pub fn init(alloc: Allocator, payload: []const u8) !LaneProjection {
        var view = LaneProjection{ .raw = payload };
        errdefer view.deinit(alloc);
        if (!looksLikeBinaryRecord(payload)) {
            var legacy = try decodeRecord(alloc, payload);
            defer legacy.deinit();
            view.raw = try encodeRecord(alloc, legacy.record);
            view.owns_raw = true;
        }
        _ = try scanBinaryRecord(view.raw, false, &view.lists, &view.unit_docs);
        return view;
    }

    pub fn deinit(self: *LaneProjection, alloc: Allocator) void {
        if (self.owns_raw) alloc.free(self.raw);
        self.* = undefined;
    }

    // Final asset roots settle repair debt even without a posting or
    // vector change. A sibling resolution can also refresh composition.
    fn keepArtifact(hint: TargetHint, key: []const u8) bool {
        return switch (hint) {
            .enrichment => isEnrichmentReplayKey(key),
            .full_text, .algebraic => internal_keys.isAssetArtifactKey(key),
            .dense_vector, .sparse_vector => internal_keys.isEmbeddingArtifactKey(key) or
                internal_keys.isDerivedEmbeddingArtifactKey(key) or internal_keys.isAssetArtifactKey(key),
            .graph => internal_keys.isGraphEdgeArtifactKey(key) or internal_keys.isAssetArtifactKey(key) or
                internal_keys.isChunkArtifactRecordKey(key) or internal_keys.isResolutionArtifactKey(key),
            .resolution => internal_keys.isAssetArtifactKey(key) or internal_keys.isResolutionArtifactKey(key),
            .promotion => internal_keys.isResolutionArtifactKey(key),
        };
    }

    /// The returned bytes borrow the record or the caller's scratch buffer.
    pub fn encode(self: *const LaneProjection, alloc: Allocator, hint: TargetHint, out: *std.ArrayListUnmanaged(u8)) ![]const u8 {
        const docs: [3][]const u8 = switch (hint) {
            .enrichment => .{ self.lists[0], &.{}, &.{} },
            .full_text, .algebraic, .dense_vector, .sparse_vector => self.lists[0..3].*,
            .graph, .resolution, .promotion => .{ &.{}, self.lists[1], &.{} },
        };
        const filter_units = hint != .full_text and self.unit_docs and docs[0].len != 0;
        const prefix_len = binary_header_size + (if (filter_units) 0 else docs[0].len) + docs[1].len + docs[2].len;
        const hints = singleHintMask(hint);
        if (prefix_len == self.raw.len and self.raw[binary_header_size - 2] == hints) return self.raw;

        out.clearRetainingCapacity();
        try out.ensureTotalCapacity(alloc, prefix_len);
        out.appendSliceAssumeCapacity(self.raw[0 .. binary_header_size - 2]);
        out.appendAssumeCapacity(hints);
        out.appendAssumeCapacity(0);
        var fields = FieldMask{
            .changed_doc_keys = docs[0].len != 0,
            .deleted_doc_keys = docs[1].len != 0,
            .overwritten_doc_keys = docs[2].len != 0,
        };
        if (filter_units) {
            fields.changed_doc_keys = try appendFiltered(alloc, out, docs[0], null);
            for (docs[1..]) |list| try out.appendSlice(alloc, list);
        } else {
            for (docs) |list| out.appendSliceAssumeCapacity(list);
        }
        if (self.lists[3].len != 0)
            fields.changed_artifact_keys = try appendFiltered(alloc, out, self.lists[3], hint);
        out.items[binary_header_size - 1] = @bitCast(fields);
        return out.items;
    }

    /// Copy contiguous runs together. Skip unit bodies' logical keys
    /// outside the text lane without reserving space for all of them.
    fn appendFiltered(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), list: []const u8, artifacts: ?TargetHint) !bool {
        var cursor = BinaryCursor{ .raw = list };
        const count = try cursor.readInt(u32);
        const prefix_len = out.items.len;
        try appendInt(out, alloc, u32, 0);
        var run_start = cursor.index;
        var kept: u32 = 0;
        for (0..count) |_| {
            const start = cursor.index;
            const key = try cursor.readBytes(try cursor.readInt(u32));
            const keep = if (artifacts) |hint| keepArtifact(hint, key) else !internal_keys.isDocumentUnitArtifactRecordKey(key);
            if (keep) {
                kept += 1;
                continue;
            }
            if (run_start < start) try out.appendSlice(alloc, cursor.raw[run_start..start]);
            run_start = cursor.index;
        }
        if (kept == 0) {
            out.shrinkRetainingCapacity(prefix_len);
            return false;
        }
        try out.appendSlice(alloc, cursor.raw[run_start..]);
        std.mem.writeInt(u32, out.items[prefix_len..][0..4], kept, .little);
        return true;
    }
};

fn decodeBinaryRecord(alloc: Allocator, raw: []const u8) !Record {
    try validateBinaryRecord(raw);
    var cursor = BinaryCursor{
        .raw = raw[binary_magic.len..],
        .index = 0,
    };

    const version = try cursor.readInt(u16);
    const sequence = try cursor.readInt(u64);
    const target_hints = try decodeHintMaskBorrowed(alloc, try cursor.readInt(u8));

    const field_mask: FieldMask = @bitCast(try cursor.readInt(u8));

    var record: Record = .{
        .version = version,
        .sequence = sequence,
        .target_hints = target_hints,
    };
    errdefer deinitRecord(alloc, &record);

    if (field_mask.changed_doc_keys) record.changed_doc_keys = try decodeBinaryStringList(alloc, &cursor);
    if (field_mask.deleted_doc_keys) record.deleted_doc_keys = try decodeBinaryStringList(alloc, &cursor);
    if (field_mask.overwritten_doc_keys) record.overwritten_doc_keys = try decodeBinaryStringList(alloc, &cursor);
    if (field_mask.changed_artifact_keys) record.changed_artifact_keys = try decodeBinaryStringList(alloc, &cursor);
    if (cursor.remaining() != 0) return error.InvalidBinaryRecord;
    return record;
}

/// Allocation-free, resumable key scan for adjacency refresh. Store only byte
/// offsets across turns; payload bytes remain borrowed from the replay cursor.
/// Skipped document keys consume work too, so a large unrelated list cannot
/// hide unbounded decode work inside a mutation lease.
pub const GraphRefreshCursor = struct {
    offset: usize = 0,
    field: u8 = 0,
    remaining: ?u32 = null,
    mask: u8 = 0,

    pub const Item = union(enum) { skipped, deleted: []const u8, artifact: []const u8, done };

    pub fn next(self: *@This(), raw: []const u8) !Item {
        if (!looksLikeBinaryRecord(raw)) return error.InvalidBinaryRecord;
        var cursor = BinaryCursor{ .raw = raw, .index = self.offset };
        if (self.offset == 0) {
            cursor.index = binary_magic.len;
            _ = try cursor.readInt(u16);
            _ = try cursor.readInt(u64);
            _ = try cursor.readInt(u8);
            self.mask = try cursor.readInt(u8);
            if (self.mask & 0xf0 != 0) return error.InvalidBinaryRecord;
        }
        while (self.field < 4) {
            if (self.mask & (@as(u8, 1) << @intCast(self.field)) == 0) {
                self.field += 1;
                continue;
            }
            if (self.remaining == null) self.remaining = try cursor.readInt(u32);
            if (self.remaining.? == 0) {
                self.field += 1;
                self.remaining = null;
                continue;
            }
            const key = try cursor.readBytes(try cursor.readInt(u32));
            self.remaining.? -= 1;
            self.offset = cursor.index;
            return switch (self.field) {
                1 => .{ .deleted = key },
                3 => .{ .artifact = key },
                else => .skipped,
            };
        }
        if (cursor.remaining() != 0) return error.InvalidBinaryRecord;
        self.offset = cursor.index;
        return .done;
    }
};

pub fn decodeBinaryRecordBorrowed(alloc: Allocator, raw: []const u8) !BorrowedBinaryRecord {
    try validateBinaryRecord(raw);

    var cursor = BinaryCursor{
        .raw = raw[binary_magic.len..],
        .index = 0,
    };

    const version = try cursor.readInt(u16);
    const sequence = try cursor.readInt(u64);
    const target_hints = try decodeHintMaskBorrowed(alloc, try cursor.readInt(u8));

    const field_mask: FieldMask = @bitCast(try cursor.readInt(u8));

    var record: Record = .{
        .version = version,
        .sequence = sequence,
        .target_hints = target_hints,
    };
    errdefer {
        if (record.changed_doc_keys.len > 0) alloc.free(record.changed_doc_keys);
        if (record.deleted_doc_keys.len > 0) alloc.free(record.deleted_doc_keys);
        if (record.overwritten_doc_keys.len > 0) alloc.free(record.overwritten_doc_keys);
        if (record.changed_artifact_keys.len > 0) alloc.free(record.changed_artifact_keys);
        freeTargetHintsIfOwned(alloc, record.target_hints);
    }

    if (field_mask.changed_doc_keys) record.changed_doc_keys = try decodeBinaryStringListBorrowed(alloc, &cursor);
    if (field_mask.deleted_doc_keys) record.deleted_doc_keys = try decodeBinaryStringListBorrowed(alloc, &cursor);
    if (field_mask.overwritten_doc_keys) record.overwritten_doc_keys = try decodeBinaryStringListBorrowed(alloc, &cursor);
    if (field_mask.changed_artifact_keys) record.changed_artifact_keys = try decodeBinaryStringListBorrowed(alloc, &cursor);
    if (cursor.remaining() != 0) return error.InvalidBinaryRecord;

    return .{
        .alloc = alloc,
        .record = record,
    };
}

/// Fields needed by a consumer. Unselected fields are still structurally
/// validated, without allocating their descriptor arrays.
pub const RecordFields = struct {
    changed_doc_keys: bool = true,
    deleted_doc_keys: bool = true,
    overwritten_doc_keys: bool = true,
    changed_artifact_keys: bool = true,
    asset_roots_only: bool = false,
    receipts_only: bool = false,
    // Parked tickets only need document descriptors for grouped selections.
    selection_documents: bool = false,
    // Materialized and seeded writes may index unit text alongside the
    // primary write. These keys never schedule primary or vector work.
    exclude_document_units: bool = false,
};

pub fn decodeBinaryRecordBorrowedScratch(alloc: Allocator, raw: []const u8, scratch: *BorrowedBinaryRecordScratch) !Record {
    return decodeBinaryRecordBorrowedScratchSelected(alloc, raw, scratch, .{});
}

fn decodeSelectedList(alloc: Allocator, cursor: *BinaryCursor, list: *std.ArrayListUnmanaged([]const u8), present: bool, selected: bool) ![]const []const u8 {
    if (!present) return &.{};
    if (selected) return decodeBinaryStringListBorrowedScratch(alloc, cursor, list);
    const count = try cursor.readInt(u32);
    for (0..count) |_| _ = try cursor.readBytes(try cursor.readInt(u32));
    return &.{};
}

fn decodeSelectedArtifacts(alloc: Allocator, cursor: *BinaryCursor, list: *std.ArrayListUnmanaged([]const u8), present: bool, fields: RecordFields) ![]const []const u8 {
    if ((!fields.asset_roots_only and !fields.receipts_only) or !fields.changed_artifact_keys)
        return decodeSelectedList(alloc, cursor, list, present, fields.changed_artifact_keys);
    if (!present) return &.{};
    const count = try cursor.readInt(u32);
    // Skip non-asset bytes without retaining a descriptor for every embedding
    // or graph edge in a large publication. Still validate every encoded key.
    for (0..count) |_| {
        const key = try cursor.readBytes(try cursor.readInt(u32));
        const keep = if (fields.receipts_only)
            isEnrichmentReplayKey(key)
        else
            internal_keys.isAssetArtifactKey(key);
        if (keep) try list.append(alloc, key);
    }
    return list.items;
}

pub fn decodeBinaryRecordBorrowedScratchSelected(alloc: Allocator, raw: []const u8, scratch: *BorrowedBinaryRecordScratch, fields: RecordFields) !Record {
    var unit_docs = false;
    _ = try scanBinaryRecord(raw, false, null, if (fields.exclude_document_units and fields.changed_doc_keys) &unit_docs else null);
    scratch.reset();
    var cursor = BinaryCursor{ .raw = raw[binary_magic.len..], .index = 0 };
    const version = try cursor.readInt(u16);
    const sequence = try cursor.readInt(u64);
    const hint_mask = try cursor.readInt(u8);
    const field_mask: FieldMask = @bitCast(try cursor.readInt(u8));
    // Prior-window capacity for absent/unselected fields cannot displace the
    // current record's working set, even when below the retention ceiling.
    if (!field_mask.changed_doc_keys or !fields.changed_doc_keys) scratch.changed_doc_keys.clearAndFree(alloc);
    if (!field_mask.deleted_doc_keys or !fields.deleted_doc_keys) scratch.deleted_doc_keys.clearAndFree(alloc);
    if (!field_mask.overwritten_doc_keys or !fields.overwritten_doc_keys) scratch.overwritten_doc_keys.clearAndFree(alloc);
    if (!field_mask.changed_artifact_keys or !fields.changed_artifact_keys) scratch.changed_artifact_keys.clearAndFree(alloc);
    if (@popCount(hint_mask) <= 1) scratch.target_hints.clearAndFree(alloc);
    const body = cursor;
    var record: Record = .{
        .version = version,
        .sequence = sequence,
        .target_hints = try decodeHintMaskBorrowedScratch(alloc, hint_mask, scratch),
        .changed_doc_keys = if (unit_docs) blk: {
            const count = try cursor.readInt(u32);
            for (0..count) |_| {
                const key = try cursor.readBytes(try cursor.readInt(u32));
                if (!internal_keys.isDocumentUnitArtifactRecordKey(key)) try scratch.changed_doc_keys.append(alloc, key);
            }
            break :blk scratch.changed_doc_keys.items;
        } else try decodeSelectedList(alloc, &cursor, &scratch.changed_doc_keys, field_mask.changed_doc_keys, fields.changed_doc_keys),
        .deleted_doc_keys = try decodeSelectedList(alloc, &cursor, &scratch.deleted_doc_keys, field_mask.deleted_doc_keys, fields.deleted_doc_keys),
        .overwritten_doc_keys = try decodeSelectedList(alloc, &cursor, &scratch.overwritten_doc_keys, field_mask.overwritten_doc_keys, fields.overwritten_doc_keys),
        .changed_artifact_keys = try decodeSelectedArtifacts(alloc, &cursor, &scratch.changed_artifact_keys, field_mask.changed_artifact_keys, fields),
    };
    if (cursor.remaining() != 0) return error.InvalidBinaryRecord;
    if (fields.selection_documents and !fields.changed_doc_keys and field_mask.changed_doc_keys and ReplaySelections.present(record)) {
        var docs = body;
        record.changed_doc_keys = try decodeBinaryStringListBorrowedScratch(alloc, &docs, &scratch.changed_doc_keys);
    }
    return record;
}

const FastParseError = error{
    InvalidCharacter,
    UnexpectedEndOfInput,
    RequiresFullJsonDecode,
    OutOfMemory,
};

const FastRecordParser = struct {
    raw: []const u8,
    index: usize = 0,

    fn skipWhitespace(self: *FastRecordParser) void {
        while (self.index < self.raw.len and std.ascii.isWhitespace(self.raw[self.index])) : (self.index += 1) {}
    }

    fn consumeByte(self: *FastRecordParser, expected: u8) FastParseError!void {
        self.skipWhitespace();
        if (self.index >= self.raw.len or self.raw[self.index] != expected) return error.InvalidCharacter;
        self.index += 1;
    }

    fn tryConsumeByte(self: *FastRecordParser, expected: u8) bool {
        self.skipWhitespace();
        if (self.index >= self.raw.len or self.raw[self.index] != expected) return false;
        self.index += 1;
        return true;
    }

    fn skipJsonString(self: *FastRecordParser) FastParseError!void {
        try self.consumeByte('"');
        while (self.index < self.raw.len) : (self.index += 1) {
            const byte = self.raw[self.index];
            if (byte == '\\') {
                self.index += 1;
                if (self.index >= self.raw.len) return error.UnexpectedEndOfInput;
                continue;
            }
            if (byte == '"') {
                self.index += 1;
                return;
            }
        }
        return error.UnexpectedEndOfInput;
    }

    fn parseRawStringNoEscapes(self: *FastRecordParser) FastParseError![]const u8 {
        self.skipWhitespace();
        if (self.index >= self.raw.len or self.raw[self.index] != '"') return error.InvalidCharacter;
        self.index += 1;
        const start = self.index;
        while (self.index < self.raw.len) : (self.index += 1) {
            const byte = self.raw[self.index];
            if (byte == '\\') return error.RequiresFullJsonDecode;
            if (byte == '"') {
                const value = self.raw[start..self.index];
                self.index += 1;
                return value;
            }
        }
        return error.UnexpectedEndOfInput;
    }

    fn skipNumber(self: *FastRecordParser) FastParseError!void {
        self.skipWhitespace();
        if (self.index >= self.raw.len) return error.UnexpectedEndOfInput;
        const start = self.index;
        while (self.index < self.raw.len) : (self.index += 1) {
            switch (self.raw[self.index]) {
                '0'...'9', '-', '+', '.', 'e', 'E' => {},
                else => break,
            }
        }
        if (self.index == start) return error.InvalidCharacter;
    }

    fn skipLiteral(self: *FastRecordParser, literal: []const u8) FastParseError!void {
        self.skipWhitespace();
        if (!std.mem.startsWith(u8, self.raw[self.index..], literal)) return error.InvalidCharacter;
        self.index += literal.len;
    }

    fn skipArray(self: *FastRecordParser) FastParseError!void {
        try self.consumeByte('[');
        if (self.tryConsumeByte(']')) return;
        while (true) {
            try self.skipValue();
            if (self.tryConsumeByte(']')) return;
            try self.consumeByte(',');
        }
    }

    fn skipObject(self: *FastRecordParser) FastParseError!void {
        try self.consumeByte('{');
        if (self.tryConsumeByte('}')) return;
        while (true) {
            try self.skipJsonString();
            try self.consumeByte(':');
            try self.skipValue();
            if (self.tryConsumeByte('}')) return;
            try self.consumeByte(',');
        }
    }

    fn skipValue(self: *FastRecordParser) FastParseError!void {
        self.skipWhitespace();
        if (self.index >= self.raw.len) return error.UnexpectedEndOfInput;
        switch (self.raw[self.index]) {
            '"' => try self.skipJsonString(),
            '{' => try self.skipObject(),
            '[' => try self.skipArray(),
            't' => try self.skipLiteral("true"),
            'f' => try self.skipLiteral("false"),
            'n' => try self.skipLiteral("null"),
            '-', '0'...'9' => try self.skipNumber(),
            else => return error.InvalidCharacter,
        }
    }

    fn parseHintArray(self: *FastRecordParser, wanted_hint: TargetHint) FastParseError!bool {
        const wanted_name = @tagName(wanted_hint);
        var matched = false;
        try self.consumeByte('[');
        if (self.tryConsumeByte(']')) return false;
        while (true) {
            const value = try self.parseRawStringNoEscapes();
            if (std.mem.eql(u8, value, wanted_name)) matched = true;
            if (self.tryConsumeByte(']')) return matched;
            try self.consumeByte(',');
        }
    }
};

fn recordHasHintFast(raw: []const u8, hint: TargetHint) !bool {
    var parser = FastRecordParser{ .raw = raw };

    try parser.consumeByte('{');
    if (parser.tryConsumeByte('}')) return false;

    while (true) {
        const field_name = parser.parseRawStringNoEscapes() catch |err| switch (err) {
            error.RequiresFullJsonDecode => return error.RequiresFullJsonDecode,
            else => return err,
        };
        try parser.consumeByte(':');

        if (std.mem.eql(u8, field_name, "target_hints")) {
            return parser.parseHintArray(hint);
        }
        try parser.skipValue();

        if (parser.tryConsumeByte('}')) return false;
        try parser.consumeByte(',');
    }
}

pub fn encodedRecordHasHint(raw: []const u8, hint: TargetHint) !bool {
    return try encodedRecordMatchesHintMask(raw, singleHintMask(hint));
}

pub fn encodedRecordMatchesHintMask(raw: []const u8, required_mask: u8) !bool {
    if (required_mask == 0) return looksLikeEncodedRecord(raw);
    if (!looksLikeEncodedRecord(raw)) return false;
    if (looksLikeBinaryRecord(raw)) {
        var cursor = BinaryCursor{
            .raw = raw[binary_magic.len..],
            .index = 0,
        };
        _ = try cursor.readInt(u16);
        _ = try cursor.readInt(u64);
        const target_mask = try cursor.readInt(u8);
        return (target_mask & required_mask) != 0;
    }

    return recordMatchesHintMaskFast(raw, required_mask) catch |err| switch (err) {
        error.RequiresFullJsonDecode => blk: {
            var decoded = try decodeRecord(std.heap.page_allocator, raw);
            defer decoded.deinit();
            break :blk (hintMask(decoded.record.target_hints) & required_mask) != 0;
        },
        else => return err,
    };
}

fn recordMatchesHintMaskFast(raw: []const u8, required_mask: u8) !bool {
    const hints = [_]TargetHint{ .enrichment, .full_text, .dense_vector, .sparse_vector, .graph, .algebraic, .resolution, .promotion };
    for (hints) |hint| {
        if ((required_mask & singleHintMask(hint)) == 0) continue;
        if (try recordHasHintFast(raw, hint)) return true;
    }
    return false;
}

fn recordHasHint(record: Record, hint: TargetHint) bool {
    for (record.target_hints) |existing| {
        if (existing == hint) return true;
    }
    return false;
}

test "change journal record derives thin identities from derived batch" {
    const alloc = std.testing.allocator;

    var record = try recordFromDerivedBatch(alloc, .{
        .documents = &.{.{
            .key = "doc:a",
            .targets = &.{
                .{ .kind = .full_text, .index_name = "ft_v1" },
                .{ .kind = .dense_vector, .index_name = "dv_v1" },
            },
        }},
        .deleted_keys = &.{"doc:gone"},
        .dense_embeddings = &.{.{
            .index_name = "dv_v1",
            .parent_doc_key = "doc:a",
            .doc_key = "chunk:1",
            .artifact_key = "artifact:chunk:1:dv_v1",
            .vector = &.{ 1.0, 2.0 },
        }},
        .generated_enrichment_refs = &.{.{
            .kind = .chunk_text,
            .index_name = "dv_v1",
            .artifact_name = "body_chunks_v1",
            .doc_key = "doc:a",
        }},
    }, 42);
    defer deinitRecord(alloc, &record);

    try std.testing.expectEqual(@as(u64, 42), record.sequence);
    try std.testing.expectEqual(@as(usize, 1), record.changed_doc_keys.len);
    try std.testing.expectEqualStrings("doc:a", record.changed_doc_keys[0]);
    try std.testing.expectEqual(@as(usize, 1), record.deleted_doc_keys.len);
    try std.testing.expectEqualStrings("doc:gone", record.deleted_doc_keys[0]);
    try std.testing.expectEqual(@as(usize, 1), record.changed_artifact_keys.len);
    try std.testing.expectEqualStrings("artifact:chunk:1:dv_v1", record.changed_artifact_keys[0]);
    try std.testing.expect(recordHasHint(record, .full_text));
    try std.testing.expect(recordHasHint(record, .dense_vector));
    try std.testing.expect(recordHasHint(record, .sparse_vector));
    try std.testing.expect(recordHasHint(record, .graph));
}

// Regression for the `mutation_commit.zig` journal-suppression panic
// ("index out of bounds: index 8, len 8"): the per-document `doc.targets`
// loop above appends one hint per matching target for EVERY document in
// the batch, with no de-duplication against hints already recorded for an
// earlier document in the same batch (unlike every other site in this
// function, which goes through `appendUniqueHintAlloc`). A multi-document
// batch where more than 8 documents each carry the same target kind -- the
// real `test_external_dense_index_wait_finishes[full_index]` repro inserts
// several documents per batch, each targeting two external dense-vector
// indexes -- therefore produces a `target_hints` slice longer than
// `TargetHint`'s 8 variants, and with duplicates. `mutation_commit.zig`'s
// journal-suppression step must size any buffer it keeps a filtered subset
// of this slice in from `target_hints.len` itself, never from the (decoded,
// deduplicated) 8-variant bound. This test locks in the actual, undeduped
// shape so a future "fix" that silently caps or assumes uniqueness here
// doesn't reintroduce that overflow.
test "change journal per-document target hints are not deduplicated across documents" {
    const alloc = std.testing.allocator;

    var documents: [9]derived_types.DerivedDocument = undefined;
    for (&documents, 0..) |*doc, i| {
        doc.* = .{
            .key = try std.fmt.allocPrint(alloc, "doc:{d}", .{i}),
            .targets = &.{.{ .kind = .dense_vector, .index_name = "dv_v1" }},
        };
    }
    defer for (documents) |doc| alloc.free(doc.key);

    var record = try recordFromDerivedBatch(alloc, .{ .documents = &documents }, 1);
    defer deinitRecord(alloc, &record);

    // One `.dense_vector` hint per document (9), on top of the
    // per-upsert `.dense_vector`/`.sparse_vector`/`.algebraic` triple that
    // `appendUniqueHintAlloc` already deduplicates to one each -- so more
    // than 8 raw entries, and more than one `.dense_vector` entry.
    try std.testing.expect(record.target_hints.len > 8);
    var dense_vector_count: usize = 0;
    for (record.target_hints) |hint| {
        if (hint == .dense_vector) dense_vector_count += 1;
    }
    try std.testing.expect(dense_vector_count > 1);
}

test "change journal edge deletion preserves source document identity" {
    const alloc = std.testing.allocator;

    var record = try recordFromDerivedBatch(alloc, .{
        .graph_deletes = &.{.{
            .index_name = "graph",
            .source = "doc:a",
            .target = "doc:b",
            .edge_type = "links",
        }},
    }, 43);
    defer deinitRecord(alloc, &record);

    try std.testing.expectEqual(@as(usize, 0), record.changed_doc_keys.len);
    try std.testing.expectEqual(@as(usize, 0), record.deleted_doc_keys.len);
    try std.testing.expectEqual(@as(usize, 1), record.changed_artifact_keys.len);
    try std.testing.expect(recordHasHint(record, .graph));
}

test "change journal embedding-only batch does not invent primary document replay" {
    const alloc = std.testing.allocator;

    var record = try recordFromDerivedBatch(alloc, .{
        .documents = &.{.{
            .key = "doc:a",
            .action = .preserve_base_document,
            .targets = &.{.{ .kind = .dense_vector, .index_name = "dv_v1" }},
        }},
        .dense_embeddings = &.{.{
            .index_name = "dv_v1",
            .doc_key = "doc:a",
            .artifact_key = "artifact:doc:a:dv_v1",
            .vector = &.{},
        }},
    }, 9);
    defer deinitRecord(alloc, &record);

    try std.testing.expectEqual(@as(usize, 0), record.changed_doc_keys.len);
    try std.testing.expectEqual(@as(usize, 1), record.changed_artifact_keys.len);
    try std.testing.expectEqualStrings("artifact:doc:a:dv_v1", record.changed_artifact_keys[0]);
    try std.testing.expect(recordHasHint(record, .dense_vector));
}

test "change journal mixed graph and text replay requires only materialized documents" {
    const alloc = std.testing.allocator;
    var record = try recordFromDerivedBatch(alloc, .{
        .documents = &.{
            .{ .key = "source", .action = .preserve_base_document, .targets = &.{.{ .kind = .graph, .index_name = "links" }} },
            .{ .key = "target", .targets = &.{.{ .kind = .full_text, .index_name = "*" }} },
        },
        .graph_writes = &.{.{ .index_name = "links", .source = "source", .target = "target", .edge_type = "cites", .weight = 1 }},
        .graph_deletes = &.{.{ .index_name = "links", .source = "other", .target = "target", .edge_type = "cites" }},
    }, 7);
    defer deinitRecord(alloc, &record);
    try std.testing.expect(recordHasHint(record, .full_text));
    try std.testing.expect(recordHasHint(record, .graph));
    try std.testing.expectEqual(@as(usize, 1), record.changed_doc_keys.len);
    try std.testing.expectEqualStrings("target", record.changed_doc_keys[0]);
    try std.testing.expectEqual(@as(usize, 2), record.changed_artifact_keys.len);
    try std.testing.expectEqual(@as(usize, 0), record.deleted_doc_keys.len);
}

test "change journal graph-only derived batch encodes graph hint and artifact identity" {
    const alloc = std.testing.allocator;

    var record = try recordFromDerivedBatch(alloc, .{
        .graph_writes = &.{.{
            .index_name = "gr_v1",
            .source = "doc:a",
            .target = "doc:b",
            .edge_type = "links",
            .weight = 1.0,
        }},
    }, 17);
    defer deinitRecord(alloc, &record);

    try std.testing.expectEqual(@as(u64, 17), record.sequence);
    try std.testing.expect(recordHasHint(record, .graph));
    try std.testing.expectEqual(@as(usize, 0), record.changed_doc_keys.len);
    try std.testing.expectEqual(@as(usize, 1), record.changed_artifact_keys.len);

    const expected_artifact = try internal_keys.graphEdgeArtifactKeyAlloc(alloc, "doc:a", "gr_v1", "links", "doc:b");
    defer alloc.free(expected_artifact);
    try std.testing.expectEqualStrings(expected_artifact, record.changed_artifact_keys[0]);

    const payload = try encodeRecord(alloc, record);
    defer alloc.free(payload);
    try std.testing.expectEqual(singleHintMask(.graph), try encodedRecordHintMask(payload));
}

test "change journal explicit target hints preserve resolution key but suppress promotion" {
    const alloc = std.testing.allocator;
    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:a", "resolution_v1");
    defer alloc.free(resolution_key);

    var record = try recordFromDerivedBatchWithTargetHints(alloc, .{
        .changed_artifact_keys = &.{resolution_key},
    }, 19, &.{.graph});
    defer deinitRecord(alloc, &record);

    try std.testing.expectEqual(@as(usize, 1), record.changed_artifact_keys.len);
    try std.testing.expectEqualStrings(resolution_key, record.changed_artifact_keys[0]);
    try std.testing.expect(recordHasHint(record, .graph));
    try std.testing.expect(!recordHasHint(record, .promotion));
}

test "change journal chunk artifact changes wake full-text replay" {
    const alloc = std.testing.allocator;

    const chunk_key = try internal_keys.chunkArtifactKeyAlloc(alloc, "doc:a", "body_chunks_v1", 0);
    defer alloc.free(chunk_key);

    var record = try recordFromDerivedBatch(alloc, .{
        .changed_artifact_keys = &.{chunk_key},
    }, 18);
    defer deinitRecord(alloc, &record);

    try std.testing.expect(recordHasHint(record, .full_text));
    try std.testing.expect(recordHasHint(record, .graph));
    try std.testing.expectEqual(@as(usize, 1), record.changed_artifact_keys.len);
    try std.testing.expectEqualStrings(chunk_key, record.changed_artifact_keys[0]);
}

test "change journal binary codec roundtrips and omits empty lists" {
    const alloc = std.testing.allocator;
    const payload = try encodeRecord(alloc, .{
        .sequence = 7,
        .changed_doc_keys = &.{"doc:a"},
        .deleted_doc_keys = &.{"doc:gone"},
        .target_hints = &.{ .dense_vector, .full_text },
    });
    defer alloc.free(payload);

    try std.testing.expect(std.mem.startsWith(u8, payload, binary_magic));

    var decoded = try decodeRecord(alloc, payload);
    defer decoded.deinit();
    try std.testing.expectEqual(@as(u64, 7), decoded.record.sequence);
    try std.testing.expectEqual(@as(usize, 2), decoded.record.target_hints.len);
    try std.testing.expectEqualStrings("doc:a", decoded.record.changed_doc_keys[0]);
    try std.testing.expectEqualStrings("doc:gone", decoded.record.deleted_doc_keys[0]);
    try std.testing.expectEqual(@as(usize, 0), decoded.record.overwritten_doc_keys.len);
    try std.testing.expectEqual(@as(usize, 0), decoded.record.changed_artifact_keys.len);
}

test "change journal borrowed binary decode reuses payload string bytes" {
    const alloc = std.testing.allocator;
    const payload = try encodeRecord(alloc, .{
        .sequence = 12,
        .changed_doc_keys = &.{"doc:a"},
        .deleted_doc_keys = &.{"doc:gone"},
        .changed_artifact_keys = &.{"artifact:a"},
        .target_hints = &.{.graph},
    });
    defer alloc.free(payload);

    var decoded = try decodeBinaryRecordBorrowed(alloc, payload);
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u64, 12), decoded.record.sequence);
    try std.testing.expectEqualStrings("doc:a", decoded.record.changed_doc_keys[0]);
    try std.testing.expectEqualStrings("doc:gone", decoded.record.deleted_doc_keys[0]);
    try std.testing.expectEqualStrings("artifact:a", decoded.record.changed_artifact_keys[0]);
    const payload_start = @intFromPtr(payload.ptr);
    const payload_end = payload_start + payload.len;
    for ([_][]const u8{
        decoded.record.changed_doc_keys[0],
        decoded.record.deleted_doc_keys[0],
        decoded.record.changed_artifact_keys[0],
    }) |value| {
        const start = @intFromPtr(value.ptr);
        const end = start + value.len;
        try std.testing.expect(start >= payload_start and end <= payload_end);
    }
}

test "change journal binary decode deinit tolerates singleton borrowed hints" {
    const alloc = std.testing.allocator;
    const payload = try encodeRecord(alloc, .{
        .sequence = 13,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{.graph},
    });
    defer alloc.free(payload);

    var decoded = try decodeRecord(alloc, payload);
    defer decoded.deinit();

    try std.testing.expectEqual(@as(usize, 1), decoded.record.target_hints.len);
    try std.testing.expectEqual(TargetHint.graph, decoded.record.target_hints[0]);
}

test "change journal borrowed binary decode deinit tolerates singleton borrowed hints" {
    const alloc = std.testing.allocator;
    const payload = try encodeRecord(alloc, .{
        .sequence = 14,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{.graph},
    });
    defer alloc.free(payload);

    var decoded = try decodeBinaryRecordBorrowed(alloc, payload);
    defer decoded.deinit();

    try std.testing.expectEqual(@as(usize, 1), decoded.record.target_hints.len);
    try std.testing.expectEqual(TargetHint.graph, decoded.record.target_hints[0]);
}

test "change journal borrowed binary scratch decoder reuses list storage" {
    const alloc = std.testing.allocator;
    const first_payload = try encodeRecord(alloc, .{
        .sequence = 15,
        .changed_doc_keys = &.{"doc:a"},
        .changed_artifact_keys = &.{"artifact:a"},
        .target_hints = &.{ .graph, .dense_vector },
    });
    defer alloc.free(first_payload);
    const second_payload = try encodeRecord(alloc, .{
        .sequence = 16,
        .changed_doc_keys = &.{"doc:b"},
        .changed_artifact_keys = &.{"artifact:b"},
        .target_hints = &.{ .graph, .promotion },
    });
    defer alloc.free(second_payload);

    var scratch = BorrowedBinaryRecordScratch{};
    defer scratch.deinit(alloc);

    const first = try decodeBinaryRecordBorrowedScratch(alloc, first_payload, &scratch);
    try std.testing.expectEqual(@as(u64, 15), first.sequence);
    try std.testing.expectEqualStrings("doc:a", first.changed_doc_keys[0]);
    try std.testing.expectEqual(TargetHint.dense_vector, first.target_hints[0]);
    try std.testing.expectEqual(TargetHint.graph, first.target_hints[1]);
    const first_doc_list_ptr = scratch.changed_doc_keys.items.ptr;
    const first_artifact_list_ptr = scratch.changed_artifact_keys.items.ptr;
    const first_hints_ptr = scratch.target_hints.items.ptr;

    const second = try decodeBinaryRecordBorrowedScratch(alloc, second_payload, &scratch);
    try std.testing.expectEqual(@as(u64, 16), second.sequence);
    try std.testing.expectEqualStrings("doc:b", second.changed_doc_keys[0]);
    try std.testing.expectEqualStrings("artifact:b", second.changed_artifact_keys[0]);
    try std.testing.expectEqual(TargetHint.graph, second.target_hints[0]);
    try std.testing.expectEqual(TargetHint.promotion, second.target_hints[1]);
    try std.testing.expectEqual(first_doc_list_ptr, scratch.changed_doc_keys.items.ptr);
    try std.testing.expectEqual(first_artifact_list_ptr, scratch.changed_artifact_keys.items.ptr);
    try std.testing.expectEqual(first_hints_ptr, scratch.target_hints.items.ptr);

    const payload_start = @intFromPtr(second_payload.ptr);
    const payload_end = payload_start + second_payload.len;
    for ([_][]const u8{
        second.changed_doc_keys[0],
        second.changed_artifact_keys[0],
    }) |value| {
        const start = @intFromPtr(value.ptr);
        const end = start + value.len;
        try std.testing.expect(start >= payload_start and end <= payload_end);
    }
}

test "change journal decodes legacy json records" {
    const alloc = std.testing.allocator;
    const payload =
        \\{"sequence":9,"target_hints":["graph"],"changed_doc_keys":["doc:a"],"changed_artifact_keys":["artifact:a"]}
    ;
    var decoded = try decodeRecord(alloc, payload);
    defer decoded.deinit();

    try std.testing.expectEqual(@as(u16, 1), decoded.record.version);
    try std.testing.expectEqual(@as(u64, 9), decoded.record.sequence);
    try std.testing.expectEqual(@as(usize, 1), decoded.record.target_hints.len);
    try std.testing.expectEqual(TargetHint.graph, decoded.record.target_hints[0]);
    try std.testing.expectEqualStrings("doc:a", decoded.record.changed_doc_keys[0]);
    try std.testing.expectEqualStrings("artifact:a", decoded.record.changed_artifact_keys[0]);
}

test "change journal encodedRecordHasHint matches binary payloads" {
    const alloc = std.testing.allocator;
    const payload = try encodeRecord(alloc, .{
        .sequence = 2,
        .changed_doc_keys = &.{"doc:a"},
        .target_hints = &.{ .graph, .dense_vector },
    });
    defer alloc.free(payload);

    try std.testing.expect(try encodedRecordHasHint(payload, .graph));
    try std.testing.expect(try encodedRecordHasHint(payload, .dense_vector));
    try std.testing.expect(!(try encodedRecordHasHint(payload, .full_text)));
}

test "change journal encodedRecordHasHint matches legacy json payloads" {
    const payload =
        \\{"sequence":11,"target_hints":["full_text","graph"],"changed_doc_keys":["doc:a"]}
    ;

    try std.testing.expect(try encodedRecordHasHint(payload, .full_text));
    try std.testing.expect(try encodedRecordHasHint(payload, .graph));
    try std.testing.expect(!(try encodedRecordHasHint(payload, .dense_vector)));
}

test "change journal encodedRecordHasHint ignores non-record payloads" {
    try std.testing.expect(!(try encodedRecordHasHint("not-json", .graph)));
    try std.testing.expect(!(try encodedRecordHasHint("", .graph)));
}

test "change journal roundtrips the resolution target hint" {
    const alloc = std.testing.allocator;
    const payload = try encodeRecord(alloc, .{
        .sequence = 5,
        .changed_artifact_keys = &.{"artifact:extraction"},
        .target_hints = &.{.resolution},
    });
    defer alloc.free(payload);

    try std.testing.expectEqual(singleHintMask(.resolution), try encodedRecordHintMask(payload));
    try std.testing.expect(try encodedRecordHasHint(payload, .resolution));
    try std.testing.expect(!(try encodedRecordHasHint(payload, .graph)));

    // Full decode and the borrowed singleton path both recover the hint.
    var decoded = try decodeRecord(alloc, payload);
    defer decoded.deinit();
    try std.testing.expectEqual(@as(usize, 1), decoded.record.target_hints.len);
    try std.testing.expectEqual(TargetHint.resolution, decoded.record.target_hints[0]);

    var borrowed = try decodeBinaryRecordBorrowed(alloc, payload);
    defer borrowed.deinit();
    try std.testing.expectEqual(TargetHint.resolution, borrowed.record.target_hints[0]);
}

test "change journal emits resolution and graph hints for changed asset artifacts" {
    const alloc = std.testing.allocator;
    const asset_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:a", "asset", "relations_v1");
    defer alloc.free(asset_key);

    var record = try recordFromDerivedBatch(alloc, .{
        .changed_artifact_keys = &.{asset_key},
    }, 21);
    defer deinitRecord(alloc, &record);

    try std.testing.expect(recordHasHint(record, .graph));
    try std.testing.expect(recordHasHint(record, .resolution));
}

test "change journal graph refresh cursor resumes every key without allocating bodies" {
    const alloc = std.testing.allocator;
    const payload = try encodeRecord(alloc, .{ .sequence = 42, .changed_doc_keys = &.{"unrelated"}, .deleted_doc_keys = &.{ "a", "b" }, .overwritten_doc_keys = &.{"skip"}, .changed_artifact_keys = &.{ "edge1", "edge2" } });
    defer alloc.free(payload);
    var cursor: GraphRefreshCursor = .{};
    try std.testing.expect(try cursor.next(payload) == .skipped);
    try std.testing.expectEqualStrings("a", (try cursor.next(payload)).deleted);
    const resumed = cursor;
    try std.testing.expectEqualStrings("b", (try cursor.next(payload)).deleted);
    cursor = resumed;
    try std.testing.expectEqualStrings("b", (try cursor.next(payload)).deleted);
    try std.testing.expect(try cursor.next(payload) == .skipped);
    try std.testing.expectEqualStrings("edge1", (try cursor.next(payload)).artifact);
    try std.testing.expectEqualStrings("edge2", (try cursor.next(payload)).artifact);
    try std.testing.expect(try cursor.next(payload) == .done);
    var truncated: GraphRefreshCursor = .{};
    while (truncated.next(payload[0 .. payload.len - 1])) |item| {
        try std.testing.expect(item != .done);
    } else |err| try std.testing.expectEqual(error.UnexpectedEndOfInput, err);
}

test "change journal graph indexed record retains unique first occurrence ordering on allocation failures" {
    const Fixture = struct {
        fn run(alloc: Allocator) !void {
            var record = try recordFromDerivedBatch(alloc, .{
                .deleted_keys = &.{ "b", "a", "b" },
                .overwritten_doc_keys = &.{ "a", "a", "b" },
                .changed_artifact_keys = &.{ "edge2", "edge1", "edge2" },
                .generated_enrichment_refs = &.{
                    .{ .kind = .asset, .doc_key = "a", .index_name = "context", .artifact_name = "context" },
                    .{ .kind = .asset, .doc_key = "a", .index_name = "context", .artifact_name = "context" },
                },
            }, 42);
            defer deinitRecord(alloc, &record);
            try std.testing.expectEqual(@as(usize, 2), record.deleted_doc_keys.len);
            try std.testing.expectEqualStrings("b", record.deleted_doc_keys[0]);
            try std.testing.expectEqualStrings("a", record.deleted_doc_keys[1]);
            try std.testing.expectEqual(@as(usize, 2), record.overwritten_doc_keys.len);
            try std.testing.expectEqualStrings("a", record.overwritten_doc_keys[0]);
            try std.testing.expectEqualStrings("b", record.overwritten_doc_keys[1]);
            try std.testing.expectEqual(@as(usize, 2), record.changed_artifact_keys.len);
            try std.testing.expectEqualStrings("edge2", record.changed_artifact_keys[0]);
            try std.testing.expectEqualStrings("edge1", record.changed_artifact_keys[1]);
            try std.testing.expectEqual(@as(usize, 1), record.changed_doc_keys.len);
            try std.testing.expectEqualStrings("a", record.changed_doc_keys[0]);
        }
    };
    try Fixture.run(std.testing.allocator);
    try @import("antfly_platform").allocator.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "change journal borrowed binary scratch retention is bounded" {
    const alloc = std.testing.allocator;
    var scratch: BorrowedBinaryRecordScratch = .{};
    defer scratch.deinit(alloc);
    try scratch.changed_doc_keys.ensureTotalCapacity(alloc, 100);
    const pointer = scratch.changed_doc_keys.items.ptr;
    scratch.trimRetainedCapacity(alloc, scratch.retainedCapacityBytes());
    try std.testing.expectEqual(pointer, scratch.changed_doc_keys.items.ptr);
    scratch.trimRetainedCapacity(alloc, 0);
    try std.testing.expectEqual(@as(usize, 0), scratch.retainedCapacityBytes());
    try scratch.changed_doc_keys.append(alloc, "after trim");
    try std.testing.expectEqualStrings("after trim", scratch.changed_doc_keys.items[0]);
}

test "change journal selected decode validates skipped lists without retaining them" {
    const alloc = std.testing.allocator;
    const payload = try encodeRecord(alloc, .{
        .sequence = 1,
        .changed_doc_keys = &.{"changed"},
        .deleted_doc_keys = &.{"deleted"},
        .overwritten_doc_keys = &.{"overwritten"},
        .changed_artifact_keys = &.{"artifact"},
        .target_hints = &.{.graph},
    });
    defer alloc.free(payload);
    var scratch: BorrowedBinaryRecordScratch = .{};
    defer scratch.deinit(alloc);
    _ = try decodeBinaryRecordBorrowedScratch(alloc, payload, &scratch);
    const graph = try decodeBinaryRecordBorrowedScratchSelected(alloc, payload, &scratch, .{
        .changed_doc_keys = false,
        .overwritten_doc_keys = false,
    });
    try std.testing.expectEqualStrings("deleted", graph.deleted_doc_keys[0]);
    try std.testing.expectEqualStrings("artifact", graph.changed_artifact_keys[0]);
    try std.testing.expectEqual(@as(usize, 0), scratch.changed_doc_keys.capacity);
    try std.testing.expectEqual(@as(usize, 0), scratch.overwritten_doc_keys.capacity);
    const text = try decodeBinaryRecordBorrowedScratchSelected(alloc, payload, &scratch, .{ .changed_artifact_keys = false });
    try std.testing.expectEqualStrings("changed", text.changed_doc_keys[0]);
    try std.testing.expectEqual(@as(usize, 0), scratch.changed_artifact_keys.capacity);
    // A truncated ignored artifact is still corrupt, rather than silently accepted.
    try std.testing.expectError(error.UnexpectedEndOfInput, decodeBinaryRecordBorrowedScratchSelected(alloc, payload[0 .. payload.len - 1], &scratch, .{ .changed_artifact_keys = false }));
    const trailing = try std.mem.concat(alloc, u8, &.{ payload, "x" });
    defer alloc.free(trailing);
    try std.testing.expectError(error.InvalidBinaryRecord, decodeBinaryRecordBorrowedScratchSelected(alloc, trailing, &scratch, .{ .changed_artifact_keys = false }));
}

test "change journal selected decode rejects impossible list counts before allocating" {
    const alloc = std.testing.allocator;
    const payload = try encodeRecord(alloc, .{ .sequence = 1, .changed_doc_keys = &.{"key"} });
    defer alloc.free(payload);
    // The first list begins after magic, version, sequence, hints and fields.
    @memset(payload[payload.len - 11 ..][0..4], 0xff);
    var scratch: BorrowedBinaryRecordScratch = .{};
    defer scratch.deinit(alloc);
    try std.testing.expectError(error.UnexpectedEndOfInput, decodeBinaryRecordBorrowedScratch(alloc, payload, &scratch));
    try std.testing.expectEqual(@as(usize, 0), scratch.changed_doc_keys.capacity);
}

test "change journal trimming preserves small buffers after an oversized record" {
    const alloc = std.testing.allocator;
    var scratch: BorrowedBinaryRecordScratch = .{};
    defer scratch.deinit(alloc);
    try scratch.changed_doc_keys.ensureTotalCapacity(alloc, 8192);
    try scratch.deleted_doc_keys.append(alloc, "deleted");
    try scratch.target_hints.append(alloc, .full_text);
    const deleted_pointer = scratch.deleted_doc_keys.items.ptr;
    const hint_pointer = scratch.target_hints.items.ptr;
    scratch.trimRetainedCapacity(alloc, 4096);
    try std.testing.expectEqual(@as(usize, 0), scratch.changed_doc_keys.capacity);
    try std.testing.expectEqual(deleted_pointer, scratch.deleted_doc_keys.items.ptr);
    try std.testing.expectEqual(hint_pointer, scratch.target_hints.items.ptr);
    try std.testing.expect(scratch.retainedCapacityBytes() <= 4096);
    scratch.trimRetainedCapacity(alloc, 0);
    try std.testing.expectEqual(@as(usize, 0), scratch.retainedCapacityBytes());
}

test "change journal lane projection skips page keys within a fixed buffer" {
    const a = std.testing.allocator;
    const root = try internal_keys.artifactNamedPrefixAlloc(a, "doc", "asset", "units");
    defer a.free(root);
    const page = try internal_keys.documentUnitArtifactKeyAlloc(a, "doc", "units", "page:000001");
    defer a.free(page);
    var keys: [4097][]const u8 = @splat(page);
    keys[2048] = root;
    const raw = try encodeRecord(a, .{
        .version = 2,
        .sequence = 123,
        .target_hints = &.{ .graph, .full_text },
        .changed_doc_keys = &.{ "doc", "key\xff" },
        .deleted_doc_keys = &.{"deleted"},
        .overwritten_doc_keys = &.{"overwritten"},
        .changed_artifact_keys = &keys,
    });
    defer a.free(raw);
    var bytes: [1024]u8 = undefined;
    var scratch = std.heap.FixedBufferAllocator.init(&bytes);
    const alloc = scratch.allocator();
    var view = try LaneProjection.init(alloc, raw);
    defer view.deinit(alloc);
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);
    for ([_]TargetHint{ .full_text, .graph }) |hint| {
        const expected = try encodeRecord(a, .{
            .version = 2,
            .sequence = 123,
            .target_hints = &.{hint},
            .changed_doc_keys = if (hint == .graph) &.{} else &.{ "doc", "key\xff" },
            .deleted_doc_keys = &.{"deleted"},
            .overwritten_doc_keys = if (hint == .graph) &.{} else &.{"overwritten"},
            .changed_artifact_keys = &.{root},
        });
        defer a.free(expected);
        try std.testing.expectEqualSlices(u8, expected, try view.encode(alloc, hint, &out));
    }
}

test "ordered artifact inventory non-text replay skips unit upserts with bounded scratch" {
    const a = std.testing.allocator;
    const unit = try internal_keys.documentUnitArtifactKeyAlloc(a, "doc", "pages", "page:000001");
    defer a.free(unit);
    var keys: [4096][]const u8 = @splat(unit);
    keys[0] = "one";
    keys[256] = "two";
    keys[4095] = "three";
    const raw = try encodeRecord(a, .{
        .sequence = 41,
        .target_hints = &.{ .full_text, .dense_vector, .enrichment },
        .changed_doc_keys = &keys,
        .deleted_doc_keys = &.{"deleted"},
        .overwritten_doc_keys = &.{"overwritten"},
        .changed_artifact_keys = &.{unit},
    });
    defer a.free(raw);
    for ([_]?TargetHint{ null, .enrichment, .dense_vector, .algebraic }) |hint| {
        // Each worker has its own scratch. Releasing a non-tail list on
        // a shared bump allocator would charge it to every later worker.
        var bytes: [1024]u8 align(@alignOf([]const u8)) = undefined;
        var scratch = std.heap.FixedBufferAllocator.init(&bytes);
        const alloc = scratch.allocator();
        var view = try LaneProjection.init(alloc, raw);
        defer view.deinit(alloc);
        var out = std.ArrayListUnmanaged(u8).empty;
        defer out.deinit(alloc);
        var records: BorrowedBinaryRecordScratch = .{};
        defer records.deinit(alloc);
        const payload = if (hint) |h| try view.encode(alloc, h, &out) else raw;
        const record = try decodeBinaryRecordBorrowedScratchSelected(alloc, payload, &records, .{ .exclude_document_units = hint == null });
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{ "one", "two", "three" }), record.changed_doc_keys);
        if (hint != .enrichment) {
            try std.testing.expectEqualStrings("deleted", record.deleted_doc_keys[0]);
            try std.testing.expectEqualStrings("overwritten", record.overwritten_doc_keys[0]);
        }
    }
}

test "change journal lane projection reads legacy JSON and frees partial allocations" {
    const Fixture = struct {
        fn run(alloc: Allocator) !void {
            const json =
                \\{"sequence":9,"target_hints":["graph","enrichment"],"changed_doc_keys":["doc:a"],"deleted_doc_keys":["deleted"],"changed_artifact_keys":["skip"]}
            ;
            var view = try LaneProjection.init(alloc, json);
            defer view.deinit(alloc);
            var out = std.ArrayListUnmanaged(u8).empty;
            defer out.deinit(alloc);
            const projected = try view.encode(alloc, .enrichment, &out);
            try std.testing.expect(isEnrichmentProjection(projected));
            var decoded = try decodeRecord(alloc, projected);
            defer decoded.deinit();
            try std.testing.expectEqualDeep(Record{ .sequence = 9, .target_hints = &.{.enrichment}, .changed_doc_keys = &.{"doc:a"} }, decoded.record);
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Fixture.run, .{});
}

test "change journal asset metadata decode retains only root descriptors" {
    const a = std.testing.allocator;
    const root = try internal_keys.artifactNamedPrefixAlloc(a, "doc", "asset", "units");
    defer a.free(root);
    var keys: [1025][]const u8 = @splat("not-an-asset");
    keys[512] = root;
    const raw = try encodeRecord(a, .{ .sequence = 1, .changed_artifact_keys = &keys });
    defer a.free(raw);
    var scratch: BorrowedBinaryRecordScratch = .{};
    defer scratch.deinit(a);
    const decoded = try decodeBinaryRecordBorrowedScratchSelected(a, raw, &scratch, .{ .asset_roots_only = true });
    try std.testing.expectEqual(@as(usize, 1), decoded.changed_artifact_keys.len);
    try std.testing.expectEqualStrings(root, decoded.changed_artifact_keys[0]);
    try std.testing.expect(scratch.changed_artifact_keys.capacity < 16);
    try std.testing.expectError(error.UnexpectedEndOfInput, decodeBinaryRecordBorrowedScratchSelected(a, raw[0 .. raw.len - 1], &scratch, .{ .asset_roots_only = true }));
}

test "privacy change journal preserves empty document references and deletions" {
    const a = std.testing.allocator;
    var record = try recordFromDerivedBatch(a, .{
        .generated_enrichment_refs = &.{.{ .kind = .asset, .index_name = "privacy", .artifact_name = "privacy", .doc_key = "" }},
        .deleted_keys = &.{""},
    }, 1);
    defer deinitRecord(a, &record);
    try std.testing.expectEqual(@as(usize, 1), record.changed_doc_keys.len);
    try std.testing.expectEqualStrings("", record.changed_doc_keys[0]);
    try std.testing.expectEqual(@as(usize, 1), record.deleted_doc_keys.len);
    try std.testing.expectEqualStrings("", record.deleted_doc_keys[0]);
}

test "change journal binary decoders reject every truncated or trailing field before allocation" {
    const a = std.testing.allocator;
    const raw = try encodeRecord(a, .{ .changed_doc_keys = &.{ "first", "second" }, .deleted_doc_keys = &.{"deleted"}, .overwritten_doc_keys = &.{"overwritten"}, .changed_artifact_keys = &.{"artifact"}, .target_hints = &.{ .graph, .enrichment, .full_text } });
    defer a.free(raw);
    const Fixture = struct {
        fn reject(payload: []const u8, expected: anyerror) !void {
            var denied = std.testing.FailingAllocator.init(std.testing.allocator, .{ .fail_index = 0 });
            const alloc = denied.allocator();
            try std.testing.expectError(expected, LaneProjection.init(alloc, payload));
            try std.testing.expectError(expected, decodeRecord(alloc, payload));
            try std.testing.expectError(expected, decodeBinaryRecordBorrowed(alloc, payload));
            var scratch: BorrowedBinaryRecordScratch = .{};
            defer scratch.deinit(alloc);
            // The last field is unselected; it still must be validated before
            // allocating descriptors for the first, otherwise valid, field.
            try std.testing.expectError(expected, decodeBinaryRecordBorrowedScratchSelected(alloc, payload, &scratch, .{ .changed_artifact_keys = false }));
            try std.testing.expect(!denied.has_induced_failure);
            try std.testing.expectEqual(@as(usize, 0), denied.allocated_bytes);
        }
    };
    for (binary_magic.len..raw.len) |end| try Fixture.reject(raw[0..end], error.UnexpectedEndOfInput);
    const trailing = try std.mem.concat(a, u8, &.{ raw, "x" });
    defer a.free(trailing);
    try Fixture.reject(trailing, error.InvalidBinaryRecord);
    const forged = try a.dupe(u8, raw);
    defer a.free(forged);
    std.mem.writeInt(u32, forged[16..20], std.math.maxInt(u32), .little);
    try Fixture.reject(forged, error.UnexpectedEndOfInput);
    @memcpy(forged, raw);
    forged[15] |= 0x80;
    try Fixture.reject(forged, error.InvalidBinaryRecord);
}

test "change journal allocation failure releases decoded keys and hints once" {
    const a = std.testing.allocator;
    const raw = try encodeRecord(a, .{ .changed_doc_keys = &.{ "first", "second" }, .target_hints = &.{ .graph, .enrichment } });
    defer a.free(raw);
    const Fixture = struct {
        fn run(alloc: Allocator, payload: []const u8) !void {
            var owned = try decodeRecord(alloc, payload);
            defer owned.deinit();
            var borrowed = try decodeBinaryRecordBorrowed(alloc, payload);
            defer borrowed.deinit();
            try std.testing.expectEqualDeep(owned.record, borrowed.record);
        }
    };
    try std.testing.checkAllAllocationFailures(a, Fixture.run, .{raw});
}

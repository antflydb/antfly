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

//! DB integration for context-source dependencies (see
//! `enrichment/context_notices.zig` and `enrichment/context_dependency_store.zig`).
//!
//! * `stageForBatch` runs inside the primary commit and adds shadow updates,
//!   outbox notices, and dependent cleanup to the same atomic store batch.
//! * `drainOutbox` delivers committed notices after commit (and on demand):
//!   own-table notices apply locally; foreign ones go to the host dispatcher.
//!   Entries are removed only after a successful apply, so delivery survives
//!   crashes, restarts, leader transfer, and dispatcher failures.
//! * `applyNotices` performs indexed invalidation and turns rebuilds into
//!   ordinary generated-enrichment replay refs (the native work journal).

const std = @import("std");
const Allocator = std.mem.Allocator;
const docstore_mod = @import("../docstore.zig");
const types = @import("types.zig");
const enrichment_types = @import("enrichment/enrichment_types.zig");
const ctx = @import("enrichment/context_sources.zig");
const store = @import("enrichment/context_dependency_store.zig");
const notices = @import("enrichment/context_notices.zig");
const internal_keys = @import("../internal_keys.zig");
const artifact_ids = @import("artifact_ids.zig");
const artifact_codec = @import("enrichment/artifact_codec.zig");
const command_mod = @import("enrichment/context_dependency_command.zig");
const named = @import("../named_callback.zig");

pub const shadows_complete_key = "\x00\x00__metadata__:context_dependency:shadows_complete";

/// Host delivery for notices whose dependent lives in another table/shard.
/// `deliver` must apply the notice durably (idempotently) on every shard of
/// the dependent table before returning success.
pub const Dispatcher = struct {
    const Methods = struct { deliver: *const fn (ptr: *anyopaque, alloc: Allocator, dependent_table_id: []const u8, encoded_notice: []const u8) anyerror!void };
    const NativeBoundary = named.Boundary(Methods);
    /// Translates errors by name when the host lives in another compiled
    /// unit (the server over the storage engine boundary).
    callback_dispatch: named.Dispatch = NativeBoundary.local_dispatch,
    ptr: *anyopaque,
    deliver: @FieldType(Methods, "deliver"),

    pub fn deliverNotice(self: Dispatcher, alloc: Allocator, dependent_table_id: []const u8, encoded_notice: []const u8) !void {
        return NativeBoundary.call("deliver", self.callback_dispatch, self.deliver, .{ self.ptr, alloc, dependent_table_id, encoded_notice });
    }
};

/// Store `Reader` that serves point reads from a probe transaction and
/// prefix scans from a lazily opened current-scan transaction (the store's
/// probe snapshots do not expose cursors and scan snapshots no point reads).
pub const StoreReader = struct {
    const Txn = @typeInfo(@typeInfo(@TypeOf(docstore_mod.DocStore.beginProbeTxn)).@"fn".return_type.?).error_union.payload;

    primary: *docstore_mod.DocStore,
    probe: Txn,
    scan: ?Txn = null,

    pub fn init(primary: *docstore_mod.DocStore) !StoreReader {
        return .{ .primary = primary, .probe = try primary.beginProbeTxn() };
    }

    pub fn deinit(self: *StoreReader) void {
        if (self.scan) |*txn| txn.abort();
        self.probe.abort();
        self.* = undefined;
    }

    pub fn reader(self: *StoreReader) store.Reader {
        return .{ .ptr = self, .get_fn = getImpl, .scan_fn = scanImpl };
    }

    fn getImpl(p: *anyopaque, alloc: Allocator, key: []const u8) anyerror!?[]u8 {
        const self: *StoreReader = @ptrCast(@alignCast(p));
        const value = self.probe.get(key) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
        return try alloc.dupe(u8, value);
    }

    fn scanImpl(p: *anyopaque, lower: []const u8, upper: []const u8, visitor: store.Reader.Visitor) anyerror!void {
        const self: *StoreReader = @ptrCast(@alignCast(p));
        if (self.scan == null) self.scan = try self.primary.beginCurrentScanTxn();
        var cursor = try self.scan.?.openCursor();
        defer cursor.close();
        var entry = try cursor.seekAtOrAfter(lower);
        while (entry) |e| {
            if (!std.mem.lessThan(u8, e.key, upper)) return;
            if (!try visitor.visit_fn(visitor.ptr, e.key, e.value)) return;
            entry = try cursor.next();
        }
    }
};

fn isUserDocumentKey(key: []const u8) bool {
    return key.len != 0 and key[0] != 0;
}

/// Add context-dependency effects of a primary batch to its store writes.
pub fn stageForBatch(
    alloc: Allocator,
    primary: *docstore_mod.DocStore,
    manager: anytype,
    sequence: u64,
    writes: []const types.BatchWrite,
    deletes: []const []const u8,
    graph_writes: []const types.GraphEdgeWrite,
    graph_deletes: []const types.GraphEdgeDelete,
    /// Field-derived graph edge artifacts written or removed by this batch.
    graph_artifact_keys: []const []const u8,
    store_writes: *std.ArrayListUnmanaged(docstore_mod.KVPair),
    owned_keys: *std.ArrayListUnmanaged([]u8),
    owned_values: *std.ArrayListUnmanaged([]u8),
    delete_keys: *std.ArrayListUnmanaged([]const u8),
    owned_delete_keys: *std.ArrayListUnmanaged([]u8),
) !void {
    if (!manager.hasContextDependents()) return;
    if (writes.len == 0 and deletes.len == 0 and graph_writes.len == 0 and graph_deletes.len == 0 and graph_artifact_keys.len == 0) return;
    const declared = try manager.contextDeclarationsAlloc(alloc);
    defer alloc.free(declared);
    var specs = try notices.buildSourceSpecs(alloc, manager.context_table_id, declared);
    defer specs.deinit();

    var txn_reader = try StoreReader.init(primary);
    defer txn_reader.deinit();
    const reader = txn_reader.reader();
    var plan = store.Plan.init(alloc);
    defer plan.deinit();

    if (!specs.isEmpty()) {
        var changes = std.ArrayListUnmanaged(notices.RowChange).empty;
        defer changes.deinit(alloc);
        var rows_arena = std.heap.ArenaAllocator.init(alloc);
        defer rows_arena.deinit();
        for (writes) |w| if (isUserDocumentKey(w.key)) {
            // Logical row: document fields plus the generated artifacts read
            // by dependents (unchanged by this write, so read as committed).
            const next = if (specs.artifact_names.len == 0) w.value else try logicalRowAlloc(rows_arena.allocator(), reader, manager, w.key, w.value, specs.artifact_names);
            try changes.append(alloc, .{ .key = w.key, .next = next });
        };
        for (deletes) |k| if (isUserDocumentKey(k)) try changes.append(alloc, .{ .key = k, .next = null });
        const complete = try shadowsComplete(alloc, reader, specs.fields_digest);
        const staged = try notices.planStageNotices(alloc, reader, &plan, &specs, manager.context_table_id, sequence, 0, changes.items, complete);
        var edges = std.ArrayListUnmanaged(notices.EdgeChange).empty;
        defer edges.deinit(alloc);
        inline for (.{ graph_writes, graph_deletes }) |list| for (list) |e| try edges.append(alloc, .{ .graph_index = e.index_name, .source = e.source, .target = e.target, .edge_type = e.edge_type });
        if (specs.generated_edges) try appendDerivedEdgesAlloc(rows_arena.allocator(), &edges, alloc, graph_artifact_keys);
        _ = try notices.planStageEdgeNotices(alloc, &plan, &specs, manager.context_table_id, sequence, staged.next_ordinal, edges.items);
    }
    // A deleted dependent retires its live subscriptions and lineage.
    if (manager.hasAssetContextSources()) {
        manager.lockContextDependencies();
        defer manager.unlockContextDependencies();
        for (deletes) |k| {
            if (!isUserDocumentKey(k)) continue;
            for (declared) |d| {
                if (d.dependent_table_id.len != 0) continue;
                try store.planCleanup(alloc, reader, &plan, k, d.artifact, true);
            }
        }
    }

    try owned_keys.ensureUnusedCapacity(alloc, plan.puts.items.len);
    try owned_values.ensureUnusedCapacity(alloc, plan.puts.items.len);
    try store_writes.ensureUnusedCapacity(alloc, plan.puts.items.len);
    try owned_delete_keys.ensureUnusedCapacity(alloc, plan.deletes.items.len);
    try delete_keys.ensureUnusedCapacity(alloc, plan.deletes.items.len);
    for (plan.puts.items) |e| {
        const key = try alloc.dupe(u8, e.key);
        errdefer alloc.free(key);
        const value = try alloc.dupe(u8, e.value);
        owned_keys.appendAssumeCapacity(key);
        owned_values.appendAssumeCapacity(value);
        store_writes.appendAssumeCapacity(.{ .key = key, .value = value });
    }
    for (plan.deletes.items) |k| {
        const key = try alloc.dupe(u8, k);
        owned_delete_keys.appendAssumeCapacity(key);
        delete_keys.appendAssumeCapacity(key);
    }
}

// ---------------------------------------------------------------------------
// Generated data as context input
// ---------------------------------------------------------------------------

/// `{"<artifact>": value|null}` for a row's generated artifacts. Asset bytes
/// render as parsed JSON (or a JSON string), chunk streams as an array of
/// payloads in chunk order, and document embeddings as a vector.
pub fn artifactValuesJsonAlloc(alloc: Allocator, primary: *docstore_mod.DocStore, manager: anytype, doc_key: []const u8, names: []const []const u8) ![]u8 {
    var reader = try StoreReader.init(primary);
    defer reader.deinit();
    return artifactValuesFromReaderAlloc(alloc, reader.reader(), manager, doc_key, names, null);
}

/// Both point reads and prefix scans run on the same storage transaction.
/// The caller owns the arena used for the response and its source identities.
pub fn captureArtifactInputs(a: Allocator, primary: *docstore_mod.DocStore, manager: anytype, doc_key: []const u8, names: []const []const u8, own_table_id: u64, include_rows: bool) !@import("context_host_wire.zig").CapturedArtifactRowEvidence {
    var snapshot = try primary.beginReadTxnWithBlockCacheAdmission(.transient);
    defer snapshot.abort();
    var reader: store.TxnReader(@TypeOf(snapshot)) = .{ .txn = &snapshot };
    var audience: InputAudience = .{ .own_table_id = own_table_id, .rows_complete = include_rows };
    const values = try artifactValuesFromReaderAlloc(a, reader.reader(), manager, doc_key, names, @as(?*InputAudience, &audience));
    std.mem.sort([]const u8, audience.identities.keys(), {}, struct {
        fn lessThan(_: void, lhs: []const u8, rhs: []const u8) bool {
            return std.mem.lessThan(u8, lhs, rhs);
        }
    }.lessThan);
    const Row = @import("context_host_wire.zig").CapturedArtifactRowEvidence.Row;
    const wire_rows = if (audience.qualifiedRows()) |rows| blk: {
        const wire = try a.alloc(Row, rows.len);
        for (rows, wire) |row, *dst| dst.* = .fromBound(row);
        break :blk wire;
    } else null;
    return .{
        .capture = .{
            .values_json = values,
            .inherited_source_table_ids = audience.identities.keys(),
            .complete = audience.complete,
        },
        .rows = wire_rows,
    };
}

const InputAudience = struct {
    own_table_id: u64,
    identities: std.StringArrayHashMapUnmanaged(void) = .empty,
    complete: bool = true,
    rows_complete: bool = false,
    rows: std.ArrayListUnmanaged(store.BoundSourceRow) = .empty,
    row_key_bytes: usize = 0,

    fn qualifiedRows(self: *InputAudience) ?[]const store.BoundSourceRow {
        if (!self.complete or !self.rows_complete or self.rows.items.len == 0) return null;
        const canonical = store.canonicalizeBoundSourceRows(self.rows.items) orelse return null;
        self.rows.items.len = canonical.len;
        return canonical;
    }

    fn addRows(self: *InputAudience, a: Allocator, fields: std.json.ObjectMap, declaration: *const ctx.Config, frontier: std.json.ObjectMap) !void {
        if (!self.rows_complete or !self.complete) return;
        var rows: [ctx.max_sources]store.BoundSourceRow = undefined;
        const proven_rows = (try store.directDocumentRows(fields, declaration, self.own_table_id, &rows)) orelse {
            self.rows_complete = false;
            return;
        };
        for (frontier.keys()) |identity| {
            for (proven_rows) |row| {
                if (std.mem.eql(u8, row.table_id, identity)) break;
            } else {
                self.rows_complete = false;
                return;
            }
        }
        try self.appendRows(a, proven_rows);
        if (self.rows_complete) try self.appendRows(a, try store.manifestInheritedRowsAlloc(a, fields));
    }

    fn appendRows(self: *InputAudience, a: Allocator, rows: []const store.BoundSourceRow) !void {
        // Bound the aggregate proof independently of the artifact payloads.
        if (self.rows.items.len +| rows.len > store.max_inherited_rows) {
            self.rows_complete = false;
            return;
        }
        for (rows) |row| {
            self.row_key_bytes +|= row.key.len;
            if (self.row_key_bytes > store.max_inherited_row_key_bytes) {
                self.rows_complete = false;
                return;
            }
            try self.rows.append(a, .{
                .table_id = try a.dupe(u8, row.table_id),
                .key = try a.dupe(u8, row.key),
                .row_digest = row.row_digest,
            });
        }
    }

    fn add(self: *InputAudience, a: Allocator, raw_identity: []const u8) !void {
        var buffer: [store.max_server_table_identity_len]u8 = undefined;
        if (raw_identity.len == 0 and self.own_table_id == 0) return;
        const identity = if (raw_identity.len == 0) store.formatServerTableIdentity(&buffer, self.own_table_id) else raw_identity;
        if (store.parseServerTableIdentity(identity) == null) {
            self.complete = false;
            return;
        }
        if (!self.identities.contains(identity)) try self.identities.put(a, try a.dupe(u8, identity), {});
    }

    fn captureAsset(self: *InputAudience, a: Allocator, reader: store.Reader, doc_key: []const u8, cfg: anytype, payload: []const u8) !void {
        const encoded = (try store.loadBoundManifest(a, reader, doc_key, cfg.name, payload)) orelse {
            self.complete = false;
            return;
        };
        defer a.free(encoded);
        var manifest = try store.decodeManifestAlloc(a, encoded);
        defer manifest.deinit();
        const fields = manifest.value().object;
        const frontier = fields.get("frontier") orelse return error.InvalidDependencyState;
        if (frontier != .string or frontier.string.len == 0) return error.InvalidDependencyState;
        var sources = try std.json.parseFromSlice(std.json.Value, a, frontier.string, .{});
        defer sources.deinit();
        if (sources.value != .object) return error.InvalidDependencyState;
        if (!try store.publicationAudienceQualified(a, reader, cfg.name, sources.value.object.keys()))
            self.complete = false;
        for (sources.value.object.keys(), sources.value.object.values()) |identity, position| {
            if (position != .string) return error.InvalidDependencyState;
            try self.add(a, identity);
        }
        const inherited = fields.get("inherited_source_table_ids");
        if (inherited) |ids| {
            for (ids.array.items) |identity| try self.add(a, identity.string);
            if (!self.rows_complete or !fields.contains("inherited_rows")) {
                self.rows_complete = false;
                return;
            }
        }
        // Reproducing the direct scope requires the declaration bound to
        // this output and no unrecorded auxiliary producer inputs.
        if (cfg.context_sources_json.len == 0 or cfg.source_artifact_name.len != 0 or
            cfg.neighbor_context_json.len != 0 or cfg.prior_context_json.len != 0)
        {
            if (inherited == null) self.complete = false;
            self.rows_complete = false;
            return;
        }
        var declaration = try ctx.parseStoredJson(a, cfg.context_sources_json);
        defer declaration.deinit();
        const digest = fields.get("config_digest") orelse return error.InvalidDependencyState;
        if (digest != .string) return error.InvalidDependencyState;
        const captured_digest = store.parseRevision(digest.string) orelse return error.InvalidDependencyState;
        if (!std.mem.eql(u8, &captured_digest, &declaration.digest())) {
            if (inherited == null) self.complete = false;
            self.rows_complete = false;
            return;
        }
        if (inherited == null) {
            for (declaration.sources) |src| {
                if (src.artifact_names.len != 0 or src.kind == .search or
                    (src.kind == .graph and src.graph.include_generated)) self.complete = false;
            }
        }
        try self.addRows(a, fields, &declaration, sources.value.object);
    }
};

test "artifact input capture qualifies the source audience of the exact bytes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Fixture = struct {
        entries: std.StringHashMapUnmanaged([]const u8) = .empty,

        fn get(ptr: *anyopaque, alloc: Allocator, key: []const u8) anyerror!?[]u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            const value = self.entries.get(key) orelse return null;
            return try alloc.dupe(u8, value);
        }

        fn scan(ptr: *anyopaque, start: []const u8, end: []const u8, visitor: store.Reader.Visitor) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            var entries = self.entries.iterator();
            while (entries.next()) |entry| {
                const key = entry.key_ptr.*;
                if (std.mem.order(u8, key, start) == .lt or std.mem.order(u8, key, end) != .lt) continue;
                if (!try visitor.visit_fn(visitor.ptr, key, entry.value_ptr.*)) return;
            }
        }
    };
    var fixture: Fixture = .{};
    const reader: store.Reader = .{ .ptr = &fixture, .get_fn = Fixture.get, .scan_fn = Fixture.scan };
    var declaration = try ctx.parsePublicJson(a,
        \\{"peer":{"document":{"table":"source","key_from":"/ref"},"fields":["title"]}}
    , "");
    defer declaration.deinit();
    @constCast(&declaration.sources[0]).table_id = "srv:10";
    const config = .{ .name = "summary", .context_sources_json = try declaration.canonicalJsonAlloc(a), .source_artifact_name = "", .neighbor_context_json = "", .prior_context_json = "" };
    const payload = "bound source input";
    var digest: store.Digest = undefined;
    std.crypto.hash.sha2.Sha256.hash(payload, &digest, .{});
    try fixture.entries.put(a, try store.stateKeyAlloc(a, "row", config.name), try store.encodeStateAlloc(a, .{ .published_version = 1 }));
    const history_key = try store.historyKeyAlloc(a, "row", config.name, 1);
    var manifest: store.Manifest = .{
        .version = 1,
        .generation = 1,
        .input_fingerprint = @splat(0),
        .config_digest = declaration.digest(),
        .frontier = "{\"srv:10\":\"position\"}",
        .output_digest = digest,
    };
    try fixture.entries.put(a, history_key, try store.encodeManifestAlloc(a, manifest));
    const prefix = try store.publicationAudiencePrefixAlloc(a, config.name);
    try fixture.entries.put(a, try std.mem.concat(a, u8, &.{ prefix, "srv:10" }), "");

    var legacy: InputAudience = .{ .own_table_id = 20, .rows_complete = true };
    try legacy.captureAsset(a, reader, "row", config, payload);
    try std.testing.expect(legacy.complete);
    try std.testing.expectEqualStrings("srv:10", legacy.identities.keys()[0]);
    try std.testing.expect(legacy.qualifiedRows() == null);

    var row: store.ManifestInput = .{
        .source = "peer",
        .table_id = "srv:10",
        .key = "peer:1",
        .revision = @splat(1),
        .row_digest = store.sourceRowDigest("{\"title\":\"from source\"}"),
    };
    manifest.inputs = (&row)[0..1];
    try fixture.entries.put(a, history_key, try store.encodeManifestAlloc(a, manifest));
    var capture: InputAudience = .{ .own_table_id = 20, .rows_complete = true };
    try capture.captureAsset(a, reader, "row", config, payload);
    try capture.captureAsset(a, reader, "row", config, payload);
    const qualified = capture.qualifiedRows().?;
    try std.testing.expectEqual(@as(usize, 1), qualified.len);
    try std.testing.expectEqualStrings("srv:10", qualified[0].table_id);
    try std.testing.expectEqualStrings("peer:1", qualified[0].key);
    try std.testing.expectEqual(row.row_digest.?, qualified[0].row_digest);

    row.row_digest = store.sourceRowDigest("{\"title\":\"different capture\"}");
    try fixture.entries.put(a, history_key, try store.encodeManifestAlloc(a, manifest));
    try capture.captureAsset(a, reader, "row", config, payload);
    try std.testing.expect(capture.qualifiedRows() == null);

    var replacement: InputAudience = .{ .own_table_id = 20, .rows_complete = true };
    try replacement.captureAsset(a, reader, "row", config, "replacement");
    try std.testing.expect(!replacement.complete);
    try std.testing.expectEqual(@as(usize, 0), replacement.identities.count());
    try std.testing.expect(replacement.qualifiedRows() == null);

    var chained_decl = try ctx.parsePublicJson(a,
        \\{"peer":{"document":{"table":"source","key_from":"/ref"},"fields":["_artifacts.previous"]}}
    , "");
    defer chained_decl.deinit();
    @constCast(&chained_decl.sources[0]).table_id = "srv:10";
    var chained_cfg = config;
    chained_cfg.context_sources_json = try chained_decl.canonicalJsonAlloc(a);
    manifest.config_digest = chained_decl.digest();
    manifest.inherited_source_table_ids = &.{"srv:9"};
    const ancestor: store.BoundSourceRow = .{
        .table_id = "srv:9",
        .key = "grandparent:1",
        .row_digest = store.sourceRowDigest("{\"title\":\"original ancestor\"}"),
    };
    manifest.inherited_rows = &.{ancestor};
    try fixture.entries.put(a, try std.mem.concat(a, u8, &.{ prefix, "srv:9" }), "");
    try fixture.entries.put(a, history_key, try store.encodeManifestAlloc(a, manifest));

    var chained: InputAudience = .{ .own_table_id = 20, .rows_complete = true };
    try chained.captureAsset(a, reader, "row", chained_cfg, payload);
    try std.testing.expect(chained.complete);
    const chain_rows = chained.qualifiedRows().?;
    try std.testing.expectEqual(@as(usize, 2), chain_rows.len);
    try std.testing.expectEqualStrings(row.key, chain_rows[0].key);
    try std.testing.expectEqualDeep(ancestor, chain_rows[1]);

    var changed_config: InputAudience = .{ .own_table_id = 20, .rows_complete = true };
    try changed_config.captureAsset(a, reader, "row", config, payload);
    try std.testing.expect(changed_config.complete);
    try std.testing.expect(changed_config.qualifiedRows() == null);

    try fixture.entries.put(a, try std.mem.concat(a, u8, &.{ prefix, store.missing_restored_audience }), "");
    var restored: InputAudience = .{ .own_table_id = 20, .rows_complete = true };
    try restored.captureAsset(a, reader, "row", config, payload);
    try std.testing.expect(!restored.complete);
    try std.testing.expect(restored.qualifiedRows() == null);
}

fn appendPayloadValue(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), raw: []const u8) !void {
    const public = try @import("../hierarchy_navigation.zig").publicArtifactPayloadAlloc(alloc, raw);
    defer alloc.free(public);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    if (std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), public, .{})) |value| {
        try ctx.appendCanonicalValue(alloc, out, value);
    } else |_| {
        if (std.unicode.utf8ValidateSlice(public)) try ctx.appendJsonString(alloc, out, public) else try out.appendSlice(alloc, "null");
    }
}

fn artifactValuesFromReaderAlloc(alloc: Allocator, reader: store.Reader, manager: anytype, doc_key: []const u8, names: []const []const u8, audience: anytype) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.append(alloc, '{');
    for (names, 0..) |name, i| {
        if (i != 0) try out.append(alloc, ',');
        try ctx.appendJsonString(alloc, &out, name);
        try out.append(alloc, ':');
        const start = out.items.len;
        if (manager.getEnrichment(.asset, name)) |cfg| {
            const key = try internal_keys.artifactNamedPrefixAlloc(alloc, doc_key, "asset", name);
            defer alloc.free(key);
            if (try reader.get(alloc, key)) |raw| {
                defer alloc.free(raw);
                if (audience) |capture| try capture.captureAsset(alloc, reader, doc_key, cfg, raw);
                try appendPayloadValue(alloc, &out, raw);
            } else if (audience) |capture| {
                capture.complete = false;
            }
        } else if (manager.getEnrichment(.embedding, name) != null) {
            if (audience) |capture| capture.complete = false;
            const key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, doc_key, name);
            defer alloc.free(key);
            if (try reader.get(alloc, key)) |raw| {
                defer alloc.free(raw);
                if (artifact_codec.denseEmbeddingVectorView(raw) catch null) |vector| {
                    try out.append(alloc, '[');
                    for (vector, 0..) |f, j| {
                        if (j != 0) try out.append(alloc, ',');
                        try out.print(alloc, "{d}", .{f});
                    }
                    try out.append(alloc, ']');
                }
            }
        } else if (manager.getEnrichment(.chunk, name) != null) {
            if (audience) |capture| capture.complete = false;
            const prefix = try internal_keys.artifactNamedPrefixAlloc(alloc, doc_key, "chunk", name);
            defer alloc.free(prefix);
            const record_prefix = try std.mem.concat(alloc, u8, &.{ prefix, &.{internal_keys.chunk_record_kind} });
            defer alloc.free(record_prefix);
            const Collect = struct {
                alloc: Allocator,
                out: *std.ArrayListUnmanaged(u8),
                count: usize = 0,
                fn visit(p: *anyopaque, _: []const u8, value: []const u8) anyerror!bool {
                    const self: *@This() = @ptrCast(@alignCast(p));
                    if (self.count != 0) try self.out.append(self.alloc, ',');
                    try appendPayloadValue(self.alloc, self.out, value);
                    self.count += 1;
                    return self.count < 4096;
                }
            };
            try out.append(alloc, '[');
            var collect = Collect{ .alloc = alloc, .out = &out };
            try reader.scanPrefix(alloc, record_prefix, .{ .ptr = &collect, .visit_fn = Collect.visit });
            try out.append(alloc, ']');
        } else if (audience) |capture| capture.complete = false;
        if (out.items.len == start) try out.appendSlice(alloc, "null");
    }
    try out.append(alloc, '}');
    return out.toOwnedSlice(alloc);
}

/// Document JSON plus `_artifacts` (the read artifacts), as one logical row.
fn logicalRowAlloc(a: Allocator, reader: store.Reader, manager: anytype, doc_key: []const u8, doc_json: []const u8, names: []const []const u8) ![]const u8 {
    var row = std.json.parseFromSliceLeaky(std.json.Value, a, doc_json, .{}) catch return doc_json;
    if (row != .object) return doc_json;
    const values = try artifactValuesFromReaderAlloc(a, reader, manager, doc_key, names, null);
    try row.object.put(a, "_artifacts", try std.json.parseFromSliceLeaky(std.json.Value, a, values, .{}));
    return std.json.Stringify.valueAlloc(a, row, .{});
}

/// Graph edge artifacts (field-derived or generated) as edge changes.
fn appendDerivedEdgesAlloc(a: Allocator, edges: *std.ArrayListUnmanaged(notices.EdgeChange), list_alloc: Allocator, keys: []const []const u8) !void {
    for (keys) |key| {
        if (!internal_keys.isGraphEdgeArtifactKey(key)) continue;
        const identity = (try internal_keys.parseGraphEdgeArtifactKeyAlloc(a, key)) orelse continue;
        try edges.append(list_alloc, .{
            .graph_index = identity.index_name,
            .source = if (identity.logical_source.len != 0) identity.logical_source else identity.doc_key,
            .target = identity.target_doc_key,
            .edge_type = identity.edge_type,
            .artifact_derived = true,
        });
    }
}

var marker_counter = std.atomic.Value(usize).init(0);

pub const pending_prefix = "\x00\x00__metadata__:context_dependency:generated_pending:";
/// A follower's single crash intent (see `markGeneratedPending`).
const follower_marker_key = pending_prefix ++ "follower";
const reconcile_cursor_key = "\x00\x00__metadata__:context_dependency:reconcile_cursor";
const reconcile_settled_key = "\x00\x00__metadata__:context_dependency:reconcile_settled";

fn readsGenerated(manager: anytype, batch: anytype) bool {
    if (!manager.hasContextDependents() or !manager.contextReadsGenerated()) return false;
    return batch.changed_artifact_keys.len != 0 or batch.deleted_keys.len != 0 or batch.graph_writes.len != 0;
}

/// Durable intent written before a generated record that may change context
/// inputs. Cleared when its notices are staged; a leftover marker (crash in
/// between) triggers a reconcile that compares shadows with current values.
pub fn markGeneratedPending(alloc: Allocator, primary: *docstore_mod.DocStore, manager: anytype, batch: anytype) !?u64 {
    if (!readsGenerated(manager, batch)) return null;
    if (manager.context_replication) |replication| if (!replication.isOwner()) {
        // A follower never stages these notices (the leader proposes them)
        // and never reconciles while it follows. It only has to remember
        // that, if it is promoted, it cannot know whether the old leader
        // staged every record: one fixed marker says so, and the reconcile
        // it triggers after promotion settles it. Unique markers per record
        // would grow without bound on every follower.
        try primary.put(follower_marker_key, "");
        return null;
    };
    // Unique per marker within the process; addresses vary across processes.
    const n = marker_counter.fetchAdd(1, .monotonic);
    const token = std.hash.Wyhash.hash(@intFromPtr(primary) ^ @intFromPtr(&marker_counter), std.mem.asBytes(&n));
    const key = try std.fmt.allocPrint(alloc, "{s}{x:0>16}", .{ pending_prefix, token });
    defer alloc.free(key);
    try primary.put(key, "");
    return token;
}

/// Stage notices for artifacts and generated edges changed by a committed
/// generated record. Next values are the shadow's document fields with the
/// current artifacts substituted (an artifact change never changes fields).
pub fn stageGenerated(alloc: Allocator, primary: *docstore_mod.DocStore, manager: anytype, sequence: u64, batch: anytype, token: ?u64) !void {
    const t = token orelse return;
    const declared = try manager.contextDeclarationsAlloc(alloc);
    defer alloc.free(declared);
    var specs = try notices.buildSourceSpecs(alloc, manager.context_table_id, declared);
    defer specs.deinit();
    const marker = try std.fmt.allocPrint(alloc, "{s}{x:0>16}", .{ pending_prefix, t });
    defer alloc.free(marker);
    const replicated = manager.context_replication != null;
    const Pass = struct {
        manager: @TypeOf(manager),
        specs: *const notices.SourceSpecs,
        sequence: u64,
        batch: @TypeOf(batch),
        /// Local commits clear the marker with the notices; replicated
        /// plans never carry replica-local markers.
        marker: ?[]const u8,
        fn run(p: *anyopaque, alloc_: Allocator, reader: store.Reader, plan: *store.Plan) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(p));
            try planGenerated(alloc_, reader, plan, self.manager, self.specs, self.sequence, self.batch);
            if (self.marker) |key| try plan.delete(key);
        }
    };
    var pass = Pass{ .manager = manager, .specs = &specs, .sequence = sequence, .batch = batch, .marker = if (replicated) null else marker };
    // Replicated: the leader proposes the shadows and notices so every
    // replica applies the same plan (followers never stage them locally).
    try planAndCommit(alloc, primary, manager, .{ .ptr = &pass, .plan_fn = Pass.run });
    if (replicated) try primary.putBatch(&.{}, &.{marker});
}

fn planGenerated(alloc: Allocator, reader: store.Reader, plan: *store.Plan, manager: anytype, specs: *const notices.SourceSpecs, sequence: u64, batch: anytype) !void {
    if (specs.isEmpty() or (specs.artifact_names.len == 0 and !specs.generated_edges)) return;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var docs = std.StringArrayHashMapUnmanaged(void).empty;
    var edge_keys = std.ArrayListUnmanaged([]const u8).empty;
    inline for (.{ batch.changed_artifact_keys, batch.deleted_keys }) |keys| for (keys) |key| {
        if (internal_keys.isGraphEdgeArtifactKey(key)) {
            try edge_keys.append(a, key);
            continue;
        }
        const ref = (artifact_ids.decodeArtifactRefAlloc(a, key) catch null) orelse continue;
        for (specs.artifact_names) |name| if (std.mem.eql(u8, name, ref.name)) {
            try docs.put(a, ref.document_id, {});
            break;
        };
    };
    var changes = std.ArrayListUnmanaged(notices.RowChange).empty;
    for (docs.keys()) |doc| {
        const values = try artifactValuesFromReaderAlloc(a, reader, manager, doc, specs.artifact_names, null);
        const shadow = try reader.get(a, try notices.shadowKeyAlloc(a, doc));
        var base: std.json.Value = .{ .object = .empty };
        if (shadow) |raw| if (raw.len >= 32 and std.mem.eql(u8, raw[0..32], &specs.fields_digest)) {
            base = std.json.parseFromSliceLeaky(std.json.Value, a, raw[32..], .{}) catch base;
        };
        if (shadow == null) {
            // No shadow yet: take the document itself.
            const doc_key = try internal_keys.documentKeyAlloc(a, doc);
            if (try reader.get(a, doc_key)) |raw| base = std.json.parseFromSliceLeaky(std.json.Value, a, raw, .{}) catch base;
        }
        if (base != .object) continue;
        try base.object.put(a, "_artifacts", try std.json.parseFromSliceLeaky(std.json.Value, a, values, .{}));
        try changes.append(a, .{ .key = doc, .next = try std.json.Stringify.valueAlloc(a, base, .{}) });
    }
    const complete = try shadowsComplete(alloc, reader, specs.fields_digest);
    const staged = try notices.planStageNotices(alloc, reader, plan, specs, manager.context_table_id, sequence, 0x4000_0000, changes.items, complete);
    if (specs.generated_edges) {
        var edges = std.ArrayListUnmanaged(notices.EdgeChange).empty;
        defer edges.deinit(alloc);
        try appendDerivedEdgesAlloc(a, &edges, alloc, edge_keys.items);
        for (batch.graph_writes) |e| try edges.append(alloc, .{ .graph_index = e.index_name, .source = e.source, .target = e.target, .edge_type = e.edge_type, .artifact_derived = true });
        _ = try notices.planStageEdgeNotices(alloc, plan, specs, manager.context_table_id, sequence, staged.next_ordinal, edges.items);
    }
}

/// One reconcile page after an interrupted generated record: recompute
/// logical rows (document plus artifacts) and stage exactly the differences
/// from their shadows. With `done`, the final page also records the digest of
/// the pending markers it settles; the markers are cleared once that record
/// is visible (immediately when the plan committed in this call, otherwise on
/// the next pass after the deferred proposal applied).
pub fn reconcilePage(alloc: Allocator, primary: *docstore_mod.DocStore, manager: anytype, sequence: u64, rows: []const notices.RowChange, done: bool) !void {
    const declared = try manager.contextDeclarationsAlloc(alloc);
    defer alloc.free(declared);
    var specs = try notices.buildSourceSpecs(alloc, manager.context_table_id, declared);
    defer specs.deinit();
    var markers = try pendingMarkersAlloc(alloc, primary);
    defer markers.deinit(alloc);
    const Pass = struct {
        manager: @TypeOf(manager),
        specs: *const notices.SourceSpecs,
        rows: []const notices.RowChange,
        sequence: u64,
        done: bool,
        settled: ctx.Digest,
        fn run(p: *anyopaque, a: Allocator, reader: store.Reader, plan: *store.Plan) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(p));
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            var changes = std.ArrayListUnmanaged(notices.RowChange).empty;
            for (self.rows) |row| {
                const raw = row.next orelse continue;
                try changes.append(arena.allocator(), .{ .key = row.key, .next = if (self.specs.artifact_names.len == 0) raw else try logicalRowAlloc(arena.allocator(), reader, self.manager, row.key, raw, self.specs.artifact_names) });
            }
            if (!self.specs.isEmpty()) _ = try notices.planStageNotices(a, reader, plan, self.specs, self.manager.context_table_id, self.sequence, 0x6000_0000, changes.items, true);
            if (self.done) {
                try plan.delete(reconcile_cursor_key);
                try plan.put(reconcile_settled_key, &self.settled);
            } else if (self.rows.len != 0) {
                try plan.put(reconcile_cursor_key, self.rows[self.rows.len - 1].key);
            }
        }
    };
    var pass = Pass{ .manager = manager, .specs = &specs, .rows = rows, .sequence = sequence, .done = done, .settled = markers.digest };
    try planAndCommit(alloc, primary, manager, .{ .ptr = &pass, .plan_fn = Pass.run });
    if (!done) return;
    // A deferred plan has not applied yet; the next pass settles the markers
    // once its record is visible (or re-runs the reconcile if it never is).
    if (active_collector != null) return;
    try deleteMarkers(primary, markers.keys.items);
}

/// Pending markers are replica-local crash intents (never replicated, so
/// never part of a replicated read set).
const PendingMarkers = struct {
    keys: std.ArrayListUnmanaged([]u8) = .empty,
    digest: ctx.Digest = @splat(0),

    fn deinit(self: *PendingMarkers, alloc: Allocator) void {
        for (self.keys.items) |k| alloc.free(k);
        self.keys.deinit(alloc);
    }
};

fn pendingMarkersAlloc(alloc: Allocator, primary: *docstore_mod.DocStore) !PendingMarkers {
    var reader_state = try StoreReader.init(primary);
    defer reader_state.deinit();
    const Collect = struct {
        alloc: Allocator,
        out: PendingMarkers = .{},
        hash: std.crypto.hash.sha2.Sha256 = std.crypto.hash.sha2.Sha256.init(.{}),
        fn visit(p: *anyopaque, key: []const u8, _: []const u8) anyerror!bool {
            const self: *@This() = @ptrCast(@alignCast(p));
            const owned = try self.alloc.dupe(u8, key);
            errdefer self.alloc.free(owned);
            try self.out.keys.append(self.alloc, owned);
            var len: [8]u8 = undefined;
            std.mem.writeInt(u64, &len, key.len, .little);
            self.hash.update(&len);
            self.hash.update(key);
            return true;
        }
    };
    var collect = Collect{ .alloc = alloc };
    errdefer collect.out.deinit(alloc);
    try reader_state.reader().scanPrefix(alloc, pending_prefix, .{ .ptr = &collect, .visit_fn = Collect.visit });
    collect.hash.final(&collect.out.digest);
    return collect.out;
}

fn deleteMarkers(primary: *docstore_mod.DocStore, keys: []const []u8) !void {
    if (keys.len != 0) try primary.putBatch(&.{}, @ptrCast(keys));
}

/// Clear pending markers whose reconcile has applied: the replicated settle
/// record matches the current marker set. Returns true when no markers
/// remain afterwards. New markers written since change the digest, so their
/// records are reconciled again.
pub fn settleReconciledMarkers(alloc: Allocator, primary: *docstore_mod.DocStore) !bool {
    var markers = try pendingMarkersAlloc(alloc, primary);
    defer markers.deinit(alloc);
    if (markers.keys.items.len == 0) return true;
    var reader = try StoreReader.init(primary);
    defer reader.deinit();
    const settled = (try reader.reader().get(alloc, reconcile_settled_key)) orelse return false;
    defer alloc.free(settled);
    if (!std.mem.eql(u8, settled, &markers.digest)) return false;
    try deleteMarkers(primary, markers.keys.items);
    return true;
}

pub fn reconcileCursorAlloc(alloc: Allocator, primary: *docstore_mod.DocStore) !?[]u8 {
    var reader = try StoreReader.init(primary);
    defer reader.deinit();
    return reader.reader().get(alloc, reconcile_cursor_key);
}

fn shadowsComplete(alloc: Allocator, reader: store.Reader, fields_digest: ctx.Digest) !bool {
    const raw = (try reader.get(alloc, shadows_complete_key)) orelse return false;
    defer alloc.free(raw);
    return raw.len == 32 and std.mem.eql(u8, raw, &fields_digest);
}

pub fn shadowsCompleteForCurrent(alloc: Allocator, reader: store.Reader, manager: anytype) !bool {
    const declared = try manager.contextDeclarationsAlloc(alloc);
    defer alloc.free(declared);
    var specs = try notices.buildSourceSpecs(alloc, manager.context_table_id, declared);
    defer specs.deinit();
    if (specs.isEmpty()) return true;
    return shadowsComplete(alloc, reader, specs.fields_digest);
}

/// Backfill covering shadows for one page of existing rows.
pub fn backfillShadowPage(alloc: Allocator, primary: *docstore_mod.DocStore, manager: anytype, rows: []const notices.RowChange) !usize {
    return backfillShadowPageWithCursor(alloc, primary, manager, rows, null, null, false);
}

/// One backfill page; `cursor_key`/`cursor` (when given) are written in the
/// same commit, so a replicated owner advances shadows and cursor together.
/// With `complete`, the same commit marks shadows complete for the current
/// field set, so completion can never apply without its final page.
pub fn backfillShadowPageWithCursor(alloc: Allocator, primary: *docstore_mod.DocStore, manager: anytype, rows: []const notices.RowChange, cursor_key: ?[]const u8, cursor: ?[]const u8, complete: bool) !usize {
    const declared = try manager.contextDeclarationsAlloc(alloc);
    defer alloc.free(declared);
    var specs = try notices.buildSourceSpecs(alloc, manager.context_table_id, declared);
    defer specs.deinit();
    if (specs.isEmpty()) return 0;
    const Pass = struct {
        manager: @TypeOf(manager),
        specs: *const notices.SourceSpecs,
        rows: []const notices.RowChange,
        cursor_key: ?[]const u8,
        cursor: ?[]const u8,
        complete: bool,
        written: usize = 0,
        fn run(p: *anyopaque, a: Allocator, reader: store.Reader, plan: *store.Plan) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(p));
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            var logical = std.ArrayListUnmanaged(notices.RowChange).empty;
            for (self.rows) |row| {
                const raw = row.next orelse continue;
                try logical.append(arena.allocator(), .{ .key = row.key, .next = if (self.specs.artifact_names.len == 0) raw else try logicalRowAlloc(arena.allocator(), reader, self.manager, row.key, raw, self.specs.artifact_names) });
            }
            self.written = try notices.planBackfillShadows(a, reader, plan, self.specs, logical.items);
            if (self.cursor_key) |key| {
                if (self.cursor) |value| try plan.put(key, value) else try plan.delete(key);
            }
            if (self.complete) try plan.put(shadows_complete_key, &self.specs.fields_digest);
        }
    };
    var pass = Pass{ .manager = manager, .specs = &specs, .rows = rows, .cursor_key = cursor_key, .cursor = cursor, .complete = complete };
    try planAndCommit(alloc, primary, manager, .{ .ptr = &pass, .plan_fn = Pass.run });
    return pass.written;
}

pub const ApplySummary = struct {
    rebuild_refs: []enrichment_types.GeneratedEnrichmentRef = &.{},
    /// Leading notices planned and consumed. The rest did not fit one
    /// command's effect budget and remain for the next pass.
    processed: usize = 0,
    invalidated: usize = 0,
    debounced: usize = 0,
    stale_only: usize = 0,

    pub fn deinit(self: *ApplySummary, alloc: Allocator) void {
        for (self.rebuild_refs) |ref| enrichment_types.freeGeneratedRef(alloc, ref);
        alloc.free(self.rebuild_refs);
        self.* = undefined;
    }
};

fn appendRef(alloc: Allocator, refs: *std.ArrayListUnmanaged(enrichment_types.GeneratedEnrichmentRef), artifact: []const u8, doc_key: []const u8) !void {
    for (refs.items) |r| if (std.mem.eql(u8, r.artifact_name, artifact) and std.mem.eql(u8, r.doc_key, doc_key)) return;
    const ref = try enrichment_types.cloneGeneratedRef(alloc, .{ .kind = .asset, .index_name = artifact, .artifact_name = artifact, .doc_key = doc_key });
    errdefer enrichment_types.freeGeneratedRef(alloc, ref);
    try refs.append(alloc, ref);
}

/// Parses dependents' declarations once per apply call to evaluate residual
/// notices against each subscriber's parameters.
fn SourceCache(comptime Manager: type) type {
    return struct {
        alloc: Allocator,
        manager: Manager,
        configs: std.StringHashMapUnmanaged(ctx.Config) = .empty,

        fn deinit(self: *@This()) void {
            var it = self.configs.valueIterator();
            while (it.next()) |c| c.deinit();
            self.configs.deinit(self.alloc);
        }

        fn sources(self: *@This()) notices.SourceLookup {
            return .{ .ptr = self, .lookup_fn = lookupFn, .row_filter = @import("context_source_db_reader.zig").row_filter };
        }

        fn lookupFn(p: *anyopaque, artifact: []const u8, spec: ctx.Digest) ?*const ctx.Source {
            const self: *@This() = @ptrCast(@alignCast(p));
            if (self.configs.getPtr(artifact)) |c| return c.findSpec(spec);
            const entry = self.manager.getEnrichment(.asset, artifact) orelse return null;
            if (entry.context_sources_json.len == 0) return null;
            const config = ctx.parseStoredJson(self.alloc, entry.context_sources_json) catch return null;
            self.configs.put(self.alloc, entry.name, config) catch {
                var c = config;
                c.deinit();
                return null;
            };
            return self.configs.getPtr(artifact).?.findSpec(spec);
        }
    };
}

/// Apply encoded notices against this DB's subscriptions in one batch and
/// return the rebuilds to journal. Remaining fan-out is re-staged in this
/// DB's outbox as a continuation (bounded work per call).
pub fn applyNotices(
    alloc: Allocator,
    primary: *docstore_mod.DocStore,
    manager: anytype,
    encoded: []const []const u8,
    now_ms: u64,
    range_lower: []const u8,
    range_upper: []const u8,
) !ApplySummary {
    return applyNoticesConsuming(alloc, primary, manager, encoded, &.{}, now_ms, range_lower, range_upper);
}

/// Apply notices and, in the same commit, delete the store keys they were
/// read from (a replicated dependent's inbox).
/// Worst-case effects of planning one more notice (or one debounced page):
/// each of up to `default_fanout_page` dependents writes its state and may
/// add a debounce entry, plus a continuation and the consumed inbox key.
const notice_effect_headroom: usize = 2 * notices.default_fanout_page + 16;

/// Tests lower the threshold to exercise splitting without thousands of
/// dependents.
pub var test_plan_threshold: ?usize = null;

/// Plan more only while one more notice still fits a command.
fn planThreshold() usize {
    return test_plan_threshold orelse command_mod.max_effects - notice_effect_headroom;
}

fn planEffects(plan: *const store.Plan) usize {
    return plan.puts.items.len + plan.deletes.items.len;
}

/// True once planning one more notice might not fit a replicated command:
/// either its effects or its recorded read set (each hint examined costs a
/// state read, each tuple a scan) could pass the command's limits.
fn planFull(plan: *const store.Plan, reader: store.Reader) bool {
    const read_threshold = if (test_plan_threshold) |t| t else command_mod.max_reads - notice_effect_headroom;
    return planEffects(plan) > planThreshold() or reader.readCount() > read_threshold;
}

pub fn applyNoticesConsuming(
    alloc: Allocator,
    primary: *docstore_mod.DocStore,
    manager: anytype,
    encoded: []const []const u8,
    consumed_keys: []const []const u8,
    now_ms: u64,
    range_lower: []const u8,
    range_upper: []const u8,
) !ApplySummary {
    const Pass = struct {
        manager: @TypeOf(manager),
        encoded: []const []const u8,
        consumed: []const []const u8,
        now_ms: u64,
        lower: []const u8,
        upper: []const u8,
        refs: std.ArrayListUnmanaged(enrichment_types.GeneratedEnrichmentRef) = .empty,
        summary: ApplySummary = .{},
        budgeted: bool,

        fn rebuilds(p: *anyopaque) []const enrichment_types.GeneratedEnrichmentRef {
            const self: *@This() = @ptrCast(@alignCast(p));
            return self.refs.items;
        }

        fn reset(p: *anyopaque, a: Allocator) void {
            const self: *@This() = @ptrCast(@alignCast(p));
            for (self.refs.items) |ref| enrichment_types.freeGeneratedRef(a, ref);
            self.refs.clearRetainingCapacity();
            self.summary = .{};
        }

        fn run(p: *anyopaque, a: Allocator, reader: store.Reader, plan: *store.Plan) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(p));
            var lookup = SourceCache(@TypeOf(self.manager)){ .alloc = a, .manager = self.manager };
            defer lookup.deinit();
            for (self.encoded, 0..) |raw, i| {
                // One replicated command carries at most `max_effects`. Stop
                // before a notice that might not fit; it stays in the inbox.
                if (self.budgeted and i != 0 and planFull(plan, reader)) break;
                self.summary.processed = i + 1;
                var decoded = try notices.decodeNoticeAlloc(a, raw);
                defer decoded.deinit();
                var applied = try notices.planApplyNoticeWithSources(a, reader, plan, decoded.notice, self.now_ms, self.lower, self.upper, notices.default_fanout_page, lookup.sources());
                defer applied.deinit(a);
                self.summary.invalidated += applied.rebuild.items.len + applied.debounced + applied.stale_only;
                self.summary.debounced += applied.debounced;
                self.summary.stale_only += applied.stale_only;
                for (applied.rebuild.items) |t| try appendRef(a, &self.refs, t.artifact, t.doc_key);
                if (applied.continuation) |cont| {
                    // Same sequence keeps the continuation ordered before later
                    // notices. Replicated owners re-deliver to their own inbox.
                    if (self.manager.context_replication != null) {
                        try plan.putOwned(try command_mod.inboxKeyAlloc(a, cont), try a.dupe(u8, cont));
                    } else {
                        var h = std.hash.Wyhash.init(i);
                        h.update(cont);
                        try notices.planPutOutbox(a, plan, notices.outboxKey(decoded.notice.sequence, @truncate(h.final() | 0x8000_0000)), cont);
                    }
                }
            }
            // Consume only what was planned.
            for (self.consumed[0..@min(self.consumed.len, self.summary.processed)]) |key| try plan.delete(key);
            // Debounced rebuilds that are due join this journal record when
            // they fit; otherwise the next pass drains them.
            if (self.budgeted and planFull(plan, reader)) return;
            const due = try store.planDrainDebounced(a, reader, plan, self.now_ms, notices.default_fanout_page);
            defer store.freeTargets(a, due);
            for (due) |t| try appendRef(a, &self.refs, t.artifact, t.doc_key);
        }
    };
    // Replicated plans travel as one bounded command; local commits are not.
    var pass = Pass{ .manager = manager, .encoded = encoded, .consumed = consumed_keys, .now_ms = now_ms, .lower = range_lower, .upper = range_upper, .budgeted = manager.context_replication != null };
    errdefer {
        Pass.reset(&pass, alloc);
        pass.refs.deinit(alloc);
    }
    try planAndCommit(alloc, primary, manager, .{ .ptr = &pass, .plan_fn = Pass.run, .reset_fn = Pass.reset, .rebuilds_fn = Pass.rebuilds });
    var summary = pass.summary;
    if (manager.context_replication != null) {
        // The proposal carries these; each replica journals them on apply.
        Pass.reset(&pass, alloc);
        pass.refs.deinit(alloc);
        return summary;
    }
    summary.rebuild_refs = try pass.refs.toOwnedSlice(alloc);
    return summary;
}

/// Drain due debounced rebuilds without new notices.
pub fn drainDebounced(alloc: Allocator, primary: *docstore_mod.DocStore, manager: anytype, now_ms: u64) !ApplySummary {
    return applyNotices(alloc, primary, manager, &.{}, now_ms, "", "");
}

pub const DrainResult = struct {
    delivered: usize = 0,
    local: usize = 0,
    remaining: bool = false,
};

/// Read up to `limit` outbox entries in sequence order. Local (own-table)
/// entries are returned for the caller to apply; foreign entries are handed
/// to `dispatcher`. Successfully delivered foreign entries are deleted here;
/// the caller deletes local ones after applying them.
pub fn readOutbox(alloc: Allocator, primary: *docstore_mod.DocStore, limit: usize) ![]notices.OutboxEntry {
    var txn_reader = try StoreReader.init(primary);
    defer txn_reader.deinit();
    return notices.readOutboxAlloc(alloc, txn_reader.reader(), limit);
}

pub fn isLocalNotice(alloc: Allocator, raw: []const u8, own_table_id: []const u8) !bool {
    var decoded = try notices.decodeNoticeAlloc(alloc, raw);
    defer decoded.deinit();
    const dep = decoded.notice.dependent_table_id;
    return dep.len == 0 or std.mem.eql(u8, dep, own_table_id);
}

pub fn dependentOf(alloc: Allocator, raw: []const u8) ![]u8 {
    var decoded = try notices.decodeNoticeAlloc(alloc, raw);
    defer decoded.deinit();
    return alloc.dupe(u8, decoded.notice.dependent_table_id);
}

/// Delete delivered outbox entries (with their values) and their identity
/// index entries.
pub fn deleteOutboxEntries(alloc: Allocator, primary: *docstore_mod.DocStore, keys: []const []const u8, values: []const []const u8) !void {
    if (keys.len == 0) return;
    const index = try notices.outboxIndexKeysAlloc(alloc, keys, values);
    defer alloc.free(index);
    const all = try alloc.alloc([]const u8, keys.len * 2);
    defer alloc.free(all);
    for (keys, 0..) |k, i| all[i] = k;
    for (index, 0..) |*k, i| all[keys.len + i] = k;
    try primary.putBatch(&.{}, all);
}

/// Acknowledge delivered outbox entries. Replicated owners propose content
/// acknowledgements (every replica deletes its identical entries, whatever
/// their local keys); `values` are the delivered notice bytes.
/// `acks` are the guarded acknowledgements of the delivered entries, computed
/// over the whole pass (`ackTokensAlloc`) so an undelivered earlier entry of
/// the same identity is never retired in a delivered one's place.
pub fn ackOutbox(alloc: Allocator, primary: *docstore_mod.DocStore, manager: anytype, keys: []const []const u8, values: []const []const u8, acks: []const []const u8) !void {
    if (keys.len == 0) return;
    const replication = manager.context_replication orelse return deleteOutboxEntries(alloc, primary, keys, values);
    if (!replication.isOwner()) return error.ContextDependencyNotOwner;
    // Deferred: the host acknowledges after it delivered.
    if (active_collector != null) return;
    if (acks.len != keys.len) return error.InvalidContextDependencyCommand;
    manager.lockContextProposals();
    defer manager.unlockContextProposals();
    try replication.propose(alloc, .{ .acks = acks });
}

/// Guarded acknowledgements for outbox entries read (in key order) in one
/// pass: the k-th delivered entry of an identity expects the pending count
/// minus the k earlier ones this pass acknowledges first.
pub fn ackTokensAlloc(alloc: Allocator, primary: *docstore_mod.DocStore, values: []const []const u8) ![][]const u8 {
    var reader = try StoreReader.init(primary);
    defer reader.deinit();
    const out = try alloc.alloc([]const u8, values.len);
    var filled: usize = 0;
    errdefer {
        for (out[0..filled]) |t| alloc.free(t);
        alloc.free(out);
    }
    var seen = std.AutoHashMapUnmanaged(ctx.Digest, u64).empty;
    defer seen.deinit(alloc);
    for (values, out) |value, *token| {
        const identity = try notices.stableIdentity(alloc, value);
        const entry = try seen.getOrPut(alloc, identity);
        if (!entry.found_existing) {
            var key: [4 + 32]u8 = undefined;
            @memcpy(key[0..4], &store.familyPrefix(notices.outbox_index_family));
            @memcpy(key[4..], &identity);
            const Count = struct {
                n: u64 = 0,
                fn visit(p: *anyopaque, _: []const u8, _: []const u8) anyerror!bool {
                    const self: *@This() = @ptrCast(@alignCast(p));
                    self.n += 1;
                    return true;
                }
            };
            var count = Count{};
            try reader.reader().scanPrefix(alloc, &key, .{ .ptr = &count, .visit_fn = Count.visit });
            entry.value_ptr.* = count.n;
        }
        // An entry read this pass is still pending, so the count is >= 1.
        const pending = @max(entry.value_ptr.*, 1);
        token.* = try command_mod.ackAlloc(alloc, value, pending);
        filled += 1;
        entry.value_ptr.* = pending - 1;
    }
    return out;
}

/// Replicated (Raft) owner hooks.
pub const Replication = struct {
    const Methods = struct { propose: *const fn (ptr: *anyopaque, alloc: Allocator, command: command_mod.Command) anyerror!void };
    const NativeBoundary = named.Boundary(Methods);
    callback_dispatch: named.Dispatch = NativeBoundary.local_dispatch,
    ptr: *anyopaque,
    /// Propose `command` to this table's group and return once it is applied
    /// on this replica (the leader).
    propose_fn: *const fn (ptr: *anyopaque, alloc: Allocator, command: command_mod.Command) anyerror!void,
    /// Whether this replica currently leads the group.
    is_owner_fn: *const fn (ptr: *anyopaque) bool,

    pub fn propose(self: Replication, alloc: Allocator, command: command_mod.Command) !void {
        return NativeBoundary.call("propose", self.callback_dispatch, self.propose_fn, .{ self.ptr, alloc, command });
    }

    pub fn isOwner(self: Replication) bool {
        return self.is_owner_fn(self.ptr);
    }
};

/// One planning pass against a reader. On a replicated owner the pass may
/// run more than once (a stale read set re-plans); `reset_fn` discards the
/// outputs of a superseded pass.
pub const Planner = struct {
    ptr: *anyopaque,
    plan_fn: *const fn (ptr: *anyopaque, alloc: Allocator, reader: store.Reader, plan: *store.Plan) anyerror!void,
    reset_fn: ?*const fn (ptr: *anyopaque, alloc: Allocator) void = null,
    /// Rebuilds the last pass decided on. A replicated owner carries them in
    /// the proposal and journals them when it applies, instead of returning
    /// them for the caller to journal before the plan lands.
    rebuilds_fn: ?*const fn (ptr: *anyopaque) []const enrichment_types.GeneratedEnrichmentRef = null,
};

pub const Committer = struct {
    ptr: *anyopaque,
    commit_fn: *const fn (ptr: *anyopaque, alloc: Allocator, planner: Planner) anyerror!void,

    pub fn commit(self: Committer, alloc: Allocator, planner: Planner) !void {
        return self.commit_fn(self.ptr, alloc, planner);
    }
};

pub const max_plan_attempts: usize = 4;

/// Deferred proposals for leader maintenance run inside a host owner call.
/// Proposing (and waiting for the entry to apply) from inside the call
/// could wait on the owner it is holding, so planning collects commands and
/// deliveries here and the host proposes, delivers, and acknowledges them
/// after the call returns. Collected plans are validated at apply like any
/// other: a plan that went stale meanwhile is a deterministic no-op and is
/// re-planned on the next pass. Thread-local, so enrichment workers on other
/// threads keep proposing synchronously.
pub const Collector = struct {
    alloc: Allocator,
    /// JSON-encoded commands for this group, in plan order.
    commands: std.ArrayListUnmanaged([]u8) = .empty,
    deliveries: std.ArrayListUnmanaged(Delivery) = .empty,

    /// `ack` is the guarded acknowledgement to propose once delivered.
    pub const Delivery = struct { dependent: []u8, notice: []u8, ack: []u8 };

    pub fn deinit(self: *Collector) void {
        for (self.commands.items) |c| self.alloc.free(c);
        self.commands.deinit(self.alloc);
        for (self.deliveries.items) |d| {
            self.alloc.free(d.dependent);
            self.alloc.free(d.notice);
            self.alloc.free(d.ack);
        }
        self.deliveries.deinit(self.alloc);
    }

    pub fn addCommand(self: *Collector, command: command_mod.Command) !void {
        const encoded = try std.json.Stringify.valueAlloc(self.alloc, command, .{});
        errdefer self.alloc.free(encoded);
        try self.commands.append(self.alloc, encoded);
    }

    pub fn addDelivery(self: *Collector, dependent: []const u8, notice: []const u8, ack: []const u8) !void {
        const d = try self.alloc.dupe(u8, dependent);
        errdefer self.alloc.free(d);
        const n = try self.alloc.dupe(u8, notice);
        errdefer self.alloc.free(n);
        const k = try self.alloc.dupe(u8, ack);
        errdefer self.alloc.free(k);
        try self.deliveries.append(self.alloc, .{ .dependent = d, .notice = n, .ack = k });
    }

    pub fn isEmpty(self: *const Collector) bool {
        return self.commands.items.len == 0 and self.deliveries.items.len == 0;
    }
};

pub threadlocal var active_collector: ?*Collector = null;

/// Plan and commit one context-dependency change. Locally: under the
/// dependency lock, as one atomic batch. Replicated: only on the leader, as
/// a proposal carrying the exact effects and the recorded read set, which
/// every replica validates at the same log position; a stale read set
/// re-plans. Followers never mutate dependency state.
pub fn planAndCommit(alloc: Allocator, primary: *docstore_mod.DocStore, manager: anytype, planner: Planner) !void {
    if (manager.context_replication) |replication| {
        if (!replication.isOwner()) return error.ContextDependencyNotOwner;
        if (active_collector) |collector| {
            // Deferred: one plan, proposed by the host after the owner call.
            var state = try StoreReader.init(primary);
            defer state.deinit();
            var recorder = command_mod.Recorder.init(alloc, state.reader());
            defer recorder.deinit();
            var plan = store.Plan.init(alloc);
            defer plan.deinit();
            try planner.plan_fn(planner.ptr, alloc, recorder.reader(), &plan);
            if (plan.puts.items.len == 0 and plan.deletes.items.len == 0) return;
            var command = try recorder.commandAlloc(&plan);
            var rebuilds_arena = std.heap.ArenaAllocator.init(alloc);
            defer rebuilds_arena.deinit();
            if (planner.rebuilds_fn) |rebuilds| command.rebuilds = try command_mod.rebuildsAlloc(rebuilds_arena.allocator(), rebuilds(planner.ptr));
            try collector.addCommand(command);
            return;
        }
        manager.lockContextProposals();
        defer manager.unlockContextProposals();
        var attempt: usize = 0;
        while (true) : (attempt += 1) {
            if (attempt != 0) if (planner.reset_fn) |reset| reset(planner.ptr, alloc);
            var state = try StoreReader.init(primary);
            defer state.deinit();
            var recorder = command_mod.Recorder.init(alloc, state.reader());
            defer recorder.deinit();
            var plan = store.Plan.init(alloc);
            defer plan.deinit();
            try planner.plan_fn(planner.ptr, alloc, recorder.reader(), &plan);
            if (plan.puts.items.len == 0 and plan.deletes.items.len == 0) return;
            var command = try recorder.commandAlloc(&plan);
            var rebuilds_arena = std.heap.ArenaAllocator.init(alloc);
            defer rebuilds_arena.deinit();
            if (planner.rebuilds_fn) |rebuilds| command.rebuilds = try command_mod.rebuildsAlloc(rebuilds_arena.allocator(), rebuilds(planner.ptr));
            try replication.propose(alloc, command);
            var check = try StoreReader.init(primary);
            defer check.deinit();
            if (try command_mod.wasApplied(alloc, check.reader(), command)) return;
            if (attempt + 1 >= max_plan_attempts) return error.ContextDependencyConflict;
        }
    }
    manager.lockContextDependencies();
    defer manager.unlockContextDependencies();
    var state = try StoreReader.init(primary);
    defer state.deinit();
    var plan = store.Plan.init(alloc);
    defer plan.deinit();
    try planner.plan_fn(planner.ptr, alloc, state.reader(), &plan);
    // Rebuilds become durable intents in the same commit as the state they
    // follow from (the debounce entries they drain, the notices they apply),
    // so a crash before the caller journals them never loses one.
    if (planner.rebuilds_fn) |rebuilds| try planRebuildIntents(alloc, &plan, rebuilds(planner.ptr));
    try commitPlan(alloc, primary, &plan);
}

fn planRebuildIntents(alloc: Allocator, plan: *store.Plan, refs: []const enrichment_types.GeneratedEnrichmentRef) !void {
    if (refs.len == 0) return;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    for (try command_mod.rebuildsAlloc(a, refs)) |rebuild| {
        try plan.put(try command_mod.rebuildIntentKeyAlloc(a, rebuild), try std.json.Stringify.valueAlloc(a, rebuild, .{}));
    }
}

fn commitPlan(alloc: Allocator, primary: *docstore_mod.DocStore, plan: *const store.Plan) !void {
    if (plan.puts.items.len == 0 and plan.deletes.items.len == 0) return;
    const writes = try alloc.alloc(docstore_mod.KVPair, plan.puts.items.len);
    defer alloc.free(writes);
    for (plan.puts.items, writes) |e, *w| w.* = .{ .key = e.key, .value = e.value };
    try primary.putBatch(writes, plan.deletes.items);
}

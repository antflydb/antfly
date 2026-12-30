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
const document_revision = @import("../document_mutation_revision.zig");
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
    leased: bool = false,
    payloads: std.heap.ArenaAllocator,

    pub fn init(primary: *docstore_mod.DocStore) !StoreReader {
        return .{ .primary = primary, .probe = try primary.beginProbeTxn(), .payloads = .init(primary.alloc) };
    }

    pub fn deinit(self: *StoreReader) void {
        if (self.scan) |*txn| txn.abort();
        self.probe.abort();
        self.payloads.deinit();
        self.* = undefined;
    }

    pub fn reader(self: *StoreReader) store.Reader {
        return .{ .ptr = self, .view_fn = viewImpl, .scan_fn = scanImpl };
    }

    // Each lookup can pin a block or materialize an external vector. The
    // next operation ends the previous view, even when the probe lives for
    // a full batch. Backends with transaction-scoped views release on abort.
    fn endView(self: *StoreReader) !void {
        if (!self.leased) return;
        _ = try self.probe.releasePhysicalProbeResults();
        if (self.probe.payload_session != null) _ = self.payloads.reset(.{ .retain_with_limit = 64 * 1024 });
        self.leased = false;
    }

    fn viewImpl(p: *anyopaque, key: []const u8) anyerror!?[]const u8 {
        const self: *StoreReader = @ptrCast(@alignCast(p));
        try self.endView();
        self.leased = true;
        return self.probe.getLeasedWithScratch(key, self.payloads.allocator()) catch |err| switch (err) {
            error.NotFound => return null,
            else => return err,
        };
    }

    fn scanImpl(p: *anyopaque, lower: []const u8, upper: []const u8, visitor: store.Reader.Visitor) anyerror!void {
        const self: *StoreReader = @ptrCast(@alignCast(p));
        try self.endView();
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
    var specs = try buildSourcesLocked(alloc, manager, declared);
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
            try changes.append(alloc, .{ .key = w.key, .next = w.value });
        };
        for (deletes) |k| if (isUserDocumentKey(k)) try changes.append(alloc, .{ .key = k, .next = null });
        const complete = try shadowsComplete(alloc, reader, specs.fields_digest);
        const staged = try notices.planStageRows(alloc, reader, &plan, &specs, specs.table_id, sequence, 0, changes.items, complete, ShadowProjection{});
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

    try owned_keys.ensureUnusedCapacity(alloc, plan.puts.count());
    try owned_values.ensureUnusedCapacity(alloc, plan.puts.count());
    try store_writes.ensureUnusedCapacity(alloc, plan.puts.count());
    try owned_delete_keys.ensureUnusedCapacity(alloc, plan.deletes.count());
    try delete_keys.ensureUnusedCapacity(alloc, plan.deletes.count());
    // All destinations have capacity. Move the owned mutations into this
    // batch without a second allocation and copy of every key and value.
    for (plan.puts.keys(), plan.puts.values()) |key, value| {
        owned_keys.appendAssumeCapacity(@constCast(key));
        owned_values.appendAssumeCapacity(@constCast(value));
        store_writes.appendAssumeCapacity(.{ .key = key, .value = value });
    }
    plan.puts.clearRetainingCapacity();
    for (plan.deletes.keys()) |key| {
        owned_delete_keys.appendAssumeCapacity(@constCast(key));
        delete_keys.appendAssumeCapacity(key);
    }
    plan.deletes.clearRetainingCapacity();
}

// ---------------------------------------------------------------------------
// Generated data as context input
// ---------------------------------------------------------------------------

const Artifact = notices.SourceSpecs.Artifact;

fn classifyArtifacts(manager: anytype, names: []const []const u8, artifacts: []Artifact) void {
    for (names, artifacts) |name, *artifact| {
        artifact.* = .{ .kind = if (manager.getEnrichment(.asset, name) != null)
            .asset
        else if (manager.getEnrichment(.embedding, name) != null)
            .embedding
        else if (manager.getEnrichment(.chunk, name) != null)
            .chunk
        else
            .missing };
    }
}

/// Resolve field paths once for the entire batch. Selecting a parent
/// consumes its full value even when another binding selects a child.
fn artifactFields(a: Allocator, fields: []const []const u8, name: []const u8) ![]const []const u8 {
    var paths = std.ArrayListUnmanaged([]const u8).empty;
    for (fields) |field| {
        const target = ctx.artifactOfField(field) orelse continue;
        if (!std.mem.eql(u8, name, target)) continue;
        const end = ctx.artifacts_prefix.len + name.len;
        if (field.len == end) return &.{};
        try paths.append(a, field[end + 1 ..]);
    }
    return paths.items;
}

fn buildSourcesLocked(alloc: Allocator, manager: anytype, declared: []const notices.DeclaredConfig) !notices.SourceSpecs {
    var specs = try notices.buildSourceSpecs(alloc, manager.context_table_id, declared);
    errdefer specs.deinit();
    if (specs.artifact_names.len != 0) {
        const a = specs.configs[0].arena.allocator();
        const artifacts = try a.alloc(Artifact, specs.artifact_names.len);
        classifyArtifacts(manager, specs.artifact_names, artifacts);
        for (specs.artifact_names, artifacts) |name, *artifact| {
            artifact.fields = try artifactFields(a, specs.union_fields, name);
        }
        specs.artifacts = artifacts;
    }
    return specs;
}

/// `{"<artifact>": value|null}` for a row's generated artifacts. Asset bytes
/// render as parsed JSON (or a JSON string), chunk streams as an array of
/// payloads in chunk order, and document embeddings as a vector.
pub fn artifactValuesJsonAlloc(alloc: Allocator, primary: *docstore_mod.DocStore, manager: anytype, doc_key: []const u8, names: []const []const u8) ![]u8 {
    var local: [ctx.max_fields]Artifact = undefined;
    const artifacts = if (names.len <= local.len) local[0..names.len] else try alloc.alloc(Artifact, names.len);
    defer if (names.len > local.len) alloc.free(artifacts);
    {
        manager.catalog_mutex.lockShared();
        defer manager.catalog_mutex.unlockShared();
        classifyArtifacts(manager, names, artifacts);
    }
    var reader = try StoreReader.init(primary);
    defer reader.deinit();
    return artifactValuesFromReaderAlloc(alloc, reader.reader(), doc_key, names, artifacts, null);
}

/// Both point reads and prefix scans run on the same storage transaction.
/// The caller owns the arena used for the response and its source identities.
pub fn captureArtifactInputs(a: Allocator, primary: *docstore_mod.DocStore, manager: anytype, doc_key: []const u8, names: []const []const u8, own_table_id: u64, include_rows: bool) !@import("context_host_wire.zig").CapturedArtifactRowEvidence {
    manager.catalog_mutex.lockShared();
    defer manager.catalog_mutex.unlockShared();
    var snapshot = try primary.beginReadTxnWithBlockCacheAdmission(.transient);
    defer snapshot.abort();
    return captureArtifactInputsLocked(a, &snapshot, manager, doc_key, names, own_table_id, include_rows, null);
}

/// Borrow the transaction that reproduced the policy-checked primary image.
/// Keep the matching publications in the caller's arena for issuer approval.
pub fn captureStatementArtifactInputs(a: Allocator, snapshot: *docstore_mod.DocStore.Txn, manager: anytype, doc_key: []const u8, names: []const []const u8, own_table_id: u64) !@import("context_host_wire.zig").StatementArtifactInputs {
    const manifests = try a.alloc(?[]const u8, names.len);
    @memset(manifests, null);
    manager.catalog_mutex.lockShared();
    defer manager.catalog_mutex.unlockShared();
    const capture = try captureArtifactInputsLocked(a, snapshot, manager, doc_key, names, own_table_id, true, manifests);
    if (!capture.capture.complete) return error.ArtifactLineageUnavailable;
    return .{ .capture = capture, .manifests = manifests };
}

fn captureArtifactInputsLocked(a: Allocator, snapshot: *docstore_mod.DocStore.Txn, manager: anytype, doc_key: []const u8, names: []const []const u8, own_table_id: u64, include_rows: bool, manifests: ?[]?[]const u8) !@import("context_host_wire.zig").CapturedArtifactRowEvidence {
    const artifacts = try a.alloc(Artifact, names.len);
    classifyArtifacts(manager, names, artifacts);
    var reader: store.TxnReader(docstore_mod.DocStore.Txn) = .{ .txn = snapshot };
    var audience: InputAudience = .{ .own_table_id = own_table_id, .rows_complete = include_rows };
    const values = try artifactValuesFromReaderAlloc(a, reader.reader(), doc_key, names, artifacts, .{ .manager = manager, .audience = &audience, .manifests = manifests });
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
        const proven_rows = (try store.exactProducerRowsAlloc(a, fields, frontier, declaration, self.own_table_id)) orelse {
            self.rows_complete = false;
            return;
        };
        defer a.free(proven_rows);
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
        return self.captureAssetManifest(a, reader, doc_key, cfg, payload, null);
    }

    fn captureAssetManifest(self: *InputAudience, a: Allocator, reader: store.Reader, doc_key: []const u8, cfg: anytype, payload: []const u8, manifest_out: ?*?[]const u8) !void {
        const encoded = (try store.loadBoundManifest(a, reader, doc_key, cfg.name, payload)) orelse {
            self.complete = false;
            return;
        };
        defer if (manifest_out == null) a.free(encoded);
        if (manifest_out) |slot| slot.* = encoded;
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
        var checked_declaration: ?ctx.Config = null;
        defer if (checked_declaration) |*value| value.deinit();
        if (try store.requiresUnqualifiedStatementRead(a, fields, null)) {
            if (cfg.context_sources_json.len != 0) checked_declaration = try ctx.parseStoredJson(a, cfg.context_sources_json);
            const current = if (checked_declaration) |*value| value else null;
            if (try store.requiresUnqualifiedStatementRead(a, fields, current)) self.complete = false;
        }
        const inherited = fields.get("inherited_source_table_ids");
        if (inherited) |ids| {
            for (ids.array.items) |identity| {
                const id = identity.string;
                if (store.StatementAudience.matches(id)) {
                    try store.StatementAudience.validateIdentity(id);
                    self.rows_complete = false;
                    if (!self.identities.contains(id)) try self.identities.put(a, try a.dupe(u8, id), {});
                } else try self.add(a, id);
            }
            if (!self.rows_complete or !fields.contains("inherited_rows")) {
                self.rows_complete = false;
                return;
            }
        }
        // Reproducing the direct scope requires the declaration bound to
        // this output and no unrecorded auxiliary producer inputs.
        if (cfg.context_sources_json.len == 0 or cfg.source_artifact_name.len != 0 or
            cfg.neighbor_context_json.len != 0 or cfg.prior_context_json.len != 0 or cfg.group_source_json.len != 0)
        {
            if (inherited == null) self.complete = false;
            self.rows_complete = false;
            return;
        }
        if (checked_declaration == null) checked_declaration = try ctx.parseStoredJson(a, cfg.context_sources_json);
        const declaration = &checked_declaration.?;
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
        try self.addRows(a, fields, declaration, sources.value.object);
    }
};

test "artifact input capture qualifies the source audience of the exact bytes" {
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const Fixture = struct {
        entries: std.StringHashMapUnmanaged([]const u8) = .empty,

        fn view(ptr: *anyopaque, key: []const u8) anyerror!?[]const u8 {
            const self: *@This() = @ptrCast(@alignCast(ptr));
            return self.entries.get(key);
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
    const reader: store.Reader = .{ .ptr = &fixture, .view_fn = Fixture.view, .scan_fn = Fixture.scan };
    var declaration = try ctx.parsePublicJson(a,
        \\{"peer":{"document":{"table":"source","key_from":"/ref"},"fields":["title"]}}
    , "");
    defer declaration.deinit();
    @constCast(&declaration.sources[0]).table_id = "srv:10";
    const config = .{ .name = "summary", .context_sources_json = try declaration.canonicalJsonAlloc(a), .source_artifact_name = "", .neighbor_context_json = "", .prior_context_json = "", .group_source_json = "" };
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

    // A secondary capture retains statement membership authority, but
    // rows proving another input cannot narrow its corpus.
    const corpus = try (store.StatementAudience{ .source_id = 10, .sql_table_id = 9 }).encode(a);
    manifest.inherited_source_table_ids = &.{ "srv:10", corpus };
    manifest.inherited_rows = &.{};
    try fixture.entries.put(a, try std.mem.concat(a, u8, &.{ prefix, corpus }), "");
    try fixture.entries.put(a, history_key, try store.encodeManifestAlloc(a, manifest));
    var statement: InputAudience = .{ .own_table_id = 20, .rows_complete = true };
    try statement.captureAsset(a, reader, "row", chained_cfg, payload);
    try std.testing.expect(statement.complete and statement.qualifiedRows() == null);
    try std.testing.expect(statement.identities.contains(corpus) and statement.identities.contains("srv:10"));

    try fixture.entries.put(a, try std.mem.concat(a, u8, &.{ prefix, store.missing_restored_audience }), "");
    var restored: InputAudience = .{ .own_table_id = 20, .rows_complete = true };
    try restored.captureAsset(a, reader, "row", config, payload);
    try std.testing.expect(!restored.complete);
    try std.testing.expect(restored.qualifiedRows() == null);
}

fn appendPayloadValue(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), raw: []const u8, fields: []const []const u8) !void {
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const public = (try @import("../hierarchy_navigation.zig").sanitizedArtifactPayloadAlloc(arena.allocator(), raw)) orelse raw;
    if (fields.len != 0) {
        // Select after removing private metadata. Opaque text, missing
        // fields and non-objects have no descendants to project.
        const value = try ctx.readShadowRow(arena.allocator(), public, fields) orelse return;
        if (value.object.count() != 0) try ctx.appendCanonicalValue(alloc, out, value);
        return;
    }
    if (std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), public, .{})) |value| {
        try ctx.appendCanonicalValue(alloc, out, value);
    } else |err| {
        if (err == error.OutOfMemory) return err;
        if (std.unicode.utf8ValidateSlice(public)) try ctx.appendJsonString(alloc, out, public) else try out.appendSlice(alloc, "null");
    }
}

fn artifactValuesFromReaderAlloc(alloc: Allocator, reader: store.Reader, doc_key: []const u8, names: []const []const u8, artifacts: []const Artifact, capture: anytype) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    errdefer out.deinit(alloc);
    try out.append(alloc, '{');
    var manifest_bytes: usize = 0;
    for (names, artifacts, 0..) |name, artifact, i| {
        const kind = artifact.kind;
        if (comptime @TypeOf(capture) != @TypeOf(null)) {
            if (capture.manifests != null and kind != .asset) return error.ArtifactLineageUnavailable;
            if (kind != .asset) capture.audience.complete = false;
        }
        if (artifact.fields.len != 0 and kind != .asset) continue;
        const before = out.items.len;
        if (before != 1) try out.append(alloc, ',');
        try ctx.appendJsonString(alloc, &out, name);
        try out.append(alloc, ':');
        const start = out.items.len;
        if (kind == .asset) {
            const key = try internal_keys.artifactNamedPrefixAlloc(alloc, doc_key, "asset", name);
            defer alloc.free(key);
            if (comptime @TypeOf(capture) != @TypeOf(null)) {
                const cfg = capture.manager.getEnrichment(.asset, name) orelse return error.InvalidDependencyState;
                // Manifest reads invalidate borrowed values from this transaction.
                if (try reader.get(alloc, key)) |raw| {
                    defer alloc.free(raw);
                    if (capture.manifests) |manifests| {
                        if (raw.len +| manifest_bytes +| out.items.len > ctx.max_max_bytes) return error.ContextBudgetExceeded;
                        try capture.audience.captureAssetManifest(alloc, reader, doc_key, cfg, raw, &manifests[i]);
                        const manifest = manifests[i] orelse return error.ArtifactLineageUnavailable;
                        manifest_bytes +|= manifest.len;
                        if (raw.len +| manifest_bytes +| out.items.len > ctx.max_max_bytes) return error.ContextBudgetExceeded;
                    } else try capture.audience.captureAsset(alloc, reader, doc_key, cfg, raw);
                    try appendPayloadValue(alloc, &out, raw, artifact.fields);
                } else if (capture.manifests != null) {
                    // A missing payload for a published version is an
                    // inconsistent cut, never an authorized null value.
                    if (try store.loadState(alloc, reader, null, doc_key, name)) |loaded| {
                        var state = loaded;
                        defer state.deinit(alloc);
                        if (state.published_version != 0) return error.ArtifactLineageUnavailable;
                    }
                    capture.audience.rows_complete = false;
                } else capture.audience.complete = false;
            } else if (try reader.view(key)) |raw| {
                try appendPayloadValue(alloc, &out, raw, artifact.fields);
            }
        } else if (kind == .embedding) {
            const key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, doc_key, name);
            defer alloc.free(key);
            if (try reader.view(key)) |raw| {
                if (artifact_codec.denseEmbeddingVectorView(raw) catch null) |vector| {
                    try out.append(alloc, '[');
                    for (vector, 0..) |f, j| {
                        if (j != 0) try out.append(alloc, ',');
                        try out.print(alloc, "{d}", .{f});
                    }
                    try out.append(alloc, ']');
                }
            }
        } else if (kind == .chunk) {
            const prefix = try internal_keys.artifactNamedPrefixAlloc(alloc, doc_key, "chunk", name);
            defer alloc.free(prefix);
            const Collect = struct {
                alloc: Allocator,
                out: *std.ArrayListUnmanaged(u8),
                start: usize,
                fn visit(p: *anyopaque, key: []const u8, value: []const u8) anyerror!bool {
                    // A vector derived from a chunk shares its key prefix.
                    if (!internal_keys.isChunkArtifactRecordKey(key)) return true;
                    const self: *@This() = @ptrCast(@alignCast(p));
                    if (self.out.items.len != self.start + 1) try self.out.append(self.alloc, ',');
                    try appendPayloadValue(self.alloc, self.out, value, &.{});
                    // A member cannot render a chunk array larger than the
                    // maximum source budget. Never publish a partial array.
                    // Stop normally so replicated readers record the prefix
                    // that establishes the overflow before returning the error.
                    return self.out.items.len - self.start < ctx.max_max_bytes;
                }
            };
            try out.append(alloc, '[');
            var collect = Collect{ .alloc = alloc, .out = &out, .start = start };
            // Unit-backed chunks have a unit ID before the chunk ordinal.
            // Scan the named stream once and filter its records in key order.
            try reader.scanPrefix(alloc, prefix, .{ .ptr = &collect, .visit_fn = Collect.visit });
            if (out.items.len - start >= ctx.max_max_bytes) return error.ContextBudgetExceeded;
            try out.append(alloc, ']');
        }
        if (out.items.len == start) {
            if (artifact.fields.len == 0) try out.appendSlice(alloc, "null") else out.shrinkRetainingCapacity(before);
        }
        if (comptime @TypeOf(capture) != @TypeOf(null)) {
            if (capture.manifests != null and out.items.len +| manifest_bytes >= ctx.max_max_bytes) return error.ContextBudgetExceeded;
        }
    }
    try out.append(alloc, '}');
    return out.toOwnedSlice(alloc);
}

/// Read generated inputs only after the planner knows it needs this
/// row. No materialized document or artifact tree survives the row.
const ShadowProjection = struct {
    /// Generated-only changes do not supply a primary write. Reuse a
    /// covered shadow or read the stored row under its original schema.
    generated: ?*@import("catalog/index_manager.zig").IndexManager = null,

    pub fn project(self: ShadowProjection, a: Allocator, reader: store.Reader, specs: *const notices.SourceSpecs, change: notices.RowChange, previous: ?[]const u8) !?std.json.Value {
        const raw = if (self.generated) |manager| load: {
            if (previous) |shadow| if (shadow.len >= 32 and std.mem.eql(u8, shadow[0..32], &specs.fields_digest)) {
                break :load shadow[32..];
            };
            const key = try internal_keys.documentKeyAlloc(a, change.key);
            if (try reader.get(a, key)) |doc| break :load doc;
            key[key.len - 1] = internal_keys.relational_row_kind;
            const packed_row = (try reader.get(a, key)) orelse return null;
            break :load try manager.materializeStoredValueAlloc(a, key, packed_row);
        } else change.next orelse return null;
        var row = try ctx.readShadowRow(a, raw, specs.union_fields) orelse return null;
        if (specs.artifact_names.len == 0) return row;

        const values = try artifactValuesFromReaderAlloc(a, reader, change.key, specs.artifact_names, specs.artifacts, null);
        const projected = try std.json.parseFromSliceLeaky(std.json.Value, a, values, .{});
        if (projected.object.count() != 0) {
            try row.object.put(a, "_artifacts", projected);
        } else {
            _ = row.object.swapRemove("_artifacts");
        }
        return row;
    }
};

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

pub const pending_prefix = "\x00\x00__metadata__:context_dependency:generated_pending:";
/// Each follower keeps a single marker whose value identifies the latest record.
const follower_marker_key = pending_prefix ++ "follower";
/// Keep the legacy cursor bytes readable. A missing generation (an
/// interrupted older build) safely restarts the idempotent scan.
const PageCursor = struct {
    key: []const u8,
    generation_key: []const u8,

    fn resumeAlloc(self: PageCursor, alloc: Allocator, reader: store.Reader, generation: ctx.Digest) !?[]u8 {
        const cursor = (try reader.get(alloc, self.key)) orelse return null;
        errdefer alloc.free(cursor);
        const saved = try reader.get(alloc, self.generation_key);
        defer if (saved) |raw| alloc.free(raw);
        if (saved) |raw| if (std.mem.eql(u8, raw, &generation)) return cursor;
        alloc.free(cursor);
        return null;
    }

    fn stage(self: PageCursor, plan: *store.Plan, generation: ctx.Digest, cursor: ?[]const u8) !void {
        if (cursor) |value| {
            try plan.put(self.key, value);
            try plan.put(self.generation_key, &generation);
        } else {
            try plan.delete(self.key);
            try plan.delete(self.generation_key);
        }
    }
};

const meta_prefix = "\x00\x00__metadata__:context_dependency:";
const reconcile_position = PageCursor{ .key = meta_prefix ++ "reconcile_cursor", .generation_key = meta_prefix ++ "reconcile_generation" };
const shadow_position = PageCursor{ .key = meta_prefix ++ "shadows_cursor", .generation_key = meta_prefix ++ "shadows_generation" };
const reconcile_settled_key = "\x00\x00__metadata__:context_dependency:reconcile_settled";

/// Positions and settled markers only describe the receiver's old range.
/// Invalidate before importing anything. A partial transfer or retry must
/// never leave the old cursor pointing beyond unprocessed donor rows.
pub fn resetMergeProgress(alloc: Allocator, donor: store.Reader, receiver: *docstore_mod.DocStore) !void {
    const current = receiver.get(alloc, shadows_complete_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    defer if (current) |value| alloc.free(value);
    const keep_complete = if (current) |value| blk: {
        const incoming = (try donor.get(alloc, shadows_complete_key)) orelse break :blk false;
        defer alloc.free(incoming);
        break :blk std.mem.eql(u8, value, incoming);
    } else true;
    const keys = [_][]const u8{
        shadow_position.key,
        shadow_position.generation_key,
        reconcile_position.key,
        reconcile_position.generation_key,
        reconcile_settled_key,
        shadows_complete_key,
    };
    try receiver.putBatch(&.{}, if (keep_complete) keys[0 .. keys.len - 1] else &keys);
}

/// Several recovery pages or topology changes can run at the same replay
/// position. Reserve the next outbox sequence with the page itself. Each
/// lane uses its own ordinal range (separate from pre-upgrade entries) and
/// counter so deferred topology and reconcile plans can apply independently.
pub const MaintenanceOutbox = enum(u32) {
    reconcile = 0x6800_0000,
    topology = 0x7800_0000,

    pub fn reserve(lane: MaintenanceOutbox, alloc: Allocator, reader: store.Reader, plan: *store.Plan, floor: u64) !u64 {
        const key: []const u8 = switch (lane) {
            .reconcile => meta_prefix ++ "reconcile_outbox",
            .topology => meta_prefix ++ "topology_outbox",
        };
        var sequence = floor;
        if (try reader.get(alloc, key)) |last| {
            defer alloc.free(last);
            if (last.len != 8) return error.InvalidContextDependencyCommand;
            const previous = std.mem.readInt(u64, last[0..8], .big);
            sequence = @max(floor, std.math.add(u64, previous, 1) catch return error.ContextBudgetExceeded);
        }
        var encoded: [8]u8 = undefined;
        std.mem.writeInt(u64, &encoded, sequence, .big);
        try plan.put(key, &encoded);
        return sequence;
    }
};

fn readsGenerated(manager: anytype, batch: anytype) bool {
    if (!manager.contextReadsGenerated()) return false;
    return batch.changed_artifact_keys.len != 0 or batch.deleted_keys.len != 0 or batch.graph_writes.len != 0;
}

/// A replica-local crash intent. Include it in the primary write that
/// publishes the record so a failed admission leaves no marker and a
/// concurrent reconcile can never observe a marker before its effects.
pub const GeneratedMarker = struct {
    key: [pending_prefix.len + 32]u8,
    follower: bool,
    edges: bool,

    fn touchesEdges(batch: anytype) bool {
        if (batch.graph_writes.len != 0) return true;
        inline for (.{ batch.changed_artifact_keys, batch.deleted_keys }) |keys| for (keys) |key| {
            if (internal_keys.isGraphEdgeArtifactKey(key)) return true;
        };
        return false;
    }

    pub fn prepare(primary: *docstore_mod.DocStore, manager: anytype, sequence: u64, batch: anytype) ?GeneratedMarker {
        if (!readsGenerated(manager, batch)) return null;
        // The durable replay sequence orders new intents after older pages
        // across restarts. A suffix distinguishes stores merged at equal
        // sequences without a contended process-wide counter.
        const token = std.hash.Wyhash.hash(@intFromPtr(primary), std.mem.asBytes(&sequence));
        var marker: GeneratedMarker = .{ .key = undefined, .follower = manager.contextFollower(), .edges = touchesEdges(batch) };
        _ = std.fmt.bufPrint(&marker.key, "{s}{x:0>16}{x:0>16}", .{ pending_prefix, sequence, token }) catch unreachable;
        return marker;
    }

    pub fn write(self: *const GeneratedMarker) docstore_mod.KVPair {
        // Followers reconcile on promotion. A distinct value prevents a
        // previous promotion's settlement from acknowledging a new write.
        return if (self.follower)
            .{ .key = follower_marker_key, .value = self.key[pending_prefix.len..] }
        else
            .{ .key = &self.key, .value = if (self.edges) "" else "row" };
    }
};

/// Only the declaration snapshot needs the apply lease. Planning can
/// subsequently read storage and even wait for a replicated proposal.
pub fn captureSources(alloc: Allocator, manager: anytype, apply: anytype) !notices.SourceSpecs {
    apply.lockShared();
    defer apply.unlockSharedFrom(@returnAddress());
    const declared = try manager.contextDeclarationsAlloc(alloc);
    defer alloc.free(declared);
    return buildSourcesLocked(alloc, manager, declared);
}

/// Borrow encoded document prefixes from the replay batch. Only decode
/// distinct owners of referenced streams, even for large chunk fan-outs.
const GeneratedInputs = struct {
    prefixes: []const []const u8 = &.{},
    rows: []const notices.RowChange = &.{},
    edges: []const []const u8 = &.{},

    fn collect(a: Allocator, scratch: Allocator, specs: *const notices.SourceSpecs, batch: anytype) !GeneratedInputs {
        if (specs.isEmpty() or (specs.artifact_names.len == 0 and !specs.generated_edges)) return .{};
        var docs = std.StringArrayHashMapUnmanaged(void).empty;
        var edges = std.ArrayListUnmanaged([]const u8).empty;
        var name_scratch = std.ArrayListUnmanaged(u8).empty;
        defer name_scratch.deinit(scratch);
        inline for (.{ batch.changed_artifact_keys, batch.deleted_keys }) |keys| for (keys) |key| {
            if (internal_keys.isGraphEdgeArtifactKey(key)) {
                if (specs.generated_edges) try edges.append(a, key);
                continue;
            }
            if (specs.artifact_names.len == 0 or !internal_keys.isInternalUserKey(key)) continue;
            const term = internal_keys.findComponentTerminator(key, 1) orelse continue;
            const prefix = key[0 .. term + 2];
            if (docs.contains(prefix)) continue;
            const stream = (try internal_keys.decodeArtifactNameScratch(&name_scratch, scratch, key)) orelse continue;
            for (specs.artifact_names) |name| if (std.mem.eql(u8, name, stream)) {
                try docs.put(a, prefix, {});
                break;
            };
        };
        const rows = try a.alloc(notices.RowChange, docs.count());
        for (docs.keys(), rows) |prefix, *row| {
            const body = prefix[1 .. prefix.len - 2];
            row.* = .{ .key = try internal_keys.decodeBodyView(body) orelse try internal_keys.decodeBodyAlloc(a, body), .next = null };
        }
        return .{ .prefixes = docs.keys(), .rows = rows, .edges = edges.items };
    }
};

/// Stage notices for artifacts and generated edges changed by a committed
/// generated record. Next values are the shadow's document fields with the
/// current artifacts substituted (an artifact change never changes fields).
pub fn stageGenerated(alloc: Allocator, primary: *docstore_mod.DocStore, manager: anytype, apply: anytype, sequence: u64, batch: anytype, marker: []const u8) !void {
    var specs = try captureSources(alloc, manager, apply);
    defer specs.deinit();
    const replicated = manager.context_replication != null;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const inputs = try GeneratedInputs.collect(arena.allocator(), alloc, &specs, batch);
    const Pass = struct {
        inputs: GeneratedInputs,
        manager: @TypeOf(manager),
        specs: *const notices.SourceSpecs,
        sequence: u64,
        batch: @TypeOf(batch),
        /// Local commits clear the marker with the notices; replicated
        /// plans never carry replica-local markers.
        marker: ?[]const u8,
        fn run(p: *anyopaque, alloc_: Allocator, reader: store.Reader, plan: *store.Plan) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(p));
            try planGenerated(alloc_, reader, plan, self.manager, self.specs, self.sequence, self.batch, self.inputs);
            if (self.marker) |key| try plan.delete(key);
        }
    };
    var pass = Pass{ .inputs = inputs, .manager = manager, .specs = &specs, .sequence = sequence, .batch = batch, .marker = if (replicated) null else marker };
    // Replicated: the leader proposes the shadows and notices so every
    // replica applies the same plan (followers never stage them locally).
    try planAndCommit(alloc, primary, manager, .{ .ptr = &pass, .plan_fn = Pass.run, .generated_prefixes = inputs.prefixes });
    // A collector only queues the proposal. Until it applies a crash or
    // conflict still needs the intent, which reconciliation will settle.
    if (replicated and active_collector == null) try primary.putBatch(&.{}, &.{marker});
}

fn planGenerated(alloc: Allocator, reader: store.Reader, plan: *store.Plan, manager: anytype, specs: *const notices.SourceSpecs, sequence: u64, batch: anytype, inputs: GeneratedInputs) !void {
    if (inputs.rows.len == 0 and !specs.generated_edges) return;
    const complete = try shadowsComplete(alloc, reader, specs.fields_digest);
    const staged = try notices.planStageRows(alloc, reader, plan, specs, specs.table_id, sequence, 0x4000_0000, inputs.rows, complete, ShadowProjection{ .generated = manager });
    if (specs.generated_edges) {
        var edges = std.ArrayListUnmanaged(notices.EdgeChange).empty;
        defer edges.deinit(alloc);
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        try appendDerivedEdgesAlloc(arena.allocator(), &edges, alloc, inputs.edges);
        for (batch.graph_writes) |e| try edges.append(alloc, .{ .graph_index = e.index_name, .source = e.source, .target = e.target, .edge_type = e.edge_type, .artifact_derived = true });
        _ = try notices.planStageEdgeNotices(alloc, plan, specs, specs.table_id, sequence, staged.next_ordinal, edges.items);
    }
}

/// Rows projected by a visibility-aware scan. Their shadows cannot be
/// published against a different primary version, even if no previous
/// shadow existed (for example, a delete during the initial backfill).
pub const ScannedPage = struct {
    snapshot: *docstore_mod.DocStore.Txn,
    rows: []const notices.RowChange,

    fn checkRows(self: ScannedPage, alloc: Allocator, target: anytype) !void {
        var key = std.ArrayListUnmanaged(u8).empty;
        defer key.deinit(alloc);
        for (self.rows) |row| {
            key.clearRetainingCapacity();
            try internal_keys.appendDocumentPrefix(&key, alloc, row.key);
            try key.append(alloc, internal_keys.primary_kind);
            const observed = self.snapshot.get(key.items) catch |err| switch (err) {
                error.NotFound => blk: {
                    key.items[key.items.len - 1] = internal_keys.relational_row_kind;
                    break :blk try self.snapshot.get(key.items);
                },
                else => return err,
            };
            if (@TypeOf(target) == *command_mod.Recorder) {
                try target.recordRead(key.items, observed);
            } else {
                const current = target.get(key.items) catch |err| switch (err) {
                    error.NotFound => return error.ContextDependencyConflict,
                    else => return err,
                };
                if (!std.mem.eql(u8, observed, current)) return error.ContextDependencyConflict;
            }
        }
    }

    fn nextSequence(txn: anytype) !u64 {
        const raw = @import("../replay_journal_format.zig").getNextSequence(txn) catch |err| switch (err) {
            error.NotFound => return 1,
            else => return err,
        };
        return std.mem.readInt(u64, &raw, .little);
    }

    fn validate(ptr: *anyopaque, alloc: Allocator, txn: *docstore_mod.DocStore.Batch.BatchTxn) !void {
        const page: *const ScannedPage = @ptrCast(@alignCast(ptr));
        // The common local path checks only the replay head. Under write
        // traffic, unrelated commits must not starve the same page.
        if (try nextSequence(page.snapshot) == try nextSequence(txn)) return;
        try page.checkRows(alloc, txn);
    }
};

/// One reconcile page after an interrupted generated record: recompute
/// logical rows (document plus artifacts) and stage exactly the differences
/// from their shadows. With `done`, the final page also records the digest of
/// the pending markers it settles; the markers are cleared once that record
/// is visible (immediately when the plan committed in this call, otherwise on
/// the next pass after the deferred proposal applied).
pub fn reconcilePage(alloc: Allocator, primary: *docstore_mod.DocStore, manager: anytype, specs: *const notices.SourceSpecs, sequence: u64, page: ScannedPage, done: bool, markers: *const PendingMarkers) !void {
    const Pass = struct {
        specs: *const notices.SourceSpecs,
        rows: []const notices.RowChange,
        sequence: u64,
        done: bool,
        markers: *const PendingMarkers,
        fn run(p: *anyopaque, a: Allocator, reader: store.Reader, plan: *store.Plan) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(p));
            if (!self.specs.isEmpty()) {
                const lane = MaintenanceOutbox.reconcile;
                const seq = try lane.reserve(a, reader, plan, self.sequence);
                const complete = try shadowsComplete(a, reader, self.specs.fields_digest);
                const staged = try notices.planStageRows(a, reader, plan, self.specs, self.specs.table_id, seq, @backingInt(lane), self.rows, complete, ShadowProjection{});
                if (self.done and self.markers.edges and self.specs.generated_edges)
                    try notices.planRecoverGeneratedEdges(a, plan, self.specs, seq, staged.next_ordinal);
            }
            try reconcile_position.stage(plan, self.markers.digest, if (self.done) null else self.rows[self.rows.len - 1].key);
            if (self.done) try plan.put(reconcile_settled_key, &self.markers.digest);
        }
    };
    var pass = Pass{ .specs = specs, .rows = page.rows, .sequence = sequence, .done = done, .markers = markers };
    try planAndCommit(alloc, primary, manager, .{ .ptr = &pass, .plan_fn = Pass.run, .page = page });
}

/// Freeze a bounded set of replica-local crash intents BEFORE scanning the
/// first document. A changed set starts over. No page can settle an intent
/// created while earlier documents were already behind the cursor.
pub const PendingMarkers = struct {
    const max_markers = 256;
    keys: std.ArrayListUnmanaged([]u8) = .empty,
    digest: ctx.Digest = @splat(0),
    follower_value: ?[]u8 = null,
    more: bool = false,
    edges: bool = false,
    settled: bool = false,
    cursor: ?[]u8 = null,

    pub fn deinit(self: *PendingMarkers, alloc: Allocator) void {
        for (self.keys.items) |k| alloc.free(k);
        self.keys.deinit(alloc);
        if (self.follower_value) |v| alloc.free(v);
        if (self.cursor) |k| alloc.free(k);
    }

    pub fn capture(alloc: Allocator, primary: *docstore_mod.DocStore) !PendingMarkers {
        var state = try StoreReader.init(primary);
        defer state.deinit();
        const reader = state.reader();
        const Collect = struct {
            alloc: Allocator,
            out: PendingMarkers = .{},
            hash: std.crypto.hash.sha2.Sha256 = std.crypto.hash.sha2.Sha256.init(.{}),
            fn visit(p: *anyopaque, key: []const u8, value: []const u8) anyerror!bool {
                const self: *@This() = @ptrCast(@alignCast(p));
                if (self.out.keys.items.len == max_markers) {
                    self.out.more = true;
                    return false;
                }
                if (std.mem.eql(u8, key, follower_marker_key)) self.out.follower_value = try self.alloc.dupe(u8, value);
                // Older markers and the follower's coalesced intent may
                // cover graph changes. New row-only records can rule it out.
                if (!std.mem.eql(u8, value, "row")) self.out.edges = true;
                try self.out.keys.ensureUnusedCapacity(self.alloc, 1);
                self.out.keys.appendAssumeCapacity(try self.alloc.dupe(u8, key));
                for ([_][]const u8{ key, value }) |bytes| {
                    var len: [8]u8 = undefined;
                    std.mem.writeInt(u64, &len, bytes.len, .little);
                    self.hash.update(&len);
                    self.hash.update(bytes);
                }
                return true;
            }
        };
        var collect = Collect{ .alloc = alloc };
        errdefer collect.out.deinit(alloc);
        try reader.scanPrefix(alloc, pending_prefix, .{ .ptr = &collect, .visit_fn = Collect.visit });
        if (collect.out.keys.items.len == 0) return collect.out;
        collect.hash.final(&collect.out.digest);
        if (try reader.get(alloc, reconcile_settled_key)) |settled| {
            defer alloc.free(settled);
            collect.out.settled = std.mem.eql(u8, settled, &collect.out.digest);
        }
        if (!collect.out.settled) collect.out.cursor = try reconcile_position.resumeAlloc(alloc, reader, collect.out.digest);
        return collect.out;
    }

    /// Caller holds shared apply while checking the one replaceable marker.
    /// All other keys are unique to individual committed records.
    pub fn clear(self: *const PendingMarkers, alloc: Allocator, primary: *docstore_mod.DocStore) !bool {
        if (self.follower_value) |expected| {
            var state = try StoreReader.init(primary);
            defer state.deinit();
            const current = try state.reader().get(alloc, follower_marker_key) orelse return false;
            defer alloc.free(current);
            if (!std.mem.eql(u8, expected, current)) return false;
        }
        try primary.putBatch(&.{}, self.keys.items);
        if (self.more) return false;
        // Other records may have committed while this page was planned.
        var scan = try primary.beginCurrentScanTxn();
        defer scan.abort();
        var cursor = try scan.openCursor();
        defer cursor.close();
        const next = try cursor.seekAtOrAfter(pending_prefix) orelse return true;
        return !std.mem.startsWith(u8, next.key, pending_prefix);
    }
};

fn shadowsComplete(alloc: Allocator, reader: store.Reader, fields_digest: ctx.Digest) !bool {
    const raw = (try reader.get(alloc, shadows_complete_key)) orelse return false;
    defer alloc.free(raw);
    return raw.len == 32 and std.mem.eql(u8, raw, &fields_digest);
}

/// Null means the current declarations are already covered.
pub fn shadowResumeAlloc(alloc: Allocator, primary: *docstore_mod.DocStore, specs: *const notices.SourceSpecs) !?[]u8 {
    if (specs.isEmpty()) return null;
    var state = try StoreReader.init(primary);
    defer state.deinit();
    if (try shadowsComplete(alloc, state.reader(), specs.fields_digest)) return null;
    return try shadow_position.resumeAlloc(alloc, state.reader(), specs.fields_digest) orelse &.{};
}

/// Write the page, its cursor and the covered field digest atomically for
/// local and replicated owners alike.
pub fn backfillShadowPage(alloc: Allocator, primary: *docstore_mod.DocStore, manager: anytype, specs: *const notices.SourceSpecs, page: ScannedPage, complete: bool) !usize {
    if (specs.isEmpty()) return 0;
    const Pass = struct {
        specs: *const notices.SourceSpecs,
        rows: []const notices.RowChange,
        complete: bool,
        written: usize = 0,
        fn run(p: *anyopaque, a: Allocator, reader: store.Reader, plan: *store.Plan) anyerror!void {
            const self: *@This() = @ptrCast(@alignCast(p));
            self.written = try notices.planBackfillRows(a, reader, plan, self.specs, self.rows, ShadowProjection{});
            try shadow_position.stage(plan, self.specs.fields_digest, if (self.complete) null else self.rows[self.rows.len - 1].key);
            if (self.complete) {
                try plan.put(shadows_complete_key, &self.specs.fields_digest);
            } else if (self.written != 0) {
                // A partial pass can overwrite shadows from the last
                // completed declaration. Reverting to it must rescan.
                if (try reader.get(a, shadows_complete_key)) |old| {
                    defer a.free(old);
                    if (!std.mem.eql(u8, old, &self.specs.fields_digest)) try plan.delete(shadows_complete_key);
                }
            }
        }
    };
    var pass = Pass{ .specs = specs, .rows = page.rows, .complete = complete };
    try planAndCommit(alloc, primary, manager, .{ .ptr = &pass, .plan_fn = Pass.run, .page = page });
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
            // A catalog writer can be waiting for dependency work. On
            // contention skip residual pruning and invalidate conservatively.
            if (!self.manager.catalog_mutex.tryLockShared()) return null;
            var config = blk: {
                defer self.manager.catalog_mutex.unlockShared();
                const entry = self.manager.getEnrichment(.asset, artifact) orelse return null;
                if (entry.context_sources_json.len == 0) return null;
                break :blk ctx.parseStoredJson(self.alloc, entry.context_sources_json) catch return null;
            };
            // Both the catalog entry and the decoded notice may disappear
            // before the next lookup. Own the key with the parsed sources.
            const name = config.arena.allocator().dupe(u8, artifact) catch {
                config.deinit();
                return null;
            };
            self.configs.put(self.alloc, name, config) catch {
                config.deinit();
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
    return plan.puts.count() + plan.deletes.count();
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
                        try plan.putOwnedKey(try command_mod.inboxKeyAlloc(a, cont), cont);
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
    // Deferred: the host acknowledges after it delivered.
    if (active_collector != null) return;
    if (!replication.isOwner()) return error.ContextDependencyNotOwner;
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
    // Work may be supplied by a separately compiled host. Numeric Zig
    // error values have meaning only in the producer's compilation unit.
    const Methods = struct {
        propose: *const fn (*anyopaque, Allocator, command_mod.Command) anyerror!void,
        begin_work: *const fn (*anyopaque, Allocator) anyerror![]u8,
        propose_work: *const fn (*anyopaque, Allocator, []const u8, command_mod.Command) anyerror!void,
    };
    const NativeBoundary = named.Boundary(Methods);
    callback_dispatch: named.Dispatch = NativeBoundary.local_dispatch,
    ptr: *anyopaque,
    /// Propose `command` to this table's group and return once it is applied
    /// on this replica (the leader).
    propose_fn: @FieldType(Methods, "propose"),
    /// Whether this replica currently leads the group.
    is_owner_fn: *const fn (ptr: *anyopaque) bool,
    begin_work_fn: ?@FieldType(Methods, "begin_work") = null,
    propose_work_fn: ?@FieldType(Methods, "propose_work") = null,

    fn beginWork(self: Replication, alloc: Allocator) !?[]u8 {
        const begin = self.begin_work_fn orelse return null;
        return try NativeBoundary.call("begin_work", self.callback_dispatch, begin, .{ self.ptr, alloc });
    }

    fn proposeWork(self: Replication, alloc: Allocator, scope: []const u8, command: command_mod.Command) !void {
        const submit = self.propose_work_fn orelse return error.ContextDependencyNotOwner;
        return NativeBoundary.call("propose_work", self.callback_dispatch, submit, .{ self.ptr, alloc, scope, command });
    }

    pub fn propose(self: Replication, alloc: Allocator, command: command_mod.Command) !void {
        return NativeBoundary.call("propose", self.callback_dispatch, self.propose_fn, .{ self.ptr, alloc, command });
    }

    pub fn isOwner(self: Replication) bool {
        return self.is_owner_fn(self.ptr);
    }
};

test "statement reader ordered context work preserves callback errors across storage owners" {
    if (@import("builtin").os.tag == .freestanding) return error.SkipZigTest;
    const Host = struct {
        const abi = @import("antfly_runtime_abi");
        var calls: usize = 0;

        fn relay(contract: *const abi.native_abi.CallContract, method: *const anyopaque, args: *const anyopaque, out: *anyopaque) callconv(.c) abi.error_abi.Status {
            calls += 1;
            return Replication.NativeBoundary.local_dispatch(contract, method, args, out);
        }

        fn begin(_: *anyopaque, _: Allocator) anyerror![]u8 {
            return error.ContextDependencyNotOwner;
        }
        fn submit(_: *anyopaque, _: Allocator, scope: []const u8, _: command_mod.Command) anyerror!void {
            if (!std.mem.eql(u8, scope, "owned")) return error.InvalidArgument;
            return error.MembershipChangeFenced;
        }
        fn unexpected(_: *anyopaque, _: Allocator, _: command_mod.Command) anyerror!void {
            unreachable;
        }
        fn isOwner(_: *anyopaque) bool {
            unreachable;
        }
    };
    var state: u8 = 0;
    const binding: Replication = .{
        .ptr = &state,
        .callback_dispatch = Host.relay,
        .begin_work_fn = Host.begin,
        .propose_work_fn = Host.submit,
        .propose_fn = Host.unexpected,
        .is_owner_fn = Host.isOwner,
    };
    Host.calls = 0;
    try std.testing.expectError(error.ContextDependencyNotOwner, binding.beginWork(std.testing.allocator));
    try std.testing.expectError(error.MembershipChangeFenced, binding.proposeWork(std.testing.allocator, "owned", .{}));
    try std.testing.expectEqual(@as(usize, 2), Host.calls);
}

/// One planning pass against a reader. On a replicated owner the pass may
/// run more than once (a stale read set re-plans); `reset_fn` discards the
/// outputs of a superseded pass.
pub const Planner = struct {
    page: ?ScannedPage = null,
    generated_prefixes: []const []const u8 = &.{},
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

/// Local generated plans run after releasing apply. Observe each owner
/// before any point read or shared chunk scan. Primary, artifact and
/// shadow mutations advance this revision atomically, even across ABA.
const GeneratedGuard = struct {
    const Read = struct { key: document_revision.Key, revision: u64 };
    reads: []Read,

    fn validate(ptr: *anyopaque, _: Allocator, txn: *docstore_mod.DocStore.Batch.BatchTxn) !void {
        const self: *const GeneratedGuard = @ptrCast(@alignCast(ptr));
        for (self.reads) |read| {
            if (try document_revision.load(txn, read.key) != read.revision) return error.ContextDependencyConflict;
        }
    }
};

/// Plan and commit one context-dependency change. Locally: under the
/// dependency lock, as one atomic batch. Replicated: only on the leader, as
/// a proposal carrying the exact effects and the recorded read set, which
/// every replica validates at the same log position; a stale read set
/// re-plans. Followers never mutate dependency state.
pub fn planAndCommit(alloc: Allocator, primary: *docstore_mod.DocStore, manager: anytype, planner: Planner) !void {
    if (manager.context_replication) |replication| {
        if (active_collector) |collector| {
            // Deferred: one plan, proposed by the host after the owner call.
            var state = try StoreReader.init(primary);
            defer state.deinit();
            var recorder = command_mod.Recorder.init(alloc, state.reader());
            defer recorder.deinit();
            if (planner.page) |page| try page.checkRows(alloc, &recorder);
            var plan = store.Plan.init(alloc);
            defer plan.deinit();
            try planner.plan_fn(planner.ptr, alloc, recorder.reader(), &plan);
            if (plan.isEmpty()) return;
            var command = try recorder.commandAlloc(&plan);
            var rebuilds_arena = std.heap.ArenaAllocator.init(alloc);
            defer rebuilds_arena.deinit();
            if (planner.rebuilds_fn) |rebuilds| command.rebuilds = try command_mod.rebuildsAlloc(rebuilds_arena.allocator(), rebuilds(planner.ptr));
            try collector.addCommand(command);
            return;
        }
        const work = try replication.beginWork(alloc);
        defer if (work) |scope| alloc.free(scope);
        if (work == null and !replication.isOwner()) return error.ContextDependencyNotOwner;
        manager.lockContextProposals();
        defer manager.unlockContextProposals();
        var attempt: usize = 0;
        while (true) : (attempt += 1) {
            if (attempt != 0) if (planner.reset_fn) |reset| reset(planner.ptr, alloc);
            var state = try StoreReader.init(primary);
            defer state.deinit();
            var recorder = command_mod.Recorder.init(alloc, state.reader());
            defer recorder.deinit();
            if (planner.page) |page| try page.checkRows(alloc, &recorder);
            var plan = store.Plan.init(alloc);
            defer plan.deinit();
            planner.plan_fn(planner.ptr, alloc, recorder.reader(), &plan) catch |err| {
                if (err != error.ContextDependencyConflict or planner.page != null or attempt + 1 == max_plan_attempts) return err;
                continue;
            };
            if (plan.isEmpty()) return;
            var command = try recorder.commandAlloc(&plan);
            var rebuilds_arena = std.heap.ArenaAllocator.init(alloc);
            defer rebuilds_arena.deinit();
            if (planner.rebuilds_fn) |rebuilds| command.rebuilds = try command_mod.rebuildsAlloc(rebuilds_arena.allocator(), rebuilds(planner.ptr));
            if (work) |scope| {
                try replication.proposeWork(alloc, scope, command);
            } else try replication.propose(alloc, command);
            var check = try StoreReader.init(primary);
            defer check.deinit();
            if (try command_mod.wasApplied(alloc, check.reader(), command)) return;
            if (planner.page != null or attempt + 1 >= max_plan_attempts) return error.ContextDependencyConflict;
        }
    }
    manager.lockContextDependencies();
    defer manager.unlockContextDependencies();
    var generated = GeneratedGuard{ .reads = try alloc.alloc(GeneratedGuard.Read, planner.generated_prefixes.len) };
    defer alloc.free(generated.reads);
    for (planner.generated_prefixes, generated.reads) |prefix, *read| {
        read.key = document_revision.keyForPhysical(prefix) orelse return error.InvalidInternalUserKey;
    }
    var page = planner.page;
    for (0..max_plan_attempts) |attempt| {
        var state = try StoreReader.init(primary);
        defer state.deinit();
        for (generated.reads) |*read| read.revision = try document_revision.load(&state.probe, read.key);
        var plan = store.Plan.init(alloc);
        defer plan.deinit();
        try planner.plan_fn(planner.ptr, alloc, state.reader(), &plan);
        // Journal a durable intent in the same commit as the dependency state.
        if (planner.rebuilds_fn) |rebuilds| try planRebuildIntents(alloc, &plan, rebuilds(planner.ptr));
        const guard: ?docstore_mod.DocStore.TransactionalGuard = if (page) |*scanned|
            .{ .ptr = scanned, .validate = ScannedPage.validate }
        else if (generated.reads.len != 0)
            .{ .ptr = &generated, .validate = GeneratedGuard.validate }
        else
            null;
        commitPlan(alloc, primary, &plan, guard) catch |err| {
            if (err != error.ContextDependencyConflict or generated.reads.len == 0 or attempt + 1 == max_plan_attempts) return err;
            if (planner.reset_fn) |reset| reset(planner.ptr, alloc);
            continue;
        };
        return;
    }
    unreachable;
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

fn commitPlan(alloc: Allocator, primary: *docstore_mod.DocStore, plan: *const store.Plan, guard: ?docstore_mod.DocStore.TransactionalGuard) !void {
    if (plan.isEmpty()) return;
    const writes = try alloc.alloc(docstore_mod.KVPair, plan.puts.count());
    defer alloc.free(writes);
    for (plan.puts.keys(), plan.puts.values(), writes) |key, value, *w| w.* = .{ .key = key, .value = value };
    if (guard) |check| {
        _ = try primary.putBatchWithPromotionsReplayAndBuiltWrite(null, writes, plan.deletes.keys(), &.{}, null, null, check);
    } else try primary.putBatch(writes, plan.deletes.keys());
}

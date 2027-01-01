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
const Allocator = std.mem.Allocator;
const DB = @import("antfly_source_root").antfly_sources.physical_db.DB;
const wire = @import("online_merge_io_contract.zig");
const source = @import("online_source.zig");
const pages = @import("merge_page_contract.zig");
const tail = @import("merge_tail_reader.zig");
const types = @import("types.zig");
const topology = @import("relational/integrity/topology.zig");

/// One bounded retained frame and one prepared fragment per owner. Offset
/// recovery advances at most 128 physical effects per request. No cache mutex
/// is acquired by an apply-locked operation; release retires it after commit.
pub const Cache = struct {
    mutex: std.Io.Mutex = .init,
    scope: ?source.Scope = null,
    session: ?tail.Session = null,
    fragment: ?tail.Fragment = null,
    snapshot: @import("online_merge_snapshot.zig").Cache = .{},
    receiver: @import("online_merge_receiver.zig").Cache = .{},

    fn clear(self: *Cache) void {
        self.snapshot.clear();
        self.receiver.clear();
        if (self.fragment) |*fragment| fragment.deinit();
        self.fragment = null;
        if (self.session) |*session| session.deinit();
        self.session = null;
        self.scope = null;
    }
    pub fn retire(self: *Cache, io: std.Io, scope: ?source.Scope) void {
        self.mutex.lockUncancelable(io);
        defer self.mutex.unlock(io);
        if (scope == null or self.scope == null or std.meta.eql(scope.?, self.scope.?)) self.clear();
    }
};

fn expectedNamespace(request: wire.Request) @import("doc_identity_namespace.zig").Namespace {
    if (request.operation == .dag_handoff_publication_status) return request.operation.dag_handoff_publication_status.namespace;
    return if (request.ownerGroup() == request.scope.fence.owner_group_id) request.scope.fence.namespace else request.scope.receiver_namespace;
}

pub fn executeJson(db: *DB, alloc: Allocator, request: wire.Request, cancellation: types.CancellationToken) ![]u8 {
    try request.validate();
    try cancellation.check();
    if (!db.core.identity_namespace.eql(expectedNamespace(request))) return error.OnlineSourceScopeChanged;
    {
        var authority_read = try db.core.store.beginReadTxn();
        defer authority_read.abort();
        const authority = @import("../source_authority.zig");
        if (request.scope.authority == .native or try authority.load(&authority_read) != null)
            _ = try authority.require(&authority_read, request.scope.authority, @import("online_source_contract.zig").namespaceBytes(expectedNamespace(request)));
    }
    return switch (request.operation) {
        .admission => admissionFactsJson(db, alloc, request, cancellation),
        .artifact_catalog => blk: {
            var command = try db.artifactInventoryCommand(alloc);
            defer command.catalogs.deinit(alloc);
            break :blk try std.json.Stringify.valueAlloc(alloc, command, .{});
        },
        .dag_handoff_export => |export_request| dagHandoffExportJson(db, alloc, export_request, cancellation),
        .dag_handoff_plan => |query| blk: {
            var read = try db.core.store.beginReadTxn();
            defer read.abort();
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const plan = try source.readDagHandoffPlan(arena.allocator(), &read, request.scope, query.catalog_incarnation, query.final_cut_digest);
            try cancellation.check();
            break :blk std.json.Stringify.valueAlloc(alloc, plan, .{ .emit_strings_as_arrays = true });
        },
        .dag_handoff_scan => |query| blk: {
            var read = try db.core.store.beginReadTxn();
            defer read.abort();
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            const scan = try source.prepareDagManifestScan(arena.allocator(), &read, query.seal, query.domain_index);
            try cancellation.check();
            break :blk std.json.Stringify.valueAlloc(alloc, scan, .{ .emit_strings_as_arrays = true });
        },
        .dag_handoff_import_status => |query| blk: {
            const handoff = @import("../../graph/dag_authority.zig").AuthorityHandoff;
            var read = try db.core.store.beginReadTxn();
            defer read.abort();
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            try @import("artifact_inventory.zig").requireDagHandoffReceiverCut(arena.allocator(), &read, .{
                .publication = query.publication,
                .final_cut_digest = query.final_cut_digest,
                .step = .begin,
            });
            const manifests = query.publication.manifests;
            const receipts = try arena.allocator().alloc(?handoff.Receiver.Status, manifests.len);
            for (receipts, manifests) |*receipt, manifest| {
                receipt.* = handoff.Receiver.status(&read, manifest) catch |err| if (err == error.NotFound) null else return err;
                if (receipt.*) |*status|
                    status.next_export = try handoff.Receiver.exportCursor(arena.allocator(), &read, manifest);
            }
            try cancellation.check();
            break :blk try std.json.Stringify.valueAlloc(alloc, receipts, .{ .emit_strings_as_arrays = true });
        },
        .dag_handoff_publication_status => |query| blk: {
            var read = try db.core.store.beginReadTxn();
            defer read.abort();
            const receipt = try @import("artifact_inventory.zig").readDagHandoffPublication(alloc, &read, @import("online_source_contract.zig").namespaceBytes(query.namespace), query.publication);
            try cancellation.check();
            break :blk std.json.Stringify.valueAlloc(alloc, receipt, .{ .emit_strings_as_arrays = true });
        },
        .source_catalog => blk: {
            const progress = try db.onlineSourceStatus(request.scope);
            if (progress.phase == .released or progress.snapshot_phase != .published) return error.OnlineSourceScopeChanged;
            const expected = progress.artifact_catalog orelse return error.ArtifactCatalogDrift;
            var read = try db.core.store.beginReadTxn();
            defer read.abort();
            var ordered = (try @import("artifact_inventory.zig").load(alloc, &read)) orelse return error.ArtifactCatalogDrift;
            defer ordered.deinit();
            if (!std.meta.eql(ordered.value.command.binding, expected)) return error.ArtifactCatalogDrift;
            // These are the immutable bytes bound before snapshot publication,
            // not a newly derived successor of the live catalog.
            break :blk std.json.Stringify.valueAlloc(alloc, ordered.value.command.catalogs, .{ .emit_strings_as_arrays = true });
        },
        .status => |side| if (side == .donor) sourceStatusJson(db, alloc, request.scope, cancellation) else receiverStatusJson(db, alloc, request.scope, cancellation),
        .tail => |receipt| prepareTailJson(db, alloc, request.scope, receipt, cancellation),
        .rewrite_tail => |page| rewriteTailJson(db, alloc, request.scope, page.after, page.offset, page.max_bytes, cancellation),
        .snapshot, .integrity => |value| @import("online_merge_snapshot.zig").executeJson(db, alloc, request.scope, value.receipt, value.certificate, cancellation),
        .cleanup, .checkpoint => @import("online_merge_receiver.zig").executeJson(db, alloc, request, cancellation),
        .proof_adoption => @import("online_merge_receiver.zig").proofAdoptionJson(db, alloc, request, cancellation),
        .artifact => |operation| @import("source_artifact_transfer.zig").executeJson(db, alloc, operation, cancellation),
        .revoke => std.json.Stringify.valueAlloc(alloc, wire.Prepared{ .scope = request.scope, .request = .{ .relational_topology = .{ .fence = request.scope.fence, .action = .abort_transition } } }, .{}),
        .publication => blk: {
            const certificate = try db.local_execution.source_publication.poll(db, request.scope, cancellation);
            break :blk std.json.Stringify.valueAlloc(alloc, certificate, .{});
        },
    };
}

fn dagHandoffExportJson(db: *DB, alloc: Allocator, request: wire.DagHandoffExport, cancellation: types.CancellationToken) ![]u8 {
    const authority = @import("../../graph/dag_authority.zig").AuthorityHandoff;
    var read = try db.core.store.beginReadTxn();
    defer read.abort();
    const progress = try source.status(&read, request.seal.scope);
    const receipt = progress.dag_handoff_seal orelse return error.GraphConstraintNotReady;
    if (progress.phase != .fenced or !std.meta.eql(receipt, try request.seal.receipt()))
        return error.GraphConstraintAttemptConflict;
    const cut = request.seal.cuts[request.domain_index];
    const options: std.json.Stringify.Options = .{ .emit_strings_as_arrays = true };
    switch (request.offset) {
        .page => |cursor| {
            var page = try authority.readPage(alloc, &read, cut, cursor, .{
                .scanned = 128,
                .bytes = request.max_bytes_per_reply,
                .report_oversized = true,
            });
            defer page.deinit();
            try cancellation.check();
            return std.json.Stringify.valueAlloc(alloc, wire.DagHandoffExport.Page{
                .activation_certificate = page.activation_certificate,
                .rows = page.rows,
                .next = page.next,
                .oversized = page.oversized,
            }, options);
        },
        .row => |range| {
            const bytes = try authority.readRowChunk(alloc, &read, cut, range.cursor, range.offset, request.max_bytes_per_reply);
            defer alloc.free(bytes);
            try cancellation.check();
            return std.json.Stringify.valueAlloc(alloc, bytes, options);
        },
    }
}

fn rewriteTailJson(db: *DB, alloc: Allocator, scope: source.Scope, after: u64, offset: u32, max_bytes: u32, cancellation: types.CancellationToken) ![]u8 {
    const io = db.backend_runtime.filesystemIo() orelse return error.BackendRuntimeIoUnavailable;
    const cache = &db.local_execution.online_merge_reader;
    try cache.mutex.lock(io);
    defer cache.mutex.unlock(io);
    try cancellation.check();
    const progress = try db.onlineSourceStatus(scope);
    if (progress.phase == .released or progress.snapshot_phase != .published) return error.OnlineSourceScopeChanged;
    const sequence = try std.math.add(u64, after, 1);
    if (cache.scope == null or !std.meta.eql(cache.scope.?, scope) or
        (cache.session != null and cache.session.?.sequence != sequence)) cache.clear();
    if (cache.session == null) {
        cache.session = try db.beginMergeTailRead(scope, after);
        cache.scope = scope;
    }
    const Chunk = @import("relational/schema_change/rewrite_contract.zig").TailChunk;
    if (cache.session == null) return std.json.Stringify.valueAlloc(alloc, @as(?Chunk, null), .{});
    const session = &cache.session.?;
    const total = session.frameTotal();
    if (offset >= total) return error.RetainedEffectsCursorMismatch;
    const data = try alloc.alloc(u8, @min(total - offset, max_bytes));
    defer alloc.free(data);
    if (try session.readEncoded(offset, data) != data.len) return error.RetainedEffectsCorrupt;
    const descriptor = session.frameDescriptor();
    return std.json.Stringify.valueAlloc(alloc, Chunk{ .pin = scope.pin(), .sequence = sequence, .frame_digest = session.frameDigest(), .total = @intCast(total), .offset = offset, .data = data, .frame_format = if (descriptor != null) .chunked else .contiguous, .descriptor = if (offset == 0) descriptor else null }, .{});
}

fn admissionFactsJson(db: *DB, alloc: Allocator, request: wire.Request, cancellation: types.CancellationToken) ![]u8 {
    try advanceArtifactFootprintBounded(db);
    // Scan an immutable read view without holding the apply lock. Below, the
    // graph-family epoch and exact catalog binding must still match the scan.
    const graph_proof = if (request.scope.authority == .raft and request.scope.fence.role == .merge_source)
        try graphFootprintProof(db, alloc, request.scope, cancellation)
    else
        null;
    db.core.lockApplyShared();
    defer db.core.unlockApplyShared();
    var txn = try db.core.store.beginReadTxn();
    defer txn.abort();
    // Exactly the mutation-side rule: absence is legal only for a durably
    // initialized document owner, never a missing relational catalog.
    const catalog = try topology.catalogForFence(&txn, request.scope.fence);
    var digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash(catalog, &digest, .{});
    const retained = try @import("../retained_effects.zig").load(&txn);
    if (retained) |value| if (!std.mem.eql(u8, &value.namespace, &@import("online_source_contract.zig").namespaceBytes(expectedNamespace(request)))) return error.OnlineSourceScopeChanged;
    const next_consumer = std.math.add(u64, if (retained) |value| value.epoch else 0, 1) catch return error.InvalidOnlineSourceCommand;
    const table = @import("table_catalog.zig");
    const table_bytes = txn.get(table.key) catch |err| switch (err) {
        error.NotFound => return error.IntegrityCatalogChanged,
        else => return err,
    };
    const table_facts = try table.Catalog.decode(table_bytes);
    // REF3 and the certificate-bound shadow protocol preserve routed integrity
    // records as well as both primary storage modes. Pending activation or
    // retirement is not an admissible source/receiver ownership proof.
    var integrity_binding: ?pages.IntegrityBinding = null;
    var integrity_ready = true;
    if (db.core.acquireSchemaView()) |view_value| {
        var view = view_value;
        defer view.release();
        if (view.hasCoordinatedConstraints()) {
            var compiled = try @import("relational/integrity/catalog.zig").decode(alloc, catalog);
            defer compiled.deinit();
            const activation = @import("relational/integrity/activation.zig");
            integrity_binding = .{ .catalog_digest = digest, .generation_set = activation.generationSet(compiled) };
            integrity_ready = (try activation.status(&txn, compiled)).state == .enforced;
        }
    }
    var artifact_preview = db.artifactInventoryCommand(alloc) catch |err| switch (err) {
        error.OnlineMergeArtifactTailsUnsupported => null,
        else => return err,
    };
    defer if (artifact_preview) |*preview| preview.catalogs.deinit(alloc);
    const artifact_ready = if (artifact_preview) |preview| try db.artifactMaterializationsReady(&txn, preview.catalogs) else false;
    const dag_enrollment = if (request.scope.authority == .raft and request.scope.fence.role == .merge_source and artifact_ready)
        try discoverDagEnrollment(alloc, &txn, expectedNamespace(request), request.scope)
    else
        null;
    if (graph_proof) |proof| {
        const footprint = @import("../artifact_footprint.zig");
        if (!artifact_ready or !std.meta.eql(proof.binding, artifact_preview.?.binding) or
            !std.meta.eql(proof.dag_enrollment, dag_enrollment) or
            (try footprint.load(&txn)).epochs[@backingInt(footprint.Family.graph)] != proof.epoch)
            return error.StorageReadTemporarilyUnavailable;
    }
    const transferable_graph = graph_proof != null;
    var guarded = false;
    const distributed = request.scope.authority == .raft and request.scope.fence.role == .merge_source;
    var eligible = table_facts.mode_initialized and
        integrity_ready and !try @import("relational/integrity/retirement.zig").active(&txn) and
        try transferIndexesAssumeApply(db, alloc, request.scope.authority == .raft, transferable_graph, transferable_graph and dag_enrollment != null, if (distributed and dag_enrollment == null and integrity_binding == null) &guarded else null);
    if (eligible and request.scope.authority == .raft and request.scope.fence.role == .merge_source) {
        if (artifact_preview) |preview| {
            // Catalog withdrawal and the successor baseline can finish in
            // separate apply turns. Keep the queued merge retryable while the
            // new catalog is being installed and its baseline is verified.
            if (!artifact_ready) return error.StorageReadTemporarilyUnavailable;
            if (guarded) {
                const guard = @import("guarded_vector_merge.zig");
                const namespace = @import("online_source_contract.zig").namespaceBytes(db.core.identity_namespace);
                try @import("artifact_inventory.zig").requireReady(alloc, &txn, namespace, preview.binding);
                const active = guard.authority(&txn, namespace, preview.binding) catch |err| switch (err) {
                    error.ArtifactCatalogDrift => return error.StorageReadTemporarilyUnavailable,
                    else => return err,
                };
                if (request.operation.admission == .donor) guard.requireCut(&txn, active, null) catch |err| switch (err) {
                    error.ArtifactCatalogDrift => return error.StorageReadTemporarilyUnavailable,
                    else => return err,
                };
            }
            if (preview.binding.effect_protocol >= 16) {
                const active = (try @import("artifact_publication.zig").authority(&txn)) orelse return error.StorageReadTemporarilyUnavailable;
                const baseline = (try @import("artifact_producer_obligations.zig").load(&txn)) orelse return error.StorageReadTemporarilyUnavailable;
                if (!baseline.baseline_complete or active.epoch != preview.binding.epoch or
                    !std.mem.eql(u8, &active.catalog_digest, &preview.binding.digest)) return error.StorageReadTemporarilyUnavailable;
            }
        } else eligible = false;
    }
    if (try topology.current(&txn) != null) return error.IntegrityTopologyBusy;
    if (retained) |value| if (value.active()) {
        return error.IntegrityTopologyBusy;
    };
    const merge = @import("merge_state.zig");
    const merge_raw = txn.get(merge.key) catch |err| switch (err) {
        // Match the committed source-admission cut and merge checkpoint
        // loader: pre-protection receiver state remains authoritative in its
        // legacy key until an atomic migration removes that key. A positive
        // discovery fact must not create an online metadata record which the
        // later source admission can never commit.
        error.NotFound => txn.get(merge.legacy_key) catch |legacy_err| switch (legacy_err) {
            error.NotFound => null,
            else => return legacy_err,
        },
        else => return err,
    };
    if (merge_raw) |raw| {
        var state = try merge.decodeAlloc(alloc, raw);
        defer state.deinit(alloc);
        if (state.phase != .finalized and state.phase != .rolled_back and state.phase != .none) {
            if (state.transition_id != request.scope.fence.transition_id or state.donor_group_id != request.scope.fence.owner_group_id or
                state.receiver_group_id != request.scope.fence.peer_group_id) return error.IntegrityTopologyBusy;
            eligible = false; // Resume this exact already-started ordinary plan.
        }
    }
    const marker = txn.get(&@import("../internal_keys.zig").ordered_document_applied_entry_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    const term = if (marker) |raw| blk: {
        if (raw.len != 16 or std.mem.readInt(u64, raw[8..16], .little) == 0) return error.CorruptOrderedApplyReceipt;
        const value = std.mem.readInt(u64, raw[0..8], .little);
        if (value == 0) return error.CorruptOrderedApplyReceipt;
        break :blk value;
    } else 0;
    try cancellation.check();
    var manifest_arena = std.heap.ArenaAllocator.init(alloc);
    defer manifest_arena.deinit();
    var generation_handoff: ?@import("empty_generation_handoff.zig").Summary = null;
    const source_schemas = if (request.scope.fence.role == .rewrite_source and request.operation.admission == .donor) manifest: {
        // Probe transactions deliberately lack cursors. A bounded read snapshot
        // under the same apply lease observes immutable historical mappings.
        var read = try db.core.store.beginReadTxn();
        defer read.abort();
        generation_handoff = try @import("empty_generation_handoff.zig").summaryAlloc(manifest_arena.allocator(), &read, db.core.identity_namespace);
        break :manifest try @import("relational/schema_change/rewrite_manifest.zig").read(manifest_arena.allocator(), &read, cancellation);
    } else &.{};
    return std.json.Stringify.valueAlloc(alloc, wire.AdmissionFacts{
        .authority = request.scope.authority,
        .source_schemas = source_schemas,
        .generation_handoff = generation_handoff,
        .namespace = db.core.identity_namespace,
        .eligible = eligible,
        .guarded_vectors = eligible and guarded,
        .catalog_digest = digest,
        .integrity = integrity_binding,
        .dag_enrollment = dag_enrollment,
        .artifact_catalog = if (artifact_ready) artifact_preview.?.binding else null,
        .next_topology_epoch = try topology.nextEpoch(&txn),
        .next_consumer_epoch = next_consumer,
        .donor_term = term,
        .next_copy_sequence = next_consumer,
    }, .{});
}

test "relational index system online admission facts are unbound read only and reflect durable native epochs" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/facts", .{tmp.sub_path});
    defer alloc.free(path);
    var db = try DB.open(alloc, path, .{ .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 }, .primary_backend = .{ .lsm = .{} }, .start_index_workers = false, .start_optional_runtimes = false });
    defer db.close();
    try db.setSchemaJson(alloc, "{}");
    try db.updateRange(.{ .start = "m", .end = "z" });
    // Ordinary document owners need no coordinated integrity catalog.
    try db.core.store.delete(@import("relational/integrity/catalog.zig").key);
    try db.addIndex(.{ .name = "text_before_admit", .kind = .full_text, .config_json = "{}" });
    const request: wire.Request = .{ .scope = .{
        .fence = .{ .admission_epoch = 0, .attempt = 0, .transition_id = 7, .owner_group_id = 2, .peer_group_id = 3, .role = .merge_source, .namespace = db.core.identity_namespace, .catalog_digest = @splat(0) },
        .receiver_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 3 },
        .consumer_epoch = 0,
        .copy_attempt = .{},
    }, .operation = .{ .admission = .donor } };
    const Fetch = struct {
        fn run(owner: *DB, req: wire.Request) !wire.AdmissionFacts {
            const bytes = try executeJson(owner, std.testing.allocator, req, .none);
            defer std.testing.allocator.free(bytes);
            var parsed = try std.json.parseFromSlice(wire.AdmissionFacts, std.testing.allocator, bytes, .{});
            defer parsed.deinit();
            return parsed.value;
        }
    };
    const before = db.core.store.lastReplaySequence(0);
    var artifact_command = try db.artifactInventoryCommand(alloc);
    defer artifact_command.catalogs.deinit(alloc);
    const facts = try Fetch.run(&db, request);
    try std.testing.expect(facts.eligible);
    try std.testing.expectEqual(@as(u64, 0), facts.donor_term);
    try std.testing.expectEqual(@as(u64, 1), facts.next_consumer_epoch);
    try std.testing.expectEqual(facts.next_consumer_epoch, facts.next_copy_sequence);
    try std.testing.expectEqual(before, db.core.store.lastReplaySequence(0));
    try std.testing.expectEqualSlices(u8, &(try db.relationalTopologyIdentity()).catalog_digest, &facts.catalog_digest);
    const table = @import("table_catalog.zig");
    var inconsistent = db.core.table_catalog;
    inconsistent.storage_mode = .relational;
    try db.core.store.put(table.key, &inconsistent.encode());
    try std.testing.expectError(error.IntegrityCatalogChanged, Fetch.run(&db, request));
    const encoded_catalog = try db.core.table_catalog.encodeDurable();
    try db.core.store.put(table.key, encoded_catalog.slice());
    var invalid = request;
    invalid.scope.consumer_epoch = 1;
    try std.testing.expectError(error.InvalidOnlineSourceCommand, Fetch.run(&db, invalid));
    invalid = request;
    invalid.operation = .{ .status = .donor };
    try std.testing.expectError(error.InvalidOnlineSourceCommand, Fetch.run(&db, invalid));
    const canceled: std.atomic.Value(bool) = .init(true);
    try std.testing.expectError(error.Canceled, executeJson(&db, alloc, request, types.CancellationToken.fromAtomic(&canceled)));
    var bound = request.scope;
    bound.fence.catalog_digest = facts.catalog_digest;
    bound.fence.admission_epoch = facts.next_topology_epoch;
    bound.fence.attempt = 1;
    bound.consumer_epoch = facts.next_consumer_epoch;
    bound.copy_attempt = .{ .donor_term = 2, .sequence = facts.next_copy_sequence };
    var checkpoint: types.MergeReplicationCheckpoint = .{ .kind = .accept, .transition_id = 8, .donor_group_id = 4, .receiver_group_id = 2, .receiver_base_start = "m", .receiver_base_end = "z", .merged_start = "a", .merged_end = "z" };
    try db.batch(.{ .merge_checkpoint = checkpoint });
    const active_merge_raw = try db.core.store.get(alloc, @import("merge_state.zig").key);
    defer alloc.free(active_merge_raw);
    // A receiver has no source-retention marker. The durable merge checkpoint
    // itself must prevent graph/artifact catalog changes during copy and tail.
    try std.testing.expectError(error.IntegrityTopologyBusy, db.addIndex(.{ .name = "graph_during_copy", .kind = .graph, .config_json = "{}" }));
    try std.testing.expectError(error.IntegrityTopologyBusy, db.deleteIndex("text_before_admit"));
    try std.testing.expectError(error.IntegrityTopologyBusy, Fetch.run(&db, request));
    var same_ordinary = request;
    same_ordinary.scope.fence.transition_id = 8;
    same_ordinary.scope.fence.owner_group_id = 4;
    same_ordinary.scope.fence.peer_group_id = 2;
    same_ordinary.scope.fence.namespace = .{ .table_id = 1, .shard_id = 4, .range_id = 4 };
    same_ordinary.scope.receiver_namespace = db.core.identity_namespace;
    same_ordinary.operation = .{ .admission = .receiver };
    try std.testing.expect(!(try Fetch.run(&db, same_ordinary)).eligible);
    try std.testing.expectError(error.IntegrityTopologyBusy, @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .artifact_catalog = artifact_command, .online_source = .{ .admit = .{ .scope = bound, .artifact_catalog = facts.artifact_catalog } } }, .{ .term = 2, .index = 1 }));
    try @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{}, .{ .term = 2, .index = 1 });
    try std.testing.expectEqual(@as(u64, 1), (try db.orderedApplyReceipt()).?.index);
    checkpoint.kind = .rollback;
    try db.batch(.{ .merge_checkpoint = checkpoint });
    const rolled_back_merge_raw = try db.core.store.get(alloc, @import("merge_state.zig").key);
    defer alloc.free(rolled_back_merge_raw);
    try db.core.store.delete(@import("merge_state.zig").key);
    try db.core.store.put(@import("merge_state.zig").legacy_key, active_merge_raw);
    try std.testing.expectError(error.IntegrityTopologyBusy, Fetch.run(&db, request));
    try std.testing.expect(!(try Fetch.run(&db, same_ordinary)).eligible);
    try std.testing.expectError(error.IntegrityTopologyBusy, @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .artifact_catalog = artifact_command, .online_source = .{ .admit = .{ .scope = bound, .artifact_catalog = facts.artifact_catalog } } }, .{ .term = 2, .index = 2 }));
    try std.testing.expectEqual(@as(u64, 1), (try db.orderedApplyReceipt()).?.index);
    {
        var read = try db.core.store.beginReadTxn();
        defer read.abort();
        try std.testing.expect((try @import("../retained_effects.zig").load(&read)) == null);
        try std.testing.expect((try @import("../source_pin_state.zig").load(&read)) == null);
    }
    try db.core.store.delete(@import("merge_state.zig").legacy_key);
    try db.core.store.put(@import("merge_state.zig").key, rolled_back_merge_raw);
    try std.testing.expect((try Fetch.run(&db, request)).eligible);
    // The ordered catalog and admission commit together. Followers reconcile
    // the exact committed inventory before admitting, while native rewrite
    // admission repeats its local artifact predicate (covered below).
    try @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .artifact_catalog = artifact_command, .online_source = .{ .admit = .{ .scope = bound, .artifact_catalog = facts.artifact_catalog } } }, .{ .term = 2, .index = 2 });
    try std.testing.expectError(error.IntegrityTopologyBusy, Fetch.run(&db, request));
    // Once admission has retained the source, a new graph index or
    // independently produced enrichment would invalidate the row-derived
    // artifact proof. The same guard applies to ordinary catalog DDL, not
    // only Raft topology commands; rejected DDL must not alter the catalog.
    try std.testing.expectError(error.IntegrityTopologyBusy, db.addIndex(.{ .name = "graph_after_admit", .kind = .graph, .config_json = "{}" }));
    try std.testing.expectError(error.IntegrityTopologyBusy, db.deleteIndex("text_before_admit"));
    try std.testing.expectError(error.IntegrityTopologyBusy, db.addEnrichment(.{ .name = "chunks_after_admit", .kind = .chunk, .field = "body", .chunk_size = 8, .chunk_overlap = 2, .full_text_index = true }));
    try std.testing.expectError(error.IntegrityTopologyBusy, db.addResolver(.{ .name = "resolver_after_admit", .table = "entities", .source_artifact = "relations", .resolution_artifact = "resolved", .key_template = "{{ _entity.label }}", .config_generation = 1 }));
    {
        const indexes = try db.core.listIndexes(alloc);
        defer types.freeIndexConfigs(alloc, indexes);
        try std.testing.expectEqual(@as(usize, 1), indexes.len);
        try std.testing.expectEqualStrings("text_before_admit", indexes[0].name);
        const enrichments = try db.core.listEnrichments(alloc);
        defer types.freeEnrichmentConfigs(alloc, enrichments);
        try std.testing.expectEqual(@as(usize, 0), enrichments.len);
        const resolvers = try db.core.listResolvers(alloc);
        defer {
            for (resolvers) |*resolver| resolver.deinit(alloc);
            if (resolvers.len != 0) alloc.free(resolvers);
        }
        try std.testing.expectEqual(@as(usize, 0), resolvers.len);
    }
    checkpoint.kind = .accept;
    checkpoint.transition_id = 9;
    // Merely retaining a source (without an active topology freeze) must
    // exclude receiver controls, while leaving ordinary source writes free.
    try std.testing.expectError(error.IntegrityTopologyBusy, db.batch(.{ .merge_checkpoint = checkpoint }));
    try @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .relational_topology = .{ .fence = bound.fence, .action = .begin } }, .{ .term = 2, .index = 3 });
    // Rejected commands cannot stall behind an active topology/source fence.
    // The empty exact-entry apply records no row effects or retained frame.
    try @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{}, .{ .term = 2, .index = 4 });
    try std.testing.expectEqual(@as(u64, 4), (try db.orderedApplyReceipt()).?.index);
    {
        var read = try db.core.store.beginReadTxn();
        defer read.abort();
        try std.testing.expectEqual(@as(u64, 0), (try @import("../retained_effects.zig").load(&read)).?.latest);
    }
    try @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .relational_topology = .{ .fence = bound.fence, .action = .abort_transition } }, .{ .term = 2, .index = 5 });
    try @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .online_source = .{ .release = bound } }, .{ .term = 2, .index = 6 });
    const released = try Fetch.run(&db, request);
    try std.testing.expect(released.eligible);
    try std.testing.expectEqual(@as(u64, 2), released.donor_term);
    try std.testing.expectEqual(@as(u64, 2), released.next_consumer_epoch);

    artifact_command.previous = artifact_command.binding;
    artifact_command.binding.epoch += 1;
    artifact_command.binding.effect_protocol = 16;
    try @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .artifact_catalog = artifact_command }, .{ .term = 2, .index = 7 });
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, Fetch.run(&db, request));
    {
        var txn = try db.core.store.beginWriteTxn();
        errdefer txn.abort();
        const active = (try @import("artifact_publication.zig").authority(&txn)).?;
        try @import("artifact_producer_obligations.zig").advanceBaseline(alloc, &txn, active, "", "", true);
        try txn.commit();
    }
    try std.testing.expect((try Fetch.run(&db, request)).eligible);
    try db.batch(.{ .merge_checkpoint = checkpoint });
    const typed_path = try std.fmt.allocPrint(alloc, "{s}-typed", .{path});
    defer alloc.free(typed_path);
    var typed = try DB.open(alloc, typed_path, .{ .identity_namespace = db.core.identity_namespace, .primary_backend = .{ .lsm = .{} }, .start_index_workers = false, .start_optional_runtimes = false });
    defer typed.close();
    try typed.setSchemaJson(alloc,
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"x":{"type":"integer"}},"additionalProperties":false}}}}
    );
    // Typed physical rows and their derived indexes use the same immutable
    // snapshot/retained-tail pipeline as document rows.
    try std.testing.expect(try rowDerivedIndexesAssumeApply(&typed, alloc));
    try std.testing.expect((try Fetch.run(&typed, request)).eligible);
    const enriched_path = try std.fmt.allocPrint(alloc, "{s}-enriched", .{path});
    defer alloc.free(enriched_path);
    const enriched_options: @import("antfly_source_root").antfly_sources.physical_db.OpenOptions = .{ .identity_namespace = db.core.identity_namespace, .primary_backend = .{ .lsm = .{} }, .start_index_workers = false, .start_optional_runtimes = false };
    var enriched = try DB.open(alloc, enriched_path, enriched_options);
    defer enriched.close();
    try enriched.setSchemaJson(alloc, "{}");
    try enriched.addIndex(.{ .name = "text", .kind = .full_text, .config_json = "{}" });
    try std.testing.expect((try Fetch.run(&enriched, request)).eligible);
    try enriched.addEnrichment(.{ .name = "chunks", .kind = .chunk, .field = "body", .chunk_size = 8, .chunk_overlap = 2, .full_text_index = true });
    // Full-text is row-derived only when no independently maintained child
    // artifacts/enrichments exist; their presence survives owner restart.
    try std.testing.expect(!(try Fetch.run(&enriched, request)).eligible);
    enriched.close();
    enriched = try DB.open(alloc, enriched_path, enriched_options);
    try std.testing.expect(!(try Fetch.run(&enriched, request)).eligible);
}

test "relational index system native source admission rechecks artifact DDL at commit" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/native-source-artifact-recheck", .{tmp.sub_path});
    defer alloc.free(path);
    var db = try DB.open(alloc, path, .{
        .online_source_authority = .native,
        .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 },
        .primary_backend = .{ .lsm = .{} },
        .start_index_workers = false,
        .start_optional_runtimes = false,
    });
    defer db.close();
    try db.setSchemaJson(alloc, "{}");
    try db.updateRange(.{ .start = "m", .end = "z" });
    const identity = try db.relationalTopologyIdentity();
    const scope: source.Scope = .{
        .authority = .native,
        .fence = .{
            .admission_epoch = identity.next_epoch,
            .attempt = 1,
            .transition_id = 7,
            .owner_group_id = 2,
            .peer_group_id = 3,
            .role = .rewrite_source,
            .namespace = db.core.identity_namespace,
            .catalog_digest = identity.catalog_digest,
        },
        .receiver_namespace = .{ .table_id = 9, .shard_id = 3, .range_id = 3 },
        .consumer_epoch = 1,
        .copy_attempt = .{ .sequence = 1 },
    };
    // The discovery snapshot preceded a separately committed enrichment
    // config. Native admission must see it inside the final serialized cut.
    try db.addEnrichment(.{ .name = "chunks_before_admit", .kind = .chunk, .field = "body", .chunk_size = 8, .chunk_overlap = 2, .full_text_index = true });
    try std.testing.expectError(error.OnlineSourceScopeChanged, db.batch(.{ .online_source = .{ .admit = .{ .scope = scope } } }));
    {
        var read = try db.core.store.beginReadTxn();
        defer read.abort();
        try std.testing.expect((try @import("../retained_effects.zig").load(&read)) == null);
        try std.testing.expect((try @import("../source_pin_state.zig").load(&read)) == null);
    }
}

test "relational index system native source admission rechecks artifact DDL cleanup debt" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/cleanup-admission", .{tmp.sub_path});
    defer alloc.free(path);
    var db = try DB.open(alloc, path, .{
        .online_source_authority = .native,
        .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 },
        .primary_backend = .{ .lsm = .{} },
        .start_index_workers = false,
        .start_optional_runtimes = false,
    });
    defer db.close();
    try db.setSchemaJson(alloc, "{}");
    try db.addIndex(.{ .name = "retired_graph", .kind = .graph, .config_json = "{}" });
    try db.batch(.{
        .writes = &.{.{ .key = "doc", .value = "{}" }},
        .graph_writes = &.{.{ .index_name = "retired_graph", .source = "doc", .target = "target", .edge_type = "links" }},
    });
    const keys = @import("../internal_keys.zig");
    const artifact_key = try keys.graphEdgeArtifactKeyAlloc(alloc, "doc", "retired_graph", "links", "target");
    defer alloc.free(artifact_key);
    const admission_key = try keys.managedIndexAdmissionKeyAlloc(alloc, "retired_graph");
    defer alloc.free(admission_key);
    // Exercise the real atomic catalog-removal/cleanup commit, then stop
    // before the public wrapper schedules background cleanup (crash cut).
    {
        const manager = @import("catalog/index_manager.zig");
        manager.test_inject_generated_artifact_cleanup_error = error.TestPostCommitArtifactCleanup;
        defer manager.test_inject_generated_artifact_cleanup_error = null;
        db.core.lockApply();
        defer db.core.unlockApply();
        try std.testing.expect(try db.core.deleteManagedIndex("retired_graph", admission_key));
    }
    try std.testing.expect(db.core.index_manager.graphIndex("retired_graph") == null);
    const stale = try db.core.store.get(alloc, artifact_key);
    defer alloc.free(stale);
    try std.testing.expect(stale.len != 0);
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, requireRowDerivedIndexes(&db, alloc));
    const identity = try db.relationalTopologyIdentity();
    const scope: source.Scope = .{
        .authority = .native,
        .fence = .{ .admission_epoch = identity.next_epoch, .attempt = 1, .transition_id = 7, .owner_group_id = 2, .peer_group_id = 3, .role = .rewrite_source, .namespace = db.core.identity_namespace, .catalog_digest = identity.catalog_digest },
        .receiver_namespace = .{ .table_id = 9, .shard_id = 3, .range_id = 3 },
        .consumer_epoch = 1,
        .copy_attempt = .{ .sequence = 1 },
    };
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, db.batch(.{ .online_source = .{ .admit = .{ .scope = scope } } }));
    {
        var read = try db.core.store.beginReadTxn();
        defer read.abort();
        try std.testing.expect((try @import("../retained_effects.zig").load(&read)) == null);
        try std.testing.expect((try @import("../source_pin_state.zig").load(&read)) == null);
    }
    var cleanup_idle = false;
    for (0..64) |_| {
        // The DB state machine also finalizes the physical generation and
        // retires its durable cleanup record; draining bytes alone is not a
        // proof that all cleanup obligations have completed.
        if (try db.advanceGeneratedArtifactCleanupPage(null) == .idle) {
            cleanup_idle = true;
            break;
        }
    }
    try std.testing.expect(cleanup_idle);
    try std.testing.expectError(error.NotFound, db.core.store.get(alloc, artifact_key));
    try requireRowDerivedIndexes(&db, alloc);
    // Even malformed cleanup debt remains fail-closed without decoding it.
    const malformed_key = try keys.indexArtifactCleanupKeyAlloc(alloc, "unknown", 1);
    defer alloc.free(malformed_key);
    try db.core.store.put(malformed_key, "invalid");
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, requireRowDerivedIndexes(&db, alloc));
}

test "relational index system native source admission rejects portable latent graph without catalog or cleanup debt" {
    const alloc = std.testing.allocator;
    const footprint = @import("../artifact_footprint.zig");
    const backup = @import("../portable_backup.zig");
    const keys = @import("../internal_keys.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const from_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/footprint-from", .{tmp.sub_path});
    defer alloc.free(from_path);
    const to_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/footprint-to", .{tmp.sub_path});
    defer alloc.free(to_path);
    const options: @import("antfly_source_root").antfly_sources.physical_db.OpenOptions = .{
        .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 },
        .primary_backend = .{ .lsm = .{} },
        .start_index_workers = false,
        .start_optional_runtimes = false,
    };
    var from = try DB.open(alloc, from_path, options);
    defer from.close();
    try from.setSchemaJson(alloc, "{}");
    const graph_key = try keys.graphEdgeArtifactKeyAlloc(alloc, "a", "removed_index", "edge", "b");
    defer alloc.free(graph_key);
    const codec = @import("enrichment/artifact_codec.zig");
    const graph_value = try codec.encodeGraphEdgeAlloc(alloc, null, 1, 1, 1, 1, "{}");
    defer alloc.free(graph_value);
    // This is the actual legal portable export shape: graph bytes survive
    // independently of the current index catalog and retirement journal.
    try from.core.store.put(graph_key, graph_value);
    var archive: std.ArrayList(u8) = .empty;
    defer archive.deinit(alloc);
    try backup.exportPortable(alloc, from.core.store, &archive);
    var to = try DB.open(alloc, to_path, options);
    defer to.close();
    try backup.importPortable(alloc, to.core.store, archive.items);
    const imported = try to.core.store.get(alloc, graph_key);
    defer alloc.free(imported);
    try std.testing.expect(codec.isPortableUnboundGraphEdge(imported));
    try std.testing.expect(to.core.index_manager.graphIndex("removed_index") == null);
    const cleanup_prefix = try keys.indexArtifactCleanupRootPrefixAlloc(alloc);
    defer alloc.free(cleanup_prefix);
    const cleanup = try to.core.store.scanPrefixKeysPage(alloc, cleanup_prefix, null, 1);
    defer {
        for (cleanup) |item| alloc.free(item);
        alloc.free(cleanup);
    }
    try std.testing.expectEqual(@as(usize, 0), cleanup.len);
    // Coordinated mode is the real protocol-14 family predicate, not merely
    // the native rewrite restriction. No protocol-15 capability is advertised.
    try std.testing.expect(!try rowDerivedTransferIndexesAssumeApply(&to, alloc, true));
    try std.testing.expectError(error.OnlineSourceScopeChanged, requireAdmissibleSourceAtCommitAssumeApply(&to, alloc));
    try std.testing.expect(!backup.isPortableMetadataKey(footprint.key));
    try std.testing.expect(!backup.isPortableMetadataKey(footprint.scan_key));
    try std.testing.expectError(error.InvalidIntegrityOperation, to.batch(.{ .writes = &.{.{ .key = footprint.key, .value = &(footprint.State{ .certified = footprint.all }).encode() }} }));
    to.close();
    to = try DB.open(alloc, to_path, options);
    try std.testing.expect(!try rowDerivedTransferIndexesAssumeApply(&to, alloc, true));
}

test "relational index system native source admission resumes bounded footprint reconciliation and rejects stale absence" {
    const alloc = std.testing.allocator;
    const footprint = @import("../artifact_footprint.zig");
    const keys = @import("../internal_keys.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/footprint-reconcile", .{tmp.sub_path});
    defer alloc.free(path);
    const options: @import("antfly_source_root").antfly_sources.physical_db.OpenOptions = .{
        .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 },
        .primary_backend = .{ .lsm = .{} },
        .start_index_workers = false,
        .start_optional_runtimes = false,
    };
    var db = try DB.open(alloc, path, options);
    defer db.close();
    try db.setSchemaJson(alloc, "{}");
    for (0..300) |i| {
        const name = try std.fmt.allocPrint(alloc, "row-{d:0>4}", .{i});
        defer alloc.free(name);
        const stored = try keys.documentKeyAlloc(alloc, name);
        defer alloc.free(stored);
        try db.core.store.put(stored, "{}");
    }
    // Legal physical keys need not fit the old 8 KiB maintenance cursor.
    const large_name = try alloc.alloc(u8, 96 * 1024);
    defer alloc.free(large_name);
    @memset(large_name, 'z');
    const large_stored = try keys.documentKeyAlloc(alloc, large_name);
    defer alloc.free(large_stored);
    try db.core.store.put(large_stored, "{}");
    // An old root has no imported/imagined absence certificate.
    try db.core.store.delete(footprint.key);
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, rowDerivedTransferIndexesAssumeApply(&db, alloc, true));
    try std.testing.expect(!try footprint.reconcilePage(alloc, db.core.store));
    const cursor = try db.core.store.get(alloc, footprint.scan_key);
    defer alloc.free(cursor);
    // A maintenance pass sharing a cooperative executor must return to the
    // foreground writer without advancing the scan or releasing its gate.
    {
        var writer = try db.core.store.beginWriteTxn();
        defer writer.abort();
        try std.testing.expect(!try footprint.reconcilePage(alloc, db.core.store));
        try std.testing.expect(try db.core.store.tryBeginWriteTxn() == null);
        try std.testing.expectEqualSlices(u8, cursor, try writer.get(footprint.scan_key));
    }
    db.close();
    db = try DB.open(alloc, path, options);
    const reopened_cursor = try db.core.store.get(alloc, footprint.scan_key);
    defer alloc.free(reopened_cursor);
    try std.testing.expectEqualSlices(u8, cursor, reopened_cursor);
    // Insert behind the persisted cursor. The old scan cannot certify this
    // family's absence even though subsequent pages never see the new key.
    const graph_key = try keys.graphEdgeArtifactKeyAlloc(alloc, "a", "hidden_graph", "edge", "b");
    defer alloc.free(graph_key);
    {
        var aborted = try db.core.store.beginWriteTxn();
        try aborted.put(graph_key, "uncommitted graph");
        aborted.abort();
        var read = try db.core.store.beginReadTxn();
        defer read.abort();
        try std.testing.expectEqual(@as(u64, 0), (try footprint.load(&read)).epochs[@backingInt(footprint.Family.graph)]);
        try std.testing.expectError(error.NotFound, read.get(graph_key));
    }
    try db.core.store.put(graph_key, "malformed bytes still occupy graph family");
    for (0..32) |_| {
        if (try footprint.reconcilePage(alloc, db.core.store)) break;
    } else return error.TestUnexpectedResult;
    try std.testing.expect(!try rowDerivedTransferIndexesAssumeApply(&db, alloc, true));
    try db.core.store.delete(graph_key);
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, rowDerivedTransferIndexesAssumeApply(&db, alloc, true));
    for (0..32) |_| {
        if (try footprint.reconcilePage(alloc, db.core.store)) break;
    } else return error.TestUnexpectedResult;
    try std.testing.expect(try rowDerivedTransferIndexesAssumeApply(&db, alloc, true));
    // Publication invalidation also defeats an earlier completed proof.
    try footprint.invalidate(db.core.store);
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, rowDerivedTransferIndexesAssumeApply(&db, alloc, true));
}

test "relational index system online receiver status preserves persisted positioned rows after reopen" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/receiver-status", .{tmp.sub_path});
    defer alloc.free(path);
    const scope: source.Scope = .{
        .fence = .{ .transition_id = 9, .attempt = 1, .owner_group_id = 2, .peer_group_id = 3, .role = .merge_source, .namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 4 }, .catalog_digest = @splat(7) },
        .receiver_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 5 },
        .consumer_epoch = 6,
        .copy_attempt = .{ .donor_term = 8, .sequence = 1 },
    };
    const receipt: pages.Progress = .{
        .version = 4,
        .transition_id = 9,
        .donor_group_id = 2,
        .receiver_group_id = 3,
        .receiver_namespace = scope.receiver_namespace,
        .attempt = scope.copy_attempt,
        .source = .{ .namespace = scope.fence.namespace, .pin_digest = @splat(1), .applied_index = 19, .retention = .{ .epoch = 6, .after_sequence = 11 } },
        .phase = .rows,
        .sequence = 2,
        .cursor = "last-complete-row",
        .tail_sequence = 11,
        .snapshot_position = .{ .object = 3, .offset = 17, .remaining = 2 },
        .assembly = .{ .transfer_digest = @splat(2), .last_digest = @splat(3), .next_offset = pages.chunk_bytes },
    };
    const options: @import("antfly_source_root").antfly_sources.physical_db.OpenOptions = .{ .identity_namespace = scope.receiver_namespace, .primary_backend = .{ .lsm = .{} }, .start_index_workers = false, .start_optional_runtimes = false };
    {
        var db = try DB.open(alloc, path, options);
        defer db.close();
        try db.updateRange(.{ .start = "m", .end = "z" });
        var checkpoint: types.MergeReplicationCheckpoint = .{ .kind = .accept, .transition_id = 9, .donor_group_id = 2, .receiver_group_id = 3, .receiver_base_start = "m", .receiver_base_end = "z", .merged_start = "a", .merged_end = "z" };
        try db.batch(.{ .merge_checkpoint = checkpoint });
        checkpoint.kind = .begin_copy;
        checkpoint.copy_attempt = scope.copy_attempt;
        checkpoint.page_source = receipt.source;
        checkpoint.page_receiver_namespace = scope.receiver_namespace;
        try db.batch(.{ .merge_checkpoint = checkpoint });
        try receipt.validate();
        const persisted = try pages.encode(alloc, receipt);
        defer alloc.free(persisted);
        try db.core.store.put(pages.key, persisted);
    }
    var reopened = try DB.open(alloc, path, options);
    defer reopened.close();
    const raw = try executeJson(&reopened, alloc, .{ .scope = scope, .operation = .{ .status = .receiver } }, .none);
    defer alloc.free(raw);
    var parsed = try std.json.parseFromSlice(wire.ReceiverStatus, alloc, raw, .{ .allocate = .alloc_always });
    defer parsed.deinit();
    const actual = parsed.value.progress.?;
    try std.testing.expectEqual(.rows, actual.phase);
    try std.testing.expectEqualStrings(receipt.cursor, actual.cursor);
    try std.testing.expectEqualDeep(receipt.snapshot_position, actual.snapshot_position);
    try std.testing.expectEqualDeep(receipt.assembly, actual.assembly);
    try wire.validateReceiptScope(scope, actual);
    var wrong = scope;
    wrong.consumer_epoch += 1;
    try std.testing.expectError(error.InvalidMergePage, executeJson(&reopened, alloc, .{ .scope = wrong, .operation = .{ .status = .receiver } }, .none));
}

fn sourceStatusJson(db: *DB, alloc: Allocator, scope: source.Scope, cancellation: types.CancellationToken) ![]u8 {
    const preliminary = db.onlineSourceStatus(scope) catch |err| switch (err) {
        error.OnlineSourceScopeChanged => null,
        else => return err,
    };
    // Once admitted, legal vector mutations may keep the vector family dirty.
    // They do not invalidate the already-certified absence of unsupported
    // families. Do not run unrelated maintenance through a prepared source pin.
    if (preliminary == null or preliminary.?.phase == .released)
        try advanceArtifactFootprintBounded(db);
    // Published certificates are replicated ledger state, not local sidecar
    // availability. Normal tail/status polling performs no filesystem work.
    const certificate = if (preliminary != null and preliminary.?.published_certificate != null)
        preliminary.?.published_certificate
    else
        @import("source_pin.zig").publicationCertificateIfPresent(db, scope, cancellation) catch |err| switch (err) {
            error.OnlineSourceScopeChanged, error.FileNotFound => null,
            else => return err,
        };
    db.core.lockApplyShared();
    defer db.core.unlockApplyShared();
    var txn = try db.core.store.beginReadTxn();
    defer txn.abort();
    const progress = source.status(&txn, scope) catch |err| switch (err) {
        error.OnlineSourceScopeChanged => null,
        else => return err,
    };
    const retained = try @import("../retained_effects.zig").load(&txn);
    if (retained) |value| if (!std.mem.eql(u8, &value.namespace, &scope.namespace())) return error.OnlineSourceScopeChanged;
    const preserve_dag = if (progress) |current| dag: {
        const enrollment = current.dag_enrollment orelse break :dag false;
        if (current.phase == .released) break :dag false;
        if (current.dag_handoff_seal == null)
            try source.requireDagEnrollment(alloc, &txn, scope, enrollment, .materialized);
        break :dag true;
    } else false;
    const transferable_graph = graph: {
        if (scope.authority != .raft or scope.fence.role != .merge_source) break :graph false;
        const inventory = @import("artifact_inventory.zig");
        if (progress) |current| {
            const observed = try inventory.status(alloc, &txn, scope.namespace());
            const binding = observed.ordered orelse break :graph false;
            if (!observed.ready or !binding.supportsProducerWitnesses() or !std.meta.eql(current.artifact_catalog, observed.ordered))
                break :graph false;
        }
        break :graph try graphCatalogTransferable(alloc, try inventory.catalogs(&txn), preserve_dag);
    };
    var guarded = false;
    const can_guard = scope.authority == .raft and scope.fence.role == .merge_source and
        (progress == null or progress.?.guarded_vectors);
    const transferable = try transferIndexesAssumeApply(db, alloc, scope.authority == .raft, transferable_graph, preserve_dag, if (can_guard) &guarded else null);
    const response: wire.SourceStatus = .{
        .scope = scope,
        .certificate = if (progress != null and progress.?.phase != .released) progress.?.published_certificate orelse certificate else null,
        .progress = progress,
        .retained_head = if (retained) |value| value.latest else 0,
        .retained_reclaimed = if (retained) |value| value.reclaimed else 0,
        .retained_reclaimable = if (retained) |value| value.reclaimableThrough() else 0,
        .fence = try topology.current(&txn),
        .next_epoch = try topology.nextEpoch(&txn),
        .drained = !if (preserve_dag)
            try @import("../transactions.zig").TxnManager.hasRelationLifetimeDebtInView(alloc, &txn)
        else
            try @import("../transactions.zig").TxnManager.hasTopologySensitiveTransactionsInView(alloc, &txn),
        .row_derived_indexes = transferable and (progress == null or progress.?.guarded_vectors == guarded),
    };
    try cancellation.check();
    return std.json.Stringify.valueAlloc(alloc, response, .{});
}

pub fn rowDerivedIndexesAssumeApply(db: *DB, alloc: Allocator) !bool {
    return rowDerivedTransferIndexesAssumeApply(db, alloc, false);
}

/// Discovery facts are advisory. Repeat their mutable eligibility checks
/// inside the serialized source-admission cut, after taking the index catalog
/// mutex and apply lock, so later graph/resolver/enrichment DDL cannot turn a
/// stale positive observation into an untransferable committed source pin.
pub fn requireAdmissibleSourceAtCommitAssumeApply(db: *DB, alloc: Allocator) !void {
    var txn = try db.core.store.beginProbeTxn();
    defer txn.abort();
    const table = @import("table_catalog.zig");
    const table_bytes = txn.get(table.key) catch |err| switch (err) {
        error.NotFound => return error.IntegrityCatalogChanged,
        else => return err,
    };
    const table_facts = try table.Catalog.decode(table_bytes);
    if (!table_facts.mode_initialized or try @import("relational/integrity/retirement.zig").active(&txn))
        return error.OnlineSourceScopeChanged;
    if (db.core.acquireSchemaView()) |view_value| {
        var view = view_value;
        defer view.release();
        if (view.hasCoordinatedConstraints()) {
            const catalog = txn.get(@import("relational/integrity/catalog.zig").key) catch |err| switch (err) {
                error.NotFound => return error.IntegrityCatalogChanged,
                else => return err,
            };
            var compiled = try @import("relational/integrity/catalog.zig").decode(alloc, catalog);
            defer compiled.deinit();
            if ((try @import("relational/integrity/activation.zig").status(&txn, compiled)).state != .enforced)
                return error.IntegrityCatalogChanged;
        }
    } else if (table_facts.storage_mode == .relational) return error.IntegrityCatalogChanged;
    if (!try rowDerivedTransferIndexesAssumeApply(db, alloc, true))
        return error.OnlineSourceScopeChanged;
}

fn rowDerivedTransferIndexesAssumeApply(db: *DB, alloc: Allocator, coordinated: bool) !bool {
    return transferIndexesAssumeApply(db, alloc, coordinated, false, false, null);
}

const GraphFootprintProof = struct {
    binding: @import("artifact_inventory.zig").Binding,
    epoch: u64,
    dag_enrollment: ?@import("artifact_inventory.zig").DagMergeEnrollment,
};

fn discoverDagEnrollment(alloc: Allocator, txn: anytype, namespace: @import("doc_identity_namespace.zig").Namespace, scope: source.Scope) !?@import("artifact_inventory.zig").DagMergeEnrollment {
    return @import("artifact_inventory.zig").dagMergeEnrollment(alloc, txn, @import("online_source_contract.zig").namespaceBytes(namespace), scope, .materialized) catch |err| switch (err) {
        // The catalog treats a negative eligibility answer as terminal.
        // Keep the intent queued while an activation or local repair progresses.
        error.GraphConstraintBusy,
        error.GraphConstraintNotReady,
        error.ArtifactCatalogDrift,
        => error.StorageReadTemporarilyUnavailable,
        error.GraphConstraintOwnerChanged,
        error.GraphConstraintRevisionChanged,
        error.InvalidArtifactCatalogCommand,
        => null,
        else => return err,
    };
}

fn graphFootprintProof(db: *DB, alloc: Allocator, scope: source.Scope, cancellation: types.CancellationToken) !?GraphFootprintProof {
    const footprint = @import("../artifact_footprint.zig");
    const inventory = @import("artifact_inventory.zig");
    var read = try db.core.store.beginReadTxnWithBlockCacheAdmission(.transient);
    defer read.abort();
    const dag_enrollment = try discoverDagEnrollment(alloc, &read, db.core.identity_namespace, scope);
    if (dag_enrollment == null and try inventory.requiresDagCohort(alloc, &read)) return null;
    const catalogs = try inventory.catalogs(&read);
    if (!try graphCatalogTransferable(alloc, catalogs, dag_enrollment != null)) return null;
    const namespace = @import("online_source_contract.zig").namespaceBytes(db.core.identity_namespace);
    const observed = try inventory.status(alloc, &read, namespace);
    // A first transfer may order the binding together with source admission.
    // The metadata plan and the ordered command carry this exact inventory.
    const binding = (try inventory.desiredCommand(alloc, &read, namespace, catalogs, observed, 14)).binding;
    if (!binding.supportsProducerWitnesses()) return null;
    var plan = try @import("online_graph_artifacts.zig").Plan.init(alloc, catalogs, binding, catalogs, binding);
    defer plan.deinit();
    const keys = @import("../internal_keys.zig");
    var cursor = try read.openPhysicalKeyCursorAdapter();
    defer cursor.close();
    var entry = try cursor.seekAtOrAfter(&.{keys.user_namespace});
    while (entry) |item| : (entry = try cursor.next()) {
        try cancellation.check();
        if (!keys.isInternalUserKey(item.key)) break;
        if (footprint.classify(item.key) != .graph) continue;
        const value = try read.get(item.key);
        plan.validateSource(alloc, item.key, value) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return null,
        };
        const limits = @import("source_artifact_batch.zig");
        if (item.key.len > limits.max_key_bytes or value.len +| item.key.len +| 12 > limits.max_bytes) return null;
    }
    const facts = try footprint.load(&read);
    return .{ .binding = binding, .epoch = facts.epochs[@backingInt(footprint.Family.graph)], .dag_enrollment = dag_enrollment };
}

test "relational index system online merge proves active graph footprint against the ordered catalog" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/active-graph", .{tmp.sub_path});
    defer a.free(path);
    var db = try DB.open(a, path, .{
        .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 },
        .primary_backend = .{ .lsm = .{} },
        .start_index_workers = false,
        .start_optional_runtimes = false,
    });
    defer db.close();
    try db.setSchemaJson(a, "{}");
    try db.updateRange(.{ .start = "a", .end = "m" });
    try db.addIndex(.{ .name = "graph", .kind = .graph, .config_json = "{}" });
    try db.batch(.{
        .writes = &.{.{ .key = "doc", .value = "{}" }},
        .graph_writes = &.{.{ .index_name = "graph", .source = "doc", .target = "neighbor", .edge_type = "links" }},
    });
    const request: wire.Request = .{ .scope = .{
        .fence = .{ .admission_epoch = 0, .attempt = 0, .transition_id = 7, .owner_group_id = 2, .peer_group_id = 3, .role = .merge_source, .namespace = db.core.identity_namespace, .catalog_digest = @splat(0) },
        .receiver_namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 3 },
        .consumer_epoch = 0,
        .copy_attempt = .{},
    }, .operation = .{ .admission = .donor } };
    const Fetch = struct {
        fn eligible(owner: *DB, input: wire.Request) !bool {
            const raw = try executeJson(owner, a, input, .none);
            defer a.free(raw);
            const parsed = try std.json.parseFromSlice(wire.AdmissionFacts, a, raw, .{});
            defer parsed.deinit();
            return parsed.value.eligible;
        }
    };
    try std.testing.expect(try Fetch.eligible(&db, request));
    var command = try db.artifactInventoryCommand(a);
    defer command.catalogs.deinit(a);
    try std.testing.expect(command.binding.supportsProducerWitnesses());
    try @import("artifact_reconcile.zig").validateDesired(a, command);
    try @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .artifact_catalog = command }, .{ .term = 1, .index = 1 });
    try std.testing.expect(try Fetch.eligible(&db, request));

    const keys = @import("../internal_keys.zig");
    const unbound = try keys.graphEdgeArtifactKeyAlloc(a, "doc", "retired", "links", "neighbor");
    defer a.free(unbound);
    try db.core.store.put(unbound, "a graph key outside the ordered catalog");
    try std.testing.expect(!try Fetch.eligible(&db, request));
    try db.core.store.delete(unbound);
    try std.testing.expect(try Fetch.eligible(&db, request));
}

test "relational index system online merge verifies a DAG enrollment on both roots for db ordered timeline merge pages" {
    try testDagMergeEnrollment(false);
    try testDagMergeEnrollment(true);
}

fn testDagMergeEnrollment(third_shard: bool) !void {
    const a = std.testing.allocator;
    const inventory = @import("artifact_inventory.zig");
    const authority = @import("../../graph/dag_authority.zig");
    const publication = @import("artifact_publication.zig");
    const doc_identity = @import("doc_identity.zig");
    const contract = @import("online_source_contract.zig");
    const physical = @import("catalog/index_manager.zig");
    const Namespace = @import("doc_identity_namespace.zig").Namespace;
    const donor_ns: Namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 };
    const receiver_ns: Namespace = .{ .table_id = 1, .shard_id = 3, .range_id = 3 };
    const receiver = contract.namespaceBytes(receiver_ns);
    const third: Namespace = .{ .table_id = receiver_ns.table_id, .shard_id = 4, .range_id = 14 };
    const authority_namespace = if (third_shard) contract.namespaceBytes(third) else receiver;
    const scope: contract.Scope = .{
        .fence = .{ .transition_id = 11, .attempt = 0, .admission_epoch = 0, .owner_group_id = 2, .peer_group_id = 3, .role = .merge_source, .namespace = donor_ns, .catalog_digest = @splat(0) },
        .receiver_namespace = receiver_ns,
        .consumer_epoch = 0,
        .copy_attempt = .{},
    };
    const fence: authority.SourceFence = .{ .activation = @splat(7), .snapshot = @splat(8) };
    const Enroll = struct {
        fn root(db: *DB, namespace: Namespace, generation: u64, remote: ?[24]u8) !void {
            const encoded_ns = contract.namespaceBytes(namespace);
            const config = "{\"edge_types\":[{\"name\":\"parents\",\"topology\":\"dag\",\"field\":\"parents\"}]}";
            const indexes = try physical.catalogWithGraphDeclaration(a, "", .{ .name = "g", .config_json = config, .kind = .graph, .coverage_generation = generation });
            defer a.free(indexes);
            var txn = try db.core.store.beginWriteTxn();
            errdefer txn.abort();
            try doc_identity.writeNamespaceTxn(&txn, namespace);
            try txn.put(inventory.index_key, indexes);
            const value: publication.LocalDagBinding = .{ .table_identity = @splat(1), .edge_types = &.{"parents"}, .fields = &.{.{ .edge_type = "parents", .field_name = "parents" }}, .authority_namespace = remote };
            if (remote != null) {
                try fence.acquire(&txn);
                try value.stageRemoteSource(a, &txn, encoded_ns, "g", generation, fence);
                try fence.release(&txn);
            } else {
                const id = try authority.domain(value.table_identity, generation, "g", "parents");
                try authority.Storage.create(&txn, id, 1);
                try authority.Storage.activateNewIncarnation(&txn, id, 1);
                try value.stage(a, &txn, .{
                    .producer_kind = .graph,
                    .namespace = encoded_ns,
                    .authority_epoch = 1,
                    .catalog_digest = @splat(1),
                    .producer_name = "g",
                    .producer_generation = generation,
                    .sources = &.{},
                    .mutations = &.{},
                    .publication_digest = @splat(0),
                });
            }
            const observed = try inventory.status(a, &txn, encoded_ns);
            const command = try inventory.desiredCommand(a, &txn, encoded_ns, try inventory.catalogs(&txn), observed, 16);
            try inventory.stageOrdered(a, &txn, command, 1);
            try txn.commit();
        }

        fn evidence(db: *DB, namespace: Namespace, attempt: contract.Scope) !?inventory.DagMergeEnrollment {
            var txn = try db.core.store.beginReadTxn();
            defer txn.abort();
            return inventory.dagMergeEnrollment(a, &txn, contract.namespaceBytes(namespace), attempt, .materialized);
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const donor_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/dag-donor", .{tmp.sub_path});
    defer a.free(donor_path);
    const receiver_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/dag-receiver", .{tmp.sub_path});
    defer a.free(receiver_path);
    const other_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/dag-stale", .{tmp.sub_path});
    defer a.free(other_path);
    var donor = try DB.open(a, donor_path, .{ .identity_namespace = donor_ns, .start_index_workers = false, .start_optional_runtimes = false });
    defer donor.close();
    var survivor = try DB.open(a, receiver_path, .{ .identity_namespace = receiver_ns, .start_index_workers = false, .start_optional_runtimes = false });
    defer survivor.close();
    var stale = try DB.open(a, other_path, .{ .identity_namespace = donor_ns, .start_index_workers = false, .start_optional_runtimes = false });
    defer stale.close();
    try donor.setSchemaJson(a, "{}");
    try Enroll.root(&survivor, receiver_ns, 5, if (third_shard) authority_namespace else null);
    try Enroll.root(&donor, donor_ns, 5, authority_namespace);
    try Enroll.root(&stale, donor_ns, 4, receiver);

    const proof = (try Enroll.evidence(&survivor, receiver_ns, scope)).?;
    try std.testing.expect(proof.survives(donor_ns, receiver_ns));
    try std.testing.expectEqual(authority_namespace, proof.authority_namespace);
    {
        const Copy = @import("merge_contract.zig").TimelineCopy;
        var copy: Copy = .{
            .state = .{
                .transition_id = scope.fence.transition_id,
                .donor_group_id = 2,
                .receiver_group_id = 3,
                .phase = .accepting,
                .receiver_base_range = .{ .start = "m", .end = "z" },
                .merged_range = .{ .start = "a", .end = "z" },
                .bootstrap_applied_index = 37,
                .copy_attempt = .{ .donor_term = 4, .sequence = 1 },
            },
            .donor_namespace = donor_ns,
            .donor_copy = @splat(88),
            .version_floor = 1,
        };
        var txn = try survivor.core.store.beginWriteTxn();
        defer txn.abort();
        const remote = try copy.remoteDag(a, &txn, receiver_ns);
        try std.testing.expectEqual(third_shard, remote != null);
        if (remote) |sealed| {
            try std.testing.expectEqual(proof.digest, sealed.enrollment);
            try std.testing.expectError(error.MergeCopyFenced, sealed.requireCurrent(a, &txn, receiver));
            try copy.store(a, &txn);
            try sealed.requireCurrent(a, &txn, receiver);
            try std.testing.expectError(error.IdentityNamespaceMismatch, sealed.requireCurrent(a, &txn, contract.namespaceBytes(donor_ns)));
            var forged = sealed;
            forged.enrollment[0] ^= 1;
            try std.testing.expectError(error.MergeCopyFenced, forged.requireCurrent(a, &txn, receiver));
            copy.state.copy_attempt.sequence += 1;
            try copy.store(a, &txn);
            try std.testing.expectError(error.MergeCopyFenced, sealed.requireCurrent(a, &txn, receiver));
        }
    }
    try std.testing.expectEqualDeep(@as(?inventory.DagMergeEnrollment, proof), try Enroll.evidence(&donor, donor_ns, scope));
    try std.testing.expect(!std.meta.eql(proof, (try Enroll.evidence(&stale, donor_ns, scope)).?));
    var reverse = scope;
    reverse.fence.namespace = receiver_ns;
    reverse.fence.owner_group_id = 3;
    reverse.fence.peer_group_id = 2;
    reverse.receiver_namespace = donor_ns;
    const reversed = (try Enroll.evidence(&survivor, receiver_ns, reverse)).?;
    try std.testing.expectEqual(authority_namespace, reversed.authority_namespace);
    try std.testing.expectEqual(third_shard, reversed.survives(receiver_ns, donor_ns));
    try std.testing.expect(reversed.matchesMerge(receiver_ns, donor_ns));
    try std.testing.expect(!std.meta.eql(proof, reversed));
    try std.testing.expectEqualDeep(@as(?inventory.DagMergeEnrollment, reversed), try Enroll.evidence(&donor, donor_ns, reverse));
    if (!third_shard) {
        const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/dag-moving", .{tmp.sub_path});
        defer a.free(path);
        try checkOrderedDagHandoff(Enroll, &survivor, path, reverse);
    }
    var old_identity = receiver_ns;
    old_identity.range_id += 1;
    try std.testing.expectEqual(third_shard, reversed.matchesMerge(old_identity, donor_ns));

    var next = scope;
    next.fence.transition_id += 1;
    try std.testing.expect(!std.meta.eql(proof, (try Enroll.evidence(&survivor, receiver_ns, next)).?));

    const portable = @import("../portable_backup.zig");
    var sink = std.Io.Writer.Discarding.init(&.{});
    try std.testing.expectError(error.CoordinatedConstraintPortableBackupUnsupported, portable.exportPortableToWriterWithOptions(a, donor.core.store, &sink.writer, .{}));

    var admitted = scope;
    admitted.fence.catalog_digest = @splat(0);
    admitted.fence.admission_epoch = 1;
    admitted.fence.attempt = 1;
    admitted.consumer_epoch = 1;
    admitted.copy_attempt = .{ .donor_term = 1, .sequence = 1 };
    const binding = blk: {
        var txn = try donor.core.store.beginReadTxn();
        defer txn.abort();
        const catalog = try topology.catalogForFence(&txn, admitted.fence);
        std.crypto.hash.Blake3.hash(catalog, &admitted.fence.catalog_digest, .{});
        break :blk (try inventory.status(a, &txn, admitted.namespace())).ordered.?;
    };
    const command: source.Command = .{ .admit = .{ .scope = admitted, .artifact_catalog = binding, .dag_enrollment = proof } };
    {
        var txn = try donor.core.store.beginWriteTxn();
        errdefer txn.abort();
        var forged = command;
        forged.admit.dag_enrollment.?.digest[0] ^= 1;
        try std.testing.expectError(error.OnlineSourceScopeChanged, source.stage(&txn, forged, 8));
        try source.stage(&txn, command, 8);
        try txn.commit();
    }
    {
        var txn = try donor.core.store.beginWriteTxn();
        errdefer txn.abort();
        try source.stage(&txn, command, 8);
        var unbound = command;
        unbound.admit.dag_enrollment = null;
        try std.testing.expectError(error.OnlineSourceScopeChanged, source.stage(&txn, unbound, 8));
        try txn.commit();
    }
    try std.testing.expectEqualDeep(@as(?inventory.DagMergeEnrollment, proof), (try donor.onlineSourceStatus(admitted)).dag_enrollment);

    var certificate: ?@import("../source_snapshot.zig").Certificate = null;
    const progress = try donor.onlineSourceStatus(admitted);
    try portable.exportPortableToWriterWithOptions(a, donor.core.store, &sink.writer, .{
        .source_copy = .{ .scope = admitted, .applied_index = 8, .retained_start = progress.start },
        .source_certificate = .{ .cut = .{ .namespace = donor_ns, .applied_index = 8, .retained_start = progress.start }, .output = &certificate },
    });
    try std.testing.expect(certificate != null);
    const page_source: pages.Source = .{
        .namespace = donor_ns,
        .pin_digest = try certificate.?.digest(),
        .applied_index = 8,
        .retention = .{ .epoch = admitted.consumer_epoch, .after_sequence = progress.start },
        .artifact_catalog = binding,
        .dag_enrollment = proof,
    };
    const receiving: pages.Progress = .{
        .version = 2,
        .transition_id = admitted.fence.transition_id,
        .donor_group_id = admitted.fence.owner_group_id,
        .receiver_group_id = admitted.fence.peer_group_id,
        .receiver_namespace = receiver_ns,
        .attempt = admitted.copy_attempt,
        .source = page_source,
    };
    var finalize: types.MergeReplicationCheckpoint = .{
        .kind = .finalize,
        .transition_id = receiving.transition_id,
        .donor_group_id = receiving.donor_group_id,
        .receiver_group_id = receiving.receiver_group_id,
        .receiver_base_start = "m",
        .receiver_base_end = "",
        .merged_start = "",
        .merged_end = "",
        .copy_attempt = receiving.attempt,
    };
    const encoded = try pages.encode(a, receiving);
    defer a.free(encoded);
    var decoded = try pages.decode(a, encoded);
    defer decoded.deinit();
    try std.testing.expect(page_source.eql(decoded.value.source));
    {
        var txn = try survivor.core.store.beginReadTxn();
        defer txn.abort();
        try pages.requireDagCheckpoint(a, &txn, finalize, decoded.value, receiver_ns, .materialized);
        var forged_source = page_source;
        forged_source.dag_enrollment.?.digest[0] ^= 1;
        try std.testing.expectError(error.OnlineSourceScopeChanged, forged_source.requireDagReceiver(a, &txn, receiving.transition_id, receiver_ns, .materialized));
    }
    {
        var txn = try survivor.core.store.beginWriteTxn();
        defer txn.abort();
        // A follower can have the ordered DAG bindings before its local
        // resolver catalog has been aligned with the committed inventory.
        try txn.put(inventory.resolver_key, "[ ]");
        try pages.requireDagCheckpoint(a, &txn, finalize, decoded.value, receiver_ns, .ordered);
        try std.testing.expectError(error.ArtifactCatalogDrift, pages.requireDagCheckpoint(a, &txn, finalize, decoded.value, receiver_ns, .materialized));
        try std.testing.expectError(error.StorageReadTemporarilyUnavailable, discoverDagEnrollment(a, &txn, receiver_ns, scope));
    }

    const held: authority.SourceFence = .{ .activation = @splat(12), .snapshot = @splat(13) };
    {
        var txn = try survivor.core.store.beginWriteTxn();
        errdefer txn.abort();
        try held.acquire(&txn);
        try txn.commit();
    }
    try std.testing.expectError(error.GraphConstraintBusy, Enroll.evidence(&survivor, receiver_ns, scope));
    var txn = try survivor.core.store.beginReadTxn();
    defer txn.abort();
    try std.testing.expectError(error.StorageReadTemporarilyUnavailable, discoverDagEnrollment(a, &txn, receiver_ns, scope));
    try std.testing.expectError(error.OnlineSourceScopeChanged, pages.requireDagCheckpoint(a, &txn, finalize, decoded.value, receiver_ns, .materialized));
    finalize.copy_attempt.sequence -= 1;
    try pages.requireDagCheckpoint(a, &txn, finalize, decoded.value, receiver_ns, .materialized);
}

// Exercise the reversible parent seal with a real terminal outcome. An
// ordinary document checkpoint must never expose the private ledger.
fn checkOrderedDagHandoff(comptime Enroll: type, from: *DB, path: []const u8, scope: @import("online_source_contract.zig").Scope) !void {
    const a = std.testing.allocator;
    const dag = @import("../../graph/dag_authority.zig");
    const move = @import("timeline_dag_handoff.zig");
    const merge = @import("merge_contract.zig");
    const native = @import("online_source_contract.zig").namespaceBytes;
    const local = scope.receiver_namespace;
    const opts: @import("antfly_source_root").antfly_sources.physical_db.OpenOptions = .{
        .identity_namespace = local,
        .primary_backend = .{ .lsm = .{} },
        .start_index_workers = false,
        .start_optional_runtimes = false,
    };
    const id = try dag.domain(@splat(1), 5, "g", "parents");
    const attempt = dag.Attempt{ .id = @splat(7), .transaction = @splat(5), .candidate = @splat(11) };
    const rejected = blk: {
        var write = try from.core.store.beginWriteTxn();
        errdefer write.abort();
        const token = (try dag.Storage.begin(&write, id, 1, 0, attempt)).reserved;
        const receipt = try dag.Storage.reject(&write, token, .semantic_rejection);
        try write.commit();
        break :blk receipt;
    };
    var read = try from.core.store.beginReadTxn();
    defer read.abort();
    var copy = merge.TimelineCopy{
        .state = .{
            .transition_id = scope.fence.transition_id,
            .donor_group_id = scope.fence.owner_group_id,
            .receiver_group_id = scope.fence.peer_group_id,
            .phase = .accepting,
            .receiver_base_range = .{ .start = "a", .end = "m" },
            .merged_range = .{ .start = "a", .end = "z" },
            .bootstrap_applied_index = 37,
            .copy_attempt = .{ .donor_term = 4, .sequence = 1 },
        },
        .donor_namespace = scope.fence.namespace,
        .donor_copy = @splat(88),
        .version_floor = 1,
    };
    var query = merge.TimelineMergeQuery{ .scope = copy.scope(local), .incarnation = @splat(9) };
    var snapshot = merge.TimelineCohort{};
    defer snapshot.deinit(a);
    try move.describeDonor(a, a, &read, query, &snapshot);
    const expected = snapshot.ledger.?;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const scratch = arena.allocator();
    {
        var target = try DB.open(a, path, opts);
        defer target.close();
        try Enroll.root(&target, local, 5, native(copy.donor_namespace));
    }
    for (0..2) |round| {
        copy.state.copy_attempt.sequence = round + 1;
        for (0..2) |i| {
            var target = try DB.open(a, path, opts);
            defer target.close();
            var txn = try target.core.store.beginWriteTxn();
            errdefer txn.abort();
            var wanted = merge.TimelineCohort{};
            try move.describeReceiver(scratch, &txn, query, copy, &wanted);
            var offered = merge.TimelineCohort{};
            query.ledger = .{ .export_page = wanted.ledger_request.? };
            try move.describeDonor(scratch, a, &read, query, &offered);
            query.ledger = .describe;
            const bytes = offered.ledger_page.?;
            try std.testing.expectError(error.InvalidMergePage, move.stage(a, &txn, copy, local, bytes[0 .. bytes.len - 1], query.incarnation));
            try std.testing.expectError(error.InvalidMergeCheckpoint, move.stage(a, &txn, copy, local, bytes, @as([32]u8, @splat(8))));
            const proof = try move.stage(a, &txn, copy, local, bytes, if (round == 0) query.incarnation else null);
            if (i == 0) {
                try std.testing.expectEqual(expected, proof.?);
                var checked = merge.TimelineCohort{ .moving_authority = true, .graph = @as([32]u8, @splat(2)), .dag = @as([32]u8, @splat(3)), .ledger = proof };
                const signed = try checked.bind(@splat(4));
                try checked.requireCopy(@splat(4), signed);
                try std.testing.expectError(error.InvalidMergeCheckpoint, checked.requireCopy(@splat(5), signed));
                checked.ledger = @as([32]u8, @splat(6));
                try std.testing.expectError(error.InvalidMergeCheckpoint, checked.requireCopy(@splat(4), signed));
                checked.ledger = null;
                try std.testing.expectError(error.InvalidMergeCheckpoint, checked.bind(@splat(4)));
            } else try std.testing.expect(proof == null);
            try std.testing.expectError(error.MergeCopyFenced, move.stage(a, &txn, copy, local, bytes, query.incarnation));
            var stale = copy;
            stale.state.copy_attempt.sequence += 1;
            try std.testing.expectError(error.MergeCopyFenced, move.rollback(a, &txn, stale, local));
            try std.testing.expectError(error.GraphConstraintNotReady, dag.Storage.requireActive(&txn, id));
            if (i == 0) {
                try std.testing.expectError(error.InvalidMergeCheckpoint, move.verified(scratch, &txn, copy, local));
            } else {
                try std.testing.expectEqual(expected, try move.verified(scratch, &txn, copy, local));
            }
            try txn.commit();
        }
        var target = try DB.open(a, path, opts);
        defer target.close();
        var txn = try target.core.store.beginWriteTxn();
        errdefer txn.abort();
        if (round == 0) {
            try std.testing.expect(try move.rollback(a, &txn, copy, local));
        } else {
            copy.state.bootstrap_complete = true;
            try move.install(a, &txn, local, query.scope, copy);
        }
        try txn.commit();
    }
    var reopened = try DB.open(a, path, opts);
    defer reopened.close();
    var current = try reopened.core.store.beginWriteTxn();
    defer current.abort();
    try std.testing.expectEqualDeep(rejected, (try dag.Storage.begin(&current, id, 2, 0, attempt)).terminal);
    const binding = (try @import("artifact_inventory.zig").boundDagDomains(scratch, &current, native(local)))[0];
    try std.testing.expectEqual(native(local), binding.authority_namespace);
    _ = try dag.Storage.requireActive(&read, id);
}

test "relational index system DAG authority handoff resumes on reopened LSM roots" {
    const a = std.testing.allocator;
    const inventory = @import("artifact_inventory.zig");
    const apply = @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered;
    const authority = @import("../../graph/dag_authority.zig");
    const handoff = authority.AuthorityHandoff;
    const transactions = @import("../transactions.zig");
    const source_contract = @import("online_source_contract.zig");
    const namespaceBytes = source_contract.namespaceBytes;
    const Namespace = @import("doc_identity_namespace.zig").Namespace;
    const donor_ns: Namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 };
    const receiver_ns: Namespace = .{ .table_id = 1, .shard_id = 4, .range_id = 5 };
    const source_ns: Namespace = .{ .table_id = 1, .shard_id = 6, .range_id = 7 };
    const id = try authority.domain(@splat(1), 1, "network", "links");
    const versions: authority.Digest = @splat(2);
    const replacements: []const authority.Contributions.Replacement = &.{.{ .owner = @splat(3), .source = "a", .targets = &.{"b"} }};
    const attempt: authority.Attempt = .{
        .id = @splat(4),
        .transaction = @splat(5),
        .candidate = authority.Contributions.candidate(versions, replacements),
    };
    const cut: handoff.Cut = .{
        .domain = id,
        .transition = 12,
        .donor = namespaceBytes(donor_ns),
        .receiver = namespaceBytes(receiver_ns),
        .catalog_incarnation = @splat('6'),
        .owner_epoch = 3,
        .revision = 1,
    };
    const decision_owner: transactions.ExternalDecisionOwner = .{
        .metadata_incarnation = cut.catalog_incarnation,
        .operation_id = @splat(9),
        .admission_digest = @splat(10),
        .expires_at_unix_ns = 100,
    };
    const foreign_archive_key = authority.TransactionParticipant.accepted_prefix.* ++ attempt.transaction ++ @as(authority.Digest, @splat(0x01));
    const Clock = struct {
        fn now(_: *anyopaque) u64 {
            return 0;
        }
    };
    const Enroll = struct {
        fn seed(txn: anytype, namespace: Namespace, donor: [24]u8) !authority.Digest {
            const config = "{\"edge_types\":[{\"name\":\"links\",\"topology\":\"dag\",\"field\":\"neighbors\"}]}";
            const indexes = try @import("catalog/index_manager.zig").catalogWithGraphDeclaration(a, "", .{
                .name = "network",
                .kind = .graph,
                .config_json = config,
                .coverage_generation = 1,
            });
            defer a.free(indexes);
            const encoded = namespaceBytes(namespace);
            try @import("doc_identity.zig").writeNamespaceTxn(txn, namespace);
            try txn.put(inventory.index_key, indexes);
            const fence: authority.SourceFence = .{ .activation = @splat(7), .snapshot = @splat(8) };
            const local_authority = std.meta.eql(encoded, donor);
            const binding: @import("artifact_publication.zig").LocalDagBinding = .{
                .table_identity = @splat(1),
                .edge_types = &.{"links"},
                .fields = &.{.{ .edge_type = "links", .field_name = "neighbors" }},
                .authority_namespace = if (local_authority) null else donor,
            };
            if (local_authority) {
                try binding.stage(a, txn, .{
                    .producer_kind = .graph,
                    .namespace = encoded,
                    .authority_epoch = 1,
                    .catalog_digest = @splat(1),
                    .producer_name = "network",
                    .producer_generation = 1,
                    .sources = &.{},
                    .mutations = &.{},
                    .publication_digest = @splat(0),
                });
            } else {
                try fence.acquire(txn);
                try binding.stageRemoteSource(a, txn, encoded, "network", 1, fence);
                try fence.release(txn);
            }
            const observed = try inventory.status(a, txn, encoded);
            const command = try inventory.desiredCommand(a, txn, encoded, try inventory.catalogs(txn), observed, 16);
            try inventory.stageOrdered(a, txn, command, 1);
            return command.binding.semantic_digest;
        }

        fn check(txn: anytype, namespace: Namespace, domain: authority.Digest, owner: [24]u8) !void {
            var arena = std.heap.ArenaAllocator.init(a);
            defer arena.deinit();
            const scratch = arena.allocator();
            const encoded = namespaceBytes(namespace);
            const domains = try inventory.boundDagDomains(scratch, txn, encoded);
            try std.testing.expectEqualDeep(@as([]const inventory.BoundDagDomain, &.{.{ .id = domain, .authority_namespace = owner }}), domains);
            const effects = @import("dag_graph_effects.zig");
            var fields: effects.FieldPreimages = .empty;
            try fields.put(scratch, try @import("../internal_keys.zig").documentKeyAlloc(scratch, "sample"), null);
            var budget: authority.validation_kernel.Budget = .{ .clock = .{ .context = txn, .now = Clock.now } };
            const changes = try effects.withFieldChanges(scratch, txn, encoded, &fields, &.{}, .legacy_projection, &budget);
            try std.testing.expectEqual(1, changes.len);
            try std.testing.expectEqual(domain, changes[0].domain);
            try std.testing.expectEqual(owner, changes[0].authority_namespace.?);
        }
    };

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const source_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/dag-frozen-source", .{tmp.sub_path});
    defer a.free(source_path);
    const receiver_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/dag-incoming", .{tmp.sub_path});
    defer a.free(receiver_path);
    const Unrelated = struct {
        const count = 130;
        fn key(ordinal: usize) [authority.TransactionParticipant.accepted_prefix.len + 48]u8 {
            var transaction: [16]u8 = @splat(2);
            transaction[15] = @intCast(ordinal);
            return authority.TransactionParticipant.accepted_prefix.* ++ transaction ++ @as(authority.Digest, @splat(2));
        }
    };
    var skipped_key: [authority.TransactionParticipant.accepted_prefix.len + 48]u8 = undefined;
    var skipped_digest: authority.Digest = undefined;
    var donor_scope: source_contract.Scope = undefined;
    var donor_seal_receipt: authority.Digest = undefined;
    {
        var donor = try DB.open(a, source_path, .{ .identity_namespace = donor_ns, .start_index_workers = false, .start_optional_runtimes = false });
        defer donor.close();
        try donor.setSchemaJson(a, "{}");
        const owner = try donor.relationalTopologyIdentity();
        const scope: source_contract.Scope = .{
            .fence = .{ .admission_epoch = owner.next_epoch, .transition_id = cut.transition, .attempt = 1, .peer_group_id = receiver_ns.shard_id, .owner_group_id = donor_ns.shard_id, .role = .merge_source, .namespace = donor_ns, .catalog_digest = owner.catalog_digest },
            .receiver_namespace = receiver_ns,
            .consumer_epoch = 1,
            .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
        };
        donor_scope = scope;
        var manager = try transactions.TxnManager.init(a, donor.core.store);
        defer manager.deinit();
        const extra: transactions.MutationExtraBatch = .{ .external_decision_owner = decision_owner };
        try manager.initTransactionWithParticipantsCreatedAtRoleAndRetentionExtraBatch(attempt.transaction, 10, 1, &.{"self"}, true, true, extra);
        try manager.writeIntentsExtraBatch(attempt.transaction, &.{}, &.{}, extra);
        try manager.activateExternalDecision(attempt.transaction, decision_owner, extra);
        _ = try manager.resolveIntentsWithExtraBatch(attempt.transaction, .committed, 20, .{ .external_decision_owner = decision_owner });
        try manager.markParticipantsResolvedExtraBatch(attempt.transaction, &.{"self"}, extra);
        var write = try donor.core.store.beginWriteTxn();
        errdefer write.abort();
        try authority.Storage.create(&write, id, cut.owner_epoch);
        try authority.Storage.activateNewIncarnation(&write, id, cut.owner_epoch);
        const token = (try authority.Storage.begin(&write, id, cut.owner_epoch, 0, attempt)).reserved;
        var budget: authority.validation_kernel.Budget = .{ .clock = .{ .context = &write, .now = Clock.now } };
        var witness: authority.validation_kernel.Witness = .{};
        try authority.TransactionParticipant.prepare(a, &write, token, versions, replacements, &budget, &witness);
        _ = try authority.TransactionParticipant.resolveRetainingVote(a, &write, id, cut.owner_epoch, attempt, .accepted);
        try write.put(&foreign_archive_key, "other domain");
        for (0..Unrelated.count) |ordinal| try write.put(&Unrelated.key(ordinal), "other domain");
        _ = try Enroll.seed(&write, donor_ns, cut.donor);
        try write.commit();
    }
    {
        var donor = try DB.open(a, source_path, .{ .identity_namespace = donor_ns, .start_index_workers = false, .start_optional_runtimes = false });
        defer donor.close();
        const projection = donor.core.index_manager.graphIndex("network") orelse return error.TestUnexpectedResult;
        try projection.index.addEdge("a", "b", "links", 1, 1, 1, "{}");
        const scope = donor_scope;
        var write = try donor.core.store.beginWriteTxn();
        errdefer write.abort();
        const donor_catalog = (try inventory.status(a, &write, cut.donor)).ordered.?;
        try source.stage(&write, .{ .admit = .{ .scope = scope, .artifact_catalog = donor_catalog } }, 1);
        try source.stagePinned(&write, scope, @splat(12));
        try source.stageCertificate(&write, scope, .{
            .cut = .{ .namespace = donor_ns, .applied_index = 1, .retained_start = 0 },
            .objects = 1,
            .content_bytes = 64,
            .schema_manifest_digest = @splat(13),
            .ordered_content_digest = @splat(14),
            .provenance_required = true,
        });
        try topology.stageBegin(&write, scope.fence);
        const final_cut_digest = source_contract.finalCutDigest(scope, 0, 2);
        const seal: source_contract.SealDagHandoff = .{ .scope = scope, .final_cut_digest = final_cut_digest, .cuts = &.{cut} };
        try std.testing.expectError(error.SourceSnapshotCutMismatch, source.stage(&write, .{ .seal_dag_handoff = seal }, 3));
        try source.stage(&write, .{ .final_fence = .{ .scope = scope, .expected_sequence = 0 } }, 2);
        try write.commit();

        var stale = cut;
        stale.revision += 1;
        var changed = seal;
        changed.cuts = &.{stale};
        try std.testing.expectError(error.GraphConstraintRevisionChanged, apply(&donor, .{ .online_source = .{ .seal_dag_handoff = changed } }, .{ .term = 1, .index = 3 }));
        changed = seal;
        changed.final_cut_digest[0] ^= 1;
        try std.testing.expectError(error.SourceSnapshotCutMismatch, apply(&donor, .{ .online_source = .{ .seal_dag_handoff = changed } }, .{ .term = 1, .index = 3 }));
        const request: types.BatchRequest = .{ .online_source = .{ .seal_dag_handoff = seal } };
        try apply(&donor, request, .{ .term = 1, .index = 3 });
        try apply(&donor, request, .{ .term = 1, .index = 4 });
        donor_seal_receipt = try seal.receipt();
        try std.testing.expectEqual(donor_seal_receipt, (try donor.onlineSourceStatus(scope)).dag_handoff_seal.?);
        changed = seal;
        changed.cuts = &.{stale};
        try std.testing.expectError(error.GraphConstraintAttemptConflict, apply(&donor, .{ .online_source = .{ .seal_dag_handoff = changed } }, .{ .term = 1, .index = 5 }));

        const plan_json = try executeJson(&donor, a, .{ .scope = scope, .operation = .{ .dag_handoff_plan = .{
            .catalog_incarnation = cut.catalog_incarnation,
            .final_cut_digest = final_cut_digest,
        } } }, .none);
        defer a.free(plan_json);
        const plan = try std.json.parseFromSlice(source.DagHandoffPlan, a, plan_json, .{});
        defer plan.deinit();
        try std.testing.expect(plan.value.sealed);
        try std.testing.expectEqualDeep(seal, plan.value.seal);
        try std.testing.expectEqual(@as(u64, 0), plan.value.domains[0].step);
        const scan_json = try executeJson(&donor, a, .{ .scope = scope, .operation = .{ .dag_handoff_scan = .{ .seal = seal, .domain_index = 0 } } }, .none);
        defer a.free(scan_json);
        const scan = try std.json.parseFromSlice(source_contract.DagHandoffManifestScan, a, scan_json, .{});
        defer scan.deinit();
        try std.testing.expectEqual(@as(u64, 0), scan.value.progress.hashed.rows);
        const skip = scan.value.progress.next.?;
        @memcpy(&skipped_key, skip.after);
        skipped_digest = skip.digest;
        try apply(&donor, .{ .online_source = .{ .scan_dag_handoff_manifest = scan.value } }, .{ .term = 1, .index = 5 });
        try apply(&donor, .{ .online_source = .{ .scan_dag_handoff_manifest = scan.value } }, .{ .term = 1, .index = 6 });
    }

    var donor = try DB.open(a, source_path, .{ .identity_namespace = donor_ns, .start_index_workers = false, .start_optional_runtimes = false });
    defer donor.close();
    try std.testing.expectEqual(donor_seal_receipt, (try donor.onlineSourceStatus(donor_scope)).dag_handoff_seal.?);
    const edges = try donor.getEdges(a, "network", "a", "links", .out);
    defer @import("../../graph/graph.zig").GraphIndex.freeEdges(a, edges);
    try std.testing.expectEqual(@as(usize, 1), edges.len);
    try std.testing.expectEqualStrings("b", edges[0].target);
    {
        var scan = try donor.core.store.beginReadTxn();
        defer scan.abort();
        try std.testing.expectError(error.GraphConstraintNotReady, authority.Storage.requireActive(&scan, id));
        try std.testing.expectError(error.GraphConstraintOwnerChanged, handoff.requireSealedProjection(&scan, id, cut.donor, cut.transition + 1, receiver_ns.shard_id));
    }
    const completed_manifest = blk: {
        const scope = donor_scope;
        const progress = try donor.onlineSourceStatus(scope);
        const seal: source_contract.SealDagHandoff = .{ .scope = scope, .final_cut_digest = progress.cut_digest, .cuts = &.{cut} };
        const request: wire.Request = .{ .scope = scope, .operation = .{ .dag_handoff_plan = .{
            .catalog_incarnation = cut.catalog_incarnation,
            .final_cut_digest = progress.cut_digest,
        } } };
        const scan_json = try executeJson(&donor, a, .{ .scope = scope, .operation = .{ .dag_handoff_scan = .{ .seal = seal, .domain_index = 0 } } }, .none);
        defer a.free(scan_json);
        const scan = try std.json.parseFromSlice(source_contract.DagHandoffManifestScan, a, scan_json, .{});
        defer scan.deinit();
        try std.testing.expectEqual(@as(u64, 2), scan.value.progress.step);
        try std.testing.expectEqual(@as(u64, 5), scan.value.progress.hashed.rows);
        try std.testing.expect(scan.value.progress.next == null);
        try apply(&donor, .{ .online_source = .{ .scan_dag_handoff_manifest = scan.value } }, .{ .term = 1, .index = 7 });
        const plan_json = try executeJson(&donor, a, request, .none);
        defer a.free(plan_json);
        const plan = try std.json.parseFromSlice(source.DagHandoffPlan, a, plan_json, .{});
        defer plan.deinit();
        var cleanup = try donor.core.store.beginWriteTxn();
        errdefer cleanup.abort();
        for (0..Unrelated.count) |ordinal| try cleanup.delete(&Unrelated.key(ordinal));
        try cleanup.commit();
        break :blk plan.value.domains[0].manifest.?;
    };
    var before_cleanup = blk: {
        var scan = try donor.core.store.beginReadTxn();
        defer scan.abort();
        const page = try handoff.readPage(a, &scan, cut, null, .{ .scanned = 1, .bytes = 4096 });
        break :blk page;
    };
    defer before_cleanup.deinit();
    try std.testing.expectEqual(@as(usize, 0), before_cleanup.rows.len);
    try std.testing.expectEqualSlices(u8, &foreign_archive_key, before_cleanup.next.?.after);
    {
        var manager = try transactions.TxnManager.init(a, donor.core.store);
        defer manager.deinit();
        try std.testing.expect(try manager.cleanupTransactionMetadataIfEligible(attempt.transaction, 101, 101));
    }
    var read = try donor.core.store.beginReadTxn();
    defer read.abort();
    try std.testing.expectError(error.NotFound, read.get(&foreign_archive_key));
    var vote_scratch = std.heap.ArenaAllocator.init(a);
    defer vote_scratch.deinit();
    try std.testing.expect((try authority.TransactionParticipant.readAcceptedVote(vote_scratch.allocator(), &read, attempt.transaction, id)) != null);
    const donor_receipt = try authority.Storage.requireAccepted(&read, id, 0, attempt);
    var complete = try handoff.readPage(a, &read, cut, null, .{ .scanned = 16, .bytes = 4096 });
    defer complete.deinit();
    try std.testing.expect(complete.next == null);
    try std.testing.expectEqual(5, complete.rows.len);
    var resumed = try handoff.readPage(a, &read, cut, before_cleanup.next.?, .{ .scanned = 16, .bytes = 4096 });
    defer resumed.deinit();
    try std.testing.expect(resumed.next == null);
    var export_request: wire.Request = .{
        .scope = donor_scope,
        .operation = .{ .dag_handoff_export = .{
            .seal = .{ .scope = donor_scope, .final_cut_digest = (try donor.onlineSourceStatus(donor_scope)).cut_digest, .cuts = &.{cut} },
            .domain_index = 0,
            .offset = .{ .page = null },
            .max_bytes_per_reply = 4096,
        } },
    };
    {
        const reply = try executeJson(&donor, a, export_request, .none);
        defer a.free(reply);
        const page = try std.json.parseFromSlice(wire.DagHandoffExport.Page, a, reply, .{});
        defer page.deinit();
        try std.testing.expectEqualDeep(complete.activation_certificate, page.value.activation_certificate);
        try std.testing.expectEqualDeep(complete.rows, page.value.rows);
        try std.testing.expect(page.value.next == null and page.value.oversized == null);
    }
    export_request.operation.dag_handoff_export.max_bytes_per_reply = 16;
    {
        const reply = try executeJson(&donor, a, export_request, .none);
        defer a.free(reply);
        const page = try std.json.parseFromSlice(wire.DagHandoffExport.Page, a, reply, .{});
        defer page.deinit();
        const oversized = page.value.oversized orelse return error.TestUnexpectedResult;
        try std.testing.expectEqualDeep(oversized.cursor, page.value.next.?);
        try std.testing.expectEqual(complete.rows[0].value.len, oversized.value_bytes);
        try std.testing.expectEqualSlices(u8, complete.rows[0].key, oversized.cursor.after);
        export_request.operation.dag_handoff_export.offset = .{ .row = .{ .cursor = oversized.cursor, .offset = 16 } };
        const response = try executeJson(&donor, a, export_request, .none);
        defer a.free(response);
        const chunk = try std.json.parseFromSlice([]const u8, a, response, .{});
        defer chunk.deinit();
        try std.testing.expectEqualSlices(u8, complete.rows[0].value[16..32], chunk.value);
        export_request.operation.dag_handoff_export.offset.row.cursor.digest[0] ^= 1;
        try std.testing.expectError(error.GraphConstraintAttemptConflict, executeJson(&donor, a, export_request, .none));
    }
    export_request.operation.dag_handoff_export.offset = .{ .page = null };
    export_request.operation.dag_handoff_export.seal.final_cut_digest[0] ^= 1;
    try std.testing.expectError(error.GraphConstraintAttemptConflict, executeJson(&donor, a, export_request, .none));

    const initial = try handoff.Progress.start(cut, complete.activation_certificate);
    const resumed_progress = try (try initial.advance(before_cleanup.rows)).advance(resumed.rows);
    try std.testing.expectEqualDeep(try initial.advance(complete.rows), resumed_progress);
    const manifest: handoff.Manifest = .{
        .cut = cut,
        .activation_certificate = complete.activation_certificate,
        .final = try initial.advance(complete.rows),
    };
    try std.testing.expectEqualDeep(manifest, completed_manifest);
    var first = try handoff.readPage(a, &read, cut, null, .{ .scanned = 2, .bytes = 4096 });
    defer first.deinit();
    var second = try handoff.readPage(a, &read, cut, first.next.?, .{ .scanned = 16, .bytes = 4096 });
    defer second.deinit();
    try std.testing.expect(second.next == null);

    var publication: handoff.Publication = .{ .catalog_semantics = undefined, .manifests = &.{manifest} };
    const donor_progress = try donor.onlineSourceStatus(donor_scope);
    const final_cut_digest = donor_progress.cut_digest;
    var import_request: types.BatchRequest = undefined;
    var receiver_enrollment: inventory.DagMergeEnrollment = undefined;
    const first_result = try initial.advance(first.rows);
    {
        var receiver = try DB.open(a, receiver_path, .{ .identity_namespace = receiver_ns, .start_index_workers = false, .start_optional_runtimes = false });
        defer receiver.close();
        {
            var write = try receiver.core.store.beginWriteTxn();
            errdefer write.abort();
            publication.catalog_semantics = try Enroll.seed(&write, receiver_ns, cut.donor);
            receiver_enrollment = (try inventory.dagMergeEnrollment(a, &write, cut.receiver, donor_scope, .materialized)).?;
            try std.testing.expectError(error.OnlineSourceScopeChanged, inventory.requireDagReceiverPublication(&write, cut.transition, receiver_enrollment));
            try write.commit();
        }
        import_request = .{ .dag_source_fence = .{
            .namespace = cut.receiver,
            .action = .handoff_import,
            .fence = try publication.fence(),
            .handoff_import = .{ .publication = publication, .final_cut_digest = final_cut_digest, .step = .begin },
        } };
        try std.testing.expectError(error.GraphConstraintNotReady, apply(&receiver, import_request, .{ .term = 1, .index = 1 }));
        {
            var write = try receiver.core.store.beginWriteTxn();
            errdefer write.abort();
            const merge = @import("merge_state.zig");
            var state: std.ArrayList(u8) = .empty;
            defer state.deinit(a);
            try merge.encode(&state, a, .{
                .phase = .finalized,
                .transition_id = cut.transition,
                .donor_group_id = donor_ns.shard_id,
                .receiver_group_id = receiver_ns.shard_id,
                .receiver_base_range = .{ .start = "m", .end = "z" },
                .merged_range = .{ .start = "a", .end = "z" },
                .bootstrap_complete = true,
                .bootstrap_applied_index = donor_progress.applied_index,
                .copy_attempt = donor_scope.copy_attempt,
            });
            try write.put(merge.key, state.items);
            const progress = try pages.encode(a, .{
                .version = 2,
                .transition_id = cut.transition,
                .donor_group_id = donor_ns.shard_id,
                .receiver_group_id = receiver_ns.shard_id,
                .receiver_namespace = receiver_ns,
                .attempt = donor_scope.copy_attempt,
                .source = .{
                    .namespace = donor_ns,
                    .pin_digest = donor_progress.snapshot_certificate,
                    .applied_index = donor_progress.admitted_applied_index,
                    .retention = .{ .epoch = donor_scope.consumer_epoch, .after_sequence = donor_progress.start },
                    .artifact_catalog = donor_progress.artifact_catalog,
                },
                .phase = .complete,
                .tail_sequence = donor_progress.through_sequence,
                .final_applied_index = donor_progress.applied_index,
                .final_cut_digest = final_cut_digest,
            });
            defer a.free(progress);
            try write.put(pages.key, progress);
            try write.commit();
        }
        var wrong_cut = import_request;
        wrong_cut.dag_source_fence.?.handoff_import.?.final_cut_digest[0] ^= 1;
        try std.testing.expectError(error.GraphConstraintRevisionChanged, apply(&receiver, wrong_cut, .{ .term = 1, .index = 1 }));
        try apply(&receiver, import_request, .{ .term = 1, .index = 1 });
        var skip = import_request;
        skip.dag_source_fence.?.handoff_import.?.step = .{ .skip = .{
            .domain_index = 0,
            .expected = initial,
            .cursor = .{ .after = &skipped_key, .digest = skipped_digest },
        } };
        try apply(&receiver, skip, .{ .term = 1, .index = 2 });
        try apply(&receiver, skip, .{ .term = 1, .index = 3 });
        {
            var checkpoint = try receiver.core.store.beginReadTxn();
            defer checkpoint.abort();
            const cursor = (try handoff.Receiver.exportCursor(a, &checkpoint, manifest)).?;
            defer a.free(cursor.after);
            try std.testing.expectEqualSlices(u8, &skipped_key, cursor.after);
            try std.testing.expectEqualDeep(initial, (try handoff.Receiver.status(&checkpoint, manifest)).progress);
        }
        const first_row = first.rows[0];
        var fragment = import_request;
        fragment.dag_source_fence.?.handoff_import.?.step = .{ .fragment = .{
            .domain_index = 0,
            .expected = initial,
            .chunk = .{ .key = first_row.key, .total = @intCast(first_row.value.len), .offset = 0, .bytes = first_row.value },
        } };
        try apply(&receiver, fragment, .{ .term = 1, .index = 4 });
        try apply(&receiver, fragment, .{ .term = 1, .index = 5 });
        var page = import_request;
        page.dag_source_fence.?.handoff_import.?.step = .{ .page = .{ .domain_index = 0, .expected = try initial.advance(first.rows[0..1]), .rows = first.rows[1..] } };
        try apply(&receiver, page, .{ .term = 1, .index = 6 });
    }

    const receiver_release: types.BatchRequest = .{ .dag_source_fence = .{
        .namespace = cut.receiver,
        .action = .release,
        .fence = try publication.fence(),
        .authority_handoff = publication,
    } };
    {
        var receiver = try DB.open(a, receiver_path, .{ .identity_namespace = receiver_ns, .start_index_workers = false, .start_optional_runtimes = false });
        defer receiver.close();
        const status_query: wire.Request = .{
            .scope = donor_scope,
            .operation = .{ .dag_handoff_import_status = .{ .publication = publication, .final_cut_digest = final_cut_digest } },
        };
        const raw_status = try executeJson(&receiver, a, status_query, .none);
        defer a.free(raw_status);
        const parsed_status = try std.json.parseFromSlice([]const ?handoff.Receiver.Status, a, raw_status, .{});
        defer parsed_status.deinit();
        try std.testing.expectEqual(@as(usize, 1), parsed_status.value.len);
        try std.testing.expectEqualDeep(first_result, parsed_status.value[0].?.progress);
        try std.testing.expect(!parsed_status.value[0].?.activated);
        try std.testing.expectError(error.GraphConstraintNotReady, apply(&receiver, receiver_release, .{ .term = 1, .index = 7 }));
        var page = import_request;
        page.dag_source_fence.?.handoff_import.?.step = .{ .page = .{ .domain_index = 0, .expected = first_result, .rows = second.rows } };
        try apply(&receiver, page, .{ .term = 1, .index = 7 });
        try apply(&receiver, page, .{ .term = 1, .index = 8 });
        {
            var pending = try receiver.core.store.beginReadTxn();
            defer pending.abort();
            try std.testing.expectEqualDeep(manifest.final, (try handoff.Receiver.status(&pending, manifest)).progress);
            try std.testing.expectError(error.GraphConstraintNotReady, authority.Storage.requireAccepted(&pending, id, 0, attempt));
            try Enroll.check(&pending, receiver_ns, id, cut.donor);
        }
        try apply(&receiver, receiver_release, .{ .term = 1, .index = 9 });
        try apply(&receiver, receiver_release, .{ .term = 1, .index = 10 });

        var changed = publication;
        changed.catalog_semantics[0] ^= 1;
        var conflicting = receiver_release;
        conflicting.dag_source_fence.?.authority_handoff = changed;
        conflicting.dag_source_fence.?.fence = try changed.fence();
        try std.testing.expectError(error.GraphConstraintAttemptConflict, apply(&receiver, conflicting, .{ .term = 1, .index = 11 }));
    }

    var receiver = try DB.open(a, receiver_path, .{ .identity_namespace = receiver_ns, .start_index_workers = false, .start_optional_runtimes = false });
    defer receiver.close();
    var receiver_read = try receiver.core.store.beginReadTxn();
    defer receiver_read.abort();
    try std.testing.expectEqualDeep(donor_receipt, try authority.Storage.requireAccepted(&receiver_read, id, 0, attempt));
    const state = try authority.Storage.requireActive(&receiver_read, id);
    try std.testing.expectEqual(try cut.successorEpoch(), state.owner_epoch);
    try std.testing.expectEqual(cut.revision, state.revision);
    try Enroll.check(&receiver_read, receiver_ns, id, cut.receiver);
    try inventory.requireDagReceiverPublication(&receiver_read, cut.transition, receiver_enrollment);
    var foreign_enrollment = receiver_enrollment;
    foreign_enrollment.digest[0] ^= 1;
    try std.testing.expectError(error.OnlineSourceScopeChanged, inventory.requireDagReceiverPublication(&receiver_read, cut.transition, foreign_enrollment));
    try std.testing.expect((try authority.SourceFence.read(&receiver_read)) == null);

    const other_path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}/dag-other-producer", .{tmp.sub_path});
    defer a.free(other_path);
    const producer_options: @import("antfly_source_root").antfly_sources.physical_db.OpenOptions = .{ .identity_namespace = source_ns, .start_index_workers = false, .start_optional_runtimes = false };
    var other = try DB.open(a, other_path, producer_options);
    var other_open = true;
    defer if (other_open) other.close();
    {
        var write = try other.core.store.beginWriteTxn();
        errdefer write.abort();
        try std.testing.expectEqual(publication.catalog_semantics, try Enroll.seed(&write, source_ns, cut.donor));
        try write.commit();
    }
    var source_release = receiver_release;
    source_release.dag_source_fence.?.namespace = namespaceBytes(source_ns);
    const query: wire.Request = .{ .scope = donor_scope, .operation = .{ .dag_handoff_publication_status = .{
        .group_id = source_ns.shard_id,
        .namespace = source_ns,
        .publication = publication,
        .final_cut_digest = final_cut_digest,
    } } };
    const before = try executeJson(&other, a, query, .none);
    defer a.free(before);
    const unbound = try std.json.parseFromSlice(handoff.ProducerStatus, a, before, .{});
    defer unbound.deinit();
    try std.testing.expectEqual(.unbound, std.meta.activeTag(unbound.value));
    try std.testing.expectError(error.GraphConstraintNotReady, apply(&other, source_release, .{ .term = 1, .index = 1 }));
    var acquire = source_release;
    acquire.dag_source_fence.?.action = .acquire;
    try apply(&other, acquire, .{ .term = 1, .index = 1 });
    other.close();
    other_open = false;
    other = try DB.open(a, other_path, producer_options);
    other_open = true;
    const fenced = try executeJson(&other, a, query, .none);
    defer a.free(fenced);
    const fenced_status = try std.json.parseFromSlice(handoff.ProducerStatus, a, fenced, .{});
    defer fenced_status.deinit();
    try std.testing.expectEqual(.fenced, std.meta.activeTag(fenced_status.value));
    try apply(&other, source_release, .{ .term = 1, .index = 2 });
    try apply(&other, acquire, .{ .term = 1, .index = 3 });
    const raw = try executeJson(&other, a, query, .none);
    defer a.free(raw);
    const parsed = try std.json.parseFromSlice(handoff.ProducerStatus, a, raw, .{});
    defer parsed.deinit();
    try std.testing.expectEqualDeep(handoff.PublicationReceipt{ .namespace = namespaceBytes(source_ns), .fence = try publication.fence() }, parsed.value.published);
    var wrong = query;
    wrong.operation.dag_handoff_publication_status.publication.catalog_semantics[0] ^= 1;
    try std.testing.expectError(error.GraphConstraintAttemptConflict, executeJson(&other, a, wrong, .none));
    var receiver_query = query;
    receiver_query.operation.dag_handoff_publication_status.group_id = receiver_ns.shard_id;
    receiver_query.operation.dag_handoff_publication_status.namespace = receiver_ns;
    const receiver_raw = try executeJson(&receiver, a, receiver_query, .none);
    defer a.free(receiver_raw);
    const receiver_proof = try std.json.parseFromSlice(handoff.ProducerStatus, a, receiver_raw, .{});
    defer receiver_proof.deinit();
    try std.testing.expectEqual(namespaceBytes(receiver_ns), receiver_proof.value.published.namespace);
    var other_read = try other.core.store.beginReadTxn();
    defer other_read.abort();
    try Enroll.check(&other_read, source_ns, id, cut.receiver);
    try std.testing.expectError(error.NotFound, authority.Storage.load(&other_read, id));
    try std.testing.expect((try authority.SourceFence.read(&other_read)) == null);
}

fn graphCatalogTransferable(alloc: Allocator, catalogs: @import("artifact_inventory.zig").Catalogs, preserve_dag: bool) !bool {
    if (catalogs.indexes.len == 0) return false;
    const indexes = @import("catalog/index_manager.zig");
    var found = false;
    var view = try @import("artifact_catalog_view.zig").Iterator.init(catalogs.indexes);
    while (try view.next()) |entry| {
        if (entry.kind != 3) continue;
        var config = try indexes.parseGraphConfig(alloc, entry.config);
        defer config.deinit(alloc);
        for (config.edge_type_configs) |edge| {
            if (edge.topology == .dag and !preserve_dag) return false;
        }
        found = true;
    }
    return found;
}

fn transferIndexesAssumeApply(db: *DB, alloc: Allocator, coordinated: bool, transferable_graph: bool, preserve_dag: bool, guarded: ?*bool) !bool {
    // Protocol support alone does not prove that this owner's backend can
    // produce and retain the immutable native source pin.
    if (db.backend_runtime.filesystemIo() == null or db.physical_root_mode != .filesystem_managed or db.local_execution.source_vectors.load(.acquire) != null) return false;
    switch (db.core.primary_store_owner) {
        .lsm => |owner| {
            const backend = owner.handle.backend;
            const storage = backend.storage orelse return false;
            if (backend.root_dir == null or backend.options.backend.read_only or
                !storage.supportsHostPathGenerationPublication()) return false;
        },
        .none, .mem => return false,
    }
    // Catalog removal and this cleanup record commit atomically. A graph-free
    // catalog is not a row-derived proof while old graph ownership/manifests
    // remain. One metadata-prefix seek detects debt (including malformed
    // records) without scanning primary documents under the apply fence.
    {
        const prefix = try @import("../internal_keys.zig").indexArtifactCleanupRootPrefixAlloc(alloc);
        defer alloc.free(prefix);
        var cleanup_read = try db.core.store.beginReadTxnWithBlockCacheAdmission(.transient);
        defer cleanup_read.abort();
        var cursor = try cleanup_read.openCursor();
        defer cursor.close();
        if (try cursor.seekAtOrAfter(prefix)) |entry| if (std.mem.startsWith(u8, entry.key, prefix)) return error.StorageReadTemporarilyUnavailable;
    }
    {
        const footprint = @import("../artifact_footprint.zig");
        var read = try db.core.store.beginReadTxnWithBlockCacheAdmission(.transient);
        defer read.abort();
        // A fenced or certified DAG can precede any materialized graph row.
        // Only exact ordered donor enrollment preserves that cohort.
        if (!preserve_dag and try @import("artifact_inventory.zig").requiresDagCohort(alloc, &read)) return false;
        const facts = try footprint.load(&read);
        // Only omit the graph absence requirement after validating its
        // physical records against the bound transfer catalog.
        const allowed = (if (coordinated) footprint.bit(.vector) else @as(u8, 0)) |
            (if (transferable_graph) footprint.bit(.graph) else @as(u8, 0));
        const required = footprint.all & ~allowed;
        if (facts.certified & facts.present & required != 0) return false;
        if (facts.certified & required != required) return error.StorageReadTemporarilyUnavailable;
    }
    if (db.core.acquireSchemaView()) |view_value| {
        var view = view_value;
        defer view.release();
        // Distributed claims/references need their own ordered handoff tail;
        // raw primary afterimages alone cannot certify coordinated integrity.
        if (view.hasCoordinatedConstraints() and !coordinated) return false;
    }
    // Chunk/asset/text enrichment can commit materialized artifacts without a
    // Raft row effect, even when every public index is full-text. The canonical
    // enrichment catalog includes inline chunker definitions as well as
    // explicit enrichment resources; REF3 does not retain those side effects.
    const enrichments = try db.core.listEnrichments(alloc);
    defer types.freeEnrichmentConfigs(alloc, enrichments);
    if (enrichments.len != 0 and guarded == null) return false;
    // Resolver decisions and promotions can materialize graph artifacts
    // independently of primary-row Raft effects. An index list alone does not
    // prove their absence: resolver configuration is a separate catalog.
    const resolvers = try db.core.listResolvers(alloc);
    defer {
        for (resolvers) |*resolver| resolver.deinit(alloc);
        if (resolvers.len != 0) alloc.free(resolvers);
    }
    if (resolvers.len != 0) return false;
    const indexes = try db.core.listIndexes(alloc);
    defer types.freeIndexConfigs(alloc, indexes);
    // Preserve the native, direct and graph paths. A guarded pair must
    // additionally pass ordered source sealing before publishing a pin.
    if (enrichments.len != 0) {
        const out = guarded orelse return false;
        if (!coordinated or !@import("online_vector_artifacts.zig").isEnabled()) return false;
        var read = try db.core.store.beginReadTxnWithBlockCacheAdmission(.transient);
        defer read.abort();
        const catalogs = try @import("artifact_inventory.zig").catalogs(&read);
        if (!try @import("guarded_vector_merge.zig").supports(alloc, indexes, catalogs.enrichments)) return false;
        out.* = true;
        return true;
    }
    for (indexes) |index| if (index.kind != .full_text) {
        if (index.kind == .graph and transferable_graph) continue;
        // Native rewrite authorities do not order vector publication through
        // a Raft marker. Only the distributed merge family can retain REF4.
        if (!coordinated or !@import("online_vector_artifacts.zig").isEnabled() or
            !try @import("catalog/index_manager.zig").onlineDirectVectorConfig(alloc, index)) return false;
    };
    // Protocol 14 snapshots and retains historical vector names even when
    // no current vector index consumes them. Native row-only transfers still
    // require vector absence through the footprint mask above.
    // Relational indexes live in the immutable relational catalog, not this
    // artifact index list; primary afterimages rebuild their derived entries.
    return true;
}

/// advanceArtifactFootprintPage scans one deadline-bound physical-key page
/// (see its doc comment): a deliberately short slice so a huge old root never
/// blocks a caller. Ordinary scheduler contention can cut that slice short
/// after only a handful of keys, even over a trivially small keyspace, which
/// would otherwise surface the footprint's unresolved-family refusal
/// (StorageReadTemporarilyUnavailable, itself a legitimate transient signal
/// per repair_failure's classifier) to the very first caller unlucky enough
/// to observe one stalled slice. Repeat bounded slices, capped at the same
/// transient-retry budget repair passes use, so routine contention converges
/// inline; a genuinely large backlog still returns unresolved after the
/// bound, exactly as a single slice would have.
fn advanceArtifactFootprintBounded(db: *DB) !void {
    var attempt: u32 = 0;
    while (!try db.advanceArtifactFootprintPage()) {
        attempt += 1;
        if (attempt >= @import("repair_failure.zig").repair_transient_max_attempts) return;
    }
}

pub fn requireRowDerivedIndexes(db: *DB, alloc: Allocator) !void {
    try advanceArtifactFootprintBounded(db);
    db.core.lockApplyShared();
    defer db.core.unlockApplyShared();
    if (!try rowDerivedIndexesAssumeApply(db, alloc)) return error.TableTopologyProtocolUpgradeRequired;
}

/// Coordinated transfer is authorized by the immutable published certificate,
/// never by relaxing automatic admission or trusting a caller's live catalog.
pub fn requireSnapshotIndexes(db: *DB, alloc: Allocator, scope: source.Scope, identity: pages.Source, certificate: @import("../source_snapshot.zig").Certificate) !void {
    if (!std.meta.eql(identity.integrity, certificate.integrity) or identity.provenance_required != certificate.provenance_required or !std.mem.eql(u8, &identity.pin_digest, &try certificate.digest())) return error.SourceSnapshotCutMismatch;
    db.core.lockApplyShared();
    defer db.core.unlockApplyShared();
    var read = try db.core.store.beginReadTxn();
    defer read.abort();
    const progress = try source.status(&read, scope);
    if (!identity.namespace.eql(scope.fence.namespace) or !std.meta.eql(identity.artifact_catalog, progress.artifact_catalog) or !std.meta.eql(identity.dag_enrollment, progress.dag_enrollment) or
        progress.published_certificate == null or !progress.published_certificate.?.eql(certificate)) return error.SourceSnapshotCutMismatch;
    const preserve_dag = if (progress.dag_enrollment) |enrollment| dag: {
        try source.requireDagEnrollment(alloc, &read, scope, enrollment, .materialized);
        break :dag true;
    } else false;
    const transferable_graph = graph: {
        const binding = identity.artifact_catalog orelse break :graph false;
        const inventory = @import("artifact_inventory.zig");
        try inventory.requireReady(alloc, &read, scope.namespace(), binding);
        break :graph binding.supportsProducerWitnesses() and try graphCatalogTransferable(alloc, try inventory.catalogs(&read), preserve_dag);
    };
    var guarded = false;
    if (!try transferIndexesAssumeApply(db, alloc, certificate.integrity != null or identity.artifact_catalog != null, transferable_graph, preserve_dag, if (progress.guarded_vectors) &guarded else null) or
        progress.guarded_vectors != guarded or (guarded and !certificate.provenance_required))
        return error.TableTopologyProtocolUpgradeRequired;
    if (certificate.integrity != null) {
        var txn = try db.core.store.beginProbeTxn();
        defer txn.abort();
        try @import("online_integrity_shadow.zig").requireBinding(alloc, &txn, identity);
    }
}

fn receiverStatusJson(db: *DB, alloc: Allocator, scope: source.Scope, cancellation: types.CancellationToken) ![]u8 {
    var txn = try db.core.store.beginReadTxn();
    defer txn.abort();
    const state_bytes = txn.get(@import("merge_state.zig").key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    var state = if (state_bytes) |bytes| try @import("merge_contract.zig").decodeAlloc(alloc, bytes) else null;
    defer if (state) |*value| value.deinit(alloc);
    if (state) |*value| if (value.transition_id != scope.fence.transition_id and (value.phase == .finalized or value.phase == .rolled_back)) {
        value.deinit(alloc);
        state = null;
        return std.json.Stringify.valueAlloc(alloc, wire.ReceiverStatus{ .scope = scope, .state = null, .progress = null }, .{});
    };
    if (state) |value| if (value.transition_id != scope.fence.transition_id or value.donor_group_id != scope.fence.owner_group_id or
        value.receiver_group_id != scope.fence.peer_group_id or (value.copy_attempt.sequence != 0 and !std.meta.eql(value.copy_attempt, scope.copy_attempt))) return error.MergeCopyFenced;
    const receipt_bytes = txn.get(pages.key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    var receipt = if (receipt_bytes) |bytes| try pages.decode(alloc, bytes) else null;
    defer if (receipt) |*value| value.deinit();
    if (receipt) |value| try wire.validateReceiptScope(scope, value.value);
    try cancellation.check();
    return std.json.Stringify.valueAlloc(alloc, wire.ReceiverStatus{ .scope = scope, .state = state, .progress = if (receipt) |value| value.value else null }, .{});
}

fn validatePublished(scope: source.Scope, progress: source.Progress, identity: pages.Source) !void {
    if (!std.meta.eql(progress.artifact_catalog, identity.artifact_catalog) or !std.meta.eql(progress.dag_enrollment, identity.dag_enrollment)) return error.SourceSnapshotCutMismatch;
    if (progress.phase == .released or progress.snapshot_phase != .published or identity.retention == null or
        !identity.namespace.eql(scope.fence.namespace) or identity.retention.?.epoch != scope.consumer_epoch or identity.retention.?.after_sequence != progress.start or
        identity.applied_index != progress.admitted_applied_index or !std.mem.eql(u8, &identity.pin_digest, &progress.snapshot_certificate)) return error.SourceSnapshotCutMismatch;
    if (!std.meta.eql(identity.integrity, if (progress.published_certificate) |certificate| certificate.integrity else null) or
        identity.provenance_required != (if (progress.published_certificate) |certificate| certificate.provenance_required else false)) return error.SourceSnapshotCutMismatch;
}

fn encodePrepared(alloc: Allocator, scope: source.Scope, request: ?types.BatchRequest) ![]u8 {
    return std.json.Stringify.valueAlloc(alloc, wire.Prepared{ .scope = scope, .request = request }, .{});
}

fn prepareTailJson(db: *DB, alloc: Allocator, scope: source.Scope, receipt: pages.Progress, cancellation: types.CancellationToken) ![]u8 {
    const io = db.backend_runtime.io() orelse return error.BackendRuntimeIoUnavailable;
    const cache = &db.local_execution.online_merge_reader;
    try cache.mutex.lock(io);
    defer cache.mutex.unlock(io);
    // No apply fence is held while taking the cache lock. Revalidate after
    // acquiring it so a source release cannot resurrect a retired reader.
    const progress = try db.onlineSourceStatus(scope);
    try validatePublished(scope, progress, receipt.source);
    const next_sequence = try std.math.add(u64, receipt.tail_sequence, 1);
    if (cache.scope == null or !std.meta.eql(cache.scope.?, scope) or
        (cache.session != null and cache.session.?.sequence != next_sequence)) cache.clear();
    if (cache.fragment) |*fragment| {
        if (fragment.tail.fragment.sequence == next_sequence and fragment.tail.fragment.offset == receipt.tail_offset)
            return encodeFragment(alloc, scope, fragment, receipt);
        fragment.deinit();
        cache.fragment = null;
    }
    if (cache.session == null) {
        cache.session = try db.beginMergeTailRead(scope, receipt.tail_sequence);
        cache.scope = scope;
    }
    const context: types.MergeReplicationContext = .{ .transition_id = scope.fence.transition_id, .donor_group_id = scope.fence.owner_group_id, .receiver_group_id = scope.fence.peer_group_id, .identity_namespace = scope.receiver_namespace, .copy_attempt = scope.copy_attempt };
    if (cache.session == null) {
        if (progress.phase != .fenced) return encodePrepared(alloc, scope, null);
        if (receipt.tail_offset != 0 or receipt.tail_sequence != progress.through_sequence) return error.MergePageSequenceGap;
        var result: types.BatchRequest = .{ .merge_replication = context, .merge_page = .{ .source = receipt.source, .sequence = try std.math.add(u64, receipt.sequence, 1), .phase = .tail, .exhausted = true, .digest = @splat(0), .tail = .{ .finish = .{ .through_sequence = progress.through_sequence, .applied_index = progress.applied_index, .cut_digest = progress.cut_digest } } } };
        result.merge_page.?.digest = pages.commandDigest(result);
        try pages.validateRequest(result);
        return encodePrepared(alloc, scope, result);
    }
    const session = &cache.session.?;
    if (session.offset > receipt.tail_offset or session.total < receipt.tail_offset) return error.MergePageSequenceGap;
    var skipped: usize = 0;
    while (session.offset < receipt.tail_offset and skipped < pages.max_rows) : (skipped += 1) {
        try cancellation.check();
        try session.skipOne();
    }
    if (session.offset != receipt.tail_offset) return encodePrepared(alloc, scope, null);
    cache.fragment = (try session.next(db.alloc, pages.max_rows, pages.max_bytes, cancellation)) orelse return error.RetainedEffectsCorrupt;
    try cancellation.check();
    return encodeFragment(alloc, scope, &cache.fragment.?, receipt);
}

fn encodeFragment(alloc: Allocator, scope: source.Scope, fragment: *tail.Fragment, receipt: pages.Progress) ![]u8 {
    const context: types.MergeReplicationContext = .{ .transition_id = scope.fence.transition_id, .donor_group_id = scope.fence.owner_group_id, .receiver_group_id = scope.fence.peer_group_id, .identity_namespace = scope.receiver_namespace, .copy_attempt = scope.copy_attempt };
    const sequence = try std.math.add(u64, receipt.sequence, 1);
    const request = fragment.request(receipt.source, context, sequence) catch |err| switch (err) {
        error.MergePageChunkRequired => blk: {
            const chunks = try fragment.chunkRequests(receipt.source, context, sequence);
            break :blk try chunks.requestAt(if (receipt.assembly) |assembly| assembly.next_offset else 0);
        },
        else => return err,
    };
    return encodePrepared(alloc, scope, request);
}

test "relational index system rewrite admission owns complete immutable historical schema manifest" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/history", .{tmp.sub_path});
    defer alloc.free(path);
    const options: @import("antfly_source_root").antfly_sources.physical_db.OpenOptions = .{ .identity_namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 }, .primary_backend = .{ .lsm = .{} }, .start_index_workers = false, .start_optional_runtimes = false };
    const v1 = "{\"version\":1}";
    const v2 = "{\"version\":2}";
    const v3 = "{\"version\":3}";
    var request: wire.Request = .{ .scope = .{
        .fence = .{ .admission_epoch = 0, .attempt = 0, .transition_id = 7, .owner_group_id = 2, .peer_group_id = 3, .role = .rewrite_source, .namespace = options.identity_namespace.?, .catalog_digest = @splat(0) },
        .receiver_namespace = .{ .table_id = 9, .shard_id = 3, .range_id = 3 },
        .consumer_epoch = 0,
        .copy_attempt = .{},
    }, .operation = .{ .admission = .donor } };
    {
        var db = try DB.open(alloc, path, options);
        defer db.close();
        try db.setSchemaJson(alloc, v1);
        try db.setSchemaJson(alloc, v2);
        try db.setSchemaJson(alloc, v3);
    }
    var db = try DB.open(alloc, path, options);
    defer db.close();
    // Schema validation state is deliberately opaque to the history reader.
    // Its lexical schema_v prefix must not become a phantom layout version.
    const job = @import("relational/schema_change/nullability_job.zig");
    try db.core.store.put(job.key, "retained owner job");
    try db.core.store.put(job.inputs_key, "retained owner inputs");
    try db.core.store.put(job.cursor_key, "retained owner cursor");
    const history = try @import("../schema.zig").loadSchemaHistory(db.core.store, alloc);
    defer @import("../schema.zig").freeSchemaHistory(alloc, history);
    try std.testing.expectEqual(@as(usize, 3), history.len);
    const copied_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/copied-history", .{tmp.sub_path});
    defer alloc.free(copied_path);
    var copied = try DB.open(alloc, copied_path, options);
    defer copied.close();
    try @import("../schema.zig").copySchemas(db.core.store, copied.core.store, alloc);
    try std.testing.expectError(error.NotFound, copied.core.store.get(alloc, job.key));
    try std.testing.expectError(error.NotFound, copied.core.store.get(alloc, job.inputs_key));
    const copied_history = try @import("../schema.zig").loadSchemaHistory(copied.core.store, alloc);
    defer @import("../schema.zig").freeSchemaHistory(alloc, copied_history);
    try std.testing.expectEqual(@as(usize, 3), copied_history.len);
    const before = db.core.store.lastReplaySequence(0);
    const json = try executeJson(&db, alloc, request, .none);
    defer alloc.free(json);
    const facts = try std.json.parseFromSlice(wire.AdmissionFacts, alloc, json, .{});
    defer facts.deinit();
    try std.testing.expectEqual(@as(usize, 3), facts.value.source_schemas.len);
    for ([_][]const u8{ v1, v2, v3 }, facts.value.source_schemas) |expected, actual| try std.testing.expectEqualStrings(expected, actual);
    try std.testing.expectEqual(before, db.core.store.lastReplaySequence(0));

    const public = @import("../../schema/mod.zig");
    const old_key = try public.versionedSchemaKeyAlloc(alloc, 1);
    defer alloc.free(old_key);
    try db.core.store.delete(old_key);
    try std.testing.expectError(error.UnknownSchemaVersion, executeJson(&db, alloc, request, .none));
    try db.core.store.put(old_key, v2);
    try std.testing.expectError(error.RestoreStagingScopeChanged, executeJson(&db, alloc, request, .none));
    try db.core.store.put(old_key, v1);
    const alias = "\x00\x00__metadata__:schema_json_v01";
    try db.core.store.put(alias, v1);
    try std.testing.expectError(error.RestoreStagingScopeChanged, executeJson(&db, alloc, request, .none));
    try db.core.store.delete(alias);
    const oversized = try alloc.alloc(u8, @import("relational/schema_change/rewrite_contract.zig").max_schema_bytes + 1);
    defer alloc.free(oversized);
    @memset(oversized, ' ');
    try db.core.store.put(old_key, oversized);
    try std.testing.expectError(error.RelationalRewriteBudgetExceeded, executeJson(&db, alloc, request, .none));
    // Ordinary online admission does not enumerate or allocate historical
    // rewrite metadata, even when unrelated old metadata is malformed.
    request.scope.fence.role = .merge_source;
    request.scope.receiver_namespace.table_id = 1;
    const ordinary = try executeJson(&db, alloc, request, .none);
    defer alloc.free(ordinary);
    const parsed = try std.json.parseFromSlice(wire.AdmissionFacts, alloc, ordinary, .{});
    defer parsed.deinit();
    try std.testing.expectEqual(@as(usize, 0), parsed.value.source_schemas.len);
}

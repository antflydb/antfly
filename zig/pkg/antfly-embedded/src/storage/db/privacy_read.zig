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

//! Snapshot-bound source projection. Accepted ordered provenance binds the
//! exact primary source, admitted catalog and published output independently.
//! Callers must additionally fence their index generation before ranking.
const std = @import("std");
const record_reader = @import("antfly-json").records;
const document = @import("../../privacy/document.zig");
const contract = @import("../../privacy/contract.zig");
const serving = @import("../../privacy/serving.zig");
const keys = @import("../internal_keys.zig");
const A = std.mem.Allocator;

pub const PolicySnapshot = struct {
    producer_json: []const u8,
    artifact_name: []const u8,
    prepared: contract.PreparedPolicy,
    native: bool = false,
};

/// The caller owns the allocator (normally a request arena). Do not retain
/// borrowed enrichment catalog pointers after dropping the catalog lock.
pub fn capture(db: anytype, a: A) !?PolicySnapshot {
    return captureWithBudget(db, a, null);
}

pub fn captureWithBudget(db: anytype, a: A, budget: ?*@import("artifact_scan_budget.zig").Budget) !?PolicySnapshot {
    if (budget) |b| try b.check();
    const manager = db.core.index_manager;
    manager.catalog_mutex.lockShared();
    const guard = manager.getEnrichment(.asset, document.state_artifact_name);
    const cfg = guard orelse for (manager.enrichments.items) |*entry| {
        if (entry.kind == .asset and std.mem.eql(u8, entry.source_field, document.source_field) and document.isArtifactName(entry.name)) break entry;
    } else {
        manager.catalog_mutex.unlockShared();
        return null;
    };
    if (budget) |b| b.consume(cfg.name.len +| cfg.producer_json.len) catch |err| {
        manager.catalog_mutex.unlockShared();
        return err;
    };
    const artifact_name = a.dupe(u8, cfg.name) catch |err| {
        manager.catalog_mutex.unlockShared();
        return err;
    };
    const raw = a.dupe(u8, cfg.producer_json) catch |err| {
        manager.catalog_mutex.unlockShared();
        return err;
    };
    manager.catalog_mutex.unlockShared();
    const parsed = try std.json.parseFromSlice(std.json.Value, a, raw, .{});
    const config = parsed.value.object.get("config") orelse return error.InvalidPrivacyProducer;
    const value = config.object.get(document.config_key) orelse return null;
    const policy = try record_reader.parseFromValue(contract.Policy, a, value, .{});
    const prepared = try contract.PreparedPolicy.init(a, policy.value);
    return .{ .producer_json = raw, .artifact_name = if (guard != null) (if (policy.value.mode == .redact_for_search_and_ai) try document.protectedArtifactName(a, prepared.version) else document.artifact_name) else artifact_name, .prepared = prepared, .native = !try db.maintenanceRequiresOrderedApply() };
}

/// Exact serving identity for a retained statement. Unlike a new read, a
/// retained cut must also reject an absent-to-protected policy transition.
pub fn servingVersion(db: anytype, a: A) ![64]u8 {
    const policy = try capture(db, a);
    return if (policy != null and policy.?.prepared.policy.mode != .monitor) policy.?.prepared.version else @splat(0);
}

/// Raw primary rows cannot serve a protected projection. A row-policy
/// lease does not fence changes to the privacy enrichment catalog.
pub fn requireUnprotectedPrimary(db: anytype, a: A) !void {
    if (try capture(db, a)) |policy| {
        if (policy.prepared.policy.mode != .monitor) return error.DenseSnapshotNeedsPrimary;
    }
}

pub fn requireExpected(a: A, expected: ?[64]u8, actual: ?PolicySnapshot) !void {
    _ = a;
    const version = expected orelse return;
    if (std.mem.allEqual(u8, &version, 0)) return;
    const current = actual orelse return error.IndexRebuilding;
    if (current.prepared.policy.mode != .redact_for_search_and_ai or !std.mem.eql(u8, &current.prepared.version, &version)) return error.IndexRebuilding;
}

pub fn project(a: A, snapshot: PolicySnapshot, key: []const u8, source: []const u8, read: anytype) ![]u8 {
    if (snapshot.prepared.policy.mode == .monitor) return a.dupe(u8, source);
    const original = try std.json.parseFromSlice(std.json.Value, a, source, .{ .parse_numbers = false });
    const canonical = try std.json.Stringify.valueAlloc(a, original.value, .{});
    return projectCanonical(a, snapshot, key, canonical, read);
}

fn projectCanonical(a: A, snapshot: PolicySnapshot, key: []const u8, canonical: []const u8, read: anytype) ![]u8 {
    const artifact_key = try keys.artifactNamedPrefixAlloc(a, key, "asset", snapshot.artifact_name);
    var input = try @import("artifact_extraction_generation.zig").captureInput(a, read, artifact_key);
    defer input.deinit();
    const artifact = input.value orelse return error.PrivacyPending;
    try requireArtifactPublication(a, snapshot, canonical, artifact_key, artifact, input.proofKey(artifact_key), input.proofValue(), read);
    // Generation 1 denotes this immutable policy identity. Index-generation
    // readiness belongs to the ranking adapter, never to artifact metadata.
    return serving.projectPrepared(a, snapshot.prepared, 1, canonical, artifact, .{
        .generation = 1,
        .policy_version = snapshot.prepared.version,
        .source_fingerprint = contract.fingerprint(canonical),
        .projection_fingerprint = contract.fingerprint(artifact),
        .state = .published,
    });
}

pub fn observation(a: A, snapshot: PolicySnapshot, key: []const u8, source: []const u8, read: anytype) !@import("../../privacy/status.zig").Observation {
    const original = try std.json.parseFromSlice(std.json.Value, a, source, .{ .parse_numbers = false });
    if (original.value != .object) return error.InvalidPrivacyDocument;
    for (snapshot.prepared.policy.fields) |field| {
        const value = original.value.object.get(field) orelse .null;
        if (value != .null and value != .string) return .{ .failed = true, .error_code = try a.dupe(u8, "InvalidPrivacyFieldType") };
    }
    const artifact_key = try keys.artifactNamedPrefixAlloc(a, key, "asset", snapshot.artifact_name);
    var input = try @import("artifact_extraction_generation.zig").captureInput(a, read, artifact_key);
    defer input.deinit();
    const bytes = input.value orelse return failureObservation(a, snapshot, key, source, read);
    const canonical = try std.json.Stringify.valueAlloc(a, original.value, .{});
    requireArtifactPublication(a, snapshot, canonical, artifact_key, bytes, input.proofKey(artifact_key), input.proofValue(), read) catch |err| {
        if (pending(err)) return failureObservation(a, snapshot, key, source, read);
        return err;
    };
    var observed = try @import("../../privacy/status.zig").inspectPrepared(a, snapshot.prepared, source, bytes);
    if (observed.current) return observed;
    observed.deinit(a);
    return failureObservation(a, snapshot, key, source, read);
}

fn requireArtifactPublication(a: A, snapshot: PolicySnapshot, source: []const u8, artifact: []const u8, output: []const u8, proof_key: []const u8, proof_value: ?[]const u8, read: anytype) !void {
    if (try usesLocalWitness(snapshot, read)) {
        return @import("../../privacy/local_publication.zig").require(a, read, artifact, snapshot.prepared.version, source, output);
    }
    var accepted = (try @import("artifact_producer_provenance.zig").readCurrentForArtifact(a, read, proof_key, proof_value)) orelse return error.PrivacyPublicationPending;
    defer accepted.deinit();
    if (!std.mem.eql(u8, accepted.proof.producer_name, snapshot.artifact_name)) return error.InvalidPrivacyReceipt;
}

fn failureObservation(a: A, snapshot: PolicySnapshot, key: []const u8, source: []const u8, read: anytype) !@import("../../privacy/status.zig").Observation {
    var state_key: std.ArrayListUnmanaged(u8) = .empty;
    defer state_key.deinit(a);
    try keys.appendDocumentPrefix(&state_key, a, key);
    try state_key.append(a, keys.asset_state_kind);
    try keys.appendEncodedComponent(&state_key, a, snapshot.artifact_name);
    const value = read.get(state_key.items) catch |err| if (err == error.NotFound) return .{} else return err;
    if (value.len == 0 or value[0] != '{') return .{};
    const Marker = struct { privacy_failure: struct { sequence: u64 = 0, policy_version: []const u8, source_fingerprint: []const u8, error_code: []const u8 } };
    var marker = record_reader.parseFromSlice(Marker, a, value, .{}) catch return .{};
    defer marker.deinit();
    var original = try std.json.parseFromSlice(std.json.Value, a, source, .{ .parse_numbers = false });
    defer original.deinit();
    const canonical = try std.json.Stringify.valueAlloc(a, original.value, .{});
    defer a.free(canonical);
    const failure = marker.value.privacy_failure;
    if (!try @import("../../privacy/retry.zig").current(a, read, state_key.items, failure.sequence)) return .{};
    if (!std.mem.eql(u8, failure.policy_version, &(snapshot.prepared.version)) or !std.mem.eql(u8, failure.source_fingerprint, &contract.fingerprint(canonical))) return .{};
    return .{ .failed = true, .error_code = try a.dupe(u8, failure.error_code) };
}

pub fn pending(err: anyerror) bool {
    return err == error.PrivacyPending or err == error.PrivacyStale or
        err == error.PrivacyInspectionFailed or err == error.PrivacyPublicationPending or
        err == error.EnrichmentSourceChanged or err == error.ArtifactPublicationPending or err == error.ArtifactCatalogDrift;
}

fn usesLocalWitness(snapshot: PolicySnapshot, read: anytype) !bool {
    return snapshot.native and try @import("../source_authority.zig").maintenanceMode(read) == .local and try @import("artifact_publication.zig").authority(read) == null;
}

fn projectLocalArtifact(a: A, snapshot: PolicySnapshot, physical: []const u8, read: anytype, raw: []const u8) ![]u8 {
    var ref = (try @import("artifact_ids.zig").decodeArtifactRefAlloc(a, physical)) orelse return error.UnsupportedQueryRequest;
    defer ref.deinit(a);
    const root = std.mem.eql(u8, ref.name, snapshot.artifact_name);
    const version = snapshot.prepared.version;
    if (!root and !std.meta.eql(document.consumerPolicyVersion(ref.name), @as(?[64]u8, version))) return error.UnsupportedQueryRequest;
    const primary = try keys.documentKeyAlloc(a, ref.document_id);
    const source = read.get(primary) catch |err| if (err == error.NotFound) return error.PrivacyStale else return err;
    if (root) return project(a, snapshot, ref.document_id, source, read);
    const parsed = try std.json.parseFromSlice(std.json.Value, a, source, .{ .parse_numbers = false });
    const canonical = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
    const expected = try @import("../../privacy/local_publication.zig").expectedOutput(a, read, physical, version, canonical);
    // Check both publications on this cut before fetching an external vector.
    if (snapshot.prepared.policy.mode != .monitor) _ = try projectCanonical(a, snapshot, ref.document_id, canonical, read);
    if (!std.mem.eql(u8, &expected, &contract.fingerprint(raw))) return error.PrivacyStale;
    return a.dupe(u8, raw);
}

/// Derived bytes are safe only when accepted under the active policy-owned
/// producer graph. Orphaned pre-policy chunks/assets remain physically present
/// for GC but cannot be read through their old public IDs.
pub fn projectArtifact(a: A, snapshot: PolicySnapshot, physical: []const u8, read: anytype) ![]u8 {
    var input = try @import("artifact_extraction_generation.zig").captureInput(a, read, physical);
    defer input.deinit();
    const raw = input.value orelse return error.PrivacyPending;
    if (try usesLocalWitness(snapshot, read)) return projectLocalArtifact(a, snapshot, physical, read, raw);
    var proof = (try @import("artifact_producer_provenance.zig").readCurrentForArtifact(a, read, input.proofKey(physical), input.proofValue())) orelse return error.PrivacyPublicationPending;
    defer proof.deinit();
    const name = proof.proof.producer_artifact_name;
    const version = snapshot.prepared.version;
    const prefix = try std.fmt.allocPrint(a, "_privacy_{s}_", .{version});
    if (std.mem.eql(u8, name, snapshot.artifact_name)) {
        if (proof.proof.sources.len != 1) return error.InvalidPrivacyReceipt;
        const key = proof.proof.sources[0].document_key;
        const primary = try keys.documentKeyAlloc(a, key);
        const source = read.get(primary) catch |err| switch (err) {
            error.NotFound => return error.PrivacyStale,
            else => return err,
        };
        return project(a, snapshot, key, source, read);
    }
    if (!std.mem.startsWith(u8, name, prefix)) return error.UnsupportedQueryRequest;
    return a.dupe(u8, raw);
}

const ReceiptRead = struct {
    scope: @import("../backend_erased.zig").ReadScope,
    payload: ?*@import("../artifact_payload.zig").Session,
    alloc: A,

    fn logical(self: *@This(), key: []const u8, stored: []const u8) ![]const u8 {
        const payload = @import("../artifact_payload.zig");
        if (!payload.isEmbeddingKey(key) or !payload.isReference(stored)) return stored;
        const session = self.payload orelse return error.VectorMigrationReadEpochChanged;
        return session.getAlloc(self.alloc, key, stored);
    }

    pub fn get(self: *@This(), key: []const u8) ![]const u8 {
        return self.logical(key, try self.scope.get(key));
    }
};

/// All calls in a batch share a pinned transaction and policy. Retain only
/// document IDs and fingerprints. Decoded sources and vector bodies stay in
/// the candidate arena, including when a later output supplies the citation.
pub const PageValidation = struct {
    alloc: A,
    policy: PolicySnapshot,
    local: ?bool = null,
    sources: std.StringHashMapUnmanaged(?[64]u8) = .empty,

    pub fn deinit(self: *@This()) void {
        var it = self.sources.keyIterator();
        while (it.next()) |key| self.alloc.free(key.*);
        self.sources.deinit(self.alloc);
    }

    fn rootFingerprint(self: *@This(), a: A, id: []const u8, read: *ReceiptRead) ![64]u8 {
        if (self.sources.get(id)) |cached| return cached orelse error.PrivacyStale;
        const fingerprint = validatedRootFingerprint(a, self.policy, id, read) catch |err| blk: {
            if (!pending(err)) return err;
            break :blk null;
        };
        const key = try self.alloc.dupe(u8, id);
        self.sources.put(self.alloc, key, fingerprint) catch |err| {
            self.alloc.free(key);
            return err;
        };
        // The map owns key even when this document is ineligible.
        return fingerprint orelse return error.PrivacyStale;
    }

    pub fn permits(self: *@This(), a: A, physical: []const u8, stored: []const u8, scope: @import("../backend_erased.zig").ReadScope, payload: ?*@import("../artifact_payload.zig").Session) !bool {
        var read = ReceiptRead{ .alloc = a, .scope = scope, .payload = payload };
        if (self.local == null) self.local = try usesLocalWitness(self.policy, &read);
        return self.validate(a, physical, stored, &read) catch |err| {
            if (pending(err) or err == error.UnsupportedQueryRequest) return false;
            return err;
        };
    }

    fn validate(self: *@This(), a: A, physical: []const u8, stored: []const u8, read: *ReceiptRead) !bool {
        const snapshot = self.policy;
        if (self.local.?) {
            var ref = (try @import("artifact_ids.zig").decodeArtifactRefAlloc(a, physical)) orelse return false;
            defer ref.deinit(a);
            const version = snapshot.prepared.version;
            if (std.mem.eql(u8, ref.name, snapshot.artifact_name) or !std.meta.eql(document.consumerPolicyVersion(ref.name), @as(?[64]u8, version))) return false;
            const fingerprint = try self.rootFingerprint(a, ref.document_id, read);
            const expected = try @import("../../privacy/local_publication.zig").expectedOutputFingerprint(a, read, physical, version, fingerprint);
            return std.mem.eql(u8, &expected, &contract.fingerprint(try read.logical(physical, stored)));
        }
        var proof = (try @import("artifact_producer_provenance.zig").readCurrentArtifactMetadata(a, read, physical)) orelse return false;
        defer proof.deinit();
        const name = proof.proof.producer_artifact_name;
        if (std.mem.eql(u8, name, snapshot.artifact_name) or !std.meta.eql(document.consumerPolicyVersion(name), @as(?[64]u8, snapshot.prepared.version))) return false;
        for (proof.proof.effects) |effect| if (std.mem.eql(u8, effect.key, physical)) return effect.value_digest != null;
        return error.ArtifactCatalogCorrupt;
    }
};

fn validatedRootFingerprint(a: A, policy: PolicySnapshot, id: []const u8, read: *ReceiptRead) ![64]u8 {
    const primary = try keys.documentKeyAlloc(a, id);
    const source = read.get(primary) catch |err| if (err == error.NotFound) return error.PrivacyStale else return err;
    const parsed = try std.json.parseFromSlice(std.json.Value, a, source, .{ .parse_numbers = false });
    const canonical = try std.json.Stringify.valueAlloc(a, parsed.value, .{});
    if (policy.prepared.policy.mode != .monitor) _ = try projectCanonical(a, policy, id, canonical, read);
    return contract.fingerprint(canonical);
}

// Resolve exactly the physical consumers used by retrieval and text filters.
// A read with no resolvable consumer retains the stronger global fence.
// Explicit status observations bypass this resolver and request all consumers.
// Names are pinned by the caller's apply cut.
fn requestedConsumers(db: anytype, a: A, input: @import("types.zig").SearchRequest) !std.StringHashMapUnmanaged(void) {
    var selected: std.StringHashMapUnmanaged(void) = .empty;
    const manager = db.core.index_manager;
    const control = @import("query/control_contract.zig");
    const req = control.directSingleVectorRequest(input) orelse input;
    const composed = control.searchRequestRequiresComposedSearch(req);
    if (req.dense_queries.len != 0) {
        for (req.dense_queries) |query| {
            const entry = manager.denseIndex(query.index_name) orelse return error.IndexNotFound;
            try selected.put(a, entry.config.name, {});
        }
    } else if (req.dense != null) {
        const entry = manager.denseIndex(req.index_name) orelse return error.IndexNotFound;
        try selected.put(a, entry.config.name, {});
    }
    if (req.sparse_queries.len != 0) {
        for (req.sparse_queries) |query| {
            const entry = manager.sparseIndex(query.index_name) orelse return error.IndexNotFound;
            try selected.put(a, entry.config.name, {});
        }
    } else if (req.sparse != null) {
        const entry = manager.sparseIndex(req.index_name) orelse return error.IndexNotFound;
        try selected.put(a, entry.config.name, {});
    }
    if (!composed and req.full_text == null and req.dense == null and req.sparse == null and req.query == .dense_knn) {
        const entry = manager.denseIndex(req.index_name) orelse return error.IndexNotFound;
        try selected.put(a, entry.config.name, {});
    }
    if (!composed and req.full_text == null and req.dense == null and req.sparse == null and req.query == .sparse_knn) {
        const entry = manager.sparseIndex(req.index_name) orelse return error.IndexNotFound;
        try selected.put(a, entry.config.name, {});
    }
    if (req.full_text_queries.len != 0) {
        for (req.full_text_queries) |query| {
            const entry = manager.textIndexEntry(query.index_name) orelse return error.IndexNotFound;
            try selected.put(a, entry.config.name, {});
        }
    } else if (req.full_text != null or
        (control.isTextQuery(req.query) and (if (composed) !control.isDefaultMatchAll(req.query) else req.dense == null and req.sparse == null)))
    {
        if (manager.textIndexEntry(req.index_name)) |entry| try selected.put(a, entry.config.name, {});
    }
    if (control.requestBindsFilterTextIndex(req) or req.filter_query_json.len != 0 or req.exclusion_query_json.len != 0) {
        const entry = (if (req.primary_text_index_name) |name| manager.textIndexEntry(name) else null) orelse
            (if (req.index_name) |name| manager.textIndexEntry(name) else null) orelse manager.textIndexEntry(null);
        if (entry) |value| try selected.put(a, value.config.name, {});
        // Each composed component inherits the filters, with its own root name.
        inline for (.{ "full_text_queries", "dense_queries", "sparse_queries" }) |field| {
            for (@field(req, field)) |query| {
                const child = (if (req.primary_text_index_name) |name| manager.textIndexEntry(name) else null) orelse manager.textIndexEntry(query.index_name) orelse manager.textIndexEntry(null);
                if (child) |value| try selected.put(a, value.config.name, {});
            }
        }
    }
    // Graph execution has its own producer/edge proof. Preserve the global
    // privacy fence until that proof is represented as a consumer dependency.
    if (req.query == .graph or req.graph_queries.len != 0 or req.graph_metric_queries.len != 0 or req.graph_metric_rerank != null) selected.clearRetainingCapacity();
    return selected;
}

/// Ranking uses receiver-owned producer summaries, not a corpus scan or an
/// artifact's self-reported receipt. Primary/dependency writes enroll pending
/// requirements in their own transaction; only verified native witnesses can
/// settle them. Bind those summaries and physical consumer checkpoints to the
/// same apply-shared cut before candidates, statistics or totals are read.
pub fn requirePublished(db: anytype, a: A, req: @import("types.zig").SearchRequest) !bool {
    return requirePublishedWithBudget(db, a, req, null);
}

pub fn requirePublishedWithBudget(db: anytype, a: A, req: @import("types.zig").SearchRequest, budget: ?*@import("artifact_scan_budget.zig").Budget) !bool {
    return requireConsumersPublishedWithBudget(db, a, req, null, budget);
}

/// Explicit physical consumers for internal statistics and inspection reads.
/// Null retains request resolution; an empty list requests global readiness.
pub fn requireConsumersPublishedWithBudget(db: anytype, a: A, req: @import("types.zig").SearchRequest, indexes: ?[]const []const u8, budget: ?*@import("artifact_scan_budget.zig").Budget) !bool {
    if (budget) |b| try b.check();
    var arena = std.heap.ArenaAllocator.init(@import("antfly_platform").allocator.reclaimingScratch(a));
    defer arena.deinit();
    const scratch = arena.allocator();
    const captured = try captureWithBudget(db, scratch, budget);
    try requireExpected(scratch, req.privacy_policy_version, captured);
    const policy = captured orelse return false;
    if (policy.prepared.policy.mode == .monitor) return false;
    if (req.cancellation) |control| try control.check();
    if (req.execution_deadline_ns) |deadline| if (@import("antfly_platform").time.monotonicNs() >= deadline) return error.DeadlineExceeded;
    const special = @import("query/projection.zig").buildLookupFieldSelectionPlan(.{ .fields = req.fields, .include_all_fields = req.include_all_fields }).special;
    if (special.all_artifacts or special.all_chunks or special.all_embeddings) return error.UnsupportedQueryRequest;
    var schema = db.core.acquireSchemaView();
    defer if (schema) |*view| view.release();
    if (schema) |view| if (view.storageMode() == .relational) return error.UnsupportedQueryRequest;
    var read = try db.core.store.beginReadTxn();
    defer read.abort();
    var plan = try db.core.index_manager.acquireWritePlanSnapshot();
    defer plan.release();
    const requirements = if (plan.plan().completion_plan) |*value| value else return error.IndexRebuilding;
    const local = policy.native and try @import("../source_authority.zig").maintenanceMode(&read) == .local and try @import("artifact_publication.zig").authority(&read) == null;
    const inputs_empty = if (local) false else blk: {
        const count = try @import("range_cardinality.zig").loadOrProveEmptyFromTxn(&read);
        break :blk count != null and count.? == 0;
    };
    var selected: std.StringHashMapUnmanaged(void) = .empty;
    if (indexes) |names| {
        for (names) |name| try selected.put(scratch, name, {});
    } else selected = try requestedConsumers(db, scratch, req);
    var sources: std.ArrayList([]const u8) = .empty;
    try sources.append(scratch, policy.artifact_name);
    const readiness = @import("artifact_producer_readiness.zig");
    var root_found = false;
    for (requirements.nodes) |node| {
        if (budget) |b| try b.consume(node.artifact.len +| node.embedding.len +| @sizeOf(@TypeOf(node)));
        if (node.kind != .generated and node.kind != .unit_children) continue;
        if (std.mem.eql(u8, node.artifact, policy.artifact_name)) root_found = true;
    }
    if (!root_found) return error.IndexRebuilding;
    var found_consumers: usize = 0;
    inline for (.{ "text_indexes", "dense_indexes", "sparse_indexes" }) |collection| {
        for (@field(db.core.index_manager, collection).items) |*entry| {
            const name = entry.config.name;
            if (budget) |b| try b.consume(name.len);
            if (selected.count() != 0 and !selected.contains(name)) continue;
            found_consumers += 1;
            if (budget) |b| try b.consume(entry.config.config_json.len);
            const names = try db.core.index_manager.artifactSourceNamesForIndexAlloc(scratch, name);
            if (!local and selected.count() != 0) try sources.appendSlice(scratch, names);
            if (local and !try db.privacyLocalIndexSourcesCompleteWithBudget(scratch, &read, name, entry.config.kind, plan.plan(), budget)) return error.IndexRebuilding;
            if (db.core.index_manager.loadFailure(name) != null) return error.IndexRebuilding;
            var applied = try db.core.loadAppliedSequence(scratch, name);
            if (db.executor.appliedSequence(name)) |live| applied = @max(applied, live);
            const target = (try @import("derived/replay_source.zig").artifactTargetAtCut(scratch, &read, names, applied, budget)) orelse
                try db.managedIndexReplayTargetSequence(scratch, name, entry.config.kind, applied);
            if (applied < target) return error.IndexRebuilding;
            const checkpoint = try db.core.loadProjectionCheckpoint(scratch, name);
            if (checkpoint.status != .clean or checkpoint.config_hash != @import("types.zig").indexConfigHash(entry.config)) return error.IndexRebuilding;
        }
    }
    if (selected.count() != 0 and found_consumers != selected.count()) return error.IndexNotFound;
    if (!local) {
        const complete = if (selected.count() == 0)
            try readiness.allSourcesComplete(scratch, &read, plan.plan(), db.root_incarnation, inputs_empty, budget)
        else
            try readiness.sourcesComplete(scratch, &read, plan.plan(), db.root_incarnation, sources.items, inputs_empty, budget);
        if (!complete) return error.IndexRebuilding;
    }
    if (budget) |b| try b.check();
    return true;
}

test "privacy scoped readiness selects named sparse text and inherited filters" {
    const Entry = struct { config: struct { name: []const u8 } };
    const Manager = struct {
        text: Entry = .{ .config = .{ .name = "text" } },
        dense: Entry = .{ .config = .{ .name = "dense" } },
        sparse: Entry = .{ .config = .{ .name = "sparse" } },
        pub fn textIndexEntry(self: *@This(), name: ?[]const u8) ?*Entry {
            return if (name == null or std.mem.eql(u8, name.?, "text")) &self.text else null;
        }
        pub fn denseIndex(self: *@This(), name: ?[]const u8) ?*Entry {
            return if (name == null or std.mem.eql(u8, name.?, "dense")) &self.dense else null;
        }
        pub fn sparseIndex(self: *@This(), name: ?[]const u8) ?*Entry {
            return if (name == null or std.mem.eql(u8, name.?, "sparse")) &self.sparse else null;
        }
    };
    var manager: Manager = .{};
    const core = .{ .index_manager = &manager };
    const db = .{ .core = &core };
    var arena = std.heap.ArenaAllocator.init(std.testing.allocator);
    defer arena.deinit();
    const a = arena.allocator();
    const types = @import("types.zig");
    var req: types.SearchRequest = .{ .sparse_queries = &.{.{ .name = "s", .index_name = "sparse", .query = .{ .indices = &.{1}, .values = &.{1} } }} };
    var selected = try requestedConsumers(&db, a, req);
    try std.testing.expect(selected.count() == 1 and selected.contains("sparse"));
    req.filter_text = .{ .match_all = {} };
    selected = try requestedConsumers(&db, a, req);
    try std.testing.expect(selected.count() == 2 and selected.contains("text"));
    req.full_text_queries = &.{.{ .name = "t", .index_name = "text", .query = .{ .match_all = {} } }};
    req.dense_queries = &.{.{ .name = "d", .index_name = "dense", .query = .{ .vector = &.{1}, .k = 1 } }};
    selected = try requestedConsumers(&db, a, req);
    try std.testing.expectEqual(@as(u32, 3), selected.count());
    req.sparse_queries = &.{.{ .name = "bad", .index_name = "absent", .query = .{ .indices = &.{1}, .values = &.{1} } }};
    try std.testing.expectError(error.IndexNotFound, requestedConsumers(&db, a, req));
}

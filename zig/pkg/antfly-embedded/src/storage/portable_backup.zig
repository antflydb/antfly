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
const stable_sort = @import("../common/stable_sort.zig");
const record_reader = @import("antfly-json").records;
const Allocator = std.mem.Allocator;
const ArrayList = std.ArrayList;
const platform_time = @import("antfly_platform").time;

const backup_codec = @import("backup_codec.zig");
const backup_bundle = @import("backup_bundle.zig");
const internal_keys = @import("internal_keys.zig");
const docstore_mod = @import("docstore.zig");
const doc_identity = @import("db/doc_identity.zig");
const dense_counters = @import("db/dense_artifact_counters.zig");
const relational_store = @import("db/relational/rows/store.zig");
const relational_row_codec = @import("db/algebraic/relational_row_codec.zig");
const table_catalog = @import("db/table_catalog.zig");
const policy_bundle = @import("db/row_policy_bundle.zig");
const relational_index_catalog = @import("db/relational/indexes/catalog.zig");
const relational_index_records = @import("db/relational/indexes/records.zig");
const relational_index_plans = @import("db/relational/indexes/plan.zig");
const relational_index_keys = @import("db/relational/indexes/keys.zig");
const schema_registry = @import("db/schema_registry.zig");
const storage_schema = @import("schema.zig");
const ExportScratch = backup_codec.ArchiveScratch;
const SchemaSpool = @import("schema_spool.zig").Spool;
const public_table_schema = @import("../schema/mod.zig");
const source_snapshot = @import("source_snapshot.zig");
const db_types = @import("db/types.zig");
const artifact_ids = @import("db/artifact_ids.zig");
const context_dependency = @import("db/enrichment/context_dependency_store.zig");
const seed_records = @import("db/artifact_seed_chunks.zig");
const reprocess_intent = @import("db/artifact_reprocess_intent.zig");
const producer_batch_max_entries = 65536;
const producer_provenance = @import("db/artifact_producer_provenance.zig");
const source_proof_batch = @import("db/source_proof_batch.zig");
const enrichment_artifact_codec = @import("db/enrichment/artifact_codec.zig");
const index_manager = @import("db/catalog/index_manager.zig");
const enrichment_catalog = @import("db/catalog/enrichment_catalog.zig");
const resolver_catalog = @import("db/catalog/resolver_catalog.zig");
const DocStore = docstore_mod.DocStore;
const KeyEncoder = docstore_mod.KeyEncoder;
const KVPair = docstore_mod.KVPair;

/// Target batch size in bytes before flushing a document/embedding/edge batch.
const batch_target_bytes: usize = 4 * 1024 * 1024;
const portable_metadata_prefix = "\x00\x00__metadata__:";
const resolution_public_id_prefix = "af1:resolution:";
const schema_version_prefix = "\x00\x00__metadata__:schema_v";
/// Source-side accepted child FK scopes are backup evidence, never target
/// admission authority. Restore remaps them to new table/generation identities
/// only after the whole sealed cohort validates.
pub const source_generation_admission_prefix = "\x00\x00__metadata__:portable_source_generation_admission:";
pub const max_source_generation_admissions: usize = 1024;

pub const SourceGenerationAdmissionSummaryEntry = struct {
    child_table_id: u64,
    child_table_name: []const u8,
    constraint_name: []const u8,
    active_generation: ?@import("db/relational/integrity/contract.zig").Generation,
    /// Binds the backup manifest to the complete durable source scope,
    /// including its revision and original publication decision.
    source_scope_digest: [32]u8,
};

pub fn freeSourceGenerationAdmissionSummary(alloc: Allocator, entries: []SourceGenerationAdmissionSummaryEntry) void {
    for (entries) |entry| {
        alloc.free(entry.child_table_name);
        alloc.free(entry.constraint_name);
    }
    alloc.free(entries);
}

/// Must receive the exporter's pinned read transaction. A live-root read
/// after sealing can observe later accepted generations and produce a
/// manifest summary that does not describe the immutable AFB source. The
/// returned descriptors are sorted by logical child/constraint.
fn sourceGenerationAdmissionSummaryTxnAlloc(alloc: Allocator, read: *DocStore.Txn, proof: CohortProof) ![]SourceGenerationAdmissionSummaryEntry {
    _ = try proof.encode();
    const admission = @import("db/relational/integrity/generation_admission.zig");
    const topology = @import("db/relational/integrity/topology.zig");
    const namespace = try doc_identity.loadNamespaceTxn(read) orelse return error.BackupIntegrityFailure;
    if (!namespace.eql(proof.namespace)) return error.BackupIntegrityFailure;
    const raw_fence = try read.get(topology.fence_key);
    const fence = try topology.Fence.decode(raw_fence);
    if (!fence.eql(proof.seal.fence)) return error.BackupIntegrityFailure;
    var entries: std.ArrayListUnmanaged(SourceGenerationAdmissionSummaryEntry) = .empty;
    errdefer {
        for (entries.items) |entry| {
            alloc.free(entry.child_table_name);
            alloc.free(entry.constraint_name);
        }
        entries.deinit(alloc);
    }
    var cursor = try read.openCursor();
    defer cursor.close();
    var item = try cursor.seekAtOrAfter(admission.prefix);
    while (item) |record| : (item = try cursor.next()) {
        if (!std.mem.startsWith(u8, record.key, admission.prefix)) break;
        if (entries.items.len >= max_source_generation_admissions) return error.TooManySourceGenerationAdmissions;
        if (record.key.len != admission.prefix.len + 32) return error.InvalidGenerationAdmission;
        const scope = try admission.Scope.decode(record.value);
        if (scope.phase != .active or !std.mem.eql(u8, record.key, &try admission.scopeKey(scope.child_table_name, scope.constraint_name)))
            return error.InvalidGenerationAdmission;
        const canonical = try scope.encode(alloc);
        defer alloc.free(canonical);
        if (!std.mem.eql(u8, record.value, canonical)) return error.InvalidGenerationAdmission;
        var digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(record.value, &digest, .{});
        const child_name = try alloc.dupe(u8, scope.child_table_name);
        errdefer alloc.free(child_name);
        const constraint_name = try alloc.dupe(u8, scope.constraint_name);
        errdefer alloc.free(constraint_name);
        try entries.append(alloc, .{
            .child_table_id = scope.child_table_id,
            .child_table_name = child_name,
            .constraint_name = constraint_name,
            .active_generation = scope.active_generation,
            .source_scope_digest = digest,
        });
    }
    stable_sort.sort(SourceGenerationAdmissionSummaryEntry, entries.items, {}, struct {
        fn less(_: void, lhs: SourceGenerationAdmissionSummaryEntry, rhs: SourceGenerationAdmissionSummaryEntry) bool {
            const order = std.mem.order(u8, lhs.child_table_name, rhs.child_table_name);
            return order == .lt or (order == .eq and std.mem.order(u8, lhs.constraint_name, rhs.constraint_name) == .lt);
        }
    }.less);
    return try entries.toOwnedSlice(alloc);
}

pub fn sourceGenerationAdmissionSummaryDigest(namespace: doc_identity.Namespace, entries: []const SourceGenerationAdmissionSummaryEntry) ![32]u8 {
    if (entries.len > max_source_generation_admissions) return error.TooManySourceGenerationAdmissions;
    if (namespace.table_id == 0) return error.InvalidGenerationAdmission;
    var hash = std.crypto.hash.Blake3.init(.{});
    hash.update("antfly portable source generation admission summary v1");
    var number: [8]u8 = undefined;
    inline for (.{ namespace.table_id, namespace.shard_id, namespace.range_id }) |part| {
        std.mem.writeInt(u64, &number, part, .little);
        hash.update(&number);
    }
    std.mem.writeInt(u64, &number, @intCast(entries.len), .little);
    hash.update(&number);
    for (entries, 0..) |entry, i| {
        if (entry.child_table_id == 0 or entry.child_table_name.len == 0 or entry.constraint_name.len == 0 or
            entry.child_table_name.len > 256 or entry.constraint_name.len > 256 or
            (i != 0 and std.mem.order(u8, entries[i - 1].child_table_name, entry.child_table_name) != .lt and
                !(std.mem.eql(u8, entries[i - 1].child_table_name, entry.child_table_name) and
                    std.mem.order(u8, entries[i - 1].constraint_name, entry.constraint_name) == .lt)))
            return error.InvalidGenerationAdmission;
        std.mem.writeInt(u64, &number, entry.child_table_id, .little);
        hash.update(&number);
        std.mem.writeInt(u64, &number, entry.child_table_name.len, .little);
        hash.update(&number);
        hash.update(entry.child_table_name);
        std.mem.writeInt(u64, &number, entry.constraint_name.len, .little);
        hash.update(&number);
        hash.update(entry.constraint_name);
        hash.update(if (entry.active_generation) |generation| &generation else &(@as([16]u8, @splat(0))));
        hash.update(&entry.source_scope_digest);
    }
    var digest: [32]u8 = undefined;
    hash.final(&digest);
    return digest;
}

/// Bounded proof-only records from an already validated, pinned portable
/// decoder. The artifact order follows the physical keyspace; descriptors are
/// independently sorted by logical child/constraint for manifest comparison.
pub const SourceGenerationAdmissionProofPage = struct {
    arena: std.heap.ArenaAllocator,
    entries: []SourceGenerationAdmissionSummaryEntry,
    artifacts: []backup_codec.KeyValueEntry,

    pub fn deinit(self: *@This()) void {
        self.arena.deinit();
        self.* = undefined;
    }
};

pub fn sourceGenerationAdmissionProofPageAlloc(alloc: Allocator, read: *DocStore.Txn, namespace: doc_identity.Namespace) !SourceGenerationAdmissionProofPage {
    const admission = @import("db/relational/integrity/generation_admission.zig");
    const topology = @import("db/relational/integrity/topology.zig");
    const stored_namespace = try doc_identity.loadNamespaceTxn(read) orelse return error.RestoreSourceProofMissing;
    if (!stored_namespace.eql(namespace)) return error.RestoreSourceProofMissing;
    const cohort_bytes = read.get(cohort_proof_key) catch |err| switch (err) {
        error.NotFound => return error.RestoreSourceProofMissing,
        else => return err,
    };
    if (cohort_bytes.len != 168 or std.mem.allEqual(u8, cohort_bytes[136..168], 0))
        return error.RestoreSourceProofMissing;
    const fence = topology.Fence.decode(cohort_bytes[0..136]) catch return error.RestoreSourceProofMissing;
    if (fence.role != .backup_snapshot or !fence.namespace.eql(namespace))
        return error.RestoreSourceProofMissing;

    var arena = std.heap.ArenaAllocator.init(alloc);
    errdefer arena.deinit();
    const owned = arena.allocator();
    var entries: std.ArrayListUnmanaged(SourceGenerationAdmissionSummaryEntry) = .empty;
    var artifacts: std.ArrayListUnmanaged(backup_codec.KeyValueEntry) = .empty;
    var cursor = try read.openCursor();
    defer cursor.close();
    var item = try cursor.seekAtOrAfter(source_generation_admission_prefix);
    while (item) |record| : (item = try cursor.next()) {
        if (!std.mem.startsWith(u8, record.key, source_generation_admission_prefix)) break;
        if (entries.items.len >= max_source_generation_admissions or
            record.key.len != source_generation_admission_prefix.len + 32)
            return error.RestoreSourceProofMissing;
        const scope = admission.Scope.decode(record.value) catch return error.RestoreSourceProofMissing;
        const raw_key = try admission.scopeKey(scope.child_table_name, scope.constraint_name);
        const canonical_value = try scope.encode(owned);
        if (scope.phase != .active or
            !std.mem.eql(u8, record.key[source_generation_admission_prefix.len..], raw_key[admission.prefix.len..]) or
            !std.mem.eql(u8, record.value, canonical_value))
            return error.RestoreSourceProofMissing;
        var scope_digest: [32]u8 = undefined;
        std.crypto.hash.Blake3.hash(record.value, &scope_digest, .{});
        try entries.append(owned, .{
            .child_table_id = scope.child_table_id,
            .child_table_name = try owned.dupe(u8, scope.child_table_name),
            .constraint_name = try owned.dupe(u8, scope.constraint_name),
            .active_generation = scope.active_generation,
            .source_scope_digest = scope_digest,
        });
        try artifacts.append(owned, .{
            .key = try owned.dupe(u8, record.key),
            .value = canonical_value,
        });
    }
    stable_sort.sort(SourceGenerationAdmissionSummaryEntry, entries.items, {}, struct {
        fn less(_: void, lhs: SourceGenerationAdmissionSummaryEntry, rhs: SourceGenerationAdmissionSummaryEntry) bool {
            const order = std.mem.order(u8, lhs.child_table_name, rhs.child_table_name);
            return order == .lt or (order == .eq and std.mem.order(u8, lhs.constraint_name, rhs.constraint_name) == .lt);
        }
    }.less);
    // Also rejects duplicate logical keys, including a corrupted decoder
    // whose physical keys differ despite naming the same scope.
    _ = sourceGenerationAdmissionSummaryDigest(namespace, entries.items) catch return error.RestoreSourceProofMissing;
    const owned_entries = try entries.toOwnedSlice(owned);
    const owned_artifacts = try artifacts.toOwnedSlice(owned);
    return .{
        .arena = arena,
        .entries = owned_entries,
        .artifacts = owned_artifacts,
    };
}

const ResolutionArtifactRef = struct {
    doc_key: []u8,
    artifact_name: []u8,

    pub fn deinit(self: *ResolutionArtifactRef, alloc: Allocator) void {
        alloc.free(self.doc_key);
        alloc.free(self.artifact_name);
        self.* = undefined;
    }
};

// ============================================================================
// Export
// ============================================================================

const PortableObject = struct {
    block_type: backup_codec.BlockType,
    size_bytes: u64,
    sha256: [std.crypto.hash.sha2.Sha256.digest_length]u8,
    path_buffer: [48]u8,
    path_len: u8,

    fn logicalPath(self: *const @This()) []const u8 {
        return self.path_buffer[0..self.path_len];
    }
};

const PortableBlob = struct {
    sha256: [std.crypto.hash.sha2.Sha256.digest_length]u8,
    size_bytes: u64,
};

const PrimaryInspection = struct {
    options: FileInspectionOptions,
    logical_bytes: u64 = 0,
    context: *anyopaque,
    visit: *const fn (*anyopaque, backup_codec.BlockType, []const u8) anyerror!void,
};

const PortableOutputMode = union(enum) {
    inspection: *PrimaryInspection,
    inventory: *std.ArrayListUnmanaged(PortableObject),
    bundle: struct {
        expected: []const PortableObject,
        next_ordinal: *usize,
        blobs: []const PortableBlob,
        included: []const bool,
        emitted: []bool,
        footer: *std.ArrayListUnmanaged(backup_bundle.FooterIndexEntry),
        /// Only authenticated replay may reuse the pinned inventory hash.
        trust_inventory_digest: bool,
    },
};

/// Portable rows omit dependency state and history. Preserve evidence of
/// missing permissions before those keys disappear from the logical image.
const ExportAudienceAudit = struct {
    observed: context_dependency.RestoredProducers = .{},
    missing: std.StringArrayHashMapUnmanaged(void) = .empty,
    bytes: usize = 0,

    fn deinit(self: *@This(), alloc: Allocator) void {
        self.observed.deinit(alloc);
        for (self.missing.keys()) |key| alloc.free(key);
        self.missing.deinit(alloc);
    }

    fn observe(self: *@This(), alloc: Allocator, scan: *DocStore.Txn, key: []const u8, value: []const u8) !void {
        var previous = self.observed.names.count();
        if (!try self.observed.observe(alloc, key)) {
            self.observed.deinit(alloc);
            self.observed = .{};
            previous = 0;
            if (!try self.observed.observe(alloc, key)) return error.BackupExpansionLimitExceeded;
        }
        try self.observed.recordHistory(alloc, value, .original);
        const fence = try self.observed.observeFenceAlloc(alloc, scan, previous) orelse return;
        errdefer alloc.free(fence);
        if (self.missing.contains(fence) or try scan.contains(fence)) {
            alloc.free(fence);
            return;
        }
        // Bound exceptional metadata even if every document names a different
        // retired producer. Never truncate access requirements to fit.
        self.bytes += fence.len + 64;
        if (self.bytes > 16 * 1024 * 1024) return error.BackupExpansionLimitExceeded;
        try self.missing.putNoClobber(alloc, fence, {});
    }
};

const PortableOutput = struct {
    audience_audit: ?*ExportAudienceAudit = null,
    missing_audiences: []const []const u8 = &.{},
    cancellation: @import("antfly_cancellation").CancellationToken = .none,
    alloc: Allocator,
    writer: ?*std.Io.Writer = null,
    mode: PortableOutputMode,
    scratch: ?*ExportScratch = null,
    bytes_written: u64 = 0,
    max_bytes: u64 = std.math.maxInt(u64),
    min_reader_version: u32 = 2,
    bundle_offset: u64 = 0,
    stats: ?*ExportStats = null,
    source_generation_admission_count: u32 = 0,

    source_certificate: ?*source_snapshot.Builder = null,

    fn chargeBytes(self: *PortableOutput, bytes: usize) !void {
        if (bytes > self.max_bytes - self.bytes_written) return error.BackupExpansionLimitExceeded;
        self.bytes_written += bytes;
    }

    fn writeHeader(self: *PortableOutput, header: backup_codec.FileHeader) !void {
        // AFB2 owns the physical file header. Keep the logical AFB1 header in
        // the byte count so portable file-footer accounting remains stable
        // across the inventory and emission passes.
        try self.chargeBytes(backup_codec.header_size);
        switch (self.mode) {
            .inventory => if (self.writer) |writer| try backup_codec.writeHeaderTo(writer, header),
            .inspection, .bundle => {},
        }
    }

    fn writeBlock(self: *PortableOutput, block_type: backup_codec.BlockType, payload: []const u8) !void {
        try self.cancellation.check();
        if (self.source_certificate) |builder| try builder.addBlock(@backingInt(block_type), payload);
        try self.chargeBytes(backup_codec.block_envelope_overhead + payload.len);
        switch (self.mode) {
            .inspection => |inspection| {
                try chargeInspectionBlock(self.alloc, inspection.options, &inspection.logical_bytes, block_type, payload, false);
                try inspection.visit(inspection.context, block_type, payload);
            },
            .inventory => |objects| {
                var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
                std.crypto.hash.sha2.Sha256.hash(payload, &digest, .{});
                if (objects.items.len >= backup_bundle.max_objects) return error.BackupManifestTooLarge;
                var object: PortableObject = .{
                    .block_type = block_type,
                    .size_bytes = payload.len,
                    .sha256 = digest,
                    .path_buffer = undefined,
                    .path_len = 0,
                };
                const path = try std.fmt.bufPrint(&object.path_buffer, "portable/{d:0>8}.block", .{objects.items.len});
                object.path_len = @intCast(path.len);
                try objects.ensureUnusedCapacity(self.alloc, 1);
                if (self.scratch) |scratch| {
                    const next = std.math.add(usize, scratch.length, payload.len) catch return error.BackupExpansionLimitExceeded;
                    if (next > ExportScratch.maxLogicalLength(self.max_bytes)) return error.BackupExpansionLimitExceeded;
                    try scratch.append(payload);
                } else if (self.writer) |writer| try backup_codec.writeBlockTo(writer, block_type, payload);
                objects.appendAssumeCapacity(object);
            },
            .bundle => |state| {
                if (state.next_ordinal.* >= state.expected.len) return error.NonDeterministicBackupCapture;
                const ordinal = state.next_ordinal.*;
                const expected = state.expected[ordinal];
                if (expected.block_type != block_type or expected.size_bytes != payload.len)
                    return error.NonDeterministicBackupCapture;
                const digest = expected.sha256;
                if (!state.trust_inventory_digest) {
                    var observed: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
                    std.crypto.hash.sha2.Sha256.hash(payload, &observed, .{});
                    if (!std.crypto.timing_safe.eql(@TypeOf(digest), digest, observed))
                        return error.NonDeterministicBackupCapture;
                }
                const blob_index = portableBlobIndex(state.blobs, digest) orelse
                    return error.NonDeterministicBackupCapture;
                state.next_ordinal.* += 1;
                if (state.emitted[blob_index] or !state.included[blob_index]) return;
                state.emitted[blob_index] = true;
                const sink = self.writer orelse return error.InvalidBackupWriter;
                try state.footer.append(self.alloc, .{
                    .sha256 = digest,
                    .header_offset = self.bundle_offset,
                    .stored_size_bytes = payload.len,
                });
                const digest_hex = std.fmt.bytesToHex(digest, .lower);
                const blob_path = try std.fmt.allocPrint(self.alloc, "blobs/{s}", .{digest_hex});
                defer self.alloc.free(blob_path);
                const header_payload = try backup_bundle.encodeBlobHeaderAlloc(self.alloc, .{
                    .ordinal = @intCast(blob_index),
                    .logical_path = blob_path,
                    .role = "portable_blob",
                    .logical_size_bytes = payload.len,
                    .stored_size_bytes = payload.len,
                    .sha256 = digest,
                });
                defer self.alloc.free(header_payload);
                try backup_codec.writeBlockTo(sink, .blob_header, header_payload);
                self.bundle_offset += backup_codec.block_envelope_overhead + header_payload.len;
                var offset: usize = 0;
                while (offset < payload.len) {
                    const end = @min(payload.len, offset + backup_bundle.native_chunk_target_bytes);
                    const prefix = backup_bundle.blobChunkPrefix(@intCast(blob_index), offset);
                    const bytes = payload[offset..end];
                    try backup_codec.writeBlockPartsTo(sink, .blob_chunk, &.{ &prefix, bytes });
                    self.bundle_offset += backup_codec.block_envelope_overhead + prefix.len + bytes.len;
                    offset = end;
                }
            },
        }
    }
};

fn portableBlobIndex(blobs: []const PortableBlob, digest: [std.crypto.hash.sha2.Sha256.digest_length]u8) ?usize {
    var low: usize = 0;
    var high: usize = blobs.len;
    while (low < high) {
        const mid = low + (high - low) / 2;
        switch (std.mem.order(u8, &blobs[mid].sha256, &digest)) {
            .lt => low = mid + 1,
            .gt => high = mid,
            .eq => return mid,
        }
    }
    return null;
}

/// Export all portable data from the DocStore into AFB format.
/// The caller provides an allocator for temporary buffers. The output is
/// appended to `out`.
pub fn exportPortable(alloc: Allocator, store: *DocStore, out: *ArrayList(u8)) !void {
    if (comptime @import("engine_selection.zig").enabled) return @import("antfly_source_root").antfly_sources.storage_engine.call("portableExport", .{ alloc, store, out });
    var allocating = std.Io.Writer.Allocating.fromArrayList(alloc, out);
    defer out.* = allocating.toArrayList();
    try exportPortableToWriter(alloc, store, &allocating.writer);
}

pub fn exportPortableToWriter(alloc: Allocator, store: *DocStore, sink_writer: *std.Io.Writer) !void {
    return try exportPortableToWriterWithOptions(alloc, store, sink_writer, .{});
}

pub const ExportStats = struct {
    snapshot_passes: u64 = 0,
    data_cursor_entries: u64 = 0,
    excluded_namespace_seeks: u64 = 0,
};

pub const cohort_proof_key = "\x00\x00__metadata__:portable_cohort";
pub const source_copy_proof_key = "\x00\x00__metadata__:portable_source_copy";
pub const source_integrity_key = "\x00\x00__metadata__:portable_source_integrity";
pub const source_integrity_catalog_key = "\x00\x00__metadata__:portable_source_integrity_catalog";
pub const source_integrity_activation_key = "\x00\x00__metadata__:portable_source_integrity_activation";
/// This is a logical source decoder artifact, not a table backup. Its expected
/// proof is supplied only by the authenticated online copy plan; ordinary
/// restore must reject it rather than silently drop routed enforcement state.
pub const SourceCopyProof = struct {
    scope: @import("db/online_source_contract.zig").Scope,
    applied_index: u64,
    retained_start: u64,
    pub const encoded_size = @import("db/online_source_contract.zig").scope_encoded_size + 16;
    pub fn encode(self: SourceCopyProof) ![encoded_size]u8 {
        if (self.applied_index == 0) return error.SourceSnapshotCutMismatch;
        const cut_offset = @import("db/online_source_contract.zig").scope_encoded_size;
        var bytes: [encoded_size]u8 = undefined;
        @memcpy(bytes[0..cut_offset], &try self.scope.encode());
        std.mem.writeInt(u64, bytes[cut_offset..][0..8], self.applied_index, .little);
        std.mem.writeInt(u64, bytes[cut_offset + 8 ..][0..8], self.retained_start, .little);
        return bytes;
    }
};
pub const CohortProof = struct {
    seal: @import("db/native_backup_seal.zig").Handle,
    namespace: doc_identity.Namespace,
    /// Export-only commitment from the verified seal. The original proof
    /// already binds the entire seal, including this field.
    row_policy_digest: ?[32]u8 = null,

    pub fn encode(self: CohortProof) ![168]u8 {
        if (self.seal.fence.role != .backup_snapshot or !self.namespace.eql(self.seal.fence.namespace) or std.mem.allEqual(u8, &self.seal.digest, 0)) return error.BackupIntegrityFailure;
        var bytes: [168]u8 = undefined;
        @memcpy(bytes[0..136], &try self.seal.fence.encode());
        @memcpy(bytes[136..], &self.seal.digest);
        return bytes;
    }
};

pub const ExportOptions = struct {
    /// A whole-file Lite backup may use this single-table format only if the
    /// pinned root has no other tables. Server table exports have their own scope.
    require_single_embedded_table: bool = false,
    /// Observer only, not admission authority. The caller must bind this cut
    /// to the exact immutable source being exported. A missing pin must never
    /// fall back to a live export under an old cut. The output remains null on
    /// cancellation or incomplete output and is published only after success.
    source_certificate: ?struct { cut: source_snapshot.Cut, output: *?source_snapshot.Certificate } = null,
    /// Only export a verified immutable native cohort seal, never a live root.
    /// The proof travels with logical rows; routed enforcement keys do not.
    cohort: ?CohortProof = null,
    /// Returned only after a complete export, from the exact pinned read
    /// transaction that supplied the AFB blocks. The caller owns the slice.
    source_generation_summary_output: ?struct {
        alloc: Allocator,
        output: *?[]SourceGenerationAdmissionSummaryEntry,
    } = null,
    source_copy: ?SourceCopyProof = null,
    cancellation: @import("antfly_cancellation").CancellationToken = .none,
    stats: ?*ExportStats = null,
    header_backup_id: [16]u8 = @as([16]u8, @splat(0)),
    backup_id: []const u8 = "",
    table_name: []const u8 = "",
    created_at_unix_ns: i64 = 0,
    capture: backup_bundle.CaptureMode = .full,
    /// Permit one snapshot scan by supplying placement for authenticated
    /// scratch. The limit applies to both logical bytes and sealed disk bytes.
    /// Without placement the exporter scans the same pinned snapshot twice.
    /// Both modes add one pass if inventory discovers missing audiences.
    spool: ?struct { io: std.Io, directory: []const u8, max_bytes: u64 = std.math.maxInt(u64) } = null,
};

/// An ordered primary export must match the caller's exact namespace and
/// document receipt. A null receipt denotes an owner with no applied rows.
pub const OrderedPrimaryCut = struct {
    namespace: doc_identity.Namespace,
    receipt: ?db_types.OrderedApplyReceipt,

    pub fn require(self: OrderedPrimaryCut, read: *DocStore.Txn) !void {
        const namespace = (try doc_identity.loadNamespaceTxn(read)) orelse return error.IdentityNamespaceMismatch;
        if (!namespace.eql(self.namespace)) return error.IdentityNamespaceMismatch;
        const stored = read.get(&internal_keys.ordered_document_applied_entry_key) catch |err| switch (err) {
            error.NotFound => {
                if (self.receipt == null) return;
                return error.SourceSnapshotCutMismatch;
            },
            else => return err,
        };
        if (stored.len != 16) return error.CorruptOrderedApplyReceipt;
        const term = std.mem.readInt(u64, stored[0..8], .little);
        const index = std.mem.readInt(u64, stored[8..16], .little);
        if (term == 0 or index == 0) return error.CorruptOrderedApplyReceipt;
        const expected = self.receipt orelse return error.SourceSnapshotCutMismatch;
        if (expected.term != term or expected.index != index) return error.SourceSnapshotCutMismatch;
    }
};

pub fn exportPortableToWriterWithOptions(
    alloc: Allocator,
    store: *DocStore,
    sink_writer: *std.Io.Writer,
    options: ExportOptions,
) !void {
    if (comptime @import("engine_selection.zig").enabled) return @import("antfly_source_root").antfly_sources.storage_engine.call("portableExportToWriterWithOptions", .{ alloc, store, sink_writer, options });
    return exportPortableFrom(alloc, .{ .store = store }, sink_writer, options);
}

pub fn exportPinnedPrimaryToWriter(
    alloc: Allocator,
    scan: *DocStore.Txn,
    sink_writer: *std.Io.Writer,
    table: []const u8,
    backup_id: []const u8,
    cancellation: @import("antfly_cancellation").CancellationToken,
) !void {
    return exportPortableFrom(alloc, .{ .pinned = scan }, sink_writer, .{
        .table_name = table,
        .backup_id = backup_id,
        .cancellation = cancellation,
    });
}

fn exportPortableFrom(
    alloc: Allocator,
    source: union(enum) { store: *DocStore, pinned: *DocStore.Txn },
    sink_writer: *std.Io.Writer,
    options: ExportOptions,
) !void {
    var certificate_builder: ?source_snapshot.Builder = null;
    if (options.source_generation_summary_output) |output| output.output.* = null;
    if (options.source_copy != null and (options.cohort != null or options.source_certificate == null)) return error.InvalidBackupRequest;
    if (options.source_generation_summary_output != null and options.cohort == null) return error.InvalidBackupRequest;
    if (options.source_certificate) |certificate| {
        certificate.output.* = null;
        certificate_builder = try source_snapshot.Builder.init(certificate.cut);
    }
    const snapshot_mode: backup_bundle.SnapshotMode = switch (options.capture) {
        .full => .full,
        .delta => |base| blk: {
            try base.validate(alloc);
            if (base.manifest.representation != .portable or
                !std.mem.eql(u8, options.backup_id, base.manifest.backup_id) or
                !std.mem.eql(u8, options.table_name, base.manifest.table_name))
                return error.BackupBaseMismatch;
            break :blk .delta;
        },
    };
    const parent_manifest_sha256: ?[]const u8 = switch (options.capture) {
        .full => null,
        .delta => |base| base.manifest_sha256,
    };
    var owned: ?DocStore.Txn = null;
    defer if (owned) |*txn| txn.abort();
    const scan = switch (source) {
        .store => |store| open: {
            owned = try store.beginReadTxn();
            break :open &owned.?;
        },
        .pinned => |txn| txn,
    };
    try @import("lite/embedded_catalog.zig").requireExportCoverage(alloc, scan, options.require_single_embedded_table);
    try @import("db/artifact_reconcile_intent.zig").requireAbsent(scan);
    const source_summary: ?[]SourceGenerationAdmissionSummaryEntry = if (options.source_generation_summary_output) |output|
        try sourceGenerationAdmissionSummaryTxnAlloc(output.alloc, scan, options.cohort.?)
    else
        null;
    errdefer if (source_summary) |entries| freeSourceGenerationAdmissionSummary(options.source_generation_summary_output.?.alloc, entries);
    if (options.source_certificate) |certificate| {
        const namespace = try doc_identity.loadNamespaceTxn(scan) orelse return error.IdentityNamespaceMismatch;
        if (!namespace.eql(certificate.cut.namespace)) return error.IdentityNamespaceMismatch;
        if (options.source_copy) |proof| {
            // The source admission clock is preserved separately from a
            // standby's local LSN. The pinned prepared record authenticates it.
            if (!proof.scope.fence.namespace.eql(certificate.cut.namespace) or proof.applied_index != certificate.cut.applied_index or proof.retained_start != certificate.cut.retained_start) return error.SourceSnapshotCutMismatch;
        } else {
            const marker = scan.get(&internal_keys.ordered_document_applied_entry_key) catch |err| switch (err) {
                error.NotFound => return error.SourceSnapshotCutMismatch,
                else => return err,
            };
            if (marker.len != 16 or std.mem.readInt(u64, marker[0..8], .little) == 0 or
                std.mem.readInt(u64, marker[8..16], .little) != certificate.cut.applied_index)
                return error.SourceSnapshotCutMismatch;
        }
        const retention = try @import("retained_effects.zig").load(scan) orelse {
            return error.SourceSnapshotCutMismatch;
        };
        const namespace_bytes = try scan.get(&internal_keys.identity_namespace_key);
        if (!std.mem.eql(u8, &retention.namespace, namespace_bytes) or retention.latest != certificate.cut.retained_start) {
            return error.SourceSnapshotCutMismatch;
        }
    }

    var objects = std.ArrayListUnmanaged(PortableObject).empty;
    defer objects.deinit(alloc);
    var audit: ExportAudienceAudit = .{};
    defer audit.deinit(alloc);
    var inventory_out: PortableOutput = undefined;
    var scratch: ?ExportScratch = null;
    defer if (scratch) |*file| file.deinit();
    // AFB2 requires metadata before rows. Discover missing audiences during
    // inventory and rebuild only affected inventories from the same pin,
    // before writing a byte to the sink. Never reuse a scratch encryption key.
    while (true) {
        inventory_out = .{
            .alloc = alloc,
            .mode = .{ .inventory = &objects },
            .stats = options.stats,
            .cancellation = options.cancellation,
            .audience_audit = if (options.source_copy == null and audit.missing.count() == 0) &audit else null,
            .missing_audiences = audit.missing.keys(),
        };
        if (certificate_builder) |*builder| inventory_out.source_certificate = builder;
        if (options.spool) |spool| {
            scratch = try ExportScratch.create(alloc, spool.io, spool.directory);
            inventory_out.scratch = &scratch.?;
            inventory_out.max_bytes = spool.max_bytes;
        }
        try exportPortableSnapshot(alloc, scan, &inventory_out, options.cohort, options.source_copy);
        if (inventory_out.audience_audit == null or audit.missing.count() == 0) break;
        objects.clearRetainingCapacity();
        if (scratch) |*file| file.deinit();
        scratch = null;
        if (options.source_certificate) |certificate| certificate_builder = try source_snapshot.Builder.init(certificate.cut);
    }

    const descriptors = try alloc.alloc(backup_bundle.ObjectDescriptor, objects.items.len);
    defer alloc.free(descriptors);
    var digest_strings = try alloc.alloc([std.crypto.hash.sha2.Sha256.digest_length * 2]u8, objects.items.len);
    defer alloc.free(digest_strings);
    var largest_payload: usize = 0;
    for (objects.items, 0..) |*object, index| {
        largest_payload = @max(largest_payload, @as(usize, @intCast(object.size_bytes)));
        digest_strings[index] = std.fmt.bytesToHex(object.sha256, .lower);
        descriptors[index] = .{
            .logical_path = object.logicalPath(),
            .role = @tagName(object.block_type),
            .size_bytes = object.size_bytes,
            .sha256 = &digest_strings[index],
        };
    }
    var unique_blobs = std.ArrayListUnmanaged(PortableBlob).empty;
    defer unique_blobs.deinit(alloc);
    try unique_blobs.ensureTotalCapacity(alloc, objects.items.len);
    for (objects.items) |object| unique_blobs.appendAssumeCapacity(.{
        .sha256 = object.sha256,
        .size_bytes = object.size_bytes,
    });
    stable_sort.sort(PortableBlob, unique_blobs.items, {}, struct {
        fn lessThan(_: void, lhs: PortableBlob, rhs: PortableBlob) bool {
            return std.mem.order(u8, &lhs.sha256, &rhs.sha256) == .lt;
        }
    }.lessThan);
    var unique_len: usize = 0;
    for (unique_blobs.items) |candidate| {
        if (unique_len > 0 and std.mem.eql(u8, &unique_blobs.items[unique_len - 1].sha256, &candidate.sha256)) {
            if (unique_blobs.items[unique_len - 1].size_bytes != candidate.size_bytes)
                return error.NonDeterministicBackupCapture;
            continue;
        }
        unique_blobs.items[unique_len] = candidate;
        unique_len += 1;
    }
    unique_blobs.items.len = unique_len;
    const blob_descriptors = try alloc.alloc(backup_bundle.BlobDescriptor, unique_blobs.items.len);
    defer alloc.free(blob_descriptors);
    var blob_digest_strings = try alloc.alloc([std.crypto.hash.sha2.Sha256.digest_length * 2]u8, unique_blobs.items.len);
    defer alloc.free(blob_digest_strings);
    for (unique_blobs.items, 0..) |blob, index| {
        blob_digest_strings[index] = std.fmt.bytesToHex(blob.sha256, .lower);
        blob_descriptors[index] = .{
            .sha256 = &blob_digest_strings[index],
            .logical_size_bytes = blob.size_bytes,
            .stored_size_bytes = blob.size_bytes,
            .included = switch (options.capture) {
                .full => true,
                .delta => |base| !base.containsBlob(&blob_digest_strings[index]),
            },
        };
    }
    const manifest = try backup_bundle.encodeManifestAlloc(alloc, .{
        .backup_id = options.backup_id,
        .table_name = options.table_name,
        .representation = .portable,
        .mode = snapshot_mode,
        .parent_manifest_sha256 = parent_manifest_sha256,
        .created_at_unix_ns = options.created_at_unix_ns,
        .compatibility = .{
            .min_afb_reader = @max(inventory_out.min_reader_version, if (options.source_copy != null)
                backup_bundle.source_proof_reader_version
            else if (inventory_out.source_generation_admission_count != 0)
                backup_bundle.source_generation_admission_reader_version
            else
                backup_bundle.base_afb_reader_version),
            .storage_engine = "logical",
        },
        .objects = descriptors,
        .blobs = blob_descriptors,
    });
    defer alloc.free(manifest);

    try backup_codec.writeHeaderTo(sink_writer, .{
        .format_version = backup_codec.format_version,
        .flags = 0,
        .created_at_ns = options.created_at_unix_ns,
        .backup_id = options.header_backup_id,
        .table_count = 1,
        .shard_count = 1,
    });
    try backup_codec.writeBlockTo(sink_writer, .bundle_manifest, manifest);

    var footer = std.ArrayListUnmanaged(backup_bundle.FooterIndexEntry).empty;
    defer footer.deinit(alloc);
    var next_ordinal: usize = 0;
    const emitted = try alloc.alloc(bool, unique_blobs.items.len);
    defer alloc.free(emitted);
    @memset(emitted, false);
    const included = try alloc.alloc(bool, blob_descriptors.len);
    defer alloc.free(included);
    for (blob_descriptors, 0..) |blob, index| included[index] = blob.included;
    var bundle_out: PortableOutput = .{
        .missing_audiences = audit.missing.keys(),
        .cancellation = options.cancellation,
        .alloc = alloc,
        .writer = sink_writer,
        .mode = .{ .bundle = .{
            .expected = objects.items,
            .next_ordinal = &next_ordinal,
            .blobs = unique_blobs.items,
            .included = included,
            .emitted = emitted,
            .footer = &footer,
            .trust_inventory_digest = options.spool != null,
        } },
        .bundle_offset = backup_codec.header_size + backup_codec.block_envelope_overhead + manifest.len,
        .stats = options.stats,
        .source_generation_admission_count = if (options.spool != null) inventory_out.source_generation_admission_count else 0,
    };
    if (scratch) |*file| {
        var offset: usize = 0;
        const buffer = try alloc.alloc(u8, largest_payload);
        defer {
            std.crypto.secureZero(u8, buffer);
            alloc.free(buffer);
        }
        for (objects.items) |object| {
            try options.cancellation.check();
            const length: usize = @intCast(object.size_bytes);
            const payload = buffer[0..length];
            try file.read(offset, payload);
            try bundle_out.writeBlock(object.block_type, payload);
            offset += length;
        }
        if (offset != file.length) return error.NonDeterministicBackupCapture;
    } else {
        try exportPortableSnapshot(alloc, scan, &bundle_out, options.cohort, options.source_copy);
        if (bundle_out.source_generation_admission_count != inventory_out.source_generation_admission_count)
            return error.NonDeterministicBackupCapture;
    }
    if (next_ordinal != objects.items.len) return error.NonDeterministicBackupCapture;
    const footer_payload = try backup_bundle.encodeFooterIndexAlloc(alloc, footer.items);
    defer alloc.free(footer_payload);
    const footer_offset = bundle_out.bundle_offset;
    try backup_codec.writeBlockTo(sink_writer, .footer_index, footer_payload);
    const trailer = backup_bundle.encodeTrailer(.{
        .footer_offset = footer_offset,
        .footer_payload_size = footer_payload.len,
    });
    try sink_writer.writeAll(&trailer);
    try options.cancellation.check();
    if (options.source_certificate) |certificate| certificate.output.* = try certificate_builder.?.finish();
    if (options.source_generation_summary_output) |output| output.output.* = source_summary;
}

/// Skip entire nonportable namespaces, not individual derived payloads. Keep
/// all other binary/legacy graph key ranges intact. At most the first cursor
/// entry in each excluded namespace is inspected before seeking past it.
fn nextPortableDataEntry(cursor: anytype, initial: anytype, stats: ?*ExportStats) !@TypeOf(initial) {
    var entry = initial;
    const exclusions = .{
        .{ relational_index_records.forward_namespace, "\x00\x00R\x03" },
        .{ relational_index_records.ownership_namespace, "\x00\x00R\x03" },
        .{ internal_keys.relational_columnar_prefix, "\x00\x00__columnar__;" },
        .{ "\x00\x00__graph_incoming__:", "\x00\x00__graph_incoming__;" },
        .{ "\x00\x00__graph_retirement__:", "\x00\x00__graph_retirement__;" },
        .{ "\x00\x00__graph_stage__:", "\x00\x00__graph_stage__;" },
        .{ portable_metadata_prefix, "\x00\x00__metadata__;" },
        .{ &[_]u8{internal_keys.replay_namespace}, &[_]u8{internal_keys.replay_namespace + 1} },
    };
    while (entry) |kv| {
        if (stats) |s| s.data_cursor_entries += 1;
        var skipped = false;
        inline for (exclusions) |range| {
            if (!skipped and std.mem.startsWith(u8, kv.key, range[0])) {
                entry = try cursor.seekAtOrAfter(range[1]);
                if (stats) |s| s.excluded_namespace_seeks += 1;
                skipped = true;
            }
        }
        if (!skipped) return entry;
    }
    return null;
}

test "portable backup namespace seeks preserve adjacent binary and legacy keys" {
    const Cursor = struct {
        const Entry = struct { key: []const u8 };
        const entries = [_][]const u8{
            "\x00\x00__columnar__9:i:x:out:t:y:o",
            internal_keys.relational_columnar_prefix ++ "blocks:a",
            internal_keys.relational_columnar_prefix ++ "dirty:z",
            "\x00\x00__columnar__;:i:x:out:t:y:o",
            "\x00\x00__graph_incoming__9:legacy",
            internal_keys.graph_incoming_ready_key,
            internal_keys.graph_incoming_prefix ++ "edge:a",
            internal_keys.graph_incoming_prefix ++ "edge:z",
            "\x00\x00__graph_incoming__;adjacent",
            "\x00\x00__graph_retirement__9:legacy",
            internal_keys.graph_retirement_count_key,
            internal_keys.graph_retirement_ref_prefix ++ "a",
            internal_keys.graph_retirement_ref_prefix ++ "z",
            "\x00\x00__graph_retirement__;adjacent",
            portable_metadata_prefix ++ "schema",
            "\x00\x00__metadata__;neighbor",
            "\x01row",
            "\x02replay:a",
            "\x02replay:z",
            "\x03identity",
            "legacy:i:x:out:t:y:o",
        };
        index: usize = 0,
        fn current(self: *@This()) ?Entry {
            return if (self.index < entries.len) .{ .key = entries[self.index] } else null;
        }
        fn next(self: *@This()) !?Entry {
            self.index += 1;
            return self.current();
        }
        fn seekAtOrAfter(self: *@This(), key: []const u8) !?Entry {
            while (self.index < entries.len and std.mem.order(u8, entries[self.index], key) == .lt) self.index += 1;
            return self.current();
        }
    };
    const expected = [_]usize{ 0, 3, 4, 8, 9, 13, 15, 16, 19, 20 };
    var cursor: Cursor = .{};
    var stats: ExportStats = .{};
    var entry = try nextPortableDataEntry(&cursor, cursor.current(), &stats);
    for (expected) |index| {
        try std.testing.expectEqualStrings(Cursor.entries[index], entry.?.key);
        entry = try nextPortableDataEntry(&cursor, try cursor.next(), &stats);
    }
    try std.testing.expect(entry == null);
    try std.testing.expectEqual(@as(u64, 5), stats.excluded_namespace_seeks);
    try std.testing.expectEqual(@as(u64, 15), stats.data_cursor_entries);
}

fn exportSourceProofs(alloc: Allocator, scan: *DocStore.Txn, out: *PortableOutput, range: @import("byte_range.zig").ByteRange, namespace: [24]u8) !void {
    const publication = @import("db/artifact_publication.zig");
    const active = (try publication.authority(scan)) orelse return;
    if (!std.mem.eql(u8, &active.namespace, &namespace)) return error.SourceSnapshotCutMismatch;
    const scoped = try std.mem.concat(alloc, u8, &.{ producer_provenance.prefix, &active.namespace });
    defer alloc.free(scoped);
    var cursor = try scan.openPhysicalCursorAdapter();
    defer cursor.close();
    var batch: std.ArrayListUnmanaged(backup_codec.KeyValueEntry) = .empty;
    defer deinitKeyValueBatch(alloc, &batch);
    var batch_bytes: usize = 4;
    var emitted = false;
    var entry = try cursor.seekAtOrAfter(scoped);
    while (entry) |item| : (entry = try cursor.next()) {
        if (!std.mem.startsWith(u8, item.key, scoped)) break;
        try out.cancellation.check();
        if (item.key.len != scoped.len + 32) return error.SourceSnapshotCorrupt;
        const digest: publication.Digest = item.key[scoped.len..][0..32].*;
        var proof = producer_provenance.decodeBorrowed(alloc, item.value) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.SourceSnapshotCorrupt,
        };
        defer proof.deinit();
        if (!std.mem.eql(u8, &proof.proof.publication_digest, &digest)) return error.SourceSnapshotCorrupt;
        const selected = try producer_provenance.selectedSourceBitmapAlloc(alloc, scan, active, range, proof.proof) orelse continue;
        defer alloc.free(selected);
        const value = try source_proof_batch.encodeValueAlloc(alloc, selected, item.value);
        var value_owned = true;
        errdefer if (value_owned) alloc.free(value);
        if (batch.items.len != 0 and (batch_bytes +| 40 +| value.len > batch_target_bytes or batch_bytes +| 40 +| value.len > source_proof_batch.max_bytes or batch.items.len == source_proof_batch.max_entries)) {
            try flushKeyValueBlock(alloc, out, &batch, .source_proof_batch);
            emitted = true;
            batch_bytes = 4;
        }
        const owned_digest = try alloc.dupe(u8, &digest);
        var digest_owned = true;
        errdefer if (digest_owned) alloc.free(owned_digest);
        try batch.append(alloc, .{ .key = owned_digest, .value = value });
        value_owned = false;
        digest_owned = false;
        batch_bytes += 40 + value.len;
    }
    if (batch.items.len != 0) {
        try flushKeyValueBlock(alloc, out, &batch, .source_proof_batch);
        emitted = true;
    }
    if (!emitted) {
        // The empty certified block binds producer-authority capability even
        // when no output proof is selected at this immutable cut. Tail work
        // must not be mistaken for a proof-free source.
        const empty = [_]u8{ 0, 0, 0, 0 };
        try out.writeBlock(.source_proof_batch, &empty);
    }
}

/// Visit primary records for offline native inspection. This mode has no
/// archive writer and cannot emit a portable backup or a restore proof.
pub fn visitNativePrimaryForInspection(
    alloc: Allocator,
    read: *DocStore.Txn,
    options: FileInspectionOptions,
    context: anytype,
    comptime visit: anytype,
) !u64 {
    const Adapter = struct {
        fn run(opaque_context: *anyopaque, kind: backup_codec.BlockType, payload: []const u8) anyerror!void {
            const typed: @TypeOf(context) = @ptrCast(@alignCast(opaque_context));
            return visit(typed, kind, payload);
        }
    };
    var inspection: PrimaryInspection = .{ .options = options, .context = context, .visit = Adapter.run };
    var out: PortableOutput = .{ .alloc = alloc, .mode = .{ .inspection = &inspection }, .cancellation = options.cancellation };
    try exportPortableSnapshot(alloc, read, &out, null, null);
    return inspection.logical_bytes;
}

fn prepareSourceGraphTransfer(alloc: Allocator, scan: *DocStore.Txn, proof: SourceCopyProof) !@import("db/online_graph_artifacts.zig").Plan {
    const inventory = @import("db/artifact_inventory.zig");
    const progress = try @import("db/online_source.zig").status(scan, proof.scope);
    if (progress.admitted_applied_index != proof.applied_index or progress.start != proof.retained_start)
        return error.SourceSnapshotCutMismatch;
    const binding = progress.artifact_catalog orelse return error.OnlineMergeArtifactTailsUnsupported;
    const retention = (try @import("retained_effects.zig").load(scan)) orelse return error.SourceSnapshotCutMismatch;
    if (binding.effect_protocol < 15 or !retention.graph_artifacts) return error.OnlineMergeArtifactTailsUnsupported;
    try inventory.requireReady(alloc, scan, proof.scope.namespace(), binding);
    const catalog = try inventory.catalogs(scan);
    return @import("db/online_graph_artifacts.zig").Plan.init(alloc, catalog, binding, catalog, binding);
}

fn exportPortableSnapshot(alloc: Allocator, scan: *DocStore.Txn, out: *PortableOutput, cohort: ?CohortProof, source_copy: ?SourceCopyProof) !void {
    if (out.mode != .inspection) {
        // A merge source may export graph rows without the cycle ledger only
        // when its ordered admission proves that ledger stays on the receiver.
        const inventory = @import("db/artifact_inventory.zig");
        const online_source = @import("db/online_source.zig");
        // The pinned activation roster is recovery state even before the first
        // source fence. No merge enrollment can substitute for that pending job.
        if (try @import("../graph/dag_authority.zig").ActivationJobUpdate.hasPending(scan))
            return error.CoordinatedConstraintPortableBackupUnsupported;
        const dag_enrollment = if (source_copy) |proof| dag: {
            const progress = online_source.status(scan, proof.scope) catch |err| switch (err) {
                error.OnlineSourceScopeChanged => break :dag null,
                else => return err,
            };
            break :dag progress.dag_enrollment;
        } else null;
        if (dag_enrollment) |enrollment| {
            try online_source.requireDagEnrollment(alloc, scan, source_copy.?.scope, enrollment, .materialized);
        } else if (try inventory.requiresDagCohort(alloc, scan)) {
            return error.CoordinatedConstraintPortableBackupUnsupported;
        }
        // Pending jobs are local control state, not portable primary records.
        // Refuse the immutable cut rather than silently omitting their authority.
        {
            var cursor = try scan.openPhysicalCursorAdapter();
            defer cursor.close();
            for ([_][]const u8{ internal_keys.graph_endpoint_cleanup_prefix, internal_keys.graph_owner_replay_prefix }) |prefix| {
                if (try cursor.seekAtOrAfter(prefix)) |row| if (std.mem.startsWith(u8, row.key, prefix)) return error.StorageBusy;
            }
        }
    }

    const ranges = @import("db/range_state.zig");
    const source_range: ?@import("db/types.zig").ByteRange = if (source_copy != null) range: {
        const raw = scan.get(ranges.range_key) catch |err| switch (err) {
            error.NotFound => break :range .{ .start = "", .end = "" },
            else => return err,
        };
        break :range try ranges.decodeRangeAlloc(alloc, raw);
    } else null;
    defer if (source_range) |range| ranges.freeRange(alloc, range);
    if (source_copy) |proof| {
        _ = try proof.encode();
        const pending = try @import("source_pin_state.zig").load(scan) orelse {
            return error.SourceSnapshotCutMismatch;
        };
        if (!std.mem.eql(u8, &pending.namespace, &proof.scope.namespace()) or !std.mem.eql(u8, &pending.pin, &proof.scope.pin()) or pending.applied_index != proof.applied_index or pending.retained_start != proof.retained_start or !std.mem.eql(u8, &pending.scope_bytes, &try proof.scope.encode())) {
            return error.SourceSnapshotCutMismatch;
        }
    }
    const integrity_catalog = if (out.mode == .inspection) null else try requirePortableSnapshotAuthority(alloc, scan, cohort, source_copy);
    if (out.stats) |stats| stats.snapshot_passes += 1;
    const backup_id = @as([16]u8, @splat(0)); // zero UUID for now
    try out.writeHeader(.{
        .format_version = backup_codec.legacy_format_version,
        .flags = 0,
        .created_at_ns = 0, // timestamp filled by caller if needed
        .backup_id = backup_id,
        .table_count = 1,
        .shard_count = 1,
    });

    // Cluster manifest
    try out.writeBlock(.cluster_manifest, "{}");

    // Table manifest
    try out.writeBlock(.table_manifest, "{}");

    // Shard header
    const shard_hdr = try backup_codec.encodeShardHeader(alloc, .{
        .table_name = "",
        .shard_id = 0,
        .start_key = "",
        .end_key = "",
    });
    defer alloc.free(shard_hdr);
    try out.writeBlock(.shard_header, shard_hdr);

    // Classify and batch all keys
    var doc_batch = std.ArrayListUnmanaged(backup_codec.DocumentEntry).empty;
    defer {
        for (doc_batch.items) |entry| {
            alloc.free(entry.key);
            alloc.free(entry.value);
        }
        doc_batch.deinit(alloc);
    }
    var doc_batch_bytes: usize = 0;

    var identity_batch = std.ArrayListUnmanaged(backup_codec.KeyValueEntry).empty;
    defer deinitKeyValueBatch(alloc, &identity_batch);
    var identity_batch_bytes: usize = 0;

    var metadata_batch = std.ArrayListUnmanaged(backup_codec.KeyValueEntry).empty;
    defer deinitKeyValueBatch(alloc, &metadata_batch);
    var metadata_batch_bytes: usize = 0;
    var schema_cache: PortableArchiveValidation = .{
        .format_version = backup_codec.format_version,
        .snapshot = scan,
        .snapshot_alloc = alloc,
    };
    defer schema_cache.deinit(alloc);

    var chunk_batch = std.ArrayListUnmanaged(backup_codec.KeyValueEntry).empty;
    defer deinitKeyValueBatch(alloc, &chunk_batch);
    var chunk_batch_bytes: usize = 0;

    var artifact_batch = std.ArrayListUnmanaged(backup_codec.KeyValueEntry).empty;
    defer deinitKeyValueBatch(alloc, &artifact_batch);
    var artifact_batch_bytes: usize = 0;
    var lineage_batch: std.ArrayListUnmanaged(backup_codec.KeyValueEntry) = .empty;
    defer deinitKeyValueBatch(alloc, &lineage_batch);
    var lineage_batch_bytes: usize = 0;
    var lineage_reader: context_dependency.TxnReader(@TypeOf(scan.*)) = .{ .txn = scan };
    var producer_batch: backup_codec.KeyValueBatchWriter = .{};
    defer producer_batch.bytes.deinit(alloc);
    var source_artifact_batch: std.ArrayListUnmanaged(backup_codec.KeyValueEntry) = .empty;
    defer deinitKeyValueBatch(alloc, &source_artifact_batch);
    var source_artifact_bytes: usize = 0;
    var source_graph_plan: ?@import("db/online_graph_artifacts.zig").Plan = null;
    defer if (source_graph_plan) |*plan| plan.deinit();

    var relationship_batch = std.ArrayListUnmanaged(backup_codec.KeyValueEntry).empty;
    defer deinitKeyValueBatch(alloc, &relationship_batch);
    var relationship_batch_bytes: usize = 0;

    var resolution_batch = std.ArrayListUnmanaged(backup_codec.KeyValueEntry).empty;
    defer deinitKeyValueBatch(alloc, &resolution_batch);
    var resolution_batch_bytes: usize = 0;

    // An index can retain vectors from a previous configuration. A compact
    // batch has one width for every entry, so key it by both stream and width.
    var emb_batches: EmbeddingBatches = .empty;
    defer {
        var it = emb_batches.iterator();
        while (it.next()) |entry| {
            alloc.free(entry.key_ptr.artifact_name);
            entry.value_ptr.deinit(alloc);
        }
        emb_batches.deinit(alloc);
    }

    // Sparse embeddings keyed by index name
    var sparse_batches = std.StringHashMapUnmanaged(SparseBatch).empty;
    defer {
        var it = sparse_batches.iterator();
        while (it.next()) |entry| {
            alloc.free(entry.key_ptr.*);
            entry.value_ptr.deinit(alloc);
        }
        sparse_batches.deinit(alloc);
    }

    // Edges keyed by index name
    var edge_batches = std.StringHashMapUnmanaged(EdgeBatch).empty;
    defer {
        var eit = edge_batches.iterator();
        while (eit.next()) |entry| {
            alloc.free(entry.key_ptr.*);
            entry.value_ptr.deinit(alloc);
        }
        edge_batches.deinit(alloc);
    }
    var derived_batch_bytes: usize = 0;

    var counts = Counts{};
    if (source_copy) |proof| {
        const bytes = try proof.encode();
        const payload = try backup_codec.encodeKeyValueBatch(alloc, &.{.{ .key = source_copy_proof_key, .value = &bytes }});
        defer alloc.free(payload);
        try out.writeBlock(.metadata_batch, payload);
        if (integrity_catalog) |raw_catalog| {
            const catalog_mod = @import("db/relational/integrity/catalog.zig");
            var compiled = try catalog_mod.decode(alloc, raw_catalog);
            defer compiled.deinit();
            const activation = @import("db/relational/integrity/activation.zig");
            if (compiled.bindings.len != 0 and activation.hasActive(compiled)) {
                const catalog_digest = @import("db/relational/integrity/contract.zig").hash(raw_catalog);
                if (!std.mem.eql(u8, &catalog_digest, &proof.scope.fence.catalog_digest)) {
                    return error.SourceSnapshotCutMismatch;
                }
                try activation.requireReady(scan, compiled);
                const coverage = try scan.get(activation.key);
                var binding: [64]u8 = undefined;
                @memcpy(binding[0..32], &catalog_digest);
                @memcpy(binding[32..64], &activation.generationSet(compiled));
                const integrity_manifest = try backup_codec.encodeKeyValueBatch(alloc, &.{
                    .{ .key = source_integrity_key, .value = &binding },
                    .{ .key = source_integrity_catalog_key, .value = raw_catalog },
                    .{ .key = source_integrity_activation_key, .value = coverage },
                });
                defer alloc.free(integrity_manifest);
                try out.writeBlock(.metadata_batch, integrity_manifest);
            }
        }
    }
    if (cohort) |proof| {
        const bytes = try proof.encode();
        const payload = try backup_codec.encodeKeyValueBatch(alloc, &.{.{ .key = cohort_proof_key, .value = &bytes }});
        defer alloc.free(payload);
        try out.writeBlock(.metadata_batch, payload);
        if (proof.row_policy_digest) |expected| {
            const raw = try scan.get(policy_bundle.key);
            const catalog = try table_catalog.Catalog.decode(try scan.get(table_catalog.key));
            if (raw.len > policy_bundle.max_bytes or catalog.row_policy_phase != .active) return error.BackupIntegrityFailure;
            const policies = @import("../system_catalog/policies.zig");
            var parsed = try record_reader.parseFromSlice(policies.InstallSnapshot, alloc, raw, .{});
            defer parsed.deinit();
            try parsed.value.validateShape();
            if (parsed.value.table_id != proof.namespace.table_id or
                parsed.value.policy_generation != catalog.row_policy_generation or
                parsed.value.catalog_epoch != catalog.row_policy_catalog_epoch or
                (parsed.value.phase != .active and parsed.value.phase != .serving_install) or
                !std.mem.eql(u8, &expected, &try policies.restoreDigest(alloc, parsed.value)))
                return error.BackupIntegrityFailure;
            // Only a private cohort decoder may consume this metadata. Keep
            // candidate installs, principal proofs and source receipts out.
            const bundle = try backup_codec.encodeKeyValueBatch(alloc, &.{.{ .key = policy_bundle.key, .value = raw }});
            defer alloc.free(bundle);
            try out.writeBlock(.metadata_batch, bundle);
            out.min_reader_version = @max(out.min_reader_version, backup_bundle.protected_cohort_reader_version);
        }
    }

    // A sealed dependency-complete cohort may carry parent acceptance proof,
    // but it must not import the source's physical admission key verbatim: the
    // destination allocates new child IDs and constraint generations. Emit
    // canonical proof-only metadata, checked again by the v3 reader, for the
    // distributed activation barrier to remap after all rows validate.
    if (cohort != null) {
        const admission = @import("db/relational/integrity/generation_admission.zig");
        var proofs: std.ArrayListUnmanaged(backup_codec.KeyValueEntry) = .empty;
        defer deinitKeyValueBatch(alloc, &proofs);
        var proof_bytes: usize = 0;
        var admission_cursor = try scan.openCursor();
        defer admission_cursor.close();
        var accepted = try admission_cursor.seekAtOrAfter(admission.prefix);
        while (accepted) |item| : (accepted = try admission_cursor.next()) {
            if (!std.mem.startsWith(u8, item.key, admission.prefix)) break;
            try out.cancellation.check();
            if (out.source_generation_admission_count >= max_source_generation_admissions)
                return error.TooManySourceGenerationAdmissions;
            if (item.key.len != admission.prefix.len + 32) return error.InvalidGenerationAdmission;
            const scope = try admission.Scope.decode(item.value);
            if (scope.phase != .active or !std.mem.eql(u8, item.key, &try admission.scopeKey(scope.child_table_name, scope.constraint_name)))
                return error.InvalidGenerationAdmission;
            const canonical = try scope.encode(alloc);
            defer alloc.free(canonical);
            if (!std.mem.eql(u8, item.value, canonical)) return error.InvalidGenerationAdmission;
            const proof_key = try alloc.alloc(u8, source_generation_admission_prefix.len + 32);
            var pending = true;
            errdefer if (pending) alloc.free(proof_key);
            @memcpy(proof_key[0..source_generation_admission_prefix.len], source_generation_admission_prefix);
            @memcpy(proof_key[source_generation_admission_prefix.len..], item.key[admission.prefix.len..]);
            const proof_value = try alloc.dupe(u8, item.value);
            errdefer if (pending) alloc.free(proof_value);
            try proofs.append(alloc, .{ .key = proof_key, .value = proof_value });
            pending = false;
            proof_bytes += proof_key.len + item.value.len;
            out.source_generation_admission_count = std.math.add(u32, out.source_generation_admission_count, 1) catch return error.BackupManifestTooLarge;
            if (proof_bytes >= batch_target_bytes) {
                try flushMetadataBatch(alloc, out, &proofs);
                proof_bytes = 0;
            }
        }
        if (proofs.items.len != 0) try flushMetadataBatch(alloc, out, &proofs);
    }

    // Head precedes its one active immutable blob in the manifest, regardless
    // of store key order. Retired blobs are not runtime definitions and must
    // not make backup memory/size grow with catalog churn.
    if (try relational_index_catalog.load(alloc, scan)) |value| {
        var catalog = value;
        defer catalog.deinit();
        const key = relational_index_catalog.blobKey(catalog.head.blob_digest);
        const payload = try backup_codec.encodeKeyValueBatch(alloc, &.{
            .{ .key = relational_index_catalog.head_key, .value = try scan.get(relational_index_catalog.head_key) },
            .{ .key = &key, .value = try scan.get(&key) },
        });
        defer alloc.free(payload);
        try out.writeBlock(.metadata_batch, payload);
    }
    var cursor = try scan.openCursor();
    defer cursor.close();
    // AFB2 is manifest-first regardless of the backend's physical key order.
    // The snapshot transaction is immutable, so a metadata-only cursor pass
    // produces a stable layout registry without buffering user rows. The
    // second pass streams each row exactly once into its output block.
    var scan_entry = try cursor.seekAtOrAfter(portable_metadata_prefix);
    while (scan_entry) |kv| : (scan_entry = try cursor.next()) {
        try out.cancellation.check();
        if (!std.mem.startsWith(u8, kv.key, portable_metadata_prefix)) break;
        if (std.mem.eql(u8, kv.key, table_catalog.key)) {
            const catalog = try table_catalog.Catalog.decode(kv.value);
            if (catalog.row_policy_phase != .disabled and
                (catalog.row_policy_phase != .active or cohort == null or cohort.?.row_policy_digest == null))
                return error.RowPolicyAuthenticationRequired;
        }
        if (!isPortableMetadataKey(kv.key) or std.mem.eql(u8, kv.key, cohort_proof_key) or std.mem.eql(u8, kv.key, source_copy_proof_key) or
            std.mem.startsWith(u8, kv.key, source_generation_admission_prefix)) continue;
        // A merge certificate must be reproducible from the same committed
        // cut on every voter. The runtime execution overlay is replica-local.
        // The merge owns the ordered producer catalog separately.
        if (source_copy) |proof| if (proof.scope.fence.role == .merge_source and
            std.mem.eql(u8, kv.key, @import("db/catalog/enrichment_execution.zig").key)) continue;
        if (std.mem.eql(u8, kv.key, relational_index_catalog.head_key) or
            std.mem.startsWith(u8, kv.key, relational_index_catalog.blob_prefix)) continue;
        if (std.mem.startsWith(u8, kv.key, schema_version_prefix)) {
            const layout = try storage_schema.deserializeSchema(alloc, kv.value);
            defer storage_schema.freeSchema(alloc, layout);
            const expected_key = try storage_schema.schemaVersionKeyAlloc(alloc, layout.version);
            defer alloc.free(expected_key);
            if (!std.mem.eql(u8, expected_key, kv.key)) return error.InvalidSchema;
            if (schema_cache.layouts.contains(layout.version)) return error.InvalidSchema;
            // The immutable source snapshot already owns the serialized bytes.
            // Export needs only a directory and the same bounded decoded cache
            // as restore, not a second copy of every layout.
            try schema_cache.layouts.putNoClobber(alloc, layout.version, .{ .offset = 0, .len = 0 });
        }
        try appendKeyValueCopy(alloc, &metadata_batch, kv.key, kv.value);
        metadata_batch_bytes += kv.key.len + kv.value.len;
        if (metadata_batch_bytes >= batch_target_bytes) {
            try flushMetadataBatch(alloc, out, &metadata_batch);
            metadata_batch_bytes = 0;
        }
    }
    try flushMetadataBatch(alloc, out, &metadata_batch);
    metadata_batch_bytes = 0;

    if (source_copy) |proof| {
        if (proof.scope.fence.role == .merge_source)
            try exportSourceContextAudience(alloc, scan, out, backup_bundle.context_audience_source_copy_reader_version);
        try exportSourceProofs(alloc, scan, out, source_range.?, proof.scope.namespace());
    } else try exportSourceContextAudience(alloc, scan, out, backup_bundle.context_audience_restore_reader_version);

    if (out.missing_audiences.len != 0) {
        out.min_reader_version = @max(out.min_reader_version, backup_bundle.context_audience_restore_reader_version);
        for (out.missing_audiences) |key| {
            try out.cancellation.check();
            try metadata_batch.ensureUnusedCapacity(alloc, 1);
            metadata_batch.appendAssumeCapacity(.{ .key = try alloc.dupe(u8, key), .value = "" });
            metadata_batch_bytes += key.len + 8;
            if (metadata_batch_bytes >= batch_target_bytes) {
                try flushMetadataBatch(alloc, out, &metadata_batch);
                metadata_batch_bytes = 0;
            }
        }
        if (metadata_batch.items.len != 0) try flushMetadataBatch(alloc, out, &metadata_batch);
    }

    // These owner-routed records are excluded from general metadata/data
    // traversal. Only the certified source-copy format may carry them; cohort
    // restore continues rebuilding target claims from canonical primary rows.
    if (source_copy != null) {
        const integrity = @import("db/relational/integrity/contract.zig");
        const companions = @import("db/relational/integrity/integrity.zig");
        const transfer_view = try companions.TransferView.init(scan);
        var integrity_batch: std.ArrayListUnmanaged(backup_codec.KeyValueEntry) = .empty;
        defer deinitKeyValueBatch(alloc, &integrity_batch);
        var integrity_bytes: usize = 0;
        var entry = try cursor.seekAtOrAfter(integrity.namespace);
        while (entry) |item| : (entry = try cursor.next()) {
            if (!std.mem.startsWith(u8, item.key, integrity.namespace)) break;
            try out.cancellation.check();
            if (source_range) |range| if (!range.contains(&(try integrity.parseKey(item.key)).address.routing)) continue;
            _ = try integrity.validateTransferRecord(item.key, item.value);
            try companions.validateTransferredCompanionsWithScratch(alloc, scan, item.key, item.value, transfer_view);
            if (integrity_catalog == null) return error.IntegrityCatalogChanged;
            try appendKeyValueCopy(alloc, &integrity_batch, item.key, item.value);
            integrity_bytes += item.key.len + item.value.len;
            if (integrity_bytes >= batch_target_bytes) {
                try flushKeyValueBlock(alloc, out, &integrity_batch, .integrity_batch);
                integrity_bytes = 0;
            }
        }
        if (integrity_batch.items.len != 0) try flushKeyValueBlock(alloc, out, &integrity_batch, .integrity_batch);
    }

    scan_entry = try nextPortableDataEntry(&cursor, try cursor.first(), out.stats);
    while (scan_entry) |kv| : (scan_entry = try nextPortableDataEntry(&cursor, try cursor.next(), out.stats)) {
        try out.cancellation.check();
        if (isPortableMetadataKey(kv.key)) continue;
        const source_graph = source_copy != null and @import("artifact_footprint.zig").classify(kv.key) == .graph;
        const source_group = source_copy != null and @import("db/group_source_transfer.zig").isKey(kv.key);
        if (source_graph or source_group) {
            const owner = (try internal_keys.decodeDocumentComponentAlloc(alloc, kv.key)) orelse return error.InvalidGraphTransfer;
            defer alloc.free(owner);
            if (source_range) |range| if (!range.contains(owner)) continue;
            if (source_group) {
                var group_arena = std.heap.ArenaAllocator.init(alloc);
                defer group_arena.deinit();
                try @import("db/group_source_transfer.zig").validate(group_arena.allocator(), kv.key, kv.value);
            } else {
                if (source_graph_plan == null) source_graph_plan = try prepareSourceGraphTransfer(alloc, scan, source_copy.?);
                try source_graph_plan.?.validateSource(alloc, kv.key, kv.value);
            }
            const source_batch = @import("db/source_artifact_batch.zig");
            if (kv.key.len > source_batch.max_key_bytes or kv.value.len +| kv.key.len +| 12 > source_batch.max_bytes)
                return error.ResourceLimitExceeded;
            if (source_artifact_batch.items.len != 0 and (source_artifact_bytes +| kv.key.len +| kv.value.len +| 8 > source_batch.max_bytes - 4 or source_artifact_batch.items.len == source_batch.max_entries)) {
                try flushKeyValueBlock(alloc, out, &source_artifact_batch, .source_artifact_batch);
                source_artifact_bytes = 0;
            }
            try appendKeyValueCopy(alloc, &source_artifact_batch, kv.key, kv.value);
            source_artifact_bytes += kv.key.len + kv.value.len + 8;
            if (source_artifact_bytes >= batch_target_bytes) {
                try flushKeyValueBlock(alloc, out, &source_artifact_batch, .source_artifact_batch);
                source_artifact_bytes = 0;
            }
            continue;
        }
        // Ordered indexes are derived from canonical rows during staged import.
        // Do not copy stale generations or serialize each tuple twice. The
        // active definition manifest is emitted before the primary-row stream.
        if (relational_index_records.isForwardKey(kv.key) or relational_index_records.isOwnershipKey(kv.key) or internal_keys.isRelationalIndexReverseKey(kv.key))
            continue;

        if (kv.key.len > 0 and kv.key[0] == internal_keys.identity_namespace) {
            try appendKeyValueCopy(alloc, &identity_batch, kv.key, kv.value);
            identity_batch_bytes += kv.key.len + kv.value.len;
            if (identity_batch_bytes >= batch_target_bytes) {
                try flushIdentityBatch(alloc, out, &identity_batch);
                identity_batch_bytes = 0;
            }
            continue;
        }

        // Binary internal keys (0x01 prefix)
        if (internal_keys.isInternalUserKey(kv.key)) {
            if (internal_keys.isStoredDocumentRowKey(kv.key)) {
                const user_key = (try internal_keys.decodeStoredDocumentRowKeyAlloc(alloc, kv.key)) orelse continue;
                defer alloc.free(user_key);
                if (source_range) |range| if (!range.contains(user_key)) continue;
                const relational_row = internal_keys.isRelationalRowKey(kv.key);
                if (relational_row) {
                    const schema_version = try relational_store.rowSchemaVersion(kv.value);
                    const layout = (try schema_cache.layoutForVersion(schema_version)) orelse return error.InvalidSchema;
                    try relational_store.validateValueForSchemaAndLayout(kv.value, layout.schema.*, layout.physical);
                }
                const owned_value = try alloc.dupe(u8, kv.value);
                var owned_value_pending = true;
                errdefer if (owned_value_pending) alloc.free(owned_value);
                const timestamp_key = try internal_keys.ttlKeyAlloc(alloc, user_key);
                defer alloc.free(timestamp_key);
                const timestamp_value = scan.get(timestamp_key) catch |err| switch (err) {
                    error.NotFound => null,
                    else => return err,
                };

                const owned_key = try alloc.dupe(u8, user_key);
                var owned_key_pending = true;
                errdefer if (owned_key_pending) alloc.free(owned_key);
                try doc_batch.append(alloc, .{
                    .key = owned_key,
                    .value_flags = if (relational_row) backup_codec.doc_value_flag_relational_row else 0,
                    .value = owned_value,
                    .timestamp_ns = if (timestamp_value) |value|
                        if (value.len >= 8) std.mem.readInt(u64, value[0..8], .little) else 0
                    else
                        0,
                    .ttl_source_ns = if (timestamp_value) |value| archiveTtlSource(value) else null,
                });
                owned_key_pending = false;
                owned_value_pending = false;
                doc_batch_bytes += user_key.len + owned_value.len + 17 + @as(usize, if (doc_batch.items[doc_batch.items.len - 1].ttl_source_ns != null) 16 else 0);

                if (doc_batch_bytes >= batch_target_bytes) {
                    try flushDocBatch(alloc, out, &doc_batch, &counts);
                    doc_batch_bytes = 0;
                }
            } else if (out.audience_audit != null and isContextDependencyRecord(kv.key)) {
                try out.audience_audit.?.observe(alloc, scan, kv.key, kv.value);
            } else if (internal_keys.isChunkArtifactRecordKey(kv.key)) {
                try appendChunkArtifactEntry(alloc, &chunk_batch, kv.key, kv.value);
                chunk_batch_bytes += kv.key.len + kv.value.len;
                if (chunk_batch_bytes >= batch_target_bytes) {
                    try flushChunkBatch(alloc, out, &chunk_batch);
                    chunk_batch_bytes = 0;
                }
            } else if (internal_keys.isEmbeddingArtifactKey(kv.key)) {
                if (source_copy != null or !try collectEmbedding(alloc, &emb_batches, &sparse_batches, kv.key, kv.value)) {
                    // Online certificates preserve the exact binary afterimage
                    // language. The raw object also represents historical
                    // dense dimensions beyond the legacy u16 batch header.
                    const raw = try portableBaseVectorAlloc(alloc, kv.key, kv.value);
                    defer alloc.free(raw);
                    if (!try appendPortableArtifactEntry(alloc, &artifact_batch, kv.key, raw, .embedding)) return error.InvalidBackupRequest;
                    artifact_batch_bytes += kv.key.len + raw.len;
                    counts.embeddings += 1;
                    if (artifact_batch_bytes >= batch_target_bytes) {
                        try flushKeyValueBlock(alloc, out, &artifact_batch, .artifact_batch);
                        artifact_batch_bytes = 0;
                    }
                } else derived_batch_bytes += kv.key.len + kv.value.len;
            } else if (internal_keys.isDerivedEmbeddingArtifactKey(kv.key)) {
                // Most derived vectors can be regenerated. Skip their full
                // public ID decoding, including large parent keys and windows.
                if (source_copy != null or !try portableBoundVector(kv.key, kv.value)) continue;
                try reserveProducerRows(out, &producer_batch, 1, kv.key.len +| kv.value.len);
                try producer_batch.append(alloc, kv.key, kv.value);
                counts.embeddings += 1;
            } else if (source_copy == null and try portableProducerState(alloc, kv.key, kv.value)) {
                // Cursor memory expires on next(). Encode directly into one
                // bounded block rather than retaining a copy of every input.
                if (seed_records.assetMarkerName(kv.key)) |asset_name| {
                    try exportAssetInput(alloc, scan, out, &producer_batch, kv.key, kv.value, asset_name);
                } else {
                    try reserveProducerRows(out, &producer_batch, 1, kv.key.len +| kv.value.len);
                    try producer_batch.append(alloc, kv.key, kv.value);
                }
            } else if (internal_keys.isGraphRetirementKey(kv.key)) {
                _ = @import("graph_cleanup_contract.zig").retirementGeneration(kv.value) catch return error.InvalidBackupRequest;
                try appendKeyValueCopy(alloc, &relationship_batch, kv.key, kv.value);
                relationship_batch_bytes += kv.key.len + kv.value.len;
                out.min_reader_version = @max(out.min_reader_version, backup_bundle.retirement_reader_version);
            } else if (internal_keys.isGraphEdgeArtifactKey(kv.key)) {
                if (try appendRelationshipArtifactEntry(alloc, &relationship_batch, kv.key, kv.value)) {
                    out.min_reader_version = @max(out.min_reader_version, backup_bundle.relationship_reader_version);
                    relationship_batch_bytes += kv.key.len + kv.value.len;
                    counts.edges += 1;
                } else try collectGraphEdgeArtifact(alloc, &edge_batches, kv.key, kv.value);
                derived_batch_bytes += kv.key.len + kv.value.len;
            } else if (try parseStandaloneGraphIndexEdgeKeyAlloc(alloc, kv.key)) |parsed| {
                defer parsed.deinit(alloc);
                if (parsed.edge_id.len > 0) {
                    const artifact_key = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, if (parsed.owner_document.len > 0) parsed.owner_document else parsed.source, parsed.index_name, parsed.edge_type, parsed.target, parsed.source, parsed.edge_id);
                    defer alloc.free(artifact_key);
                    _ = try appendRelationshipArtifactEntry(alloc, &relationship_batch, artifact_key, kv.value);
                    out.min_reader_version = @max(out.min_reader_version, backup_bundle.relationship_reader_version);
                    relationship_batch_bytes += artifact_key.len + kv.value.len;
                    counts.edges += 1;
                } else try appendEdgeBatchEntry(alloc, &edge_batches, parsed.index_name, parsed.source, parsed.target, parsed.edge_type, kv.value);
                derived_batch_bytes += kv.key.len + kv.value.len;
            } else if (try appendResolutionArtifactEntry(alloc, &resolution_batch, kv.key, kv.value)) {
                resolution_batch_bytes += kv.key.len + kv.value.len;
                if (resolution_batch_bytes >= batch_target_bytes) {
                    try flushKeyValueBlock(alloc, out, &resolution_batch, .resolution_batch);
                    resolution_batch_bytes = 0;
                }
            } else if (try appendPortableArtifactEntry(alloc, &artifact_batch, kv.key, kv.value, .asset)) {
                if (cohort != null and source_copy == null and internal_keys.isAssetArtifactKey(kv.key)) {
                    try appendArchivedArtifactLineage(alloc, out, lineage_reader.reader(), &lineage_batch, &lineage_batch_bytes, kv.key, kv.value);
                }
                artifact_batch_bytes += kv.key.len + kv.value.len;
                if (artifact_batch_bytes >= batch_target_bytes) {
                    try flushKeyValueBlock(alloc, out, &artifact_batch, .artifact_batch);
                    artifact_batch_bytes = 0;
                }
            }
            if (relationship_batch_bytes >= batch_target_bytes) {
                try flushKeyValueBlock(alloc, out, &relationship_batch, .graph_relationship_batch);
                relationship_batch_bytes = 0;
            }
            if (derived_batch_bytes >= batch_target_bytes) {
                try flushDerivedBatches(alloc, out, &emb_batches, &sparse_batches, &edge_batches, &counts);
                derived_batch_bytes = 0;
            }
            // TTL, summary and unbound derived keys are handled separately or rebuilt.
            continue;
        }

        // Colon-delimited keys — check for outgoing edges
        if (KeyEncoder.isEdgeKey(kv.key)) {
            // Only export outgoing edges (ending with ":o")
            if (kv.key.len >= 2 and kv.key[kv.key.len - 1] == 'o' and kv.key[kv.key.len - 2] == ':') {
                const parsed = KeyEncoder.parseEdgeKey(kv.key) orelse continue;
                try appendEdgeBatchEntry(alloc, &edge_batches, parsed.index_name, parsed.source, parsed.target, parsed.edge_type, kv.value);
                derived_batch_bytes += kv.key.len + kv.value.len;
                if (derived_batch_bytes >= batch_target_bytes) {
                    try flushDerivedBatches(alloc, out, &emb_batches, &sparse_batches, &edge_batches, &counts);
                    derived_batch_bytes = 0;
                }
            }
            // Skip incoming edges (":i" suffix)
        }
        // Skip any other colon-delimited keys (summaries, enrichments, etc.)
    }

    // Flush remaining documents
    if (doc_batch.items.len > 0) {
        try flushDocBatch(alloc, out, &doc_batch, &counts);
    }
    if (identity_batch.items.len > 0) {
        try flushIdentityBatch(alloc, out, &identity_batch);
    }
    if (chunk_batch.items.len > 0) {
        try flushChunkBatch(alloc, out, &chunk_batch);
    }
    if (artifact_batch.items.len > 0) {
        try flushKeyValueBlock(alloc, out, &artifact_batch, .artifact_batch);
    }
    if (lineage_batch.items.len != 0) try flushKeyValueBlock(alloc, out, &lineage_batch, .artifact_lineage_batch);
    if (producer_batch.count != 0) try out.writeBlock(.producer_input_batch, producer_batch.bytes.items);
    if (source_artifact_batch.items.len > 0) {
        try flushKeyValueBlock(alloc, out, &source_artifact_batch, .source_artifact_batch);
    }
    if (resolution_batch.items.len > 0) {
        try flushKeyValueBlock(alloc, out, &resolution_batch, .resolution_batch);
    }

    if (relationship_batch.items.len > 0) try flushKeyValueBlock(alloc, out, &relationship_batch, .graph_relationship_batch);
    try flushDerivedBatches(alloc, out, &emb_batches, &sparse_batches, &edge_batches, &counts);

    if (cohort) |proof| {
        if (proof.row_policy_digest != null) out.min_reader_version = protectedCohortReader(out.min_reader_version);
    }

    // Shard footer
    const shard_footer = backup_codec.encodeShardFooter(.{
        .shard_id = 0,
        .document_count = counts.documents,
        .embedding_count = counts.embeddings,
        .edge_count = counts.edges,
        .transaction_count = 0,
    });
    try out.writeBlock(.shard_footer, &shard_footer);

    // File footer
    const file_footer = backup_codec.encodeFileFooter(.{
        .table_count = 1,
        .shard_count = 1,
        .total_documents = counts.documents,
        .total_bytes = out.bytes_written,
    });
    try out.writeBlock(.file_footer, &file_footer);
}

fn requirePortableSnapshotAuthority(alloc: Allocator, scan: *DocStore.Txn, cohort: ?CohortProof, source_copy: ?SourceCopyProof) !?[]const u8 {
    // A retirement can have already removed its last catalog binding while
    // still retaining cross-table cleanup authority. The catalog alone cannot
    // establish that this is a portable, table-local image.
    const retirement = scan.get(@import("db/relational/integrity/retirement.zig").key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    if (retirement != null) return error.CoordinatedConstraintPortableBackupUnsupported;
    const generation_retirement = scan.get(@import("db/relational/integrity/generation_retirement.zig").key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    if (generation_retirement != null) return error.CoordinatedConstraintPortableBackupUnsupported;
    const generation_gc = @import("db/relational/integrity/generation_retirement.zig");
    const gc_progress = scan.get(generation_gc.gc_progress_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    if (gc_progress != null) return error.CoordinatedConstraintPortableBackupUnsupported;
    inline for (.{ generation_gc.activation_receipt_key, generation_gc.completed_pending_key, generation_gc.acknowledged_receipt_key }) |authority_key| {
        const authority = scan.get(authority_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        if (authority != null) return error.CoordinatedConstraintPortableBackupUnsupported;
    }
    // Replicated GC may remove physical tombstones, but the permanent
    // accepted-generation scope still denies delayed old-generation attaches.
    // Portable backup cannot silently discard either authority.
    var retired_cursor = try scan.openCursor();
    defer retired_cursor.close();
    if (try retired_cursor.seekAtOrAfter(generation_gc.active_prefix)) |entry| {
        if (std.mem.startsWith(u8, entry.key, generation_gc.active_prefix)) return error.CoordinatedConstraintPortableBackupUnsupported;
    }
    const admitted_prefix = @import("db/relational/integrity/generation_admission.zig").prefix;
    if (try retired_cursor.seekAtOrAfter(admitted_prefix)) |entry| {
        // A certified source-copy stream is a private logical decoder, not
        // an independently restorable database. It carries the pinned row
        // cut and excludes physical acceptance authority; the destination
        // cohort reconstructs that authority at its activation barrier.
        if (std.mem.startsWith(u8, entry.key, admitted_prefix) and cohort == null and source_copy == null)
            return error.CoordinatedConstraintPortableBackupUnsupported;
    }
    const topology_fence = scan.get(@import("db/relational/integrity/topology.zig").fence_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    if (cohort) |proof| {
        _ = try proof.encode();
        const fence = try @import("db/relational/integrity/topology.zig").Fence.decode(topology_fence orelse return error.BackupIntegrityFailure);
        if (!fence.eql(proof.seal.fence)) return error.BackupIntegrityFailure;
        const namespace = try doc_identity.loadNamespaceTxn(scan) orelse return error.BackupIntegrityFailure;
        if (!namespace.eql(proof.namespace)) return error.BackupIntegrityFailure;
    } else if (topology_fence != null) return error.CoordinatedConstraintPortableBackupUnsupported;
    // A table-local portable stream cannot prove cross-table FK coverage or
    // relocate globally routed claims. Do not silently export declarations
    // while dropping their enforcement records. Native coordinated snapshots
    // retain these records; portable support needs its distributed barrier.
    const integrity_catalog = scan.get(@import("db/relational/integrity/catalog.zig").key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    if (cohort == null and source_copy == null) try requireUncoordinatedRelationalState(alloc, scan, integrity_catalog);
    return integrity_catalog;
}

/// A pristine empty catalog is a schema-identity fact, not cross-table
/// authority. It is deliberately omitted from the portable image: target
/// schema publication derives its own namespace-bound incarnation. Any retired
/// generation, CHECK activation, routed claim/reference/job, or orphaned state
/// still requires the coordinated cohort path.
pub fn requireUncoordinatedIntegrityState(alloc: Allocator, scan: *DocStore.Txn, raw_catalog: ?[]const u8) !void {
    try requireUncoordinatedRelationalState(alloc, scan, raw_catalog);
    if (try @import("db/artifact_inventory.zig").requiresDagCohort(alloc, scan))
        return error.CoordinatedConstraintPortableBackupUnsupported;
}

fn requireUncoordinatedRelationalState(alloc: Allocator, scan: *DocStore.Txn, raw_catalog: ?[]const u8) !void {
    const catalog_mod = @import("db/relational/integrity/catalog.zig");
    if (raw_catalog) |bytes| {
        var catalog = try catalog_mod.decode(alloc, bytes);
        defer catalog.deinit();
        if (catalog.bindings.len != 0 or catalog.next_generation != 1 or !std.mem.allEqual(u8, &catalog.checks_digest, 0))
            return error.CoordinatedConstraintPortableBackupUnsupported;
    }
    const activation = scan.get(@import("db/relational/integrity/activation_contract.zig").key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    if (activation != null) return error.CoordinatedConstraintPortableBackupUnsupported;
    const integrity = @import("db/relational/integrity/contract.zig");
    var cursor = try scan.openCursor();
    defer cursor.close();
    if (try cursor.seekAtOrAfter(integrity.namespace)) |entry| {
        if (std.mem.startsWith(u8, entry.key, integrity.namespace)) return error.CoordinatedConstraintPortableBackupUnsupported;
    }
}

const Counts = struct {
    documents: u64 = 0,
    embeddings: u64 = 0,
    edges: u64 = 0,
};

const EmbeddingBatches = std.HashMapUnmanaged(dense_counters.DenseArtifactTargetKey, EmbeddingBatch, dense_counters.DenseArtifactTargetKeyContext, 80);

const EmbeddingBatch = struct {
    entries: std.ArrayListUnmanaged(backup_codec.EmbeddingEntry) = .empty,

    pub fn deinit(self: *EmbeddingBatch, alloc: Allocator) void {
        for (self.entries.items) |e| {
            alloc.free(e.doc_key);
            alloc.free(e.vector);
        }
        self.entries.deinit(alloc);
    }
};

const SparseBatch = struct {
    entries: std.ArrayListUnmanaged(backup_codec.SparseEntry),

    fn init() SparseBatch {
        return .{ .entries = .empty };
    }

    pub fn deinit(self: *SparseBatch, alloc: Allocator) void {
        for (self.entries.items) |e| {
            alloc.free(e.doc_key);
            alloc.free(e.indices);
            alloc.free(e.values);
        }
        self.entries.deinit(alloc);
    }
};

const EdgeBatch = struct {
    entries: std.ArrayListUnmanaged(backup_codec.EdgeEntry),

    fn init() EdgeBatch {
        return .{ .entries = .empty };
    }

    pub fn deinit(self: *EdgeBatch, alloc: Allocator) void {
        for (self.entries.items) |e| {
            alloc.free(e.source_key);
            alloc.free(e.target_key);
            alloc.free(e.edge_type);
            alloc.free(e.value);
        }
        self.entries.deinit(alloc);
    }
};

fn flushDerivedBatches(
    alloc: Allocator,
    out: *PortableOutput,
    dense: *EmbeddingBatches,
    sparse: *std.StringHashMapUnmanaged(SparseBatch),
    edges: *std.StringHashMapUnmanaged(EdgeBatch),
    counts: *Counts,
) !void {
    var dense_it = dense.iterator();
    while (dense_it.next()) |entry| {
        const batch = entry.value_ptr;
        if (batch.entries.items.len == 0) continue;
        const encoded = try backup_codec.encodeEmbeddingBatch(alloc, entry.key_ptr.artifact_name, @intCast(entry.key_ptr.dims), batch.entries.items);
        defer alloc.free(encoded);
        try out.writeBlock(.embedding_batch, encoded);
        counts.embeddings += batch.entries.items.len;
        batch.deinit(alloc);
        batch.* = .{};
    }
    // Do not retain per-dimension buffers across archive blocks.
    var keys = dense.keyIterator();
    while (keys.next()) |key| alloc.free(key.artifact_name);
    dense.clearRetainingCapacity();

    var sparse_it = sparse.iterator();
    while (sparse_it.next()) |entry| {
        const batch = entry.value_ptr;
        if (batch.entries.items.len == 0) continue;
        const encoded = try backup_codec.encodeSparseBatch(alloc, entry.key_ptr.*, batch.entries.items);
        defer alloc.free(encoded);
        try out.writeBlock(.sparse_batch, encoded);
        counts.embeddings += batch.entries.items.len;
        for (batch.entries.items) |item| {
            alloc.free(item.doc_key);
            alloc.free(item.indices);
            alloc.free(item.values);
        }
        batch.entries.clearRetainingCapacity();
    }

    var edge_it = edges.iterator();
    while (edge_it.next()) |entry| {
        const batch = entry.value_ptr;
        if (batch.entries.items.len == 0) continue;
        const encoded = try backup_codec.encodeEdgeBatch(alloc, entry.key_ptr.*, batch.entries.items);
        defer alloc.free(encoded);
        try out.writeBlock(.edge_batch, encoded);
        counts.edges += batch.entries.items.len;
        for (batch.entries.items) |item| {
            alloc.free(item.source_key);
            alloc.free(item.target_key);
            alloc.free(item.edge_type);
            alloc.free(item.value);
        }
        batch.entries.clearRetainingCapacity();
    }
}

const ParsedStandaloneGraphEdgeKey = struct {
    edge_id: []u8,
    owner_document: []u8,
    source: []u8,
    index_name: []u8,
    edge_type: []u8,
    target: []u8,

    pub fn deinit(self: ParsedStandaloneGraphEdgeKey, alloc: Allocator) void {
        alloc.free(self.edge_id);
        alloc.free(self.owner_document);
        alloc.free(self.source);
        alloc.free(self.index_name);
        alloc.free(self.edge_type);
        alloc.free(self.target);
    }
};

fn parseStandaloneGraphIndexEdgeKeyAlloc(alloc: Allocator, key: []const u8) !?ParsedStandaloneGraphEdgeKey {
    if (!internal_keys.isInternalUserKey(key)) return null;
    const doc_term = internal_keys.findComponentTerminator(key, 1) orelse return null;
    const source = try internal_keys.decodeBodyAlloc(alloc, key[1..doc_term]);
    var source_owned = true;
    defer if (source_owned) alloc.free(source);

    var pos = doc_term + 2;
    if (pos >= key.len or key[pos] != internal_keys.artifact_kind) return null;
    pos += 1;

    if (!internal_keys.componentEquals(key, pos, "graph_index")) return null;
    pos = (internal_keys.findComponentTerminator(key, pos) orelse return null) + 2;

    const index_term = internal_keys.findComponentTerminator(key, pos) orelse return null;
    const index_name = try internal_keys.decodeBodyAlloc(alloc, key[pos..index_term]);
    var index_owned = true;
    defer if (index_owned) alloc.free(index_name);
    pos = index_term + 2;

    if (pos >= key.len or key[pos] != internal_keys.graph_edge_record_kind) return null;
    pos += 1;

    const edge_type_term = internal_keys.findComponentTerminator(key, pos) orelse return null;
    const edge_type = try internal_keys.decodeBodyAlloc(alloc, key[pos..edge_type_term]);
    var edge_type_owned = true;
    defer if (edge_type_owned) alloc.free(edge_type);
    pos = edge_type_term + 2;

    const target_term = internal_keys.findComponentTerminator(key, pos) orelse return null;
    const identity = internal_keys.parseGraphRelationshipSuffix(key, target_term + 2) orelse return null;
    const target = try internal_keys.decodeBodyAlloc(alloc, key[pos..target_term]);
    errdefer alloc.free(target);

    const edge_id = try internal_keys.decodeBodyAlloc(alloc, identity.edge_id);
    errdefer alloc.free(edge_id);
    const owner_document = try internal_keys.decodeBodyAlloc(alloc, identity.owner_document);
    errdefer alloc.free(owner_document);
    source_owned = false;
    index_owned = false;
    edge_type_owned = false;

    return .{
        .edge_id = edge_id,
        .owner_document = owner_document,
        .source = source,
        .index_name = index_name,
        .edge_type = edge_type,
        .target = target,
    };
}

fn flushDocBatch(
    alloc: Allocator,
    out: *PortableOutput,
    batch: *std.ArrayListUnmanaged(backup_codec.DocumentEntry),
    counts: *Counts,
) !void {
    const encoded = try backup_codec.encodeDocumentBatch(alloc, batch.items);
    defer alloc.free(encoded);
    try out.writeBlock(.document_batch, encoded);
    counts.documents += batch.items.len;

    // Free owned entry data
    for (batch.items) |e| {
        alloc.free(e.key);
        alloc.free(e.value);
    }
    batch.clearRetainingCapacity();
}

/// Zero in the legacy archive timestamp field means missing metadata. Carry
/// an explicit source for an existing epoch record so restore preserves presence.
fn archiveTtlSource(value: []const u8) ?i128 {
    const source = @import("ttl.zig").sourceTimestamp(value) orelse return null;
    return if (value.len == 24 or source == 0) source else null;
}

fn timestampValueAlloc(alloc: Allocator, timestamp_ns: u64) ![]u8 {
    const value = try alloc.alloc(u8, 8);
    std.mem.writeInt(u64, value[0..8], timestamp_ns, .little);
    return value;
}

fn flushIdentityBatch(
    alloc: Allocator,
    out: *PortableOutput,
    batch: *std.ArrayListUnmanaged(backup_codec.KeyValueEntry),
) !void {
    const encoded = try backup_codec.encodeKeyValueBatch(alloc, batch.items);
    defer alloc.free(encoded);
    try out.writeBlock(.doc_identity_batch, encoded);

    for (batch.items) |e| {
        alloc.free(e.key);
        alloc.free(e.value);
    }
    batch.clearRetainingCapacity();
}

fn flushMetadataBatch(
    alloc: Allocator,
    out: *PortableOutput,
    batch: *std.ArrayListUnmanaged(backup_codec.KeyValueEntry),
) !void {
    const encoded = try backup_codec.encodeKeyValueBatch(alloc, batch.items);
    defer alloc.free(encoded);
    try out.writeBlock(.metadata_batch, encoded);

    for (batch.items) |e| {
        alloc.free(e.key);
        alloc.free(e.value);
    }
    batch.clearRetainingCapacity();
}

fn flushChunkBatch(
    alloc: Allocator,
    out: *PortableOutput,
    batch: *std.ArrayListUnmanaged(backup_codec.KeyValueEntry),
) !void {
    const encoded = try backup_codec.encodeKeyValueBatch(alloc, batch.items);
    defer alloc.free(encoded);
    try out.writeBlock(.chunk_batch, encoded);

    for (batch.items) |e| {
        alloc.free(e.key);
        alloc.free(e.value);
    }
    batch.clearRetainingCapacity();
}

fn flushKeyValueBlock(
    alloc: Allocator,
    out: *PortableOutput,
    batch: *std.ArrayListUnmanaged(backup_codec.KeyValueEntry),
    block_type: backup_codec.BlockType,
) !void {
    const encoded = try backup_codec.encodeKeyValueBatch(alloc, batch.items);
    defer alloc.free(encoded);
    try out.writeBlock(block_type, encoded);

    for (batch.items) |e| {
        alloc.free(e.key);
        alloc.free(e.value);
    }
    batch.clearRetainingCapacity();
}

fn appendKeyValueCopy(
    alloc: Allocator,
    batch: *std.ArrayListUnmanaged(backup_codec.KeyValueEntry),
    key: []const u8,
    value: []const u8,
) !void {
    try batch.ensureUnusedCapacity(alloc, 1);
    const owned_key = try alloc.dupe(u8, key);
    errdefer alloc.free(owned_key);
    batch.appendAssumeCapacity(.{ .key = owned_key, .value = try alloc.dupe(u8, value) });
}

fn deinitKeyValueBatch(alloc: Allocator, batch: *std.ArrayListUnmanaged(backup_codec.KeyValueEntry)) void {
    for (batch.items) |entry| {
        alloc.free(entry.key);
        alloc.free(entry.value);
    }
    batch.deinit(alloc);
}

fn isContextDependencyRecord(key: []const u8) bool {
    const kind = context_dependency.docScopedKind(key) orelse return false;
    return kind == context_dependency.state_kind or kind == context_dependency.history_kind;
}

/// A merge rebuilds indexes over the donor's copied records in the same
/// catalog. The entire audience can affect those indexes after the transfer,
/// even when a source no longer appears in the donor's retained rows.
fn exportSourceContextAudience(alloc: Allocator, scan: anytype, out: *PortableOutput, reader_version: u32) !void {
    var cursor = try scan.openCursor();
    defer cursor.close();
    var batch: std.ArrayListUnmanaged(backup_codec.KeyValueEntry) = .empty;
    defer deinitKeyValueBatch(alloc, &batch);
    var batch_bytes: usize = 0;
    const prefix = &context_dependency.publication_audience_prefix;
    var next = try cursor.seekAtOrAfter(prefix);
    while (next) |entry| : (next = try cursor.next()) {
        if (!std.mem.startsWith(u8, entry.key, prefix)) break;
        try out.cancellation.check();
        try context_dependency.validatePublicationAudienceEntry(entry.key, entry.value);
        {
            const key = try alloc.dupe(u8, entry.key);
            errdefer alloc.free(key);
            try batch.append(alloc, .{ .key = key, .value = &.{} });
        }
        out.min_reader_version = @max(out.min_reader_version, reader_version);
        batch_bytes += entry.key.len + 8;
        if (batch_bytes >= batch_target_bytes) {
            try flushMetadataBatch(alloc, out, &batch);
            batch_bytes = 0;
        }
    }
    try flushMetadataBatch(alloc, out, &batch);
}

fn isPortableRuntimeSchemaVersionKey(key: []const u8) bool {
    return (storage_schema.schemaVersionFromKey(key) catch return false) != null;
}

pub fn isPortableMetadataKey(key: []const u8) bool {
    if (std.mem.eql(u8, key, @import("ttl.zig").document_version_watermark_key)) return true;
    // Destination facts must be rebuilt from imported physical records, never
    // copied from a source's potentially partial maintenance certificate.
    if (@import("artifact_footprint.zig").isKey(key)) return false;
    // `schema_v` below denotes versioned row layouts, not source-local
    // schema_validation jobs/inputs/cursors. Never export their authority as
    // logical table metadata (nor exact ordered outcomes/history heads).
    if (std.mem.startsWith(u8, key, @import("db/relational/schema_change/nullability_job.zig").family_prefix) or
        std.mem.startsWith(u8, key, @import("db/relational/schema_change/schema_apply_outcome.zig").family_prefix) or
        std.mem.startsWith(u8, key, @import("db/relational/schema_change/schema_apply_outcome.zig").head_family_prefix)) return false;
    return @import("db/group_source_index.zig").isRevisionClockKey(key) or (key.len == 20 and std.mem.startsWith(u8, key, @import("db/group_source_state.zig").lease_clock_prefix)) or std.mem.eql(u8, key, @import("db/group_source_mutations.zig").table_identity_key) or std.mem.eql(u8, key, cohort_proof_key) or std.mem.eql(u8, key, source_copy_proof_key) or
        std.mem.startsWith(u8, key, source_generation_admission_prefix) or
        std.mem.eql(u8, key, source_integrity_key) or std.mem.eql(u8, key, source_integrity_catalog_key) or std.mem.eql(u8, key, source_integrity_activation_key) or
        std.mem.eql(u8, key, "\x00\x00__metadata__:schema") or
        std.mem.eql(u8, key, relational_index_catalog.head_key) or
        std.mem.startsWith(u8, key, relational_index_catalog.blob_prefix) or
        isPortableRuntimeSchemaVersionKey(key) or
        std.mem.eql(u8, key, "\x00\x00__metadata__:schema_json") or
        std.mem.startsWith(u8, key, public_table_schema.versioned_schema_key_prefix) or
        std.mem.eql(u8, key, table_catalog.key) or
        std.mem.eql(u8, key, "\x00\x00__metadata__:indexes") or
        std.mem.eql(u8, key, "\x00\x00__metadata__:enrichments") or
        std.mem.eql(u8, key, @import("db/catalog/enrichment_execution.zig").key) or
        std.mem.eql(u8, key, "\x00\x00__metadata__:resolvers") or
        std.mem.eql(u8, key, @import("antfly_resolver").curation.proposal_store_key) or
        std.mem.startsWith(u8, key, @import("db/resolver_authority.zig").lite_prefix) or
        std.mem.startsWith(u8, key, @import("db/resolver_projection.zig").prefix) or
        std.mem.eql(u8, key, @import("db/resolver_projection.zig").epoch_key) or
        std.mem.startsWith(u8, key, @import("lite/resolver_consumers.zig").work_prefix) or
        std.mem.eql(u8, key, @import("lite/resolver_consumers.zig").cursor_key) or
        std.mem.eql(u8, key, resolver_catalog.minimum_reader_key) or
        std.mem.eql(u8, key, resolver_catalog.merge_catalog_key) or
        std.mem.eql(u8, key, @import("db/promotion_runtime.zig").source_identity_key) or
        std.mem.startsWith(u8, key, resolver_catalog.drop_marker_prefix);
}

/// True only for durable keys that a validated portable import may create.
/// Publication rollback uses this ownership boundary so target-local routing,
/// split, replay, and control metadata are never mistaken for staged data.
pub fn isPortableStoreKey(key: []const u8) bool {
    if (key.len == 0) return false;
    return key[0] == internal_keys.user_namespace or
        key[0] == internal_keys.identity_namespace or
        std.mem.startsWith(u8, key, &context_dependency.publication_audience_prefix) or
        std.mem.startsWith(u8, key, &context_dependency.archived_lineage_prefix) or
        std.mem.startsWith(u8, key, source_proof_batch.import_prefix) or
        isPortableMetadataKey(key);
}

fn appendChunkArtifactEntry(
    alloc: Allocator,
    batch: *std.ArrayListUnmanaged(backup_codec.KeyValueEntry),
    key: []const u8,
    value: []const u8,
) !void {
    var artifact_ref = (try artifact_ids.decodeArtifactRefAlloc(alloc, key)) orelse return;
    defer artifact_ref.deinit(alloc);
    if (artifact_ref.kind != .chunk) return;

    const public_id = try artifact_ids.artifactPublicIdAlloc(alloc, artifact_ref);
    errdefer alloc.free(public_id);
    const owned_value = try alloc.dupe(u8, value);
    errdefer alloc.free(owned_value);
    try batch.append(alloc, .{
        .key = public_id,
        .value = owned_value,
    });
}

fn appendPortableArtifactEntry(
    alloc: Allocator,
    batch: *std.ArrayListUnmanaged(backup_codec.KeyValueEntry),
    key: []const u8,
    value: []const u8,
    allowed_kind: db_types.ArtifactKind,
) !bool {
    var artifact_ref = (artifact_ids.decodeArtifactRefAlloc(alloc, key) catch |err| switch (err) {
        error.InvalidInternalUserKey => return false,
        else => return err,
    }) orelse return false;
    defer artifact_ref.deinit(alloc);
    if (artifact_ref.kind != allowed_kind) return false;

    const public_id = try artifact_ids.artifactPublicIdAlloc(alloc, artifact_ref);
    errdefer alloc.free(public_id);
    const owned_value = try alloc.dupe(u8, value);
    errdefer alloc.free(owned_value);
    try batch.append(alloc, .{
        .key = public_id,
        .value = owned_value,
    });
    return true;
}

fn appendArchivedArtifactLineage(
    alloc: Allocator,
    out: *PortableOutput,
    reader: context_dependency.Reader,
    batch: *std.ArrayListUnmanaged(backup_codec.KeyValueEntry),
    batch_bytes: *usize,
    asset_key: []const u8,
    output: []const u8,
) !void {
    var ref = (try artifact_ids.decodeArtifactRefAlloc(alloc, asset_key)) orelse return;
    defer ref.deinit(alloc);
    const bound = (try context_dependency.loadBoundManifestEvidence(alloc, reader, ref.document_id, ref.name, output)) orelse return;
    const manifest = bound.encoded;
    var owned = true;
    defer if (owned) alloc.free(manifest);
    if (!bound.evidence.direct_rows) return;
    const key = try context_dependency.archivedLineageKeyAlloc(alloc, ref.document_id, ref.name);
    defer if (owned) alloc.free(key);
    if (key.len > context_dependency.max_archived_lineage_key_bytes or
        key.len +| manifest.len > context_dependency.max_archived_lineage_record_bytes) return;
    if (batch_bytes.* + key.len + manifest.len + 12 > context_dependency.max_archived_lineage_batch_bytes) {
        try flushKeyValueBlock(alloc, out, batch, .artifact_lineage_batch);
        batch_bytes.* = 0;
    }
    try batch.append(alloc, .{ .key = key, .value = manifest });
    owned = false;
    batch_bytes.* += key.len + manifest.len + 8;
    out.min_reader_version = @max(out.min_reader_version, backup_bundle.artifact_lineage_reader_version);
    if (batch_bytes.* >= batch_target_bytes) {
        try flushKeyValueBlock(alloc, out, batch, .artifact_lineage_batch);
        batch_bytes.* = 0;
    }
}

fn appendResolutionArtifactEntry(
    alloc: Allocator,
    batch: *std.ArrayListUnmanaged(backup_codec.KeyValueEntry),
    key: []const u8,
    value: []const u8,
) !bool {
    const parsed = (try internal_keys.parseResolutionArtifactKeyAlloc(alloc, key)) orelse return false;
    defer {
        alloc.free(parsed.doc_key);
        alloc.free(parsed.artifact_name);
    }

    const public_id = try resolutionPublicIdAlloc(alloc, parsed.doc_key, parsed.artifact_name);
    errdefer alloc.free(public_id);
    const owned_value = try alloc.dupe(u8, value);
    errdefer alloc.free(owned_value);
    try batch.append(alloc, .{
        .key = public_id,
        .value = owned_value,
    });
    return true;
}

fn resolutionPublicIdAlloc(alloc: Allocator, doc_key: []const u8, artifact_name: []const u8) ![]u8 {
    var out = std.ArrayListUnmanaged(u8).empty;
    defer out.deinit(alloc);

    try out.appendSlice(alloc, resolution_public_id_prefix);
    try appendBase64UrlComponent(alloc, &out, doc_key);
    try out.append(alloc, ':');
    try appendBase64UrlComponent(alloc, &out, artifact_name);
    return try out.toOwnedSlice(alloc);
}

fn decodeResolutionPublicIdAlloc(alloc: Allocator, public_id: []const u8) !?ResolutionArtifactRef {
    if (!std.mem.startsWith(u8, public_id, resolution_public_id_prefix)) return null;

    const body = public_id[resolution_public_id_prefix.len..];
    const separator = std.mem.indexOfScalar(u8, body, ':') orelse return error.InvalidBackupRequest;
    if (std.mem.indexOfScalar(u8, body[separator + 1 ..], ':') != null) return error.InvalidBackupRequest;

    return .{
        .doc_key = try decodeBase64UrlComponentAlloc(alloc, body[0..separator]),
        .artifact_name = try decodeBase64UrlComponentAlloc(alloc, body[separator + 1 ..]),
    };
}

fn appendBase64UrlComponent(alloc: Allocator, out: *std.ArrayListUnmanaged(u8), bytes: []const u8) !void {
    const encoder = std.base64.url_safe_no_pad.Encoder;
    const encoded_len = encoder.calcSize(bytes.len);
    const start = out.items.len;
    try out.resize(alloc, start + encoded_len);
    _ = encoder.encode(out.items[start .. start + encoded_len], bytes);
}

fn decodeBase64UrlComponentAlloc(alloc: Allocator, encoded: []const u8) ![]u8 {
    const decoder = std.base64.url_safe_no_pad.Decoder;
    const decoded_len = decoder.calcSizeForSlice(encoded) catch return error.InvalidBackupRequest;
    const out = try alloc.alloc(u8, decoded_len);
    errdefer alloc.free(out);
    decoder.decode(out, encoded) catch return error.InvalidBackupRequest;
    return out;
}

/// Parse an embedding artifact value and collect into the appropriate batch.
fn portableBaseVectorAlloc(alloc: Allocator, key: []const u8, value: []const u8) ![]u8 {
    const vector_contract = @import("db/online_vector_artifacts.zig");
    if (enrichment_artifact_codec.decodeHeader(value)) |_| {
        try vector_contract.validate(key, value);
        return alloc.dupe(u8, value);
    } else |_| {}
    // Old portable imports can leave JSON embeddings. Normalize only this
    // legacy representation; current binary records retain all header bytes.
    var parsed = try record_reader.parseFromSlice(struct { dims: u32, vector: []f32 }, alloc, value, .{ .ignore_unknown_fields = true });
    defer parsed.deinit();
    if (parsed.value.dims != parsed.value.vector.len) return error.InvalidBackupRequest;
    const raw = try enrichment_artifact_codec.encodeDenseEmbeddingAlloc(alloc, null, parsed.value.vector);
    errdefer alloc.free(raw);
    try vector_contract.validate(key, raw);
    return raw;
}

fn collectEmbedding(
    alloc: Allocator,
    batches: *EmbeddingBatches,
    sparse_batches: *std.StringHashMapUnmanaged(SparseBatch),
    key: []const u8,
    value: []const u8,
) !bool {
    // Compact vector batches have no origin field. Preserve external and
    // seeded vectors in the binary envelope, including the seed's binding.
    if (enrichment_artifact_codec.decodeHeader(value)) |header| {
        // Sparse seeds share the generated sparse encoding. Their original
        // source hash is the only binding available to the replay worker.
        if (header.flags.authored or header.flags.seeded or
            (header.kind == .sparse_embedding and header.flags.has_source_hash)) return false;
        // A transient LEANN stub has no vector to batch. Keep its envelope
        // (source hash, digest) so a restore re-embeds it on demand instead
        // of silently losing the embedding.
        if (header.flags.vector_elided) return false;
    } else |_| {}
    const parsed_key = (try internal_keys.parseEmbeddingArtifactKeyAlloc(alloc, key)) orelse return true;
    defer alloc.free(parsed_key.doc_key);
    defer alloc.free(parsed_key.artifact_name);

    if (enrichment_artifact_codec.decodeDenseEmbeddingAlloc(alloc, value)) |vector| {
        if (vector.len > std.math.maxInt(u16)) {
            alloc.free(vector);
            return false;
        }
        try appendDenseEmbedding(alloc, batches, parsed_key.artifact_name, parsed_key.doc_key, vector);
        return true;
    } else |err| if (err == error.OutOfMemory) return err;

    if (enrichment_artifact_codec.decodeSparseEmbeddingAlloc(alloc, value)) |sparse| {
        try appendSparseEmbedding(alloc, sparse_batches, parsed_key.artifact_name, parsed_key.doc_key, sparse);
        return true;
    } else |err| if (err == error.OutOfMemory) return err;

    {
        // Legacy imported portable data used JSON: {"dims": N, "vector": [...]}.
        const EmbPayload = struct {
            dims: u32,
            vector: []f32,
        };
        const json_parsed = record_reader.parseFromSlice(EmbPayload, alloc, value, .{
            .allocate = .alloc_always,
            .ignore_unknown_fields = true,
        }) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return true, // retain ordinary backup's malformed-record behavior
        };
        defer json_parsed.deinit();
        if (json_parsed.value.vector.len > std.math.maxInt(u16)) return false;
        const vector = try alloc.dupe(f32, json_parsed.value.vector);
        try appendDenseEmbedding(alloc, batches, parsed_key.artifact_name, parsed_key.doc_key, vector);
    }
    return true;
}

fn appendDenseEmbedding(
    alloc: Allocator,
    batches: *EmbeddingBatches,
    index_name: []const u8,
    doc_key: []const u8,
    vector: []f32,
) !void {
    errdefer alloc.free(vector);

    const key = dense_counters.DenseArtifactTargetKey{ .artifact_name = index_name, .dims = @intCast(vector.len) };
    const gop = try batches.getOrPut(alloc, key);
    if (!gop.found_existing) {
        errdefer _ = batches.remove(key);
        gop.key_ptr.artifact_name = try alloc.dupe(u8, index_name);
        gop.value_ptr.* = .{};
    }

    const owned_doc_key = try alloc.dupe(u8, doc_key);
    errdefer alloc.free(owned_doc_key);
    try gop.value_ptr.entries.append(alloc, .{
        .doc_key = owned_doc_key,
        .hash_id = 0, // Zig doesn't store hash_id in embedding values
        .vector = vector,
    });
}

fn appendSparseEmbedding(
    alloc: Allocator,
    batches: *std.StringHashMapUnmanaged(SparseBatch),
    index_name: []const u8,
    doc_key: []const u8,
    sparse: enrichment_artifact_codec.SparseEmbedding,
) !void {
    var owned_sparse = sparse;
    errdefer owned_sparse.deinit(alloc);

    const gop = try batches.getOrPut(alloc, index_name);
    if (!gop.found_existing) {
        errdefer _ = batches.remove(index_name);
        gop.key_ptr.* = try alloc.dupe(u8, index_name);
        gop.value_ptr.* = SparseBatch.init();
    }

    const owned_doc_key = try alloc.dupe(u8, doc_key);
    errdefer alloc.free(owned_doc_key);
    try gop.value_ptr.entries.append(alloc, .{
        .doc_key = owned_doc_key,
        .hash_id = 0,
        .indices = owned_sparse.indices,
        .values = owned_sparse.values,
    });
}

/// Preserve the exact owner-scoped identity rather than flattening it into
/// the legacy edge tuple. Only explicit identities need the reader-v3 block.
fn appendRelationshipArtifactEntry(alloc: Allocator, entries: *std.ArrayListUnmanaged(backup_codec.KeyValueEntry), key: []const u8, value: []const u8) !bool {
    const parsed = (try internal_keys.parseGraphEdgeArtifactKeyAlloc(alloc, key)) orelse return error.InvalidBackupRequest;
    defer {
        alloc.free(parsed.doc_key);
        alloc.free(parsed.index_name);
        alloc.free(parsed.edge_type);
        alloc.free(parsed.target_doc_key);
        alloc.free(parsed.edge_id);
        alloc.free(parsed.logical_source);
    }
    if (parsed.edge_id.len == 0) return false;
    const owned_key = try alloc.dupe(u8, key);
    errdefer alloc.free(owned_key);
    const portable_value = try graphArtifactValueFromPortableEdgeValueAlloc(alloc, value);
    errdefer alloc.free(portable_value);
    try entries.append(alloc, .{ .key = owned_key, .value = portable_value });
    return true;
}

fn collectGraphEdgeArtifact(
    alloc: Allocator,
    batches: *std.StringHashMapUnmanaged(EdgeBatch),
    key: []const u8,
    value: []const u8,
) !void {
    const parsed = (try internal_keys.parseGraphEdgeArtifactKeyAlloc(alloc, key)) orelse return;
    defer {
        alloc.free(parsed.doc_key);
        alloc.free(parsed.index_name);
        alloc.free(parsed.edge_type);
        alloc.free(parsed.target_doc_key);
        alloc.free(parsed.edge_id);
        alloc.free(parsed.logical_source);
    }

    // The portable edge-batch wire format carries owner-sourced pairs only.
    // An entity-sourced row (explicit source_node) restores as its legacy
    // owner-sourced collapse here; the backed-up extraction and resolution
    // artifacts re-materialize the canonical entity-sourced row on the first
    // managed replay after import, and replacement retires this collapse.
    try appendEdgeBatchEntry(alloc, batches, parsed.index_name, parsed.doc_key, parsed.target_doc_key, parsed.edge_type, value);
}

fn appendEdgeBatchEntry(
    alloc: Allocator,
    batches: *std.StringHashMapUnmanaged(EdgeBatch),
    index_name: []const u8,
    source_key: []const u8,
    target_key: []const u8,
    edge_type: []const u8,
    value: []const u8,
) !void {
    const idx_name = try alloc.dupe(u8, index_name);
    const gop = try batches.getOrPut(alloc, idx_name);
    if (!gop.found_existing) {
        gop.value_ptr.* = EdgeBatch.init();
    } else {
        alloc.free(idx_name);
    }

    try gop.value_ptr.entries.append(alloc, .{
        .source_key = try alloc.dupe(u8, source_key),
        .target_key = try alloc.dupe(u8, target_key),
        .edge_type = try alloc.dupe(u8, edge_type),
        .value = try alloc.dupe(u8, value),
    });
}

// ============================================================================
// Import
// ============================================================================

/// Exact parent content provider for portable AFB2 deltas. Each returned
/// allocation is one logical portable block and is rehashed before use.
pub const PortableBaseBlobSource = struct {
    manifest_sha256: []const u8,
    context: *anyopaque,
    read_alloc: *const fn (
        context: *anyopaque,
        alloc: Allocator,
        sha256: []const u8,
        logical_size_bytes: u64,
        limit: usize,
    ) anyerror![]u8,
};

fn readAndLimitAfb2Trailer(comptime RawReader: type, raw: *RawReader) !backup_bundle.Trailer {
    if (RawReader == backup_codec.SliceReader) {
        if (raw.data.len < backup_codec.header_size + backup_bundle.trailer_size)
            return error.InvalidBundleFooter;
        const bundle_size: u64 = @intCast(raw.data.len);
        const encoded = raw.data[raw.data.len - backup_bundle.trailer_size ..][0..backup_bundle.trailer_size].*;
        const trailer = try backup_bundle.decodeTrailer(&encoded, bundle_size);
        raw.data = raw.data[0 .. raw.data.len - backup_bundle.trailer_size];
        return trailer;
    }
    if (RawReader == backup_codec.FileReader) {
        if (raw.size < backup_codec.header_size + backup_bundle.trailer_size)
            return error.InvalidBundleFooter;
        var encoded: [backup_bundle.trailer_size]u8 = undefined;
        if (try raw.readAt(&encoded, raw.size - backup_bundle.trailer_size) != encoded.len)
            return error.InvalidBundleFooter;
        const trailer = try backup_bundle.decodeTrailer(&encoded, raw.size);
        raw.size -= backup_bundle.trailer_size;
        return trailer;
    }
    @compileError("AFB2 portable reader requires a positional slice or file reader");
}

/// AFB2 can flush compact vectors before the corresponding documents. When
/// recomputing source hashes, walk the manifest prefix through the last row
/// twice, reading each payload once. Keep raw and compact vector writes in
/// their original relative order, including overwrites of the same key.
const StagedVectorOrder = struct {
    primary: usize = 0,
    vectors: usize = 0,
    end: usize = 0,

    fn init(objects: []const backup_bundle.ObjectDescriptor) @This() {
        var end = objects.len;
        while (end != 0 and !std.mem.eql(u8, objects[end - 1].role, "document_batch")) end -= 1;
        return .{ .end = end };
    }

    fn next(self: *@This(), objects: []const backup_bundle.ObjectDescriptor, ordinal: usize) backup_bundle.ObjectDescriptor {
        if (ordinal >= self.end) return objects[ordinal];
        inline for (.{ false, true }) |vectors| {
            const cursor = if (vectors) &self.vectors else &self.primary;
            while (cursor.* < self.end) {
                const object = objects[cursor.*];
                cursor.* += 1;
                const vector = std.mem.eql(u8, object.role, "embedding_batch") or
                    std.mem.eql(u8, object.role, "sparse_batch") or
                    std.mem.eql(u8, object.role, "artifact_batch");
                if (vector == vectors) return object;
            }
        }
        unreachable;
    }
};

/// Presents both the released AFB1 typed stream and an AFB2 portable object
/// bundle as the same logical sequence of portable blocks. AFB2 is verified
/// object-by-object, so file restore retains the one-block memory bound.
fn PortableArchiveReader(comptime RawReader: type) type {
    return struct {
        const Self = @This();

        raw: *RawReader,
        header: backup_codec.FileHeader,
        manifest: ?backup_bundle.ParsedManifest = null,
        manifest_pending: bool,
        next_ordinal: u32 = 0,
        staging_order: ?StagedVectorOrder = null,
        done: bool = false,
        indexed: bool = false,
        blob_offsets: []?backup_bundle.FooterIndexEntry = &.{},
        base: ?PortableBaseBlobSource = null,
        trailer: ?backup_bundle.Trailer = null,
        logical_hasher: std.crypto.hash.Blake3 = std.crypto.hash.Blake3.init(.{}),
        completed_pass_fingerprint: ?backup_codec.FileReader.Fingerprint = null,
        generation_changed: bool = false,

        fn init(raw: *RawReader) !Self {
            return initWithBase(raw, null);
        }

        fn initWithBase(raw: *RawReader, base: ?PortableBaseBlobSource) !Self {
            const header = try raw.readHeader();
            if (header.format_version == backup_codec.legacy_format_version and base != null)
                return error.UnexpectedBackupBase;
            const trailer = if (header.format_version == backup_codec.format_version)
                try readAndLimitAfb2Trailer(RawReader, raw)
            else
                null;
            var self: Self = .{
                .raw = raw,
                .header = header,
                .manifest_pending = header.format_version == backup_codec.format_version,
                .base = base,
                .trailer = trailer,
            };
            self.observeHeader(header);
            return self;
        }

        pub fn deinit(self: *Self, alloc: Allocator) void {
            if (self.manifest) |*manifest| manifest.deinit();
            if (self.blob_offsets.len > 0) alloc.free(self.blob_offsets);
            self.* = undefined;
        }

        pub fn readHeader(self: *Self) !backup_codec.FileHeader {
            return self.header;
        }

        // AFB2 readBlock already parsed and validated the complete inventory.
        // A reset retains it only for an authenticated, pinned file view.
        fn manifestReaderVersion(self: *const Self) !u32 {
            const manifest = self.manifest orelse return error.InvalidBackupManifest;
            return manifest.value.compatibility.min_afb_reader;
        }

        /// Rewinds the logical archive without retaining decoded rows. AFB2
        /// uses positional reads for objects, so its pass fingerprint belongs
        /// here rather than to the physical framing reader.
        pub fn reset(self: *Self, alloc: Allocator) !void {
            if (self.header.format_version == backup_codec.legacy_format_version) {
                self.raw.reset();
                self.header = try self.raw.readHeader();
                return;
            }
            if (!self.done) return error.EndOfStream;
            const fingerprint = self.currentLogicalFingerprint();
            if (self.completed_pass_fingerprint) |expected| {
                if (!std.mem.eql(u8, &expected, &fingerprint)) self.generation_changed = true;
            } else {
                self.completed_pass_fingerprint = fingerprint;
            }
            const pinned_source: ?*@import("encrypted_backup.zig").IndexedFile = if (comptime RawReader == backup_codec.FileReader)
                if (self.raw.view == null) self.raw.encrypted else null
            else
                null;
            if (pinned_source) |source| {
                // The file view authenticates every reread against its initial
                // scan. Retain the manifest and footer already validated from
                // that view while replay still verifies the logical transcript.
                try source.checkUnchanged();
            } else {
                if (self.manifest) |*manifest| manifest.deinit();
                self.manifest = null;
                if (self.blob_offsets.len > 0) alloc.free(self.blob_offsets);
                self.blob_offsets = &.{};
                self.indexed = false;
            }
            self.raw.reset();
            const header = try self.raw.readHeader();
            self.header = header;
            self.manifest_pending = true;
            self.next_ordinal = 0;
            self.done = false;
            self.logical_hasher = std.crypto.hash.Blake3.init(.{});
            self.observeHeader(header);
        }

        pub fn verifiedFingerprint(self: *const Self) !backup_codec.FileReader.Fingerprint {
            if (RawReader != backup_codec.FileReader)
                @compileError("portable file fingerprints require backup_codec.FileReader");
            if (self.header.format_version == backup_codec.legacy_format_version)
                return try self.raw.verifiedFingerprint();
            if (!self.done) return error.EndOfStream;
            if (self.generation_changed) return error.SourceFileChanged;
            const fingerprint = self.currentLogicalFingerprint();
            if (self.completed_pass_fingerprint) |expected| {
                if (!std.mem.eql(u8, &expected, &fingerprint)) return error.SourceFileChanged;
                return expected;
            }
            return fingerprint;
        }

        pub fn verifyFingerprint(self: *const Self, expected: backup_codec.FileReader.Fingerprint) !void {
            const actual = try self.verifiedFingerprint();
            if (!std.mem.eql(u8, &expected, &actual)) return error.SourceFileChanged;
        }

        fn observeHeader(self: *Self, header: backup_codec.FileHeader) void {
            var encoded: [44]u8 = undefined;
            std.mem.writeInt(u32, encoded[0..4], header.format_version, .little);
            std.mem.writeInt(u32, encoded[4..8], header.flags, .little);
            std.mem.writeInt(i64, encoded[8..16], header.created_at_ns, .little);
            @memcpy(encoded[16..32], &header.backup_id);
            std.mem.writeInt(u32, encoded[32..36], header.table_count, .little);
            std.mem.writeInt(u32, encoded[36..40], header.shard_count, .little);
            std.mem.writeInt(u32, encoded[40..44], 0x48445232, .little);
            self.logical_hasher.update(&encoded);
        }

        fn observeLogicalBlock(self: *Self, block_type: backup_codec.BlockType, payload: []const u8) void {
            const tag = [_]u8{@backingInt(block_type)};
            var len: [8]u8 = undefined;
            std.mem.writeInt(u64, &len, @intCast(payload.len), .little);
            self.logical_hasher.update(&tag);
            self.logical_hasher.update(&len);
            self.logical_hasher.update(payload);
        }

        fn currentLogicalFingerprint(self: *const Self) backup_codec.FileReader.Fingerprint {
            var fingerprint: backup_codec.FileReader.Fingerprint = undefined;
            self.logical_hasher.final(&fingerprint);
            return fingerprint;
        }

        pub fn hasRemaining(self: *const Self) bool {
            return if (self.header.format_version == backup_codec.legacy_format_version)
                self.raw.hasRemaining()
            else
                !self.done;
        }

        pub fn readBlock(self: *Self, alloc: Allocator) !backup_codec.Block {
            return self.readBlockLimited(alloc, backup_codec.max_block_payload_bytes);
        }

        pub fn readBlockLimited(self: *Self, alloc: Allocator, max_bytes: usize) !backup_codec.Block {
            if (self.header.format_version == backup_codec.legacy_format_version)
                return try self.raw.readBlockLimited(alloc, max_bytes);
            if (self.done) return error.EndOfStream;

            if (self.manifest_pending) {
                const manifest_block = try self.raw.readBlockLimited(alloc, max_bytes);
                errdefer alloc.free(manifest_block.payload);
                if (manifest_block.block_type != .bundle_manifest) return error.InvalidBackupManifest;
                if (self.manifest == null) {
                    var manifest = try backup_bundle.parseManifest(alloc, manifest_block.payload);
                    errdefer manifest.deinit();
                    try backup_bundle.validateReadablePayloadFeatures(manifest.value);
                    if (manifest.value.representation != .portable or manifest.value.objects.len == 0 or
                        manifest.value.blobs.len == 0)
                        return error.BackupArtifactFormatMismatch;
                    switch (manifest.value.mode) {
                        .full => if (self.base != null) return error.UnexpectedBackupBase,
                        .delta => {
                            const supplied = self.base orelse return error.BackupBaseRequired;
                            try backup_bundle.validateSha256(supplied.manifest_sha256);
                            if (!std.mem.eql(
                                u8,
                                manifest.value.parent_manifest_sha256.?,
                                supplied.manifest_sha256,
                            )) return error.BackupBaseMismatch;
                        },
                    }
                    self.manifest = manifest;
                }
                if (self.staging_order != null) self.staging_order = .init(self.manifest.?.value.objects);
                self.manifest_pending = false;
                self.observeLogicalBlock(manifest_block.block_type, manifest_block.payload);
                return manifest_block;
            }

            const manifest = &(self.manifest orelse return error.InvalidBackupManifest).value;
            if (self.next_ordinal >= manifest.objects.len) return error.IncompleteBackupInventory;
            var order = self.staging_order;
            const descriptor = if (order) |*staging|
                staging.next(manifest.objects, self.next_ordinal)
            else
                manifest.objects[self.next_ordinal];
            if (descriptor.size_bytes > max_bytes) return error.BackupExpansionLimitExceeded;
            const blob_index = backup_bundle.blobIndex(manifest.blobs, descriptor.sha256) orelse
                return error.IncompleteBackupInventory;
            try self.ensureIndex(alloc);
            const block_type = std.meta.stringToEnum(backup_codec.BlockType, descriptor.role) orelse
                return error.InvalidBackupManifest;
            switch (block_type) {
                .bundle_manifest, .blob_header, .blob_chunk, .footer_index => return error.InvalidBackupManifest,
                else => {},
            }
            const payload = if (manifest.blobs[blob_index].included) blk: {
                const footer_entry = self.blob_offsets[blob_index] orelse
                    return error.IncompleteBackupInventory;
                break :blk try self.readBlobAt(alloc, blob_index, footer_entry.header_offset);
            } else try self.readBaseBlob(alloc, blob_index);
            self.staging_order = order;
            self.next_ordinal += 1;
            if (self.next_ordinal == manifest.objects.len) self.done = true;
            self.observeLogicalBlock(block_type, payload);
            return .{ .block_type = block_type, .payload = payload };
        }

        /// Scans and verifies physical blobs once, retaining only the bounded
        /// digest-to-offset index. Logical objects can then be replayed in path
        /// order without retaining an archive-sized payload cache.
        fn ensureIndex(self: *Self, alloc: Allocator) !void {
            if (self.indexed) return;
            const manifest = &(self.manifest orelse return error.InvalidBackupManifest).value;
            const trailer = self.trailer orelse return error.InvalidBundleFooter;
            const offsets = try alloc.alloc(?backup_bundle.FooterIndexEntry, manifest.blobs.len);
            errdefer alloc.free(offsets);
            @memset(offsets, null);
            var cursor = self.raw.*;
            cursor.pos = @intCast(trailer.footer_offset);
            const raw_footer = try cursor.readBlock(alloc);
            defer alloc.free(raw_footer.payload);
            if (raw_footer.block_type != .footer_index or
                raw_footer.payload.len != trailer.footer_payload_size or cursor.hasRemaining())
                return error.InvalidBundleFooter;
            const footer = try backup_bundle.decodeFooterIndexAlloc(alloc, raw_footer.payload);
            defer alloc.free(footer);
            for (footer) |entry| {
                const digest_hex = std.fmt.bytesToHex(entry.sha256, .lower);
                const blob_index = backup_bundle.blobIndex(manifest.blobs, &digest_hex) orelse
                    return error.InvalidBundleFooter;
                const blob = manifest.blobs[blob_index];
                if (!blob.included or offsets[blob_index] != null or
                    entry.header_offset >= trailer.footer_offset or
                    entry.stored_size_bytes != blob.stored_size_bytes)
                    return error.InvalidBundleFooter;
                offsets[blob_index] = entry;
            }
            for (manifest.blobs, offsets) |blob, entry| {
                if (blob.included != (entry != null)) return error.IncompleteBackupInventory;
            }
            self.blob_offsets = offsets;
            self.indexed = true;
        }

        fn readBlobAt(self: *Self, alloc: Allocator, blob_index: usize, header_offset: u64) ![]u8 {
            const manifest = &(self.manifest orelse return error.InvalidBackupManifest).value;
            const blob = manifest.blobs[blob_index];
            return readBlobPayload(self.raw, alloc, blob, blob_index, header_offset, (self.trailer orelse return error.InvalidBundleFooter).footer_offset);
        }

        fn readBlobPayload(raw: *RawReader, alloc: Allocator, blob: backup_bundle.BlobDescriptor, blob_index: usize, header_offset: u64, footer_offset: u64) ![]u8 {
            var cursor = raw.*;
            cursor.pos = @intCast(header_offset);
            const raw_header = try cursor.readBlockLimited(alloc, backup_bundle.max_blob_header_bytes);
            defer alloc.free(raw_header.payload);
            if (raw_header.block_type != .blob_header) return error.InvalidBackupManifest;
            var blob_header = try backup_bundle.decodeBlobHeader(alloc, raw_header.payload);
            defer blob_header.deinit(alloc);
            const digest_hex = std.fmt.bytesToHex(blob_header.sha256, .lower);
            if (blob_header.ordinal != blob_index or blob_header.compression != .none or
                !std.mem.eql(u8, blob.sha256, &digest_hex) or
                !std.mem.startsWith(u8, blob_header.logical_path, "blobs/") or
                !std.mem.eql(u8, blob_header.logical_path["blobs/".len..], blob.sha256) or
                !std.mem.eql(u8, blob_header.role, "portable_blob") or
                blob_header.logical_size_bytes != blob.logical_size_bytes or
                blob_header.stored_size_bytes != blob.stored_size_bytes or
                blob.stored_size_bytes > backup_codec.max_block_payload_bytes)
                return error.BackupArtifactIntegrityMismatch;
            const payload = try alloc.alloc(u8, @intCast(blob.stored_size_bytes));
            errdefer {
                std.crypto.secureZero(u8, payload);
                alloc.free(payload);
            }
            var written: usize = 0;
            while (written < payload.len) {
                var prefix: [backup_bundle.blob_chunk_prefix_bytes]u8 = undefined;
                const bytes = payload[written..][0..@min(backup_bundle.native_chunk_target_bytes, payload.len - written)];
                const n = try backup_codec.readBlockPartsInto(&cursor, alloc, .blob_chunk, &prefix, bytes);
                if (n == 0 or !std.mem.eql(u8, &prefix, &backup_bundle.blobChunkPrefix(blob_header.ordinal, written)))
                    return error.InvalidNativeFileChunk;
                written += n;
            }
            if (@as(u64, @intCast(cursor.pos)) > footer_offset)
                return error.InvalidBundleFooter;
            var actual: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(payload, &actual, .{});
            if (!std.crypto.timing_safe.eql(@TypeOf(actual), actual, blob_header.sha256))
                return error.BackupArtifactIntegrityMismatch;
            return payload;
        }

        fn readBaseBlob(self: *Self, alloc: Allocator, blob_index: usize) ![]u8 {
            const blob = (self.manifest orelse return error.InvalidBackupManifest).value.blobs[blob_index];
            const source = self.base orelse return error.BackupBaseRequired;
            if (blob.logical_size_bytes > backup_codec.max_block_payload_bytes)
                return error.BackupBlockTooLarge;
            const payload = try source.read_alloc(
                source.context,
                alloc,
                blob.sha256,
                blob.logical_size_bytes,
                backup_codec.max_block_payload_bytes,
            );
            errdefer alloc.free(payload);
            if (payload.len != blob.logical_size_bytes) return error.BackupArtifactIntegrityMismatch;
            var actual: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
            std.crypto.hash.sha2.Sha256.hash(payload, &actual, .{});
            const actual_hex = std.fmt.bytesToHex(actual, .lower);
            if (!std.mem.eql(u8, &actual_hex, blob.sha256))
                return error.BackupArtifactIntegrityMismatch;
            return payload;
        }
    };
}

pub const default_schema_cache_bytes: usize = 16 * 1024 * 1024;

/// Options shared by direct and independently compiled staged restore decoders.
pub const RestoreImportOptions = struct {
    identity_namespace: ?doc_identity.Namespace = null,
    embedding_source_fields: []const ImportOptions.EmbeddingSourceField = &.{},
    /// Producer declarations from the authenticated repository companion.
    context_producers: []const []const u8 = &.{},
    cancellation: @import("db/types.zig").CancellationToken = .none,
};

pub const ImportOptions = struct {
    pub const EmbeddingSourceField = struct {
        index_name: []const u8,
        field_name: []const u8,
    };

    /// Expected proof comes from the authenticated aggregate manifest. This
    /// permits only disposable logical decoding, never direct publication.
    cohort: ?CohortProof = null,
    /// Import a single table into an independent Lite owner. A cohort witness
    /// is informational only; constraints and coordinated artifacts still fail.
    detach_uncoordinated_cohort: bool = false,
    source_copy: ?SourceCopyProof = null,
    identity_namespace: ?doc_identity.Namespace = null,
    prefer_existing_identity_namespace: bool = false,
    import_derived_indexes: bool = true,
    embedding_source_fields: []const EmbeddingSourceField = &.{},
    context_producers: []const []const u8 = &.{},
    bundle_base: ?PortableBaseBlobSource = null,
    /// The destination is disposable and cannot become visible until this
    /// function succeeds. This enables validate-and-apply in one streaming
    /// pass; any error is handled by discarding the staging generation.
    unpublished_staging: bool = false,
    progress_context: ?*anyopaque = null,
    progress_fn: ?*const fn (?*anyopaque, ImportProgress) void = null,
    cancellation: @import("antfly_cancellation").CancellationToken = .none,
    /// Decoded historical epochs, not total archive history. A single oversized
    /// epoch may exceed this budget while its row is being validated.
    schema_cache_bytes: usize = default_schema_cache_bytes,
};

pub const ImportProgress = @import("../common/restore_progress.zig").Progress;

pub const cohort_import_checkpoint_key = "\x00\x00__metadata__:portable_cohort_import";
const CohortImportCheckpoint = struct {
    scope: [32]u8,
    proof_digest: [32]u8,
    min_afb_reader: u32 = backup_bundle.base_afb_reader_version,
    audience_archive_scope: ?[32]u8 = null,
    object_count: u32 = 0,
    footer_offset: u64 = 0,
    ordinal: u32 = 0,
    row: u32 = 0,
    rows: u64 = 0,
    expected_rows: ?u64 = null,
    repository_namespace_seen: bool = false,
    phase: enum { objects, layouts, public_layouts, done } = .objects,
    cursor: []const u8 = "",
    saw_rows: bool = false,
    saw_relational: bool = false,
    saw_document: bool = false,
    source_integrity_last_key: []const u8 = "",
    source_proof_last_digest: []const u8 = "",
    pub fn jsonStringify(self: @This(), jw: anytype) @TypeOf(jw.*).Error!void {
        try @import("db/relational/integrity/json.zig").write(self, jw);
    }
};

/// Only the verified staged decoder may establish the current archive scope.
/// A native snapshot might contain an earlier decoder checkpoint, which is
/// independent of the current restore plan.
pub fn restoredAudienceArchiveScope(alloc: Allocator, store: *DocStore, scope: [32]u8) !?[32]u8 {
    const bytes = store.get(alloc, cohort_import_checkpoint_key) catch |err| switch (err) {
        error.NotFound => return null,
        else => return err,
    };
    defer alloc.free(bytes);
    var parsed = try record_reader.parseFromSlice(CohortImportCheckpoint, alloc, bytes, .{});
    defer parsed.deinit();
    if (!std.mem.eql(u8, &parsed.value.scope, &scope)) return null;
    if (parsed.value.phase != .done) return error.InvalidRestoreSourceCheckpoint;
    return parsed.value.audience_archive_scope;
}

const CohortObject = struct {
    kind: backup_codec.BlockType,
    blob: backup_bundle.BlobDescriptor,
    blob_index: u32,
    header_offset: u64,
};
const cohort_import_cache_key = "\x00\x00__metadata__:portable_cohort_cache";
const CohortCachedBlock = struct {
    ordinal: u32,
    rows: u32,

    /// Both cache encodings hold exactly 128 records except for the last
    /// page. An empty object has one empty page and no continuation.
    fn select(self: @This(), reader: anytype, row: u32, max_rows: usize) !usize {
        const skip = row % 128;
        const start = row - skip;
        if (row > self.rows or (row != 0 and row == self.rows) or
            reader.remaining != @min(128, self.rows - start)) return error.InvalidRestoreSourceCheckpoint;
        for (0..skip) |_| _ = try reader.next();
        return @min(reader.remaining, max_rows);
    }
};
fn cohortObjectKey(alloc: Allocator, ordinal: u32) ![]u8 {
    return std.fmt.allocPrint(alloc, "\x00\x00__metadata__:portable_cohort_object:{d}", .{ordinal});
}
fn cohortPageKey(alloc: Allocator, page: u32) ![]u8 {
    return std.fmt.allocPrint(alloc, "\x00\x00__metadata__:portable_cohort_page:{d}", .{page});
}

/// A repository snapshot is authenticated by its complete artifact digest,
/// not by a distributed cohort seal. The logical decoder additionally checks
/// the source's actual namespace and public schema before completing import.
/// Callers must verify the full artifact digest before using this proof.
pub const RepositorySnapshotProof = struct {
    namespace: doc_identity.Namespace,
    schema_digest: [32]u8,
    artifact_digest: [32]u8,
    fn matchesNamespace(self: @This(), raw: []const u8) !bool {
        if (raw.len != 24) return error.InvalidDocIdentityNamespace;
        return self.namespace.eql(.{ .table_id = std.mem.readInt(u64, raw[0..8], .big), .shard_id = std.mem.readInt(u64, raw[8..16], .big), .range_id = std.mem.readInt(u64, raw[16..24], .big) });
    }
    pub fn encode(self: @This()) ![88]u8 {
        if (self.namespace.table_id == 0 or self.namespace.shard_id == 0 or self.namespace.range_id == 0 or std.mem.allEqual(u8, &self.schema_digest, 0) or std.mem.allEqual(u8, &self.artifact_digest, 0)) return error.BackupIntegrityFailure;
        var bytes: [88]u8 = undefined;
        std.mem.writeInt(u64, bytes[0..8], self.namespace.table_id, .little);
        std.mem.writeInt(u64, bytes[8..16], self.namespace.shard_id, .little);
        std.mem.writeInt(u64, bytes[16..24], self.namespace.range_id, .little);
        @memcpy(bytes[24..56], &self.schema_digest);
        @memcpy(bytes[56..88], &self.artifact_digest);
        return bytes;
    }
};

pub const StagedImportProof = union(enum) {
    repository_snapshot: RepositorySnapshotProof,
    cohort: CohortProof,
    source_copy: SourceCopyProof,
    fn namespace(self: StagedImportProof) doc_identity.Namespace {
        return switch (self) {
            .repository_snapshot => |proof| proof.namespace,
            .cohort => |proof| proof.namespace,
            .source_copy => |proof| proof.scope.fence.namespace,
        };
    }
    fn digest(self: StagedImportProof) ![32]u8 {
        var hash = std.crypto.hash.Blake3.init(.{});
        switch (self) {
            .repository_snapshot => |proof| {
                hash.update("antfly:repository-snapshot:v1");
                hash.update(&try proof.encode());
            },
            .cohort => |proof| hash.update(&try proof.encode()),
            .source_copy => |proof| hash.update(&try proof.encode()),
        }
        var value: [32]u8 = undefined;
        hash.final(&value);
        return value;
    }
};

fn loadCohortArchive(alloc: Allocator, store: *DocStore, proof: StagedImportProof, state: CohortImportCheckpoint) !PortableArchiveValidation {
    var archive: PortableArchiveValidation = .{ .format_version = 2, .min_afb_reader = state.min_afb_reader, .cohort = if (proof == .cohort) proof.cohort else null, .source_copy = if (proof == .source_copy) proof.source_copy else null, .detach_uncoordinated_cohort = proof == .repository_snapshot, .staging_store = store, .snapshot_alloc = alloc, .durable_schemas = true, .document_row_count = state.rows, .saw_document_block = state.saw_rows, .saw_relational_rows = state.saw_relational, .saw_document_rows = state.saw_document };
    errdefer archive.deinit(alloc);
    archive.audience_archive_scope = state.audience_archive_scope;
    if (state.source_integrity_last_key.len > archive.source_integrity_last_key.len) return error.InvalidRestoreSourceCheckpoint;
    @memcpy(archive.source_integrity_last_key[0..state.source_integrity_last_key.len], state.source_integrity_last_key);
    archive.source_integrity_last_key_len = state.source_integrity_last_key.len;
    if (state.source_proof_last_digest.len != 0) {
        if (state.source_proof_last_digest.len != 32) return error.InvalidRestoreSourceCheckpoint;
        archive.source_proof_last_digest = state.source_proof_last_digest[0..32].*;
    }
    for ([_][]const u8{ cohort_proof_key, policy_bundle.key, source_copy_proof_key, source_integrity_key, source_integrity_catalog_key, source_integrity_activation_key, storage_schema.schema_key, "\x00\x00__metadata__:schema_json", table_catalog.key, relational_index_catalog.head_key }) |key| {
        const value = store.get(alloc, key) catch |err| switch (err) {
            error.NotFound => continue,
            else => return err,
        };
        defer alloc.free(value);
        try validateMetadataEntries(alloc, &.{.{ .key = key, .value = value }}, &archive);
    }
    if (archive.relational_index_head) |head| {
        const key = relational_index_catalog.blobKey(head.blob_digest);
        const value = store.get(alloc, &key) catch |err| switch (err) {
            error.NotFound => return archive,
            else => return err,
        };
        defer alloc.free(value);
        try validateMetadataEntries(alloc, &.{.{ .key = &key, .value = value }}, &archive);
    }
    return archive;
}

/// Checkpointed logical decoder for authenticated, full AFB2 cohort artifacts.
/// The caller owns an unpublished LSM directory and has verified the full file
/// digest. Each call commits at most one bounded row/metadata page together
/// with its exact archive cursor. Source identities are rebuilt, not copied.
pub fn importCohortFilePage(alloc: Allocator, store: *DocStore, io: std.Io, file: std.Io.File, size: u64, proof: CohortProof, scope: [32]u8, max_rows: usize, cancellation: @import("antfly_cancellation").CancellationToken) !bool {
    return importStagedFilePage(alloc, store, io, file, size, .{ .cohort = proof }, scope, max_rows, cancellation);
}

pub fn importRepositorySnapshotFilePage(alloc: Allocator, store: *DocStore, io: std.Io, file: std.Io.File, size: u64, proof: RepositorySnapshotProof, scope: [32]u8, max_rows: usize, cancellation: @import("antfly_cancellation").CancellationToken) !bool {
    return importStagedFilePage(alloc, store, io, file, size, .{ .repository_snapshot = proof }, scope, max_rows, cancellation);
}

pub fn importSourceCopyFilePage(alloc: Allocator, store: *DocStore, io: std.Io, file: std.Io.File, size: u64, proof: SourceCopyProof, scope: [32]u8, max_rows: usize, cancellation: @import("antfly_cancellation").CancellationToken) !bool {
    return importStagedFilePage(alloc, store, io, file, size, .{ .source_copy = proof }, scope, max_rows, cancellation);
}

/// Rows and their cursor share a transaction. Make that transaction recoverable
/// before acknowledging the page, without flushing/compacting the LSM for each
/// small manifest, schema or row step. Physical decoder publication has its own
/// final barrier.
fn syncImportCheckpoint(store: *DocStore) !void {
    try store.syncReplayState();
}

fn importStagedFilePage(alloc: Allocator, store: *DocStore, io: std.Io, file: std.Io.File, size: u64, proof: StagedImportProof, scope: [32]u8, max_rows: usize, cancellation: @import("antfly_cancellation").CancellationToken) !bool {
    var raw = backup_codec.FileReader.init(io, file, size);
    return importStagedReaderPage(alloc, store, &raw, proof, scope, max_rows, cancellation);
}

pub fn importStagedReaderPage(alloc: Allocator, store: *DocStore, raw: *backup_codec.FileReader, proof: StagedImportProof, scope: [32]u8, max_rows: usize, cancellation: @import("antfly_cancellation").CancellationToken) !bool {
    if (max_rows == 0 or max_rows > 128) return error.InvalidBackupRequest;
    if (proof == .repository_snapshot) _ = try proof.repository_snapshot.encode();
    try cancellation.check();
    if (!try raw.file.tryLock(raw.io, .shared)) return error.WriterLocked;
    defer raw.file.unlock(raw.io);
    const size = raw.size;
    if (raw.view == null and (try raw.file.stat(raw.io)).size != size) return error.SourceFileChanged;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const owned = arena.allocator();
    const raw_state = store.get(owned, cohort_import_checkpoint_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    const proof_digest = try proof.digest();
    var state: CohortImportCheckpoint = if (raw_state) |bytes| (try record_reader.parseFromSlice(CohortImportCheckpoint, owned, bytes, .{})).value else .{ .scope = scope, .proof_digest = proof_digest };
    if (!std.mem.eql(u8, &state.scope, &scope) or !std.mem.eql(u8, &state.proof_digest, &proof_digest)) return error.RestoreStagingScopeChanged;
    if (state.phase == .done) return true;
    var archive = try loadCohortArchive(alloc, store, proof, state);
    defer archive.deinit(alloc);
    if (state.phase == .layouts or state.phase == .public_layouts) {
        const prefix = if (state.phase == .layouts) schema_version_prefix else public_table_schema.versioned_schema_key_prefix;
        var read = try store.beginReadTxn();
        defer read.abort();
        var cursor = try read.openCursor();
        defer cursor.close();
        var entry = try cursor.seekAtOrAfter(if (state.cursor.len == 0) prefix else state.cursor);
        if (state.cursor.len != 0 and entry != null and std.mem.eql(u8, entry.?.key, state.cursor)) entry = try cursor.next();
        var count: usize = 0;
        const deadline = platform_time.monotonicNs() +| 100 * std.time.ns_per_ms;
        while (entry) |kv| : (entry = try cursor.next()) {
            if (!std.mem.startsWith(u8, kv.key, prefix)) break;
            try cancellation.check();
            if (count == max_rows or (count != 0 and platform_time.monotonicNs() >= deadline)) break;
            const version = if (state.phase == .layouts)
                (storage_schema.schemaVersionFromKey(kv.key) catch return error.InvalidMetadataBatch) orelse continue
            else
                std.fmt.parseInt(u32, kv.key[prefix.len..], 10) catch return error.InvalidMetadataBatch;
            const epoch = (try archive.epochForVersion(version)) orelse return error.InvalidSchema;
            if (epoch.validator) |validator| {
                if (archive.active_public_validator) |active| if (active.schema.version == version) {
                    const json_key = try public_table_schema.versionedSchemaKeyAlloc(owned, version);
                    const json = try store.get(owned, json_key);
                    var digest: [32]u8 = undefined;
                    std.crypto.hash.Blake3.hash(json, &digest, .{});
                    if (!std.mem.eql(u8, &digest, &archive.active_public_digest.?)) return error.InvalidBackupRequest;
                };
                const derived = try public_table_schema.deriveRuntimeTableSchema(alloc, validator.schema);
                defer storage_schema.freeSchema(alloc, derived);
                if (!try storage_schema.schemasEqualForPublicBinding(alloc, epoch.layout.schema, derived)) return error.InvalidBackupRequest;
            } else if (epoch.layout.schema.requires_public_schema or state.phase == .public_layouts) return error.InvalidBackupRequest;
            state.cursor = try owned.dupe(u8, kv.key);
            count += 1;
        }
        if (entry == null or !std.mem.startsWith(u8, entry.?.key, prefix)) {
            state.phase = if (state.phase == .layouts) .public_layouts else .done;
            state.cursor = "";
            if (state.phase == .done) {
                try archive.finish(alloc);
                if (proof == .repository_snapshot) {
                    if (!state.repository_namespace_seen) return error.BackupIntegrityFailure;
                    const source_schema = try store.get(owned, "\x00\x00__metadata__:schema_json");
                    var source_digest: [32]u8 = undefined;
                    std.crypto.hash.Blake3.hash(source_schema, &source_digest, .{});
                    if (!std.mem.eql(u8, &source_digest, &proof.repository_snapshot.schema_digest)) return error.BackupIntegrityFailure;
                    if (archive.detached_cohort) {
                        // Keep the verified provenance in the private decoder
                        // so the existing owner protocol can attest an empty
                        // admission summary without transferring authority.
                        const raw_cohort = try read.get(cohort_proof_key);
                        const namespace = try uncoordinatedCohortNamespace(raw_cohort);
                        if (!namespace.eql(proof.namespace())) return error.BackupIntegrityFailure;
                        try requireUncoordinatedIntegrityState(alloc, &read, null);
                    }
                }
                if (state.rows != (state.expected_rows orelse return error.InvalidBackupManifest)) return error.InvalidBackupRequest;
                _ = try doc_identity.loadOrInitNamespace(store, proof.namespace(), true);
            }
        }
        const encoded = try std.json.Stringify.valueAlloc(owned, state, .{});
        try store.putBatch(&.{.{ .key = cohort_import_checkpoint_key, .value = encoded }}, &.{});
        try syncImportCheckpoint(store);
        return state.phase == .done;
    }
    if (state.object_count == 0) {
        // Index the authenticated bounded manifest once, not once per row
        // page. Subsequent slices fetch one fixed locator from the LSM.
        var reader = try PortableArchiveReader(backup_codec.FileReader).init(raw);
        defer reader.deinit(alloc);
        if (reader.header.format_version != 2) return error.UnsupportedBackupFormat;
        {
            const block = try reader.readBlock(alloc);
            defer alloc.free(block.payload);
            state.min_afb_reader = try reader.manifestReaderVersion();
            if (proof != .source_copy and state.min_afb_reader >= backup_bundle.context_audience_restore_reader_version)
                state.audience_archive_scope = audienceArchiveScope(block.payload);
        }
        try reader.ensureIndex(alloc);
        var locators: std.ArrayListUnmanaged(KVPair) = .empty;
        const manifest = reader.manifest.?.value;
        // As in primeReleasedPortableMetadata, v0.2 AFB2 writers could
        // emit rows before their schema. Assign metadata the first durable
        // locator slots, preserving order inside both groups. This avoids
        // another blob pass and makes pagination and restart agree. Never
        // reinterpret a sealed cohort, source copy or newer reader level.
        const prime = proof == .repository_snapshot and state.min_afb_reader == backup_bundle.base_afb_reader_version;
        var next_metadata: usize = 0;
        var next_object: usize = 0;
        if (prime) for (manifest.objects) |object| {
            try cancellation.check();
            if (std.mem.eql(u8, object.role, "metadata_batch")) next_object += 1;
        };
        for (manifest.objects) |object| {
            try cancellation.check();
            const index = backup_bundle.blobIndex(manifest.blobs, object.sha256) orelse return error.InvalidBackupManifest;
            const offset = reader.blob_offsets[index] orelse return error.BackupBaseRequired;
            const descriptor: CohortObject = .{ .kind = std.meta.stringToEnum(backup_codec.BlockType, object.role) orelse return error.InvalidBackupManifest, .blob = manifest.blobs[index], .blob_index = @intCast(index), .header_offset = offset.header_offset };
            switch (descriptor.kind) {
                .bundle_manifest, .blob_header, .blob_chunk, .footer_index => return error.InvalidBackupManifest,
                else => {},
            }
            const slot = if (prime and descriptor.kind == .metadata_batch) &next_metadata else &next_object;
            try locators.append(owned, .{ .key = try cohortObjectKey(owned, @intCast(slot.*)), .value = try std.json.Stringify.valueAlloc(owned, descriptor, .{}) });
            slot.* += 1;
        }
        state.object_count = @intCast(manifest.objects.len);
        state.footer_offset = reader.trailer.?.footer_offset;
        try locators.append(owned, .{ .key = cohort_import_checkpoint_key, .value = try std.json.Stringify.valueAlloc(owned, state, .{}) });
        try store.putBatch(locators.items, &.{});
        try syncImportCheckpoint(store);
        return false;
    }
    if (state.ordinal >= state.object_count or state.footer_offset >= size) return error.InvalidRestoreSourceCheckpoint;
    const locator = try store.get(owned, try cohortObjectKey(owned, state.ordinal));
    const object = (try record_reader.parseFromSlice(CohortObject, owned, locator, .{})).value;
    const cache_bytes = store.get(owned, cohort_import_cache_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    const cached = if (cache_bytes) |bytes| (try record_reader.parseFromSlice(CohortCachedBlock, owned, bytes, .{})).value else null;
    const import_artifacts = (proof == .cohort or proof == .repository_snapshot) and isCohortArtifactBlock(object.kind);
    const use_cache = (object.kind == .document_batch or import_artifacts) and cached != null and cached.?.ordinal == state.ordinal;
    const block: backup_codec.Block = .{ .block_type = object.kind, .payload = if (use_cache)
        try store.get(alloc, try cohortPageKey(owned, state.row / 128))
    else
        try PortableArchiveReader(backup_codec.FileReader).readBlobPayload(raw, alloc, object.blob, object.blob_index, object.header_offset, state.footer_offset) };
    defer alloc.free(block.payload);
    var writes: std.ArrayListUnmanaged(KVPair) = .empty;
    if (block.block_type == .document_batch) {
        if (state.expected_rows != null) return error.InvalidBackupManifest;
        if (proof != .repository_snapshot and !archive.saw_cohort and !archive.saw_source_copy) return error.BackupIntegrityFailure;
        if (!use_cache) {
            if (state.row != 0) return error.InvalidRestoreSourceCheckpoint;
            var reader = try backup_codec.DocumentBatchReader.init(block.payload);
            const rows = reader.remaining;
            var page: u32 = 0;
            // At least one page, plus the cache marker.
            try writes.ensureTotalCapacity(owned, (rows -| 1) / 128 + 2);
            while (true) : (page += 1) {
                try cancellation.check();
                writes.appendAssumeCapacity(.{ .key = try cohortPageKey(owned, page), .value = try reader.takePage(owned, 128) });
                if (reader.remaining == 0) break;
            }
            writes.appendAssumeCapacity(.{ .key = cohort_import_cache_key, .value = try std.json.Stringify.valueAlloc(owned, CohortCachedBlock{ .ordinal = state.ordinal, .rows = rows }, .{}) });
            try store.putBatch(writes.items, &.{});
            try syncImportCheckpoint(store);
            return false;
        }
        var reader = try backup_codec.DocumentBatchReader.init(block.payload);
        const count = try cached.?.select(&reader, state.row, max_rows);
        const selected = reader;
        const keys = try owned.alloc([]const u8, count);
        for (keys) |*key| {
            const entry = (try reader.next()).?;
            const physical = if (entry.value_flags & backup_codec.doc_value_flag_relational_row != 0) try internal_keys.relationalRowKeyAlloc(owned, entry.key) else try internal_keys.documentKeyAlloc(owned, entry.key);
            const existing = store.get(owned, physical) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
            if (existing != null) return error.InvalidBackupRequest;
            key.* = entry.key;
            state.saw_relational = state.saw_relational or entry.value_flags & backup_codec.doc_value_flag_relational_row != 0;
            state.saw_document = state.saw_document or entry.value_flags & backup_codec.doc_value_flag_relational_row == 0;
        }
        state.rows += count;
        state.saw_rows = true;
        state.row += @intCast(count);
        if (state.row == cached.?.rows) {
            state.row = 0;
            state.ordinal += 1;
        }
        if (state.ordinal == state.object_count) state.phase = .layouts;
        try doc_identity.appendBatchIdentityMetadataForNamespaceAlloc(owned, store, proof.namespace(), 1, &writes, keys, &.{}, null);
        try writes.append(owned, .{ .key = cohort_import_checkpoint_key, .value = try std.json.Stringify.valueAlloc(owned, state, .{}) });
        try cancellation.check();
        try validateAndImportDocumentRows(alloc, store, selected, count, &archive, writes.items);
    } else if (import_artifacts) {
        if (proof != .repository_snapshot and !archive.saw_cohort) return error.BackupIntegrityFailure;
        if (block.block_type == .producer_input_batch and (proof == .source_copy or state.min_afb_reader < backup_bundle.producer_input_reader_version))
            return error.InvalidBackupManifest;
        if (block.block_type == .artifact_lineage_batch and state.min_afb_reader < backup_bundle.artifact_lineage_reader_version)
            return error.InvalidBackupManifest;
        if (!use_cache) {
            if (state.row != 0) return error.InvalidRestoreSourceCheckpoint;
            // Only logical, document-owned artifacts cross the restore boundary.
            // In particular, never import source identities or index projections.
            var reader = try CohortArtifacts.init(alloc, block.block_type, block.payload);
            const rows = reader.remaining();
            var page: u32 = 0;
            while (true) : (page += 1) {
                try cancellation.check();
                const value = try reader.encodePage(alloc, owned);
                try writes.append(owned, .{ .key = try cohortPageKey(owned, page), .value = value });
                if (reader.remaining() == 0) break;
            }
            try writes.append(owned, .{ .key = cohort_import_cache_key, .value = try std.json.Stringify.valueAlloc(owned, CohortCachedBlock{ .ordinal = state.ordinal, .rows = rows }, .{}) });
            try cancellation.check();
            try store.putBatch(writes.items, &.{});
            try syncImportCheckpoint(store);
            return false;
        }
        var reader = try backup_codec.KeyValueBatchReader.init(block.payload);
        const count = try cached.?.select(&reader, state.row, max_rows);
        try writes.ensureTotalCapacity(owned, count + 1);
        var seen: std.StringHashMapUnmanaged(void) = .empty;
        for (0..count) |_| {
            const entry = (try reader.next()).?;
            try cancellation.check();
            if ((try seen.getOrPut(owned, entry.key)).found_existing) return error.InvalidBackupRequest;
            const existing = store.get(owned, entry.key) catch |err| switch (err) {
                error.NotFound => null,
                else => return err,
            };
            if (existing != null) return error.InvalidBackupRequest;
            try writes.append(owned, .{ .key = entry.key, .value = entry.value });
        }
        state.row += @intCast(count);
        if (state.row == cached.?.rows) {
            state.row = 0;
            state.ordinal += 1;
        }
        if (state.ordinal == state.object_count) state.phase = .layouts;
        try writes.append(owned, .{ .key = cohort_import_checkpoint_key, .value = try std.json.Stringify.valueAlloc(owned, state, .{}) });
        try cancellation.check();
        try store.putBatch(writes.items, &.{});
    } else {
        if (state.row != 0) return error.InvalidRestoreSourceCheckpoint;
        if (proof == .repository_snapshot and block.block_type == .doc_identity_batch) {
            var identities = try backup_codec.KeyValueBatchReader.init(block.payload);
            while (try identities.next()) |entry| if (std.mem.eql(u8, entry.key, &internal_keys.identity_namespace_key)) {
                if (state.repository_namespace_seen or !try proof.repository_snapshot.matchesNamespace(entry.value)) return error.BackupIntegrityFailure;
                state.repository_namespace_seen = true;
            };
        }
        if (block.block_type == .metadata_batch) {
            if (state.saw_rows) return error.InvalidBackupManifest;
            const entries = try backup_codec.decodeKeyValueBatch(owned, block.payload);
            try validateMetadataEntries(alloc, entries, &archive);
            for (entries) |entry| {
                const key = try restoreMetadataKey(owned, entry.key, &archive);
                const previous = store.get(owned, key) catch |err| switch (err) {
                    error.NotFound => null,
                    else => return err,
                };
                if (previous != null) return error.InvalidMetadataBatch;
                try writes.append(owned, .{ .key = key, .value = entry.value });
            }
        } else {
            // Validate framing for other objects, but neither source document
            // IDs nor derived artifact data is part of the logical decoder.
            try validatePortableImportBlockPayload(alloc, block.block_type, block.payload, .{ .import_derived_indexes = false }, &archive);
            if (block.block_type == .integrity_batch) state.source_integrity_last_key = try owned.dupe(u8, archive.source_integrity_last_key[0..archive.source_integrity_last_key_len]);
            if (block.block_type == .source_proof_batch) {
                state.source_proof_last_digest = try owned.dupe(u8, &archive.source_proof_last_digest.?);
                var proofs = try source_proof_batch.Reader.init(block.payload);
                while (try proofs.next()) |entry| {
                    const selected = source_proof_batch.importKey(proof.source_copy.scope.namespace(), entry.digest);
                    try writes.append(owned, .{ .key = try owned.dupe(u8, &selected), .value = entry.value });
                }
            }
            if (block.block_type == .file_footer) {
                if (state.expected_rows != null) return error.InvalidBackupManifest;
                state.expected_rows = (try backup_codec.decodeFileFooter(block.payload)).total_documents;
            }
        }
        state.ordinal += 1;
        if (state.ordinal == state.object_count) state.phase = .layouts;
        try writes.append(owned, .{ .key = cohort_import_checkpoint_key, .value = try std.json.Stringify.valueAlloc(owned, state, .{}) });
        try cancellation.check();
        try store.putBatch(writes.items, &.{});
    }
    try syncImportCheckpoint(store);
    return false;
}

fn isCohortArtifactBlock(kind: backup_codec.BlockType) bool {
    return switch (kind) {
        .embedding_batch, .sparse_batch, .edge_batch, .chunk_batch, .artifact_batch, .artifact_lineage_batch, .producer_input_batch => true,
        else => false,
    };
}

/// Borrow the immutable object. Only encoded pages survive until the atomic
/// cache transaction. Never import source identities or index projections.
const CohortArtifacts = union(enum) {
    vector: backup_codec.VectorBatchReader,
    edge: backup_codec.EdgeBatchReader,
    chunk: backup_codec.KeyValueBatchReader,
    asset: backup_codec.KeyValueBatchReader,
    lineage: backup_codec.KeyValueBatchReader,
    producer: backup_codec.KeyValueBatchReader,

    fn init(alloc: Allocator, kind: backup_codec.BlockType, payload: []const u8) !@This() {
        return switch (kind) {
            .embedding_batch, .sparse_batch => .{ .vector = try backup_codec.VectorBatchReader.init(kind, payload) },
            .edge_batch => .{ .edge = try backup_codec.EdgeBatchReader.init(payload) },
            .chunk_batch => .{ .chunk = try backup_codec.KeyValueBatchReader.init(payload) },
            .artifact_batch => .{ .asset = try backup_codec.KeyValueBatchReader.init(payload) },
            .producer_input_batch => .{ .producer = try producerInputReader(alloc, payload) },
            .artifact_lineage_batch => .{ .lineage = try archivedLineageReader(payload) },
            else => error.InvalidBackupRequest,
        };
    }

    fn remaining(self: *const @This()) u32 {
        return switch (self.*) {
            inline else => |reader| reader.remaining,
        };
    }

    fn encodePage(self: *@This(), scratch: Allocator, owned: Allocator) ![]u8 {
        var arena = std.heap.ArenaAllocator.init(scratch);
        defer arena.deinit();
        const alloc = arena.allocator();
        const entries = try alloc.alloc(backup_codec.KeyValueEntry, @min(self.remaining(), 128));
        for (entries) |*entry| entry.* = try self.next(alloc);
        return backup_codec.encodeKeyValueBatch(owned, entries);
    }

    fn next(self: *@This(), alloc: Allocator) !backup_codec.KeyValueEntry {
        switch (self.*) {
            .vector => |*reader| {
                const row = (try reader.next()).?;
                // Producer hashes are absent, so configured producers regenerate.
                return .{
                    .key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, row.doc_key, reader.index_name),
                    .value = try enrichment_artifact_codec.encodeImportedVectorAlloc(alloc, null, row.indices, row.values),
                };
            },
            .edge => |*reader| {
                const row = (try reader.next()).?;
                return .{
                    .key = try internal_keys.graphEdgeArtifactKeyAlloc(alloc, row.source_key, reader.index_name, row.edge_type, row.target_key),
                    .value = try graphArtifactValueFromPortableEdgeValueAlloc(alloc, row.value),
                };
            },
            .chunk, .asset => |*reader| {
                const entry = (try reader.next()).?;
                const ref = (try artifact_ids.decodeArtifactPublicIdAlloc(alloc, entry.key)) orelse return error.InvalidBackupRequest;
                try validatePortableArtifactEntry(alloc, ref, entry.value, if (self.* == .chunk) .chunk else .asset);
                return .{ .key = try artifact_ids.internalKeyForArtifactRefAlloc(alloc, ref), .value = entry.value };
            },
            .producer => |*reader| return (try reader.next()).?,
            .lineage => |*reader| {
                const entry = (try reader.next()).?;
                try context_dependency.validateArchivedLineageEntry(alloc, entry.key, entry.value);
                return entry;
            },
        }
    }
};

/// Import AFB data into the DocStore.
pub fn importPortable(alloc: Allocator, store: *DocStore, data: []const u8) !void {
    return try importPortableWithOptions(alloc, store, data, .{});
}

pub fn validatePortable(alloc: Allocator, data: []const u8) !void {
    try validatePortableImportBlocks(alloc, data, .{});
}

pub const FileInspectionOptions = struct {
    metadata_first: bool = false,
    max_input_bytes: u64 = 64 * 1024 * 1024 * 1024,
    max_logical_bytes: u64 = 128 * 1024 * 1024 * 1024,
    max_metadata_bytes: usize = std.math.maxInt(usize),
    max_document_bytes: usize = std.math.maxInt(usize),
    cancellation: @import("antfly_cancellation").CancellationToken = .none,
};

pub const FileInspection = struct {
    format_version: u32,
    size_bytes: u64,
    logical_bytes: u64,
    fingerprint: backup_codec.FileReader.Fingerprint,
};

/// Logical document decoding for read-only visitors. Uses the restore reader's
/// bounded schema cache and spool, including historical relational row layouts.
/// Only feed blocks authenticated by inspectPortableFileBlocks.
pub const InspectionDocumentDecoder = struct {
    archive: PortableArchiveValidation = .{ .format_version = 2, .min_afb_reader = backup_bundle.afb_reader_version, .detach_uncoordinated_cohort = true },

    pub fn useSnapshot(self: *@This(), alloc: Allocator, read: *DocStore.Txn) void {
        self.archive.snapshot = read;
        self.archive.snapshot_alloc = alloc;
    }

    pub fn requiresCoordinatedExport(self: *const @This()) bool {
        return self.archive.mounted_constraints_require_cohort;
    }

    pub fn deinit(self: *@This(), alloc: Allocator) void {
        self.archive.deinit(alloc);
    }

    pub fn metadataLimited(self: *@This(), alloc: Allocator, payload: []const u8, max_bytes: usize) !void {
        const reader = try backup_codec.KeyValueBatchReader.init(payload);
        try reader.checkEntryLimit(max_bytes);
        try validateMetadataBatchPayload(alloc, payload, &self.archive);
    }

    /// Enforce the logical output budget before retaining document JSON.
    pub fn documentJsonLimitedAlloc(self: *@This(), alloc: Allocator, entry: backup_codec.DocumentEntry, max_bytes: usize) ![]u8 {
        if (entry.value_flags & backup_codec.doc_value_flag_relational_row != 0) {
            const version = try relational_store.rowSchemaVersion(entry.value);
            const layout = (try self.archive.layoutForVersion(version)) orelse return error.InvalidBackupRequest;
            return relational_store.decodeValueForSchemaAndLayoutLimitedAlloc(alloc, entry.value, layout.schema.*, layout.physical, max_bytes);
        }
        if (entry.value_flags & backup_codec.doc_value_flag_compressed != 0)
            return backup_codec.decompressZstdLimited(alloc, entry.value, max_bytes);
        if (entry.value.len > max_bytes) return error.StreamTooLong;
        return alloc.dupe(u8, entry.value);
    }
};

/// Only asset/chunk payloads are materialized as documents. Vector and
/// resolution artifacts keep their own format and block admission contracts.
pub fn checkArtifactDocumentLimit(alloc: Allocator, payload: []const u8, max_bytes: usize) !void {
    var reader = try backup_codec.KeyValueBatchReader.init(payload);
    while (try reader.next()) |entry| {
        if (entry.value.len <= max_bytes) continue;
        var ref = (try artifact_ids.decodeArtifactPublicIdAlloc(alloc, entry.key)) orelse return error.InvalidBackupRequest;
        defer ref.deinit(alloc);
        if (ref.kind == .asset or ref.kind == .chunk) return error.StreamTooLong;
    }
}

/// Read-only seam for preparation and dependency inspectors. First validate
/// every logical record with the restore reader, then visit the authenticated
/// blocks from the same descriptor. No DB, enrichment runtime, or network is
/// opened. A callback must keep its output private until this function returns:
/// a late checksum failure or source mutation invalidates the entire report.
/// This validates the portable format, not destination/model/media eligibility.
/// Validate a pinned file without replaying its blocks through a visitor.
pub fn validatePortableFileWithLimits(alloc: Allocator, io: std.Io, file: std.Io.File, options: FileInspectionOptions) !void {
    _ = try validatedPortableLogicalBytes(alloc, io, file, options);
}

pub fn validatedPortableLogicalBytes(alloc: Allocator, io: std.Io, file: std.Io.File, options: FileInspectionOptions) !u64 {
    return (try inspectPortableFile(alloc, io, file, options, {}, null)).logical_bytes;
}

pub fn inspectPortableFileBlocks(
    alloc: Allocator,
    io: std.Io,
    file: std.Io.File,
    options: FileInspectionOptions,
    context: anytype,
    comptime visit: fn (@TypeOf(context), backup_codec.BlockType, []const u8) anyerror!void,
) !FileInspection {
    return try inspectPortableFile(alloc, io, file, options, context, visit);
}

fn inspectPortableFile(
    alloc: Allocator,
    io: std.Io,
    file: std.Io.File,
    options: FileInspectionOptions,
    context: anytype,
    comptime visitor: ?fn (@TypeOf(context), backup_codec.BlockType, []const u8) anyerror!void,
) !FileInspection {
    try options.cancellation.check();
    if (!try file.tryLock(io, .shared)) return error.WriterLocked;
    defer file.unlock(io);
    const initial_stat = try file.stat(io);
    if (initial_stat.kind != .file) return error.InvalidBackupRequest;
    if (initial_stat.size > options.max_input_bytes) return error.BackupInputLimitExceeded;
    var raw = backup_codec.FileReader.init(io, file, initial_stat.size);
    const result = try inspectPortableReader(alloc, &raw, options, context, visitor);
    const final_stat = try file.stat(io);
    if (final_stat.size != initial_stat.size or
        !std.meta.eql(final_stat.mtime, initial_stat.mtime) or
        !std.meta.eql(final_stat.ctime, initial_stat.ctime)) return error.SourceFileChanged;
    return result;
}

pub fn inspectEncryptedPortableBlocks(
    alloc: Allocator,
    source: *@import("encrypted_backup.zig").IndexedFile,
    options: FileInspectionOptions,
    context: anytype,
    comptime visit: fn (@TypeOf(context), backup_codec.BlockType, []const u8) anyerror!void,
) !FileInspection {
    try options.cancellation.check();
    if (source.size > options.max_input_bytes) return error.BackupInputLimitExceeded;
    var raw = backup_codec.FileReader.initEncrypted(source);
    const result = try inspectPortableReader(alloc, &raw, options, context, visit);
    try source.checkUnchanged();
    return result;
}

pub fn validateEncryptedPortableWithLimits(alloc: Allocator, source: *@import("encrypted_backup.zig").IndexedFile, options: FileInspectionOptions) !void {
    if (source.size > options.max_input_bytes) return error.BackupInputLimitExceeded;
    var raw = backup_codec.FileReader.initEncrypted(source);
    _ = try inspectPortableReader(alloc, &raw, options, {}, null);
    try source.checkUnchanged();
}

/// The next logical AFB2 object and the row to read within it.
pub const DocumentReplayPosition = struct {
    object: u32 = 0,
    row: u32 = 0,
};

/// Visit the document blocks of the same authenticated generation that
/// passed a full portable inspection. The caller holds the source lock and
/// establishes generation identity before using this replay pass.
pub fn visitVerifiedEncryptedPortableDocuments(
    alloc: Allocator,
    source: *@import("encrypted_backup.zig").IndexedFile,
    start: DocumentReplayPosition,
    cancellation: @import("antfly_cancellation").CancellationToken,
    context: anytype,
    comptime visit: fn (@TypeOf(context), DocumentReplayPosition, []const u8) anyerror!void,
) !void {
    try cancellation.check();
    try source.checkUnchanged();
    var raw = backup_codec.FileReader.initEncrypted(source);
    var reader = try PortableArchiveReader(backup_codec.FileReader).init(&raw);
    defer reader.deinit(alloc);
    if (reader.header.format_version != backup_codec.format_version) return error.UnsupportedBackupFormat;
    {
        const manifest_block = try reader.readBlock(alloc);
        std.crypto.secureZero(u8, @constCast(manifest_block.payload));
        alloc.free(manifest_block.payload);
    }
    const objects = reader.manifest.?.value.objects;
    const document_role = @tagName(backup_codec.BlockType.document_batch);
    if (start.object > objects.len or
        (start.row != 0 and (start.object == objects.len or !std.mem.eql(u8, objects[start.object].role, document_role))))
        return error.InvalidBackupReplayPosition;

    for (objects[start.object..], start.object..) |descriptor, object| {
        try cancellation.check();
        if (!std.mem.eql(u8, descriptor.role, document_role)) continue;
        // The earlier full inspection verified this immutable generation.
        // Seek by the authenticated footer instead of decoding earlier data.
        reader.next_ordinal = @intCast(object);
        const block = try reader.readBlock(alloc);
        defer {
            // The file reader owns this allocation.
            std.crypto.secureZero(u8, @constCast(block.payload));
            alloc.free(block.payload);
        }
        try visit(context, .{
            .object = @intCast(object),
            .row = if (object == start.object) start.row else 0,
        }, block.payload);
    }
    try source.checkUnchanged();
    try cancellation.check();
}

/// The caller holds the source generation stable through the final visitor pass.
pub fn inspectPortableReader(
    alloc: Allocator,
    raw: *backup_codec.FileReader,
    options: FileInspectionOptions,
    context: anytype,
    comptime visitor: ?fn (@TypeOf(context), backup_codec.BlockType, []const u8) anyerror!void,
) !FileInspection {
    // AFB2 excludes the physical trailer from the reader's logical end.
    try options.cancellation.check();
    if (raw.size > options.max_input_bytes) return error.BackupInputLimitExceeded;
    const source_size = raw.size;
    raw.max_block_bytes = std.math.cast(usize, options.max_logical_bytes) orelse std.math.maxInt(usize);
    var metadata: InspectionMetadata = .{};
    defer metadata.deinit(alloc);
    var reader: InspectionReader = .{
        .inner = try PortableArchiveReader(backup_codec.FileReader).init(raw),
        .options = options,
        .capture_metadata = if (visitor != null and options.metadata_first) &metadata else null,
    };
    defer reader.inner.deinit(alloc);
    // Inspection carries no destination authority. Accept only the same
    // informational cohort proofs allowed by unpublished uncoordinated import;
    // constraint schemas and admission records remain rejected by the reader.
    try validatePortableImportReader(alloc, &reader, .{ .cancellation = options.cancellation, .detach_uncoordinated_cohort = true });
    const fingerprint = try reader.verifiedFingerprint();
    const format_version = (try reader.readHeader()).format_version;
    const logical_bytes = reader.logical_bytes;
    if (comptime visitor) |visit| {
        try reader.reset(alloc);
        // Indexed ciphertext reads compare every cache refill to the original
        // authenticated plaintext. After a complete budget check, those reads
        // can reuse the nested document admission from the validated pass.
        reader.replays_admitted_documents = raw.encrypted != null and raw.view == null;
        if (options.metadata_first and metadata.complete) {
            for (metadata.blocks.items) |payload| {
                try options.cancellation.check();
                try visit(context, .metadata_batch, payload);
            }
            metadata.deinit(alloc);
        } else if (options.metadata_first) {
            _ = try reader.readHeader();
            while (reader.hasRemaining()) {
                const block = try reader.readBlock(alloc);
                defer alloc.free(block.payload);
                if (block.block_type == .metadata_batch) try visit(context, block.block_type, block.payload);
            }
            try reader.inner.verifyFingerprint(fingerprint);
            try reader.reset(alloc);
        }
        _ = try reader.readHeader();
        while (reader.hasRemaining()) {
            const block = try reader.readBlock(alloc);
            defer alloc.free(block.payload);
            if (!options.metadata_first or block.block_type != .metadata_batch)
                try visit(context, block.block_type, block.payload);
        }
        try reader.inner.verifyFingerprint(fingerprint);
    }
    try options.cancellation.check();
    return .{
        .format_version = format_version,
        .size_bytes = source_size,
        .logical_bytes = logical_bytes,
        .fingerprint = fingerprint,
    };
}

// Most archives have little schema metadata. Keep the first validated pass's
// metadata in wire order so the visitor can see it before any documents.
// Larger catalogs fall back to the streaming metadata pass.
const InspectionMetadata = struct {
    blocks: std.ArrayList([]u8) = .empty,
    remaining: usize = 256 * 1024,
    complete: bool = true,

    fn remember(self: *InspectionMetadata, alloc: Allocator, payload: []const u8) void {
        if (!self.complete) return;
        const cost = payload.len +| @sizeOf([]u8);
        if (cost > self.remaining) return self.deinit(alloc);
        self.blocks.ensureUnusedCapacity(alloc, 1) catch return self.deinit(alloc);
        const copy = alloc.dupe(u8, payload) catch return self.deinit(alloc);
        self.blocks.appendAssumeCapacity(copy);
        self.remaining -= cost;
    }

    fn deinit(self: *InspectionMetadata, alloc: Allocator) void {
        for (self.blocks.items) |bytes| {
            std.crypto.secureZero(u8, bytes);
            alloc.free(bytes);
        }
        self.blocks.deinit(alloc);
        self.* = .{ .complete = false };
    }
};

fn chargeInspectionBlock(
    alloc: Allocator,
    options: FileInspectionOptions,
    logical_bytes: *u64,
    kind: backup_codec.BlockType,
    payload: []const u8,
    replays_admitted_documents: bool,
) !void {
    if (payload.len > options.max_logical_bytes -| logical_bytes.*)
        return error.BackupExpansionLimitExceeded;
    logical_bytes.* += payload.len;
    if (kind == .metadata_batch or kind == .producer_input_batch) {
        const metadata = try backup_codec.KeyValueBatchReader.init(payload);
        const limit = if (kind == .metadata_batch) options.max_metadata_bytes else options.max_document_bytes;
        metadata.checkEntryLimit(limit) catch |err| switch (err) {
            error.StreamTooLong => return error.BackupExpansionLimitExceeded,
            else => return err,
        };
    }
    if (kind == .artifact_batch or kind == .chunk_batch) {
        checkArtifactDocumentLimit(alloc, payload, options.max_document_bytes) catch |err| switch (err) {
            error.StreamTooLong => return error.BackupExpansionLimitExceeded,
            else => return err,
        };
    }
    // A document may be compressed inside an already decoded block.
    // Charge its expansion before visiting it unless this exact block
    // has already been admitted and each reread pins its plaintext.
    if (kind == .document_batch and !replays_admitted_documents) {
        var reader = try backup_codec.DocumentBatchReader.init(payload);
        while (try reader.next()) |entry| {
            if (entry.value_flags & backup_codec.doc_value_flag_compressed == 0) {
                if (entry.value_flags & backup_codec.doc_value_flag_relational_row == 0 and entry.value.len > options.max_document_bytes)
                    return error.BackupExpansionLimitExceeded;
                continue;
            }
            try options.cancellation.check();
            const remaining = options.max_logical_bytes - logical_bytes.*;
            const limit = @min(options.max_document_bytes, std.math.cast(usize, remaining +| entry.value.len) orelse std.math.maxInt(usize));
            const expanded_size = backup_codec.zstdExpandedSizeLimited(alloc, entry.value, limit) catch |err| switch (err) {
                error.StreamTooLong => return error.BackupExpansionLimitExceeded,
                else => return err,
            };
            logical_bytes.* += expanded_size -| entry.value.len;
        }
    }
}

const InspectionReader = struct {
    inner: PortableArchiveReader(backup_codec.FileReader),
    options: FileInspectionOptions,
    logical_bytes: u64 = 0,
    capture_metadata: ?*InspectionMetadata = null,
    replays_admitted_documents: bool = false,

    fn readHeader(self: *@This()) !backup_codec.FileHeader {
        return self.inner.readHeader();
    }

    fn manifestReaderVersion(self: *const @This()) !u32 {
        return self.inner.manifestReaderVersion();
    }

    fn readBlock(self: *@This(), alloc: Allocator) !backup_codec.Block {
        try self.options.cancellation.check();
        const remaining_bytes = std.math.cast(usize, self.options.max_logical_bytes -| self.logical_bytes) orelse std.math.maxInt(usize);
        const block = try self.inner.readBlockLimited(alloc, remaining_bytes);
        errdefer alloc.free(block.payload);
        try chargeInspectionBlock(alloc, self.options, &self.logical_bytes, block.block_type, block.payload, self.replays_admitted_documents);
        if (block.block_type == .metadata_batch) {
            if (self.capture_metadata) |capture| capture.remember(alloc, block.payload);
        }
        return block;
    }

    fn hasRemaining(self: *const @This()) bool {
        return self.inner.hasRemaining();
    }

    fn reset(self: *@This(), alloc: Allocator) !void {
        try self.inner.reset(alloc);
        // Released AFB2 readers can rewind while priming metadata for validation.
        self.capture_metadata = null;
        self.logical_bytes = 0;
    }

    fn verifiedFingerprint(self: *const @This()) !backup_codec.FileReader.Fingerprint {
        return self.inner.verifiedFingerprint();
    }
};

/// Validate the cross-catalog invariant required when an archive represents a
/// complete database image. Generic portable imports intentionally remain
/// usable for identity-free data migration; production restore entry points
/// must call this after importing and before publishing their generation.
pub fn validateCompleteDatabaseImageAlloc(alloc: Allocator, store: *DocStore) !void {
    return validateCompleteDatabaseImageWithCohort(alloc, store, null);
}

pub fn validateCompleteDatabaseImageWithCohort(alloc: Allocator, store: *DocStore, cohort: ?CohortProof) !void {
    _ = try validateCompleteDatabaseImageCanonicalCoverage(alloc, store, cohort);
}

pub fn validateCompleteDatabaseImageCanonicalCoverage(alloc: Allocator, store: *DocStore, cohort: ?CohortProof) !bool {
    return (try validateCompleteDatabaseImageWithProofs(alloc, store, cohort, null, false, null)).canonical_complete;
}
pub fn validateCompleteSourceCopyImage(alloc: Allocator, store: *DocStore, proof: SourceCopyProof) !void {
    _ = try validateCompleteDatabaseImageWithProofs(alloc, store, null, proof, false, null);
}
/// Complete embedded images retain all local constraint owners and namespace
/// identities together. They need no table-transfer proof, but must pass the
/// same primary identity coverage and public/compiled schema checks.
pub fn validateCompleteEmbeddedDatabaseImageAlloc(alloc: Allocator, store: *DocStore) !void {
    _ = try validateCompleteDatabaseImageWithProofs(alloc, store, null, null, true, null);
}

pub const ImportImage = union(enum) {
    portable: ?CohortProof,
    embedded,
};

/// Counter metadata is local to an index generation. Count the actual
/// imported embeddings before any workers can mutate the staging store,
/// including an explicit zero for streams with no compatible vectors.
const ImportedDenseTargets = struct {
    alloc: Allocator,
    catalog: dense_counters.DenseArtifactCounterCatalog = .{},
    counts: []u64 = &.{},
    name_scratch: std.ArrayListUnmanaged(u8) = .empty,

    fn init(alloc: Allocator, store: *DocStore) !@This() {
        var targets: @This() = .{ .alloc = alloc };
        errdefer targets.deinit();
        var txn = try store.beginProbeTxn();
        defer txn.abort();
        const raw = txn.get("\x00\x00__metadata__:indexes") catch |err| switch (err) {
            error.NotFound => return targets,
            else => return err,
        };
        const configs = try index_manager.deserializeCatalog(alloc, raw);
        defer db_types.freeIndexConfigs(alloc, configs);
        try targets.catalog.addConfigs(alloc, configs);
        targets.counts = try alloc.alloc(u64, targets.catalog.targets.items.len);
        @memset(targets.counts, 0);
        return targets;
    }

    fn deinit(self: *@This()) void {
        self.catalog.deinit(self.alloc);
        self.alloc.free(self.counts);
        self.name_scratch.deinit(self.alloc);
    }

    fn observe(raw: *anyopaque, key: []const u8, value: []const u8) !void {
        // Skip other artifact families before scanning a possibly long
        // document key or growing scratch for an escaped sparse name.
        const dims = enrichment_artifact_codec.decodeDenseEmbeddingDims(value) catch return;
        if (dims == 0) return;
        const self: *@This() = @ptrCast(@alignCast(raw));
        const name = (try internal_keys.decodeEmbeddingArtifactNameScratch(&self.name_scratch, self.alloc, key)) orelse return;
        for (self.catalog.targetsFor(name, dims)) |i| self.counts[i] += 1;
    }

    fn persist(self: *@This(), store: *DocStore, range_documents: ?u64) !void {
        if (self.counts.len == 0 and range_documents == null) return;
        var batch = try store.beginWriteBatch();
        errdefer batch.abort();
        if (range_documents) |count| {
            var encoded: [8]u8 = undefined;
            std.mem.writeInt(u64, &encoded, count, .little);
            try batch.put(&internal_keys.range_document_count_key, &encoded);
        }
        for (self.catalog.targets.items, self.counts) |target, total| {
            const key = try dense_counters.denseArtifactTargetCounterKeyAlloc(self.alloc, target.index_name);
            defer self.alloc.free(key);
            var encoded: [8]u8 = undefined;
            std.mem.writeInt(u64, &encoded, total, .little);
            try batch.put(key, &encoded);
        }
        try batch.commit();
    }
};

test "portable dense counters borrow window stream names and reuse escaped name storage" {
    const a = std.testing.allocator;
    var targets: ImportedDenseTargets = .{ .alloc = a };
    defer targets.deinit();
    try targets.catalog.addConfigs(a, &.{
        .{ .name = "plain", .kind = .dense_vector, .config_json = "{\"field\":\"vec\",\"dims\":2,\"external\":true}" },
        .{ .name = "other", .kind = .dense_vector, .config_json = "{\"field\":\"vec\",\"dims\":2,\"embedding_name\":\"a\\u0000b\"}" },
    });
    targets.counts = try a.alloc(u64, 2);
    @memset(targets.counts, 0);
    const chunk = try internal_keys.documentUnitChunkArtifactKeyAlloc(a, "a\x00b", "chunks", "unit\x00id", 7);
    defer a.free(chunk);
    const window = try internal_keys.mediaWindowKeyAlloc(a, chunk, 42);
    defer a.free(window);
    const plain = try internal_keys.derivedEmbeddingArtifactKeyAlloc(a, window, "plain");
    defer a.free(plain);
    const escaped = try internal_keys.derivedEmbeddingArtifactKeyAlloc(a, window, "a\x00b");
    defer a.free(escaped);
    const vector = try enrichment_artifact_codec.encodeDenseEmbeddingAlloc(a, null, &.{ 0, 1 });
    defer a.free(vector);

    var denied = std.testing.FailingAllocator.init(a, .{ .fail_index = 0 });
    targets.alloc = denied.allocator();
    defer targets.alloc = a;
    try ImportedDenseTargets.observe(&targets, escaped, "invalid");
    try ImportedDenseTargets.observe(&targets, plain, vector);
    try ImportedDenseTargets.observe(&targets, window, vector);
    try ImportedDenseTargets.observe(&targets, plain[0 .. plain.len - 1], vector);
    try std.testing.expectError(error.OutOfMemory, ImportedDenseTargets.observe(&targets, escaped, vector));
    targets.alloc = a;
    try ImportedDenseTargets.observe(&targets, escaped, vector);
    targets.alloc = denied.allocator();
    try ImportedDenseTargets.observe(&targets, escaped, vector);
    try std.testing.expectEqualSlices(u64, &.{ 1, 2 }, targets.counts);
}

/// Prepare an unpublished store and return the new journal's next sequence.
/// A portable image preserves document incarnations but omits the source
/// journal. Start the destination journal after all of those incarnations,
/// including tombstones. Otherwise publication can reject its own first
/// replay as older than a restored row, and deletion can predate creation.
pub const ImportCoverage = struct { next_sequence: u64, canonical_complete: bool };

pub fn prepareDatabaseImport(alloc: Allocator, store: *DocStore, image: ImportImage) !ImportCoverage {
    var targets = try ImportedDenseTargets.init(alloc, store);
    defer targets.deinit();
    const observer: ?doc_identity.ArtifactObserver = if (targets.counts.len == 0) null else .{
        .context = &targets,
        .visit = ImportedDenseTargets.observe,
    };
    const last = switch (image) {
        .embedded => try validateCompleteDatabaseImageWithProofs(alloc, store, null, null, true, observer),
        .portable => |cohort| validateCompleteDatabaseImageWithProofs(alloc, store, cohort, null, false, observer) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidBackupRequest,
        },
    };
    // The next append must itself be able to persist its successor.
    if (last.generation >= std.math.maxInt(u64) - 1) return error.InvalidBackupRequest;
    // Embedded images restore a whole table. Rebuild its local replay counter
    // from validated physical rows before producer recovery can audit it.
    // A portable shard's namespace can span multiple owned ranges.
    try targets.persist(store, if (image == .embedded) last.live_documents else null);
    return .{ .next_sequence = last.generation + 1, .canonical_complete = last.canonical_complete };
}

pub fn finishDatabaseImport(alloc: Allocator, store: *DocStore, image: ImportImage) !void {
    _ = try finishDatabaseImportCanonicalCoverage(alloc, store, image);
}

pub fn finishDatabaseImportCanonicalCoverage(alloc: Allocator, store: *DocStore, image: ImportImage) !bool {
    const coverage = try prepareDatabaseImport(alloc, store, image);
    if (coverage.next_sequence > 1) try store.ensureReplayNextSequenceAtLeast(coverage.next_sequence);
    return coverage.canonical_complete;
}

fn validateCompleteDatabaseImageWithProofs(
    alloc: Allocator,
    store: *DocStore,
    cohort: ?CohortProof,
    source_copy: ?SourceCopyProof,
    embedded_database: bool,
    observer: ?doc_identity.ArtifactObserver,
) !doc_identity.CoverageAndGeneration {
    const raw_source = store.get(alloc, source_copy_proof_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    defer if (raw_source) |bytes| alloc.free(bytes);
    if (source_copy) |proof| {
        if (!std.mem.eql(u8, raw_source orelse return error.BackupIntegrityFailure, &try proof.encode())) return error.BackupIntegrityFailure;
    } else if (raw_source != null) return error.SourceCopyRestoreUnsupported;
    const raw_proof = store.get(alloc, cohort_proof_key) catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    defer if (raw_proof) |bytes| alloc.free(bytes);
    if (cohort) |proof| {
        if (!std.mem.eql(u8, raw_proof orelse return error.BackupIntegrityFailure, &try proof.encode())) return error.BackupIntegrityFailure;
    } else if (raw_proof != null) return error.CoordinatedConstraintPortableBackupUnsupported;
    const generation = try doc_identity.validatePrimaryDocumentCoverageAndGenerationAlloc(alloc, store, observer);

    const runtime_schema = try storage_schema.loadSchema(store, alloc);
    defer if (runtime_schema) |schema| storage_schema.freeSchema(alloc, schema);
    const schema_json = store.get(alloc, "\x00\x00__metadata__:schema_json") catch |err| switch (err) {
        error.NotFound => null,
        else => return err,
    };
    defer if (schema_json) |value| alloc.free(value);

    // A public schema is never a standalone durable contract: it is the source
    // from which the executable runtime schema is derived. Direct compiled
    // schemas may legitimately omit schema_json. Public-schema provenance is
    // explicit in each immutable epoch, never inferred from missing metadata.
    if (schema_json != null and runtime_schema == null) return error.InvalidBackupRequest;
    if (runtime_schema) |schema| {
        if (schema.requires_public_schema and schema_json == null) return error.InvalidBackupRequest;
        if (schema_json) |value| {
            var public_schema = public_table_schema.parseValidatedTableSchema(alloc, value) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidBackupRequest,
            };
            defer public_schema.deinit(alloc);
            if (!embedded_database and cohort == null and source_copy == null and (public_schema.unique_constraints != null or public_schema.foreign_keys != null)) return error.CoordinatedConstraintPortableBackupUnsupported;
            const derived = public_table_schema.deriveRuntimeTableSchema(alloc, public_schema) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidBackupRequest,
            };
            defer storage_schema.freeSchema(alloc, derived);
            const schemas_match = storage_schema.schemasEqualForPublicBinding(alloc, schema, derived) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidBackupRequest,
            };
            if (!schemas_match) return error.InvalidBackupRequest;
        }
    }
    return generation;
}

/// Visits the verified logical portable blocks of either AFB1 or AFB2. This is
/// the single framing boundary for metadata inspection, import, and tooling;
/// callers never need to know whether records were direct AFB1 blocks or AFB2
/// digest-addressed objects.
pub fn visitPortableBlocks(
    alloc: Allocator,
    data: []const u8,
    context: anytype,
    comptime visit: fn (@TypeOf(context), backup_codec.BlockType, []const u8) anyerror!void,
) !void {
    return try visitPortableBlocksWithBase(alloc, data, null, context, visit);
}

pub fn visitPortableBlocksWithBase(
    alloc: Allocator,
    data: []const u8,
    base: ?PortableBaseBlobSource,
    context: anytype,
    comptime visit: fn (@TypeOf(context), backup_codec.BlockType, []const u8) anyerror!void,
) !void {
    var raw = backup_codec.SliceReader.init(data);
    var reader = try PortableArchiveReader(backup_codec.SliceReader).initWithBase(&raw, base);
    defer reader.deinit(alloc);
    _ = try reader.readHeader();
    while (reader.hasRemaining()) {
        const block = try reader.readBlock(alloc);
        defer alloc.free(block.payload);
        try visit(context, block.block_type, block.payload);
    }
}

/// Verify a transferred immutable cut using the same AFB2 reader as restore.
/// Memory is bounded by its manifest and one block; there is no database scan
/// or fallback to a current live source. The expected certificate must come
/// from authenticated source publication, not from this untrusted file.
pub fn verifySourceCertificateFile(
    alloc: Allocator,
    io: std.Io,
    file: std.Io.File,
    file_size: u64,
    expected: source_snapshot.Certificate,
    cancellation: @import("antfly_cancellation").CancellationToken,
) !void {
    return verifySourceCertificateReader(alloc, backup_codec.FileReader.init(io, file, file_size), expected, cancellation);
}

pub fn verifySourceCertificateReader(
    alloc: Allocator,
    source: backup_codec.FileReader,
    expected: source_snapshot.Certificate,
    cancellation: @import("antfly_cancellation").CancellationToken,
) !void {
    try cancellation.check();
    _ = try expected.encode();
    var raw = source;
    var reader = try PortableArchiveReader(backup_codec.FileReader).init(&raw);
    defer reader.deinit(alloc);
    const header = try reader.readHeader();
    if (header.format_version != backup_codec.format_version or header.table_count != 1 or header.shard_count != 1)
        return error.InvalidSourceSnapshot;
    var builder = try source_snapshot.Builder.init(expected.cut);
    while (reader.hasRemaining()) {
        try cancellation.check();
        const block = try reader.readBlock(alloc);
        defer alloc.free(block.payload);
        if (block.block_type == .bundle_manifest) continue;
        try builder.addBlock(@backingInt(block.block_type), block.payload);
    }
    _ = try reader.verifiedFingerprint();
    const actual = try builder.finish();
    if (!expected.eql(actual)) return error.SourceSnapshotCorrupt;
    try cancellation.check();
}

pub fn importPortableWithOptions(alloc: Allocator, store: *DocStore, data: []const u8, opts: ImportOptions) !void {
    if ((opts.cohort != null or opts.source_copy != null) and !opts.unpublished_staging) return error.InvalidBackupRequest;
    if (opts.cohort != null and opts.source_copy != null) return error.InvalidBackupRequest;
    if (opts.detach_uncoordinated_cohort and (!opts.unpublished_staging or opts.cohort != null or opts.source_copy != null)) return error.InvalidBackupRequest;
    try opts.cancellation.check();
    // Each pass owns its parsed manifest and footer index. Release both
    // before starting another pass or reconciling the restored identities.
    if (!opts.unpublished_staging) {
        var validation_raw = backup_codec.SliceReader.init(data);
        var validation_reader = try PortableArchiveReader(backup_codec.SliceReader).initWithBase(&validation_raw, opts.bundle_base);
        defer validation_reader.deinit(alloc);
        try validatePortableImportReader(alloc, &validation_reader, opts);
    }
    const imported_identity = primary: {
        var raw = backup_codec.SliceReader.init(data);
        var reader = try PortableArchiveReader(backup_codec.SliceReader).initWithBase(&raw, opts.bundle_base);
        defer reader.deinit(alloc);
        if (opts.unpublished_staging) break :primary try validateAndImportPortableStagingReader(alloc, store, &reader, opts);
        break :primary try importPortablePrimaryBlocks(alloc, store, &reader, opts);
    };

    try finishPortableIdentityImport(alloc, store, opts, imported_identity);
    if (!opts.unpublished_staging and opts.import_derived_indexes) {
        var derived_raw = backup_codec.SliceReader.init(data);
        var derived_reader = try PortableArchiveReader(backup_codec.SliceReader).initWithBase(&derived_raw, opts.bundle_base);
        defer derived_reader.deinit(alloc);
        try importPortableDerivedBlocks(alloc, store, &derived_reader, opts);
    }
}

/// Imports a portable archive without materializing the file. Validation and
/// the two dependency-ordered import passes use positional reads over the same
/// borrowed descriptor, keeping peak archive memory bounded to one block.
pub fn importPortableFileWithOptions(
    alloc: Allocator,
    store: *DocStore,
    io: std.Io,
    file: std.Io.File,
    file_size: u64,
    opts: ImportOptions,
) !void {
    if ((opts.cohort != null or opts.source_copy != null) and !opts.unpublished_staging) return error.InvalidBackupRequest;
    if (opts.cohort != null and opts.source_copy != null) return error.InvalidBackupRequest;
    if (opts.detach_uncoordinated_cohort and (!opts.unpublished_staging or opts.cohort != null or opts.source_copy != null)) return error.InvalidBackupRequest;
    // Restore admission must never wait behind an archive writer while the
    // caller may already hold a destination-wide restore lock.
    try opts.cancellation.check();
    if (!try file.tryLock(io, .shared)) return error.WriterLocked;
    defer file.unlock(io);
    const initial_stat = try file.stat(io);
    if (initial_stat.size != file_size) return error.SourceFileChanged;

    if (opts.unpublished_staging) {
        var raw = backup_codec.FileReader.init(io, file, file_size);
        try importUnpublishedPortableReader(alloc, store, &raw, opts);
        const final_stat = try file.stat(io);
        if (final_stat.size != initial_stat.size or
            !std.meta.eql(final_stat.mtime, initial_stat.mtime) or
            !std.meta.eql(final_stat.ctime, initial_stat.ctime))
            return error.SourceFileChanged;
        return;
    }

    const validated_fingerprint = validation: {
        var raw = backup_codec.FileReader.init(io, file, file_size);
        var reader = try PortableArchiveReader(backup_codec.FileReader).initWithBase(&raw, opts.bundle_base);
        defer reader.deinit(alloc);
        try validatePortableImportReader(alloc, &reader, opts);
        break :validation try reader.verifiedFingerprint();
    };
    const imported_identity = primary: {
        var raw = backup_codec.FileReader.init(io, file, file_size);
        var reader = try PortableArchiveReader(backup_codec.FileReader).initWithBase(&raw, opts.bundle_base);
        defer reader.deinit(alloc);
        const imported = try importPortablePrimaryBlocks(alloc, store, &reader, opts);
        try reader.verifyFingerprint(validated_fingerprint);
        break :primary imported;
    };
    try finishPortableIdentityImport(alloc, store, opts, imported_identity);
    if (opts.import_derived_indexes) {
        var derived_raw = backup_codec.FileReader.init(io, file, file_size);
        var derived_reader = try PortableArchiveReader(backup_codec.FileReader).initWithBase(&derived_raw, opts.bundle_base);
        defer derived_reader.deinit(alloc);
        try importPortableDerivedBlocks(alloc, store, &derived_reader, opts);
        try derived_reader.verifyFingerprint(validated_fingerprint);
    }
    const final_stat = try file.stat(io);
    if (final_stat.size != initial_stat.size or
        !std.meta.eql(final_stat.mtime, initial_stat.mtime) or
        !std.meta.eql(final_stat.ctime, initial_stat.ctime))
        return error.SourceFileChanged;
}

pub fn importUnpublishedPortableReader(alloc: Allocator, store: *DocStore, raw: *backup_codec.FileReader, opts: ImportOptions) !void {
    if (!opts.unpublished_staging or (opts.cohort != null and opts.source_copy != null) or
        (opts.detach_uncoordinated_cohort and (opts.cohort != null or opts.source_copy != null))) return error.InvalidBackupRequest;
    try opts.cancellation.check();
    const imported_identity = primary: {
        var reader = try PortableArchiveReader(backup_codec.FileReader).initWithBase(raw, opts.bundle_base);
        defer reader.deinit(alloc);
        break :primary try validateAndImportPortableStagingReader(alloc, store, &reader, opts);
    };
    try finishPortableIdentityImport(alloc, store, opts, imported_identity);
}

/// AFB2 restore path for a disposable destination. Framing, manifest digests,
/// semantic validation, canonical row validation, and store application happen
/// block-by-block. The destination remains unpublished until completion.
fn validateAndImportPortableStagingReader(
    alloc: Allocator,
    store: *DocStore,
    reader: anytype,
    opts: ImportOptions,
) anyerror!bool {
    const header = try reader.readHeader();
    if (header.format_version < backup_codec.format_version) {
        // Preserve AFB1 compatibility; its metadata ordering was unspecified.
        try reader.reset(alloc);
        try validatePortableImportReader(alloc, reader, opts);
        try reader.reset(alloc);
        const imported_identity = try importPortablePrimaryBlocks(alloc, store, reader, opts);
        if (opts.import_derived_indexes) {
            try reader.reset(alloc);
            try importPortableDerivedBlocks(alloc, store, reader, opts);
        }
        return imported_identity;
    }

    // Select the same order for both passes of a legacy metadata probe.
    // Inspection, certificates and ordinary import retain manifest order.
    if (opts.import_derived_indexes and opts.embedding_source_fields.len != 0)
        reader.staging_order = .{};
    return try validateAndImportPortableStagingAfterHeader(alloc, store, reader, opts, header);
}

fn validateAndImportPortableStagingAfterHeader(
    alloc: Allocator,
    store: *DocStore,
    reader: anytype,
    opts: ImportOptions,
    header: backup_codec.FileHeader,
) !bool {
    var archive: PortableArchiveValidation = .{
        .format_version = header.format_version,
        .schema_cache_bytes = opts.schema_cache_bytes,
        .cohort = opts.cohort,
        .detach_uncoordinated_cohort = opts.detach_uncoordinated_cohort,
        .source_copy = opts.source_copy,
        .staging_store = store,
        .snapshot_alloc = alloc,
    };
    defer archive.deinit(alloc);
    var probe = try primeReleasedPortableMetadata(alloc, reader, opts, &archive, store);
    defer probe.deinit(alloc);
    var imported_identity = false;
    var block_index: usize = 0;
    var saw_bundle_manifest = false;
    var payload_bytes: u64 = 0;
    const restore_started_ns = platform_time.monotonicNs();
    while (probe.first != null or reader.hasRemaining()) {
        try opts.cancellation.check();
        const block = try probe.next(alloc, reader);
        defer alloc.free(block.payload);
        if (block_index == 0 and block.block_type != .bundle_manifest) return error.InvalidBackupManifest;
        if (block.block_type == .bundle_manifest) {
            if (saw_bundle_manifest or block_index != 0) return error.InvalidBackupManifest;
            try archive.observeBundleManifest(alloc, reader, block.payload);
            saw_bundle_manifest = true;
        }
        if (!probe.metadata_primed and block.block_type == .metadata_batch and archive.saw_document_block)
            return error.InvalidBackupManifest;
        switch (block.block_type) {
            .document_batch => {
                try validateAndImportDocumentBatchPayload(alloc, store, block.payload, &archive);
                archive.saw_document_block = true;
            },
            .integrity_batch => try validateSourceIntegrityBatch(alloc, block.payload, &archive, store),
            .source_artifact_batch => try validateSourceArtifactBatch(alloc, block.payload, &archive, store),
            .source_proof_batch => try validateSourceProofBatch(alloc, block.payload, &archive, store),
            .doc_identity_batch => {
                // The importer validates the identity namespace while applying
                // the same decoded entries to unpublished staging.
                try importRawPortableBatch(alloc, store, block.payload, .doc_identity_batch);
                imported_identity = true;
            },
            .metadata_batch => if (!probe.metadata_primed) try validateAndImportMetadataBatchPayload(alloc, store, block.payload, &archive),
            .chunk_batch => if (opts.import_derived_indexes) try importMappedArtifactBatch(alloc, store, block.payload, .chunk_batch),
            .artifact_batch => if (opts.import_derived_indexes) try importMappedArtifactBatch(alloc, store, block.payload, .artifact_batch),
            .artifact_lineage_batch => {
                // Independent restore can use lineage to restrict access,
                // never to grant it or install a live publication.
                try validateArchivedLineageBatch(alloc, block.payload, &archive);
                if (opts.cohort == null) try fenceArchivedLineageBatch(alloc, store, block.payload, archive.audience_archive_scope orelse return error.InvalidBackupManifest, opts.cancellation);
            },
            .resolution_batch => if (opts.import_derived_indexes) try importMappedArtifactBatch(alloc, store, block.payload, .resolution_batch),
            .embedding_batch => if (opts.import_derived_indexes) try importVectorBatch(alloc, .embedding_batch, store, block.payload, opts.embedding_source_fields),
            .sparse_batch => if (opts.import_derived_indexes) try importVectorBatch(alloc, .sparse_batch, store, block.payload, opts.embedding_source_fields),
            .producer_input_batch => {
                try requireProducerInputFormat(&archive);
                try importProducerInputs(alloc, if (opts.import_derived_indexes) store else null, block.payload);
            },
            .edge_batch => if (opts.import_derived_indexes) try importEdgeBatch(alloc, store, block.payload),
            .graph_relationship_batch => try importRelationshipBatch(alloc, store, block.payload, opts.import_derived_indexes),
            .shard_header, .shard_footer, .file_footer => try validatePortableImportBlockPayload(alloc, block.block_type, block.payload, opts, &archive),
            .bundle_manifest, .cluster_manifest, .table_manifest, .summary_batch, .transaction_batch => {},
            else => {},
        }
        block_index += 1;
        payload_bytes +|= block.payload.len;
        if (opts.progress_fn) |progress| {
            const elapsed_ns = platform_time.monotonicNs() - restore_started_ns;
            const scaled_rows = std.math.mul(u64, archive.document_row_count, std.time.ns_per_s) catch std.math.maxInt(u64);
            progress(opts.progress_context, .{
                .blocks_processed = block_index,
                .rows_validated = archive.document_row_count,
                .payload_bytes_processed = payload_bytes,
                .elapsed_ns = elapsed_ns,
                .rows_per_second = if (elapsed_ns == 0) 0 else scaled_rows / elapsed_ns,
            });
        }
    }
    if (!saw_bundle_manifest) return error.InvalidBackupManifest;
    try opts.cancellation.check();
    try archive.finish(alloc);
    try reserveRestoreReplayFloor(store, archive.document_row_count);
    return imported_identity;
}

/// Portable and embedded images omit the replay journal. Versioned text
/// rebuilds use sequence 1 even at an empty cut. Reserve enough positions
/// for every restored row so the first mutation sorts after every copy.
/// A record count is a safe upper bound when staging an embedded image.
pub fn reserveRestoreReplayFloor(store: *DocStore, rows: u64) !void {
    if (rows == 0 or !store.sharedReplayLane()) return;
    const cut = 1 + ((rows - 1) >> @import("persistent.zig").DocVersion.position_bits);
    try store.ensureReplayNextSequenceAtLeast(cut + 1);
}

pub fn importPortableFile(alloc: Allocator, store: *DocStore, io: std.Io, file: std.Io.File, file_size: u64) !void {
    return try importPortableFileWithOptions(alloc, store, io, file, file_size, .{});
}

fn importPortablePrimaryBlocks(alloc: Allocator, store: *DocStore, reader: anytype, opts: ImportOptions) !bool {
    const header = try reader.readHeader();
    if (header.format_version >= 2) {
        // The preflight path must build exactly the same row-derived indexes
        // as unpublished one-pass restoration. Other derived blocks retain
        // their existing dependency-ordered second import pass.
        var primary_opts = opts;
        primary_opts.import_derived_indexes = false;
        return try validateAndImportPortableStagingAfterHeader(alloc, store, reader, primary_opts, header);
    }
    var rows: u64 = 0;
    var imported_identity = false;

    while (reader.hasRemaining()) {
        const block = try reader.readBlock(alloc);
        defer alloc.free(block.payload);

        switch (block.block_type) {
            .document_batch => {
                rows = try std.math.add(u64, rows, try importDocumentBatch(alloc, store, block.payload));
            },
            .doc_identity_batch => {
                try importRawPortableBatch(alloc, store, block.payload, .doc_identity_batch);
                imported_identity = true;
            },
            .metadata_batch => try importRawPortableBatch(alloc, store, block.payload, .metadata_batch),
            .graph_relationship_batch => try importRelationshipBatch(alloc, store, block.payload, false),
            // Skip: derived indexes in the first pass; they are restored after documents.
            .cluster_manifest, .table_manifest, .shard_header, .shard_footer, .file_footer => {},
            else => {},
        }
    }
    try reserveRestoreReplayFloor(store, rows);
    return imported_identity;
}

fn uncoordinatedCohortNamespace(bytes: []const u8) !doc_identity.Namespace {
    if (bytes.len != 168 or std.mem.allEqual(u8, bytes[136..168], 0)) return error.BackupIntegrityFailure;
    const fence = @import("db/relational/integrity/topology.zig").Fence.decode(bytes[0..136]) catch return error.BackupIntegrityFailure;
    if (fence.role != .backup_snapshot) return error.BackupIntegrityFailure;
    return fence.namespace;
}

fn finishPortableIdentityImport(alloc: Allocator, store: *DocStore, opts: ImportOptions, imported_identity: bool) !void {
    if (opts.detach_uncoordinated_cohort) {
        const raw = store.get(alloc, cohort_proof_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        defer if (raw) |bytes| alloc.free(bytes);
        if (raw) |bytes| {
            const namespace = try uncoordinatedCohortNamespace(bytes);
            {
                var read = try store.beginReadTxn();
                defer read.abort();
                const stored = try doc_identity.loadNamespaceTxn(&read) orelse return error.BackupIntegrityFailure;
                if (!stored.eql(namespace)) return error.BackupIntegrityFailure;
                try requireUncoordinatedIntegrityState(alloc, &read, null);
            }
            try store.delete(cohort_proof_key);
        }
    }
    if (imported_identity) {
        try doc_identity.upgradeImportedLiveDirectoryAlloc(alloc, store, opts.cancellation);
        try doc_identity.validateStoreAlloc(alloc, store);
        try validateImportedIdentityNamespace(store, opts);
    }
    if (opts.unpublished_staging and opts.cohort == null and opts.source_copy == null)
        try fenceMissingRestoredContextAudiences(alloc, store, opts.context_producers, opts.cancellation);
}

/// The source catalog describes archived outputs even when the destination
/// plan drops or changes the producer. The returned names belong to the caller.
pub fn storedContextProducerNamesAlloc(alloc: Allocator, read: anytype) ![][]const u8 {
    const bytes = read.get(@import("db/artifact_inventory.zig").enrichment_key) catch |err| switch (err) {
        error.NotFound => return alloc.alloc([]const u8, 0),
        else => return err,
    };
    const configs = try enrichment_catalog.deserializeCatalog(alloc, bytes);
    defer {
        for (configs) |*cfg| cfg.deinit(alloc);
        alloc.free(configs);
    }
    var names: std.ArrayList([]const u8) = .empty;
    errdefer {
        for (names.items) |name| alloc.free(name);
        names.deinit(alloc);
    }
    for (configs) |cfg| {
        if (cfg.context_sources_json.len == 0) continue;
        const name = try alloc.dupe(u8, cfg.name);
        errdefer alloc.free(name);
        try names.append(alloc, name);
    }
    return names.toOwnedSlice(alloc);
}

/// Historical native images can contain state or lineage for producers no
/// longer in the catalog. Load values only for history and release the snapshot
/// before installing each page of fences in the separate replay namespace.
pub fn fenceHistoricalContextAudiences(
    alloc: Allocator,
    store: *DocStore,
    cancellation: @import("antfly_cancellation").CancellationToken,
    options: struct { page_bytes: usize = 1024 * 1024 },
) !void {
    var continuation: std.ArrayList(u8) = .empty;
    defer continuation.deinit(alloc);
    try continuation.append(alloc, internal_keys.user_namespace);
    while (true) {
        var producers: context_dependency.RestoredProducers = .{ .page_bytes = options.page_bytes };
        defer producers.deinit(alloc);
        const more = page: {
            var read = try store.beginReadTxnWithBlockCacheAdmission(.transient);
            defer read.abort();
            var cursor = try read.openCursor();
            defer cursor.close();
            cursor.setVerifiedKeys();
            var history_cursor = try read.openCursor();
            defer history_cursor.close();
            const upper = [_]u8{internal_keys.user_namespace + 1};
            cursor.setUpperBound(&upper);
            var entry = try cursor.seekAtOrAfter(continuation.items);
            while (entry) |row| : (entry = try cursor.next()) {
                if (row.key.len == 0 or row.key[0] != internal_keys.user_namespace) break;
                try cancellation.check();
                if (!try producers.observe(alloc, row.key)) {
                    continuation.clearRetainingCapacity();
                    try continuation.appendSlice(alloc, row.key);
                    break :page true;
                }
                if (producers.history != null) {
                    const history = try history_cursor.seekAtOrAfter(row.key) orelse return error.InvalidDependencyState;
                    if (!std.mem.eql(u8, history.key, row.key)) return error.InvalidDependencyState;
                    try producers.recordHistory(alloc, history.value, .unbound);
                }
            }
            break :page false;
        };
        try fenceObservedContextAudiences(alloc, store, &producers, cancellation);
        if (!more) return;
    }
}

pub fn fenceObservedContextAudiences(alloc: Allocator, store: *DocStore, producers: *context_dependency.RestoredProducers, cancellation: @import("antfly_cancellation").CancellationToken) !void {
    try fenceRestoredAudiences(alloc, store, producers.names.keys(), producers, cancellation);
}

/// Protect cached outputs in a disposable restored generation before any
/// regenerated publication can add new memberships. The durable archive
/// catalog and authenticated repository declarations are both evidence of
/// which context producers may already have contributed to its indexes.
pub fn fenceMissingRestoredContextAudiences(alloc: Allocator, store: *DocStore, declared: []const []const u8, cancellation: @import("antfly_cancellation").CancellationToken) !void {
    return fenceRestoredAudiences(alloc, store, declared, null, cancellation);
}

fn fenceRestoredAudiences(alloc: Allocator, store: *DocStore, declared: []const []const u8, observed: ?*context_dependency.RestoredProducers, cancellation: @import("antfly_cancellation").CancellationToken) !void {
    const stored = stored: {
        var read = try store.beginReadTxn();
        defer read.abort();
        break :stored try storedContextProducerNamesAlloc(alloc, &read);
    };
    defer {
        for (stored) |name| alloc.free(name);
        alloc.free(stored);
    }
    if (stored.len == 0 and declared.len == 0) return;

    var names: std.StringArrayHashMapUnmanaged(void) = .empty;
    defer names.deinit(alloc);
    for (stored) |name| try names.put(alloc, name, {});
    for (declared) |name| try names.put(alloc, name, {});
    {
        var read = try store.beginReadTxn();
        defer read.abort();
        var cursor = try read.openCursor();
        defer cursor.close();
        const first = try cursor.seekAtOrAfter(&.{internal_keys.user_namespace}) orelse return;
        if (first.key.len == 0 or first.key[0] != internal_keys.user_namespace) return;
    }
    try writeMissingAudiences(alloc, store, names.keys(), observed, cancellation);
}

fn writeMissingAudiences(alloc: Allocator, store: *DocStore, names: []const []const u8, observed: ?*context_dependency.RestoredProducers, cancellation: @import("antfly_cancellation").CancellationToken) !void {
    if (observed) |producers| {
        if (producers.expected.count() != 0) {
            var read = try store.beginReadTxn();
            defer read.abort();
            try producers.checkHistory(&read);
        }
    }
    // Limit each primary transaction to 16 MiB even at the largest key size.
    var pages = std.mem.window([]const u8, names, 16, 16);
    while (pages.next()) |page| {
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        const a = scratch.allocator();
        var writes: std.ArrayList(KVPair) = .empty;
        {
            var read = try store.beginReadTxn();
            defer read.abort();
            var cursor = try read.openCursor();
            defer cursor.close();
            for (page) |name| {
                try cancellation.check();
                const incomplete = if (observed) |page_names| page_names.names.get(name) orelse false else false;
                const key = if (incomplete) try context_dependency.missingFenceAlloc(a, name) else try context_dependency.missingAudienceFenceAlloc(a, &cursor, name) orelse continue;
                try writes.append(a, .{ .key = key, .value = "" });
            }
        }
        if (writes.items.len != 0) try store.putBatch(writes.items, &.{});
    }
}

/// Keep historical server table IDs from becoming grants in a different
/// metadata incarnation. Independent native restore has no cohort mapping.
pub fn unbindHistoricalNativeContextAudiences(alloc: Allocator, store: *DocStore, cancellation: @import("antfly_cancellation").CancellationToken) !void {
    const prefix = &context_dependency.publication_audience_prefix;
    var continuation: std.ArrayList(u8) = .empty;
    defer continuation.deinit(alloc);
    try continuation.appendSlice(alloc, prefix);
    while (true) {
        var scratch = std.heap.ArenaAllocator.init(alloc);
        defer scratch.deinit();
        const a = scratch.allocator();
        var writes: std.ArrayList(KVPair) = .empty;
        var deletes: std.ArrayList([]const u8) = .empty;
        const more = page: {
            var read = try store.beginReadTxn();
            defer read.abort();
            var cursor = try read.openCursor();
            defer cursor.close();
            var entry = try cursor.seekAtOrAfter(continuation.items);
            var examined: usize = 0;
            while (entry) |row| : (entry = try cursor.next()) {
                if (!std.mem.startsWith(u8, row.key, prefix)) break;
                try cancellation.check();
                // Both the old and new keys count toward the write budget.
                if (writes.items.len == 8 or examined == 1024) {
                    continuation.clearRetainingCapacity();
                    try continuation.appendSlice(alloc, row.key);
                    break :page true;
                }
                examined += 1;
                const rebound = try context_dependency.unbindRestoredServerAudienceKeyAlloc(a, row.key, row.value) orelse continue;
                try writes.append(a, .{ .key = rebound, .value = "" });
                try deletes.append(a, try a.dupe(u8, row.key));
            }
            break :page false;
        };
        if (writes.items.len != 0) try store.putBatch(writes.items, deletes.items);
        if (!more) return;
    }
}

fn importPortableDerivedBlocks(alloc: Allocator, store: *DocStore, reader: anytype, opts: ImportOptions) !void {
    _ = try reader.readHeader();
    while (reader.hasRemaining()) {
        const block = try reader.readBlock(alloc);
        defer alloc.free(block.payload);

        switch (block.block_type) {
            .chunk_batch => try importMappedArtifactBatch(alloc, store, block.payload, .chunk_batch),
            .artifact_batch => try importMappedArtifactBatch(alloc, store, block.payload, .artifact_batch),
            .resolution_batch => try importMappedArtifactBatch(alloc, store, block.payload, .resolution_batch),
            .embedding_batch => try importVectorBatch(alloc, .embedding_batch, store, block.payload, opts.embedding_source_fields),
            .sparse_batch => try importVectorBatch(alloc, .sparse_batch, store, block.payload, opts.embedding_source_fields),
            .producer_input_batch => try importProducerInputs(alloc, store, block.payload),
            .edge_batch => try importEdgeBatch(alloc, store, block.payload),
            .graph_relationship_batch => try importRelationshipBatch(alloc, store, block.payload, true),
            else => {},
        }
    }
}

fn validatePortableImportBlocks(alloc: Allocator, data: []const u8, opts: ImportOptions) !void {
    var raw = backup_codec.SliceReader.init(data);
    var reader = try PortableArchiveReader(backup_codec.SliceReader).initWithBase(&raw, opts.bundle_base);
    defer reader.deinit(alloc);
    return try validatePortableImportReader(alloc, &reader, opts);
}

fn validatePortableImportReader(alloc: Allocator, reader: anytype, opts: ImportOptions) !void {
    const header = try reader.readHeader();
    var archive: PortableArchiveValidation = .{
        .format_version = header.format_version,
        .schema_cache_bytes = opts.schema_cache_bytes,
        .cohort = opts.cohort,
        .detach_uncoordinated_cohort = opts.detach_uncoordinated_cohort,
        .source_copy = opts.source_copy,
    };
    defer archive.deinit(alloc);
    var probe = try primeReleasedPortableMetadata(alloc, reader, opts, &archive, null);
    defer probe.deinit(alloc);
    var block_index: usize = 0;
    var saw_bundle_manifest = false;
    while (probe.first != null or reader.hasRemaining()) {
        const block = try probe.next(alloc, reader);
        defer alloc.free(block.payload);
        if (header.format_version == backup_codec.format_version and block_index == 0 and
            block.block_type != .bundle_manifest) return error.InvalidBackupManifest;
        if (block.block_type == .bundle_manifest) {
            if (saw_bundle_manifest or block_index != 0) return error.InvalidBackupManifest;
            try archive.observeBundleManifest(alloc, reader, block.payload);
            saw_bundle_manifest = true;
        }
        if (!probe.metadata_primed and header.format_version == backup_codec.format_version and
            block.block_type == .metadata_batch and archive.saw_document_block)
            return error.InvalidBackupManifest;
        if (!probe.metadata_primed or block.block_type != .metadata_batch)
            try validatePortableImportBlockPayload(alloc, block.block_type, block.payload, opts, &archive);
        if (block.block_type == .document_batch) archive.saw_document_block = true;
        block_index += 1;
    }
    if (header.format_version == backup_codec.format_version and !saw_bundle_manifest)
        return error.InvalidBackupManifest;
    try archive.finish(alloc);
}

const PortableMetadataProbe = struct {
    metadata_primed: bool = false,
    first: ?backup_codec.Block = null,

    fn deinit(self: *@This(), alloc: Allocator) void {
        if (self.first) |block| alloc.free(block.payload);
    }

    fn next(self: *@This(), alloc: Allocator, reader: anytype) !backup_codec.Block {
        if (self.first) |block| {
            self.first = null;
            return block;
        }
        return reader.readBlock(alloc);
    }
};

// Released v0.2.1+ AFB2 writers place documents before their schema metadata.
// Authenticate a bounded streaming metadata pass first, then reset the same
// source and validate every row with its schema. Reader.reset also checks the
// archive fingerprint across passes; newer reader levels retain strict ordering.
fn primeReleasedPortableMetadata(
    alloc: Allocator,
    reader: anytype,
    opts: ImportOptions,
    archive: *PortableArchiveValidation,
    store: ?*DocStore,
) !PortableMetadataProbe {
    if (archive.format_version != backup_codec.format_version) return .{};
    if (!reader.hasRemaining()) return error.InvalidBackupManifest;
    {
        const first = try reader.readBlock(alloc);
        errdefer alloc.free(first.payload);
        if (first.block_type != .bundle_manifest) return error.InvalidBackupManifest;
        if (try reader.manifestReaderVersion() != backup_bundle.base_afb_reader_version) {
            // Current archives continue their authenticated pass with this block.
            // Reset is only legal after the footer has completed the pass.
            return .{ .first = first };
        }
        // The reader owns the decoded inventory. Release the wire block
        // before streaming the released archive's metadata.
        alloc.free(first.payload);
    }
    while (reader.hasRemaining()) {
        try opts.cancellation.check();
        const block = try reader.readBlock(alloc);
        defer alloc.free(block.payload);
        if (block.block_type == .bundle_manifest) return error.InvalidBackupManifest;
        if (block.block_type == .metadata_batch) {
            if (store) |staging| {
                try validateAndImportMetadataBatchPayload(alloc, staging, block.payload, archive);
            } else {
                try validateMetadataBatchPayload(alloc, block.payload, archive);
            }
        }
    }
    try reader.reset(alloc);
    return .{ .metadata_primed = true };
}

const ArchiveSchemaLayout = struct {
    schema: storage_schema.TableSchema,
    physical: relational_row_codec.PhysicalLayout,

    fn initOwned(alloc: Allocator, schema: storage_schema.TableSchema) !ArchiveSchemaLayout {
        return .{ .schema = schema, .physical = try relational_row_codec.PhysicalLayout.init(alloc, schema) };
    }

    pub fn deinit(self: *ArchiveSchemaLayout, alloc: Allocator) void {
        self.physical.deinit();
        storage_schema.freeSchema(alloc, self.schema);
        self.* = undefined;
    }
};

const PortableArchiveValidation = struct {
    format_version: u32,
    min_afb_reader: u32 = backup_bundle.base_afb_reader_version,
    audience_archive_scope: ?[32]u8 = null,
    cohort: ?CohortProof = null,
    saw_cohort: bool = false,
    detach_uncoordinated_cohort: bool = false,
    detached_cohort: bool = false,
    source_copy: ?SourceCopyProof = null,
    saw_source_copy: bool = false,
    source_integrity: ?@import("db/merge_page_contract.zig").IntegrityBinding = null,
    source_integrity_catalog: ?@import("db/relational/integrity/catalog.zig").Catalog = null,
    source_integrity_activation: bool = false,
    source_integrity_last_key: [@import("db/relational/integrity/contract.zig").key_len + 32]u8 = undefined,
    source_integrity_last_key_len: usize = 0,
    source_proof_last_digest: ?[32]u8 = null,
    source_generation_admissions: std.AutoHashMapUnmanaged([32]u8, void) = .empty,
    durable_schemas: bool = false,
    schema_cache_bytes: usize = default_schema_cache_bytes,
    spool: ?SchemaSpool = null,
    snapshot: ?*DocStore.Txn = null,
    staging_store: ?*DocStore = null,
    snapshot_alloc: ?Allocator = null,
    decoded: std.AutoHashMapUnmanaged(u32, DecodedEpoch) = .empty,
    transient_epoch: ?DecodedEpoch = null,
    admission: @import("db/schema_cache_admission.zig").Admission = .{},
    decoded_bytes: usize = 0,
    decode_clock: u64 = 0,
    saw_document_rows: bool = false,
    unvalidated_document_rows: bool = false,
    saw_relational_rows: bool = false,
    saw_document_block: bool = false,
    document_row_count: u64 = 0,
    runtime_schema: ?storage_schema.TableSchema = null,
    relational_index_head: ?relational_index_catalog.Head = null,
    runtime_schema_digest: ?[32]u8 = null,
    relational_index_definitions: ?relational_index_catalog.Loaded = null,
    relational_index_plan: ?relational_index_plans.View = null,
    index_projection: ?IndexProjection = null,
    runtime_physical_layout: ?relational_row_codec.PhysicalLayout = null,
    layouts: std.AutoHashMapUnmanaged(u32, SchemaSpool.Ref) = .empty,
    active_public_validator: ?public_table_schema.CompiledTableValidator = null,
    active_public_digest: ?[std.crypto.hash.Blake3.digest_length]u8 = null,
    public_validators: std.AutoHashMapUnmanaged(u32, SchemaSpool.Ref) = .empty,
    public_digests: std.AutoHashMapUnmanaged(u32, [std.crypto.hash.Blake3.digest_length]u8) = .empty,
    table_catalog: ?table_catalog.Catalog = null,
    saw_policy_bundle: bool = false,
    saw_index_catalog: bool = false,
    saw_enrichment_catalog: bool = false,
    saw_resolver_catalog: bool = false,
    minimum_reader_version: ?u32 = null,
    saw_resolver_merges: bool = false,
    saw_curation_proposals: bool = false,
    saw_native_resolver_records: bool = false,
    saw_resolver_projection_format: bool = false,
    saw_resolver_projection_work: bool = false,
    saw_resolver_projection_deltas: bool = false,
    // Catalog and projection blocks can arrive in either order. Retain the
    // original rows in authenticated scratch until the complete catalog is
    // available; a later write to the same key must not hide an earlier row.
    resolver_projection_rows: std.ArrayListUnmanaged(struct { key: SchemaSpool.Ref, value: SchemaSpool.Ref }) = .empty,
    saw_native_resolver_marker: bool = false,
    mounted_constraints_require_cohort: bool = false,
    resolver_configs: ?[]resolver_catalog.ResolverConfig = null,
    resolver_merge_data: ?[]u8 = null,

    const DecodedEpoch = struct {
        version: u32,
        arena: *std.heap.ArenaAllocator,
        layout: ArchiveSchemaLayout,
        validator: ?public_table_schema.CompiledTableValidator,
        access: u64,

        pub fn deinit(self: *DecodedEpoch, alloc: Allocator) void {
            self.arena.deinit();
            alloc.destroy(self.arena);
        }
    };

    // One hot source projection is retained independently of the bounded
    // history cache. It owns its epoch, so cache eviction/map relocation cannot
    // invalidate ordinal bindings. Unused schema history is never projected.
    const IndexProjection = struct {
        view: schema_registry.SchemaView,
        indexes: []IndexSource,

        const IndexSource = struct {
            tuple: ?relational_index_keys.TuplePlan = null,
            cover: ?@import("db/relational/indexes/cover.zig").Source = null,
            predicate: ?@import("db/relational/indexes/partial_predicate.zig").Source = null,

            pub fn deinit(self: *IndexSource) void {
                if (self.tuple) |*tuple| tuple.deinit();
                if (self.cover) |*cover| cover.deinit();
                if (self.predicate) |*predicate| predicate.deinit();
            }
        };

        pub fn deinit(self: *IndexProjection, alloc: Allocator) void {
            for (self.indexes) |*index| index.deinit();
            alloc.free(self.indexes);
            self.view.release();
        }
    };

    fn observeBundleManifest(self: *PortableArchiveValidation, alloc: Allocator, reader: anytype, payload: []const u8) !void {
        self.min_afb_reader = if (self.format_version == backup_codec.legacy_format_version) legacy: {
            // AFB1 hands raw typed blocks directly to the validator.
            var manifest = try backup_bundle.parseManifest(alloc, payload);
            defer manifest.deinit();
            if (manifest.value.representation != .portable) return error.BackupArtifactFormatMismatch;
            break :legacy manifest.value.compatibility.min_afb_reader;
        } else try reader.manifestReaderVersion();
        if (self.source_copy == null and self.min_afb_reader >= backup_bundle.context_audience_restore_reader_version)
            self.audience_archive_scope = audienceArchiveScope(payload);
    }

    fn checkPublicConstraints(self: *PortableArchiveValidation, requires_cohort: bool) !void {
        if (!requires_cohort or self.saw_cohort or self.saw_source_copy) return;
        // A mounted primary already owns these rows. Its inspection can
        // inventory them without treating the read as a portable export.
        if (self.snapshot == null) return error.CoordinatedConstraintPortableBackupUnsupported;
        self.mounted_constraints_require_cohort = true;
    }

    fn retainSchema(self: *PortableArchiveValidation, alloc: Allocator, bytes: []const u8) !SchemaSpool.Ref {
        // Metadata can arrive in any order within the manifest section. Drop
        // compiled entries so a newly arrived public validator is never missed.
        self.clearDecoded(alloc);
        // In AFB2 staging, metadata is durably applied before any row. Reuse
        // those records instead of duplicating history into a scratch file.
        if (self.staging_store != null or self.snapshot != null) return .{ .offset = 0, .len = 0 };
        if (self.spool == null) self.spool = .{ .alloc = alloc };
        return try self.spool.?.append(bytes);
    }

    fn clearDecoded(self: *PortableArchiveValidation, alloc: Allocator) void {
        if (self.transient_epoch) |*epoch| epoch.deinit(alloc);
        self.transient_epoch = null;
        var it = self.decoded.valueIterator();
        while (it.next()) |epoch| epoch.deinit(alloc);
        self.decoded.clearRetainingCapacity();
        self.decoded_bytes = 0;
    }

    fn epochForVersion(self: *PortableArchiveValidation, version: u32) !?*DecodedEpoch {
        const alloc = if (self.spool) |spool| spool.alloc else self.snapshot_alloc orelse return null;
        if (self.transient_epoch) |*epoch| if (epoch.version != version) {
            epoch.deinit(alloc);
            self.transient_epoch = null;
        };
        self.admission.record(version);
        self.decode_clock +%= 1;
        if (self.decoded.getPtr(version)) |epoch| {
            epoch.access = self.decode_clock;
            return epoch;
        }
        if (self.transient_epoch) |*epoch| if (epoch.version == version) return epoch;
        const ref = self.layouts.get(version) orelse if (self.durable_schemas) SchemaSpool.Ref{ .offset = 0, .len = 0 } else return null;
        const arena = try alloc.create(std.heap.ArenaAllocator);
        errdefer alloc.destroy(arena);
        arena.* = std.heap.ArenaAllocator.init(alloc);
        errdefer arena.deinit();
        const arena_alloc = arena.allocator();
        const encoded = if (self.snapshot) |snapshot| blk: {
            const key = try storage_schema.schemaVersionKeyAlloc(alloc, version);
            defer alloc.free(key);
            const value = snapshot.get(key) catch |err| switch (err) {
                error.NotFound => return error.InvalidSchema,
                else => return err,
            };
            break :blk try alloc.dupe(u8, value);
        } else if (self.staging_store) |store| blk: {
            const key = try storage_schema.schemaVersionKeyAlloc(alloc, version);
            defer alloc.free(key);
            break :blk store.get(alloc, key) catch |err| switch (err) {
                error.NotFound => return error.InvalidSchema,
                else => return err,
            };
        } else try self.spool.?.read(alloc, ref);
        defer alloc.free(encoded);
        const schema = try storage_schema.deserializeSchema(arena_alloc, encoded);
        if (schema.version != version) return error.InvalidSchema;
        const layout = try ArchiveSchemaLayout.initOwned(arena_alloc, schema);
        var validator: ?public_table_schema.CompiledTableValidator = null;
        const public_ref = self.public_validators.get(version) orelse if (self.durable_schemas) SchemaSpool.Ref{ .offset = 0, .len = 0 } else null;
        if (public_ref) |reference| {
            const json = if (self.snapshot) |snapshot| blk: {
                const key = try public_table_schema.versionedSchemaKeyAlloc(alloc, version);
                defer alloc.free(key);
                break :blk try alloc.dupe(u8, try snapshot.get(key));
            } else if (self.staging_store) |store| blk: {
                const key = try public_table_schema.versionedSchemaKeyAlloc(alloc, version);
                defer alloc.free(key);
                break :blk store.get(alloc, key) catch |err| switch (err) {
                    error.NotFound => if (self.durable_schemas) null else return err,
                    else => return err,
                };
            } else try self.spool.?.read(alloc, reference);
            defer if (json) |bytes| alloc.free(bytes);
            if (json) |bytes| validator = try public_table_schema.CompiledTableValidator.init(arena_alloc, bytes);
        }
        const cost = arena.queryCapacity();
        const incoming: DecodedEpoch = .{ .version = version, .arena = arena, .layout = layout, .validator = validator, .access = self.decode_clock };
        if (cost > self.schema_cache_bytes) {
            // Oversized epochs are borrowed working state, never residents.
            // Do not flush a useful cache to serve one unusually wide schema.
            self.transient_epoch = incoming;
            return &self.transient_epoch.?;
        }
        while (self.decoded.count() > 0 and self.decoded_bytes +| cost > self.schema_cache_bytes) {
            var oldest: ?u32 = null;
            var oldest_access: u64 = std.math.maxInt(u64);
            var it = self.decoded.iterator();
            while (it.next()) |entry| {
                const frequency = self.admission.frequency(entry.key_ptr.*);
                const candidate_frequency = if (oldest) |candidate| self.admission.frequency(candidate) else 255;
                if (oldest == null or frequency < candidate_frequency or
                    (frequency == candidate_frequency and entry.value_ptr.access < oldest_access))
                {
                    oldest = entry.key_ptr.*;
                    oldest_access = entry.value_ptr.access;
                }
            }
            if (!self.admission.admits(version, oldest.?)) {
                if (self.transient_epoch) |*previous| previous.deinit(alloc);
                self.transient_epoch = incoming;
                return &self.transient_epoch.?;
            }
            var evicted = self.decoded.fetchRemove(oldest.?).?.value;
            self.decoded_bytes -= evicted.arena.queryCapacity();
            evicted.deinit(alloc);
        }
        try self.decoded.put(alloc, version, incoming);
        self.decoded_bytes += cost;
        return self.decoded.getPtr(version).?;
    }

    pub fn deinit(self: *PortableArchiveValidation, alloc: Allocator) void {
        self.resolver_projection_rows.deinit(alloc);
        if (self.resolver_configs) |configs| {
            for (configs) |*cfg| cfg.deinit(alloc);
            alloc.free(configs);
        }
        if (self.resolver_merge_data) |data| alloc.free(data);
        self.source_generation_admissions.deinit(alloc);
        if (self.source_integrity_catalog) |*catalog| catalog.deinit();
        if (self.index_projection) |*projection| projection.deinit(alloc);
        if (self.relational_index_plan) |*plan| plan.release();
        if (self.relational_index_definitions) |*definitions| definitions.deinit();
        if (self.runtime_physical_layout) |*layout| layout.deinit();
        if (self.runtime_schema) |schema| storage_schema.freeSchema(alloc, schema);
        self.clearDecoded(alloc);
        self.decoded.deinit(alloc);
        if (self.spool) |*spool| spool.deinit();
        self.layouts.deinit(alloc);
        if (self.active_public_validator) |*validator| validator.deinit(alloc);
        self.public_validators.deinit(alloc);
        self.public_digests.deinit(alloc);
        self.* = undefined;
    }

    fn validateIndexSchema(self: *const PortableArchiveValidation) !void {
        const head = self.relational_index_head orelse return;
        const definitions = self.relational_index_definitions orelse return error.InvalidMetadataBatch;
        const schema = self.runtime_schema orelse return error.InvalidMetadataBatch;
        const stored_digest = self.runtime_schema_digest orelse return error.InvalidMetadataBatch;
        if (schema.storage_mode != .relational or head.schema_version != schema.version or
            !std.mem.eql(u8, &stored_digest, &definitions.schema_digest)) return error.InvalidMetadataBatch;
    }

    fn ensureIndexPlan(self: *PortableArchiveValidation, alloc: Allocator) !void {
        if (self.relational_index_head == null or self.relational_index_plan != null) return;
        try self.validateIndexSchema();
        const definitions = &self.relational_index_definitions.?;
        const schema = self.runtime_schema.?;
        // A released index catalog binds the exact ASCH frame in the archive.
        // Normalize only after verifying those bytes, as for a local catalog.
        if (schema.decoded_format_version < storage_schema.storage_format_version) {
            const canonical = try storage_schema.serializeSchema(alloc, schema);
            defer alloc.free(canonical);
            var digest: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(canonical, &digest, .{});
            definitions.canonical_schema_digest = digest;
        }
        var view: schema_registry.SchemaView = .{ .epoch = try schema_registry.Epoch.createCloned(alloc, schema) };
        defer view.release();
        self.relational_index_plan = relational_index_catalog.bindWritePlan(alloc, view, definitions) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidMetadataBatch,
        };
        // Metadata-only validation may already have decoded schema history.
        self.clearDecoded(alloc);
    }

    fn projectIndexTuples(self: *PortableArchiveValidation, alloc: Allocator, source: storage_schema.TableSchema, layout: *const relational_row_codec.PhysicalLayout) ![]IndexProjection.IndexSource {
        const plan = self.relational_index_plan orelse return &.{};
        const indexes = try alloc.alloc(IndexProjection.IndexSource, plan.boundIndexes().len);
        var initialized: usize = 0;
        errdefer {
            for (indexes[0..initialized]) |*index| index.deinit();
            alloc.free(indexes);
        }
        for (plan.boundIndexes(), indexes) |index, *projected| {
            projected.* = .{};
            initialized += 1;
            if (index.predicate) |predicate| projected.predicate = try predicate.projectSource(alloc, source, layout);
        }
        return indexes;
    }

    fn indexTuplesForVersion(self: *PortableArchiveValidation, alloc: Allocator, version: u32) !?*IndexProjection {
        try self.ensureIndexPlan(alloc);
        const plan = self.relational_index_plan orelse return null;
        if (self.index_projection) |*projection| if (projection.view.version() == version) return projection;
        // Release before replacing, bounding retained work to one projection
        // even for archives with many wide historical layouts.
        if (self.index_projection) |*projection| projection.deinit(alloc);
        self.index_projection = null;
        var view = if (plan.schemaView().version() == version) plan.schemaView().clone() else blk: {
            const source = (try self.layoutForVersion(version)) orelse return error.InvalidBackupRequest;
            break :blk schema_registry.SchemaView{ .epoch = try schema_registry.Epoch.createCloned(alloc, source.schema.*) };
        };
        errdefer view.release();
        const indexes = try self.projectIndexTuples(alloc, view.tableSchema().*, view.physicalLayout());
        self.index_projection = .{ .view = view, .indexes = indexes };
        return &self.index_projection.?;
    }

    fn validatorForVersion(
        self: *PortableArchiveValidation,
        version: ?u32,
    ) !?*const public_table_schema.CompiledTableValidator {
        if (version) |schema_version| {
            if (try self.epochForVersion(schema_version)) |epoch|
                if (epoch.validator) |*validator| return validator;
            if (self.active_public_validator) |*validator|
                if (validator.schema.version == schema_version) return validator;
            return null;
        }
        return if (self.active_public_validator) |*validator| validator else null;
    }

    fn layoutForVersion(self: *PortableArchiveValidation, version: u32) !?struct {
        schema: *const storage_schema.TableSchema,
        physical: *const relational_row_codec.PhysicalLayout,
    } {
        if (try self.epochForVersion(version)) |epoch| return .{
            .schema = &epoch.layout.schema,
            .physical = &epoch.layout.physical,
        };
        if (self.runtime_schema) |*schema| if (schema.version == version) {
            const physical = if (self.runtime_physical_layout) |*layout| layout else return null;
            return .{ .schema = schema, .physical = physical };
        };
        return null;
    }

    fn finish(self: *PortableArchiveValidation, alloc: Allocator) !void {
        if (self.saw_native_resolver_records and (!self.saw_native_resolver_marker or (self.minimum_reader_version orelse 0) < resolver_catalog.native_resolver_records_reader_version)) return error.InvalidMetadataBatch;
        if (self.saw_resolver_projection_format and (self.minimum_reader_version orelse 0) < resolver_catalog.resolver_projection_bindings_reader_version) return error.InvalidMetadataBatch;
        if (self.saw_resolver_projection_work and (self.minimum_reader_version orelse 0) < resolver_catalog.resolver_projection_work_reader_version) return error.InvalidMetadataBatch;
        if (self.saw_resolver_projection_deltas and (self.minimum_reader_version orelse 0) < resolver_catalog.resolver_projection_delta_reader_version) return error.InvalidMetadataBatch;
        if (self.saw_curation_proposals and (self.minimum_reader_version orelse 0) < resolver_catalog.scoped_curation_reader_version) return error.InvalidMetadataBatch;
        const resolver_bytes = try resolver_catalog.serializeCatalog(alloc, self.resolver_configs orelse &.{});
        defer alloc.free(resolver_bytes);
        if (self.minimum_reader_version) |version| {
            if (version < try resolver_catalog.catalogReaderVersion(alloc, resolver_bytes)) return error.InvalidMetadataBatch;
        }
        const configs = try resolver_catalog.deserializeCatalog(alloc, resolver_bytes);
        defer {
            for (configs) |*cfg| cfg.deinit(alloc);
            alloc.free(configs);
        }
        resolver_catalog.applyMergeState(alloc, configs, self.resolver_merge_data orelse "[]") catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidMetadataBatch,
        };
        {
            const durable = @import("db/resolver_projection.zig");
            var definitions: std.StringHashMapUnmanaged(resolver_catalog.ResolverConfig) = .empty;
            defer definitions.deinit(alloc);
            for (configs) |cfg| try definitions.put(alloc, cfg.name, cfg);
            for (self.resolver_projection_rows.items) |row| {
                var arena = std.heap.ArenaAllocator.init(alloc);
                defer arena.deinit();
                const a = arena.allocator();
                const spool = if (self.spool) |*backing| backing else return error.InvalidMetadataBatch;
                const key = try spool.read(a, row.key);
                const value = try spool.read(a, row.value);
                const record = try durable.parse(a, key, value);
                const shared = try resolver_catalog.SharedProjection.create(a, record.namespace.merges, try std.json.Stringify.valueAlloc(a, record.namespace.state, .{}));
                var profiles: std.StringHashMapUnmanaged(void) = .empty;
                for (record.bindings) |binding| {
                    const cfg = definitions.get(binding.name) orelse return error.InvalidMetadataBatch;
                    const next = try durable.apply(cfg, record, binding, shared);
                    const profile = try std.json.Stringify.valueAlloc(a, .{ next.aliases, next.suppress_json }, .{});
                    if (!(try profiles.getOrPut(a, profile)).found_existing) try next.validatePolicy();
                }
            }
        }
        if (self.cohort != null and !self.saw_cohort) return error.BackupIntegrityFailure;
        const policy_phase = if (self.table_catalog) |catalog| catalog.row_policy_phase else .disabled;
        if (policy_phase == .preparing or (policy_phase == .active) != self.saw_policy_bundle or
            (self.cohort != null and (backup_bundle.requiresPolicyBundle(self.min_afb_reader) or self.cohort.?.row_policy_digest != null) and !self.saw_policy_bundle))
            return error.BackupIntegrityFailure;
        if (self.source_copy != null and !self.saw_source_copy) return error.BackupIntegrityFailure;
        if (self.source_integrity != null and (self.source_integrity_catalog == null or !self.source_integrity_activation)) return error.BackupIntegrityFailure;
        if (self.relational_index_plan != null) try self.validateIndexSchema() else try self.ensureIndexPlan(alloc);
        if (self.saw_document_rows and self.saw_relational_rows) return error.InvalidBackupRequest;
        if (self.saw_relational_rows and self.format_version < 2) return error.InvalidBackupRequest;

        const runtime_relational = if (self.runtime_schema) |schema| schema.storage_mode == .relational else false;
        const public_relational = if (self.active_public_validator) |validator| validator.schema.storage_mode == .relational else false;
        if (self.active_public_validator != null and self.runtime_schema != null and runtime_relational != public_relational)
            return error.InvalidBackupRequest;
        if (self.active_public_validator != null and self.runtime_schema == null) return error.InvalidBackupRequest;
        if (self.runtime_schema) |schema|
            if (schema.requires_public_schema and self.active_public_validator == null)
                return error.InvalidBackupRequest;
        if (self.table_catalog) |catalog| {
            if (catalog.reconciled and (catalog.row_count != 0) != (self.document_row_count != 0))
                return error.InvalidBackupRequest;
            if (self.runtime_schema) |runtime_schema| {
                if (!catalog.mode_initialized or catalog.storage_mode != runtime_schema.storage_mode or
                    catalog.active_schema_version != runtime_schema.version)
                    return error.InvalidBackupRequest;
            }
        }
        if (self.active_public_validator) |validator| {
            if (self.runtime_schema) |runtime_schema| {
                const derived = public_table_schema.deriveRuntimeTableSchema(alloc, validator.schema) catch |err| switch (err) {
                    error.OutOfMemory => return err,
                    else => return error.InvalidBackupRequest,
                };
                defer storage_schema.freeSchema(alloc, derived);
                const schemas_match = storage_schema.schemasEqualForPublicBinding(alloc, runtime_schema, derived) catch |err| switch (err) {
                    error.OutOfMemory => return err,
                    else => return error.InvalidBackupRequest,
                };
                if (!schemas_match) return error.InvalidBackupRequest;
            }
            if (self.public_digests.get(validator.schema.version)) |versioned_digest| {
                if (!std.mem.eql(u8, &versioned_digest, &self.active_public_digest.?))
                    return error.InvalidBackupRequest;
            }
        }
        var versioned_validators = self.public_validators.iterator();
        while (versioned_validators.next()) |entry| {
            const layout = (try self.layoutForVersion(entry.key_ptr.*)) orelse return error.InvalidBackupRequest;
            const validator = (try self.validatorForVersion(entry.key_ptr.*)) orelse return error.InvalidBackupRequest;
            const derived = public_table_schema.deriveRuntimeTableSchema(alloc, validator.schema) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidBackupRequest,
            };
            defer storage_schema.freeSchema(alloc, derived);
            const schemas_match = storage_schema.schemasEqualForPublicBinding(alloc, layout.schema.*, derived) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidBackupRequest,
            };
            if (!schemas_match) return error.InvalidBackupRequest;
        }
        if (self.saw_relational_rows and !runtime_relational) return error.InvalidBackupRequest;
        if (self.saw_document_rows and runtime_relational) return error.InvalidBackupRequest;
    }
};

test "portable archive accepts long history with a bounded decoded working set" {
    // Preserve leak checks; allocation backtraces are opt-in for diagnostics.
    var allocator_state: std.heap.SafeAllocator = .init(std.heap.page_allocator, .{ .stack_trace_frames = 0 });
    defer std.debug.assert(allocator_state.deinit() == 0);
    const alloc = if (@import("antfly_platform").env.getenvBool("ANTFLY_TEST_ALLOCATOR_TRACES")) std.testing.allocator else allocator_state.allocator();
    var source_tmp = @import("../common/test_directory.zig").fastTmpDir(.{});
    defer source_tmp.cleanup();
    var source = try openTestStore(alloc, &source_tmp);
    defer source.close();
    var archive: PortableArchiveValidation = .{
        .format_version = backup_codec.format_version,
        .schema_cache_bytes = 1024,
    };
    defer archive.deinit(alloc);
    var seeds: ArrayList(KVPair) = .empty;
    defer freeAllocatedKVPairs(alloc, &seeds);
    for (0..4100) |version| {
        const encoded = try storage_schema.serializeSchema(alloc, .{ .version = @intCast(version) });
        errdefer alloc.free(encoded);
        const key = try storage_schema.schemaVersionKeyAlloc(alloc, @intCast(version));
        errdefer alloc.free(key);
        try validateMetadataEntries(alloc, &.{.{ .key = key, .value = encoded }}, &archive);
        try seeds.append(alloc, .{ .key = key, .value = encoded });
    }
    try source.putBatch(seeds.items, &.{});
    try std.testing.expectEqual(@as(usize, 4100), archive.layouts.count());
    for (0..4100) |version| {
        const layout = (try archive.layoutForVersion(@intCast(version))).?;
        try std.testing.expectEqual(@as(u32, @intCast(version)), layout.schema.version);
        try std.testing.expect(archive.decoded_bytes <= archive.schema_cache_bytes);
    }
    // Fault a previously evicted epoch and keep duplicate detection independent
    // of residency.
    try std.testing.expectEqual(@as(u32, 0), (try archive.layoutForVersion(0)).?.schema.version);
    const encoded = try storage_schema.serializeSchema(alloc, .{ .version = 0 });
    defer alloc.free(encoded);
    try std.testing.expectError(error.InvalidMetadataBatch, validateMetadataEntries(alloc, &.{.{
        .key = "\x00\x00__metadata__:schema_v0",
        .value = encoded,
    }}, &archive));

    // Exercise the public exporter and both import modes, not just the cache.
    const active = try storage_schema.serializeSchema(alloc, .{ .version = 4099 });
    defer alloc.free(active);
    try source.put("\x00\x00__metadata__:schema", active);
    var portable: ArrayList(u8) = .empty;
    defer portable.deinit(alloc);
    try exportPortable(alloc, &source, &portable);
    for ([_]bool{ false, true }) |staged| {
        var destination_tmp = @import("../common/test_directory.zig").fastTmpDir(.{});
        defer destination_tmp.cleanup();
        var destination = try openTestStore(alloc, &destination_tmp);
        defer destination.close();
        try importPortableWithOptions(alloc, &destination, portable.items, .{
            .unpublished_staging = staged,
            .import_derived_indexes = false,
            .schema_cache_bytes = 1024,
        });
        const restored = try storage_schema.loadSchemaVersion(&destination, alloc, 0);
        defer if (restored) |schema| storage_schema.freeSchema(alloc, schema);
        try std.testing.expectEqual(@as(u32, 0), restored.?.version);
    }
}

fn validatePortableImportBlockPayload(
    alloc: Allocator,
    block_type: backup_codec.BlockType,
    payload: []const u8,
    opts: ImportOptions,
    archive: *PortableArchiveValidation,
) !void {
    switch (block_type) {
        .integrity_batch => try validateSourceIntegrityBatch(alloc, payload, archive, null),
        .source_artifact_batch => try validateSourceArtifactBatch(alloc, payload, archive, null),
        .source_proof_batch => try validateSourceProofBatch(alloc, payload, archive, null),
        .document_batch => try validateDocumentBatchPayload(alloc, payload, archive),
        .doc_identity_batch => try validateIdentityBatchPayload(payload),
        .metadata_batch => try validateMetadataBatchPayload(alloc, payload, archive),
        .chunk_batch => if (opts.import_derived_indexes) try validatePublicArtifactBatchPayload(alloc, payload, .chunk),
        .artifact_batch => if (opts.import_derived_indexes) try validatePublicArtifactBatchPayload(alloc, payload, .asset),
        .artifact_lineage_batch => try validateArchivedLineageBatch(alloc, payload, archive),
        .producer_input_batch => {
            try requireProducerInputFormat(archive);
            _ = try producerInputReader(alloc, payload);
        },
        .resolution_batch => if (opts.import_derived_indexes) try validateResolutionArtifactBatchPayload(alloc, payload),
        .embedding_batch, .sparse_batch => if (opts.import_derived_indexes) {
            _ = try backup_codec.VectorBatchReader.init(block_type, payload);
        },
        .edge_batch => if (opts.import_derived_indexes) {
            _ = try backup_codec.EdgeBatchReader.init(payload);
        },
        .graph_relationship_batch => try validateRelationshipBatchPayload(alloc, payload, opts.import_derived_indexes),
        .shard_header => {
            const header = try backup_codec.decodeShardHeader(alloc, payload);
            alloc.free(header.table_name);
            alloc.free(header.start_key);
            alloc.free(header.end_key);
        },
        .shard_footer => _ = try backup_codec.decodeShardFooter(payload),
        .file_footer => _ = try backup_codec.decodeFileFooter(payload),
        .bundle_manifest, .cluster_manifest, .table_manifest, .summary_batch, .transaction_batch => {},
        else => {},
    }
}

fn archivedLineageReader(payload: []const u8) !backup_codec.KeyValueBatchReader {
    if (payload.len > context_dependency.max_archived_lineage_batch_bytes) return error.BackupBlockTooLarge;
    const reader = try backup_codec.KeyValueBatchReader.init(payload);
    if (reader.remaining == 0) return error.InvalidBackupRequest;
    return reader;
}

fn validateArchivedLineageBatch(alloc: Allocator, payload: []const u8, archive: *const PortableArchiveValidation) !void {
    if (archive.min_afb_reader < backup_bundle.artifact_lineage_reader_version or archive.source_copy != null)
        return error.InvalidBackupManifest;
    var reader = try archivedLineageReader(payload);
    while (try reader.next()) |entry| try context_dependency.validateArchivedLineageEntry(alloc, entry.key, entry.value);
}

/// AFB2 metadata precedes row replay. Inspect each validated lineage block
/// before discarding it, even for producers absent from the stored catalog.
/// A missing source is never inferred from a different archive generation.
fn fenceArchivedLineageBatch(alloc: Allocator, store: *DocStore, payload: []const u8, digest: [32]u8, cancellation: @import("antfly_cancellation").CancellationToken) !void {
    var reader = try archivedLineageReader(payload);
    var observed: context_dependency.RestoredProducers = .{};
    defer observed.deinit(alloc);
    while (try reader.next()) |entry| {
        try cancellation.check();
        if (!try observed.observeArchived(alloc, entry.key)) {
            try writeMissingAudiences(alloc, store, observed.names.keys(), &observed, cancellation);
            observed.deinit(alloc);
            observed = .{};
            if (!try observed.observeArchived(alloc, entry.key)) return error.TransactionTooLarge;
        }
        try observed.recordHistory(alloc, entry.value, .{ .archive = digest });
    }
    try writeMissingAudiences(alloc, store, observed.names.keys(), &observed, cancellation);
}

fn validateSourceArtifactBatch(alloc: Allocator, payload: []const u8, archive: *PortableArchiveValidation, store: ?*DocStore) !void {
    if (archive.source_copy == null or !archive.saw_source_copy) return error.SourceCopyRestoreUnsupported;
    var reader = try @import("db/source_artifact_batch.zig").Reader.init(payload);
    if (store) |destination| {
        var writes: std.ArrayListUnmanaged(KVPair) = .empty;
        defer writes.deinit(alloc);
        try writes.ensureTotalCapacity(alloc, reader.remaining);
        while (try reader.next()) |entry| writes.appendAssumeCapacity(.{ .key = entry.key, .value = entry.value });
        try destination.putBatch(writes.items, &.{});
    }
}

fn validateSourceProofBatch(alloc: Allocator, payload: []const u8, archive: *PortableArchiveValidation, store: ?*DocStore) !void {
    const copy = archive.source_copy orelse return error.SourceCopyRestoreUnsupported;
    if (!archive.saw_source_copy or archive.min_afb_reader < backup_bundle.source_proof_reader_version) return error.SourceCopyRestoreUnsupported;
    var reader = try source_proof_batch.Reader.init(payload);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const owned = arena.allocator();
    var writes: std.ArrayListUnmanaged(KVPair) = .empty;
    while (try reader.next()) |entry| {
        if (archive.source_proof_last_digest) |previous| if (std.mem.order(u8, &previous, &entry.digest) != .lt)
            return error.SourceSnapshotCorrupt;
        var decoded = try source_proof_batch.decodeValue(alloc, copy.scope.namespace(), entry.digest, entry.value);
        decoded.deinit();
        archive.source_proof_last_digest = entry.digest;
        if (store != null) {
            const selected = source_proof_batch.importKey(copy.scope.namespace(), entry.digest);
            try writes.append(owned, .{ .key = try owned.dupe(u8, &selected), .value = entry.value });
        }
    }
    if (store) |destination| try destination.putBatch(writes.items, &.{});
}

test "ordered artifact inventory source proof export restores inert selected evidence" {
    const alloc = std.testing.allocator;
    const publication = @import("db/artifact_publication.zig");
    var source_tmp = std.testing.tmpDir(.{});
    defer source_tmp.cleanup();
    var destination_tmp = std.testing.tmpDir(.{});
    defer destination_tmp.cleanup();
    var source = try openTestStore(alloc, &source_tmp);
    defer source.close();
    var destination = try openTestStore(alloc, &destination_tmp);
    defer destination.close();
    const identity: doc_identity.Namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 };
    var namespace: publication.Namespace = undefined;
    doc_identity.encodeNamespace(&namespace, identity);
    const active: publication.Authority = .{ .namespace = namespace, .epoch = 1, .catalog_digest = @splat(2) };
    const sources = [_]publication.Source{
        .{ .document_key = "a\x00b", .content_digest = @splat(3), .timestamp = 1, .input_position = null },
        .{ .document_key = "outside", .content_digest = @splat(4), .timestamp = 1, .input_position = null },
    };
    const effect_key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, sources[0].document_key, "proof");
    defer alloc.free(effect_key);
    const effect = publication.Mutation{ .family = .base_vector, .key = effect_key, .value = null, .source_index = 0 };
    const command: publication.Command = .{ .namespace = namespace, .authority_epoch = 1, .catalog_digest = active.catalog_digest, .producer_name = "proof", .producer_generation = 1, .producer_artifact_name = "proof", .sources = &sources, .mutations = (&effect)[0..1], .publication_digest = @splat(5) };
    const proof_effect = producer_provenance.Effect{ .family = effect.family, .key = effect.key, .source_index = 0, .value_digest = null, .value_bytes = 0 };
    const logical: producer_provenance.Proof = .{ .namespace = namespace, .authority_epoch = 1, .catalog_digest = active.catalog_digest, .producer_kind = .index, .producer_name = "proof", .producer_generation = 1, .producer_artifact_name = "proof", .publication_digest = command.publication_digest, .input_digest = command.inputDigest(), .sources = &sources, .artifact_sources = &.{}, .effects = (&proof_effect)[0..1] };
    const encoded = try producer_provenance.encodeAlloc(alloc, logical);
    defer alloc.free(encoded);
    {
        var writer = try source.beginWriteTxn();
        errdefer writer.abort();
        try publication.stageAuthority(&writer, .{ .mode = .activate, .namespace = namespace, .authority_epoch = 1, .catalog_digest = active.catalog_digest, .producer_name = "", .producer_generation = 0, .sources = &.{}, .mutations = &.{}, .publication_digest = @splat(0) });
        var indexed = try producer_provenance.prepareDocumentReferences(alloc, command);
        defer indexed.deinit();
        try producer_provenance.stageIndexed(&writer, command, encoded, .{ .raft = .{ .term = 1, .index = 1 } }, &indexed);
        try writer.commit();
    }
    var block_writer = std.Io.Writer.Allocating.init(alloc);
    defer block_writer.deinit();
    var objects: std.ArrayListUnmanaged(PortableObject) = .empty;
    defer objects.deinit(alloc);
    var output: PortableOutput = .{ .alloc = alloc, .writer = &block_writer.writer, .mode = .{ .inventory = &objects } };
    var pinned = try source.beginReadTxn();
    defer pinned.abort();
    try exportSourceProofs(alloc, &pinned, &output, .{ .start = "a\x00b", .end = "outside" }, namespace);
    try std.testing.expectEqual(@as(usize, 1), objects.items.len);
    try std.testing.expectEqual(backup_codec.BlockType.source_proof_batch, objects.items[0].block_type);
    const bytes = block_writer.written();
    try std.testing.expectEqual(@as(u8, @backingInt(backup_codec.BlockType.source_proof_batch)), bytes[0]);
    const payload = bytes[6 .. bytes.len - 4];
    var archive: PortableArchiveValidation = .{ .format_version = 2, .min_afb_reader = backup_bundle.source_proof_reader_version };
    try std.testing.expectError(error.SourceCopyRestoreUnsupported, validateSourceProofBatch(alloc, payload, &archive, null));
    archive.source_copy = .{ .scope = .{ .fence = .{ .role = .merge_source, .transition_id = 1, .attempt = 1, .peer_group_id = 4, .owner_group_id = 2, .namespace = identity, .catalog_digest = @splat(7) }, .receiver_namespace = .{ .table_id = 1, .shard_id = 4, .range_id = 5 }, .consumer_epoch = 1, .copy_attempt = .{ .donor_term = 1, .sequence = 1 } }, .applied_index = 1, .retained_start = 0 };
    archive.saw_source_copy = true;
    try std.testing.expectError(error.SourceCopyRestoreUnsupported, requireProducerInputFormat(&archive));
    archive.min_afb_reader = backup_bundle.source_proof_reader_version - 1;
    try std.testing.expectError(error.SourceCopyRestoreUnsupported, validateSourceProofBatch(alloc, payload, &archive, null));
    archive.min_afb_reader = backup_bundle.source_proof_reader_version;
    try validateSourceProofBatch(alloc, payload, &archive, &destination);
    try std.testing.expectError(error.SourceSnapshotCorrupt, validateSourceProofBatch(alloc, payload, &archive, null));
    var batch = try source_proof_batch.Reader.init(payload);
    const entry = (try batch.next()).?;
    try std.testing.expect((try batch.next()) == null);
    const imported_key = source_proof_batch.importKey(namespace, entry.digest);
    const imported = try destination.get(alloc, &imported_key);
    defer alloc.free(imported);
    try std.testing.expectEqualSlices(u8, entry.value, imported);
    var decoded = try source_proof_batch.decodeValue(alloc, namespace, entry.digest, imported);
    defer decoded.deinit();
    try std.testing.expectEqualSlices(u8, &.{1}, decoded.bitmap);
    try std.testing.expectError(error.NotFound, destination.get(alloc, publication.authority_key));
    try std.testing.expectError(error.NotFound, destination.get(alloc, &producer_provenance.key(namespace, entry.digest)));
    try std.testing.expectError(error.NotFound, destination.get(alloc, &producer_provenance.referenceKey(command, sources[0])));
    var empty_writer = std.Io.Writer.Allocating.init(alloc);
    defer empty_writer.deinit();
    var empty_objects: std.ArrayListUnmanaged(PortableObject) = .empty;
    defer empty_objects.deinit(alloc);
    var empty_output: PortableOutput = .{ .alloc = alloc, .writer = &empty_writer.writer, .mode = .{ .inventory = &empty_objects } };
    try exportSourceProofs(alloc, &pinned, &empty_output, .{ .start = "z", .end = "zz" }, namespace);
    try std.testing.expectEqual(@as(usize, 1), empty_objects.items.len);
    const empty_block = empty_writer.written();
    try std.testing.expectEqualSlices(u8, &.{ 0, 0, 0, 0 }, empty_block[6 .. empty_block.len - 4]);
    var empty_reader = try source_proof_batch.Reader.init(empty_block[6 .. empty_block.len - 4]);
    try std.testing.expect((try empty_reader.next()) == null);
}

test "portable lineage blocks require reader support and decode to passive archive keys" {
    const alloc = std.testing.allocator;
    const key = try context_dependency.archivedLineageKeyAlloc(alloc, "doc:1", "summary");
    defer alloc.free(key);
    const manifest = try context_dependency.encodeManifestAlloc(alloc, .{
        .version = 1,
        .generation = 1,
        .input_fingerprint = @splat(1),
        .config_digest = @splat(2),
        .output_digest = @splat(3),
        .inputs = &.{.{
            .source = "source",
            .table_id = "srv:10",
            .key = "source:1",
            .revision = @splat(4),
            .row_digest = @splat(5),
        }},
    });
    defer alloc.free(manifest);
    const payload = try backup_codec.encodeKeyValueBatch(alloc, &.{.{ .key = key, .value = manifest }});
    defer alloc.free(payload);
    var archive: PortableArchiveValidation = .{
        .format_version = backup_codec.format_version,
        .min_afb_reader = backup_bundle.context_audience_restore_reader_version,
    };
    try std.testing.expectError(error.InvalidBackupManifest, validateArchivedLineageBatch(alloc, payload, &archive));
    archive.min_afb_reader = backup_bundle.artifact_lineage_reader_version;
    try validateArchivedLineageBatch(alloc, payload, &archive);
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    var artifacts = try CohortArtifacts.init(alloc, .artifact_lineage_batch, payload);
    const page = try artifacts.encodePage(alloc, arena.allocator());
    const entries = try backup_codec.decodeKeyValueBatch(arena.allocator(), page);
    try std.testing.expectEqual(@as(usize, 1), entries.len);
    try std.testing.expectEqualStrings(key, entries[0].key);
    try std.testing.expectEqualStrings(manifest, entries[0].value);
    try std.testing.expect(isPortableStoreKey(entries[0].key));
    try std.testing.expect(!internal_keys.isRestoreArtifactKey(entries[0].key));

    // Only the matching manifest scope supplies membership evidence. Lineage
    // stays passive even if the original source is covered.
    const raw = context_dependency.publication_audience_prefix ++ "summary\x00\x00srv:10";
    const marker = context_dependency.publication_audience_prefix ++ "summary\x00\x00" ++ context_dependency.missing_restored_audience;
    for ([_]u8{ 0, 1, 2 }) |generation| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        var store = try openTestStore(alloc, &tmp);
        defer store.close();
        if (generation != 0) {
            const membership = try context_dependency.rebindPublicationAudienceToArchive(alloc, raw, @splat(generation));
            defer alloc.free(membership);
            try store.put(membership, "");
        }
        try fenceArchivedLineageBatch(alloc, &store, payload, @splat(1), .none);
        try std.testing.expectError(error.NotFound, store.get(alloc, key));
        if (generation == 1) {
            try std.testing.expectError(error.NotFound, store.get(alloc, marker));
        } else {
            const value = try store.get(alloc, marker);
            defer alloc.free(value);
            try std.testing.expectEqualStrings("", value);
        }
    }
}

test "portable merge source copy preserves recorded context audiences" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var donor_tmp = std.testing.tmpDir(.{});
    defer donor_tmp.cleanup();
    var decoder_tmp = std.testing.tmpDir(.{});
    defer decoder_tmp.cleanup();
    var donor = try openTestStore(alloc, &donor_tmp);
    defer donor.close();
    var decoder = try openTestStore(alloc, &decoder_tmp);
    defer decoder.close();
    const donor_identity: doc_identity.Namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 };
    _ = try doc_identity.loadOrInitNamespace(&donor, donor_identity, true);
    const proof: SourceCopyProof = .{
        .scope = .{
            .fence = .{ .role = .merge_source, .transition_id = 1, .attempt = 1, .peer_group_id = 4, .owner_group_id = 2, .namespace = donor_identity, .catalog_digest = @splat(7) },
            .receiver_namespace = .{ .table_id = 1, .shard_id = 4, .range_id = 5 },
            .consumer_epoch = 1,
            .copy_attempt = .{ .donor_term = 1, .sequence = 1 },
        },
        .applied_index = 1,
        .retained_start = 0,
    };
    const source_pin_state = @import("source_pin_state.zig");
    const pin = proof.scope.pin();
    const prepared: source_pin_state.Prepared = .{
        .namespace = proof.scope.namespace(),
        .pin = pin,
        .applied_index = proof.applied_index,
        .retained_start = proof.retained_start,
        .scope_bytes = try proof.scope.encode(),
    };
    const key = context_dependency.publication_audience_prefix ++ "summary\x00\x00srv:123";
    try donor.put(key, "");
    {
        const retained = @import("retained_effects.zig");
        var txn = try donor.beginWriteTxn();
        errdefer txn.abort();
        try std.testing.expectEqual(proof.retained_start, try retained.admit(&txn, prepared.namespace, proof.scope.consumer_epoch, pin, retained.default_limit));
        try txn.put(source_pin_state.key, &prepared.encode());
        try txn.commit();
    }

    var ordinary = std.Io.Writer.Allocating.init(alloc);
    defer ordinary.deinit();
    try exportPortableToWriter(alloc, &donor, &ordinary.writer);
    try importPortable(alloc, &decoder, ordinary.written());
    try std.testing.expectError(error.NotFound, decoder.get(alloc, key));
    {
        var raw = backup_codec.SliceReader.init(ordinary.written());
        var reader = try PortableArchiveReader(backup_codec.SliceReader).init(&raw);
        defer reader.deinit(alloc);
        const manifest = try reader.readBlock(alloc);
        defer alloc.free(manifest.payload);
        try std.testing.expectEqual(backup_codec.BlockType.bundle_manifest, manifest.block_type);
        try std.testing.expectEqual(backup_bundle.context_audience_restore_reader_version, reader.manifest.?.value.compatibility.min_afb_reader);
        const manifest_digest = std.fmt.bytesToHex(audienceArchiveScope(manifest.payload), .lower);
        const expected = try std.fmt.allocPrint(alloc, "restore:{s}:srv:123", .{manifest_digest});
        defer alloc.free(expected);
        var snapshot = try decoder.beginReadTxn();
        defer snapshot.abort();
        var source_reader: context_dependency.TxnReader(@TypeOf(snapshot)) = .{ .txn = &snapshot };
        const audience = try context_dependency.publicationAudienceAlloc(alloc, source_reader.reader(), &.{"summary"});
        defer {
            for (audience) |member| alloc.free(member);
            alloc.free(audience);
        }
        try std.testing.expectEqualDeep(@as([]const []const u8, &.{expected}), audience);
        try std.testing.expectError(error.Forbidden, context_dependency.requirePublicationAudience(alloc, source_reader.reader(), &.{"summary"}, &.{"srv:123"}));
        try std.testing.expectError(error.Forbidden, context_dependency.requirePublicationAudience(alloc, source_reader.reader(), &.{"summary"}, audience));
    }

    var legacy: PortableArchiveValidation = .{ .format_version = 2, .min_afb_reader = backup_bundle.portable_shards_reader_version, .source_copy = proof, .saw_source_copy = true };
    defer legacy.deinit(alloc);
    try std.testing.expectError(error.SourceCopyRestoreUnsupported, validateMetadataEntries(alloc, &.{.{ .key = key, .value = "" }}, &legacy));

    var output = std.Io.Writer.Allocating.init(alloc);
    defer output.deinit();
    var certificate: ?source_snapshot.Certificate = null;
    try exportPortableToWriterWithOptions(alloc, &donor, &output.writer, .{
        .source_copy = proof,
        .source_certificate = .{
            .cut = .{ .namespace = donor_identity, .applied_index = proof.applied_index, .retained_start = proof.retained_start },
            .output = &certificate,
        },
    });
    try std.testing.expectError(error.SourceCopyRestoreUnsupported, importPortable(alloc, &decoder, output.written()));
    const file = try decoder_tmp.dir.createFile(io, "source-copy.afb", .{ .read = true });
    defer file.close(io);
    try file.writePositionalAll(io, output.written(), 0);
    try verifySourceCertificateFile(alloc, io, file, output.written().len, certificate.?, .none);
    var complete = false;
    for (0..32) |_| {
        complete = try importSourceCopyFilePage(alloc, &decoder, io, file, output.written().len, proof, @splat(43), 1, .none);
        if (complete) break;
    }
    try std.testing.expect(complete);
    const restored = try decoder.get(alloc, key);
    defer alloc.free(restored);
    try std.testing.expectEqualStrings("", restored);
}

test "ordinary portable restore rejects private source graph artifacts" {
    var archive: PortableArchiveValidation = .{ .format_version = backup_codec.format_version };
    try std.testing.expectError(error.SourceCopyRestoreUnsupported, validatePortableImportBlockPayload(
        std.testing.allocator,
        .source_artifact_batch,
        "\x00\x00\x00\x00",
        .{ .import_derived_indexes = false },
        &archive,
    ));
}

fn validateSourceIntegrityBatch(alloc: Allocator, payload: []const u8, archive: *PortableArchiveValidation, store: ?*DocStore) !void {
    if (archive.source_copy == null or !archive.saw_source_copy) return error.SourceCopyRestoreUnsupported;
    const compiled = archive.source_integrity_catalog orelse return error.BackupIntegrityFailure;
    if (!archive.source_integrity_activation) return error.BackupIntegrityFailure;
    const integrity = @import("db/relational/integrity/contract.zig");
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    const entries = try backup_codec.decodeKeyValueBatch(scratch.allocator(), payload);
    for (entries) |entry| {
        const address = try integrity.validateTransferRecord(entry.key, entry.value);
        if (compiled.findGeneration(address.generation) == null or entry.key.len > archive.source_integrity_last_key.len or
            std.mem.order(u8, archive.source_integrity_last_key[0..archive.source_integrity_last_key_len], entry.key) != .lt) return error.BackupIntegrityFailure;
        @memcpy(archive.source_integrity_last_key[0..entry.key.len], entry.key);
        archive.source_integrity_last_key_len = entry.key.len;
    }
    if (store) |destination| {
        const writes = try alloc.alloc(KVPair, entries.len);
        defer alloc.free(writes);
        for (writes, entries) |*write, entry| write.* = .{ .key = entry.key, .value = entry.value };
        try destination.putBatch(writes, &.{});
    }
}

fn validateDocumentBatchPayload(alloc: Allocator, payload: []const u8, archive: *PortableArchiveValidation) !void {
    try archive.ensureIndexPlan(alloc);
    var reader = try backup_codec.DocumentBatchReader.init(payload);
    var validation_arena = std.heap.ArenaAllocator.init(alloc);
    defer validation_arena.deinit();
    while (try reader.next()) |entry| {
        if (entry.value_flags & backup_codec.doc_value_flag_relational_row != 0)
            _ = try archive.indexTuplesForVersion(alloc, try relational_store.rowSchemaVersion(entry.value));
        try validatePortableDocumentEntryAgainstArchive(validation_arena.allocator(), entry, archive);
        _ = validation_arena.reset(.retain_capacity);
        archive.document_row_count = std.math.add(u64, archive.document_row_count, 1) catch return error.InvalidBackupRequest;
        if (entry.value_flags & backup_codec.doc_value_flag_relational_row != 0)
            archive.saw_relational_rows = true
        else
            archive.saw_document_rows = true;
    }
}

fn validateAndImportDocumentBatchPayload(
    alloc: Allocator,
    store: *DocStore,
    payload: []const u8,
    archive: *PortableArchiveValidation,
) !void {
    const reader = try backup_codec.DocumentBatchReader.init(payload);
    return validateAndImportDocumentRows(alloc, store, reader, reader.remaining, archive, &.{});
}

// Each pass starts at the same validated wire position. Keep the entire
// selected range in one transaction with its index effects and checkpoint.
fn validateAndImportDocumentRows(alloc: Allocator, store: *DocStore, start: backup_codec.DocumentBatchReader, count: usize, archive: *PortableArchiveValidation, extra: []const KVPair) !void {
    var reader = start;
    try archive.ensureIndexPlan(alloc);
    var validation_arena = std.heap.ArenaAllocator.init(alloc);
    defer validation_arena.deinit();
    var index_read: ?DocStore.Txn = if (archive.relational_index_plan != null) try store.beginReadTxn() else null;
    defer if (index_read) |*txn| txn.abort();
    var index_stage: ?relational_index_records.Staged = if (index_read) |*txn| relational_index_records.Staged.init(alloc, txn) else null;
    defer if (index_stage) |*stage| stage.deinit();
    var index_writer = relational_index_records.Writer.init(alloc);
    defer index_writer.deinit();
    var tuple_bytes = std.ArrayList(u8).empty;
    defer tuple_bytes.deinit(alloc);
    for (0..count) |_| {
        const entry = (try reader.next()).?;
        try validatePortableDocumentEntryAgainstArchive(validation_arena.allocator(), entry, archive);
        if (index_stage) |*stage| {
            const version = try relational_store.rowSchemaVersion(entry.value);
            const projection = (try archive.indexTuplesForVersion(alloc, version)).?;
            const source = projection.view.tableSchema().*;
            const row = try relational_row_codec.ordinalRowViewTrusted(entry.value, source, projection.view.physicalLayout());
            for (archive.relational_index_plan.?.boundIndexes(), projection.indexes) |index, *projected| {
                tuple_bytes.clearRetainingCapacity();
                if (projected.predicate) |predicate| if (!try predicate.matches(alloc, &tuple_bytes, row)) {
                    // Portable primary records use last-write-wins semantics.
                    // A repeated document can have been a member earlier in
                    // this batch or a previous committed block. Remove its
                    // prior pair through the same read-your-writes overlay.
                    _ = try index_writer.delete(stage, index.id(), entry.key, .new_or_building);
                    continue;
                };
                tuple_bytes.clearRetainingCapacity();
                // A historical row outside a partial predicate need not have
                // the active index's required key/INCLUDE columns at all.
                // Bind those projections only after membership is proven.
                if (projected.tuple == null) projected.tuple = try index.tuple.projectSource(alloc, source, projection.view.physicalLayout());
                if (index.cover) |cover| if (projected.cover == null) {
                    projected.cover = try cover.projectSource(alloc, source, projection.view.physicalLayout());
                };
                _ = try projected.tuple.?.append(alloc, &tuple_bytes, row);
                const payload = if (index.cover) |cover| try cover.encodeSource(validation_arena.allocator(), row, &projected.cover.?) else "";
                _ = try index_writer.upsertCovered(stage, index, entry.key, tuple_bytes.items, payload, .new_or_building);
            }
        }
        _ = validation_arena.reset(.retain_capacity);
        archive.document_row_count = std.math.add(u64, archive.document_row_count, 1) catch
            return error.InvalidBackupRequest;
        if (entry.value_flags & backup_codec.doc_value_flag_relational_row != 0)
            archive.saw_relational_rows = true
        else
            archive.saw_document_rows = true;
    }
    try importDocumentRows(alloc, store, start, count, if (index_stage) |*stage| try stage.seal() else null, extra);
}

test "relational index system portable empty catalog admits no retired claims or activation authority" {
    const alloc = std.testing.allocator;
    const catalog_mod = @import("db/relational/integrity/catalog.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var store = try openTestStore(alloc, &tmp);
    defer store.close();
    var empty = try catalog_mod.prepare(alloc, null, @splat(1), 1, @splat(2), &.{});
    defer empty.deinit();
    var active = try catalog_mod.prepare(alloc, null, @splat(1), 1, @splat(2), &.{.{ .kind = .unique, .name = "id", .fingerprint = @splat(3) }});
    defer active.deinit();
    var retired = try catalog_mod.prepare(alloc, active.value, @splat(1), 2, @splat(4), &.{});
    defer retired.deinit();
    var checks = try catalog_mod.prepareWithChecks(alloc, null, @splat(1), 1, @splat(2), &.{}, @splat(8));
    defer checks.deinit();
    {
        var read = try store.beginReadTxn();
        defer read.abort();
        try requireUncoordinatedIntegrityState(alloc, &read, empty.value);
        for ([_][]const u8{ active.value, retired.value, checks.value }) |catalog|
            try std.testing.expectError(error.CoordinatedConstraintPortableBackupUnsupported, requireUncoordinatedIntegrityState(alloc, &read, catalog));
    }
    const orphan = @import("db/relational/integrity/contract.zig").namespace ++ "orphan";
    try store.put(orphan, "stale claim or action");
    {
        var read = try store.beginReadTxn();
        defer read.abort();
        try std.testing.expectError(error.CoordinatedConstraintPortableBackupUnsupported, requireUncoordinatedIntegrityState(alloc, &read, empty.value));
        try std.testing.expectError(error.CoordinatedConstraintPortableBackupUnsupported, requireUncoordinatedIntegrityState(alloc, &read, null));
    }
    try store.putBatch(&.{.{ .key = @import("db/relational/integrity/activation_contract.zig").key, .value = "stale activation job" }}, &.{orphan});
    var read = try store.beginReadTxn();
    defer read.abort();
    try std.testing.expectError(error.CoordinatedConstraintPortableBackupUnsupported, requireUncoordinatedIntegrityState(alloc, &read, empty.value));
    try std.testing.expect(!isPortableMetadataKey(catalog_mod.key));
}

test "online merge graph export requires the exact pinned catalog and tail capability" {
    const alloc = std.testing.allocator;
    const inventory = @import("db/artifact_inventory.zig");
    const table = @import("db/table_catalog.zig");
    const source = @import("db/online_source.zig");
    const graph = @import("db/enrichment/artifact_codec.zig");
    const namespace: doc_identity.Namespace = .{ .table_id = 7, .shard_id = 8, .range_id = 9 };
    var catalog_digest: [32]u8 = undefined;
    std.crypto.hash.Blake3.hash("", &catalog_digest, .{});
    const scope: @import("db/online_source_contract.zig").Scope = .{
        .fence = .{ .role = .merge_source, .transition_id = 12, .attempt = 1, .admission_epoch = 1, .owner_group_id = 8, .peer_group_id = 10, .namespace = namespace, .catalog_digest = catalog_digest },
        .receiver_namespace = .{ .table_id = 7, .shard_id = 10, .range_id = 11 },
        .consumer_epoch = 1,
        .copy_attempt = .{ .donor_term = 2, .sequence = 1 },
    };
    const indexes = "AIDX\x02\x00\x00\x00\x01\x00\x00\x00" ++
        "\x01\x00\x00\x00g\x03\x02\x00\x00\x00{}\x07\x00\x00\x00\x00\x00\x00\x00";
    const key = try internal_keys.graphEdgeArtifactKeyAlloc(alloc, "doc", "g", "links", "target");
    defer alloc.free(key);
    const stale = try graph.encodeGraphEdgeAlloc(alloc, 1, 6, 1, 10, 11, "{}");
    defer alloc.free(stale);
    const current = try graph.encodeGraphEdgeAlloc(alloc, 1, 7, 1, 10, 11, "{}");
    defer alloc.free(current);
    var certificate: ?source_snapshot.Certificate = null;
    const options: ExportOptions = .{
        .source_copy = .{ .scope = scope, .applied_index = 11, .retained_start = 0 },
        .source_certificate = .{ .cut = .{ .namespace = namespace, .applied_index = 11, .retained_start = 0 }, .output = &certificate },
    };
    const invalid = try std.mem.concat(alloc, u8, &.{ key, "malformed" });
    defer alloc.free(invalid);
    const cases = [_]struct { bind_artifacts: bool = true, key: []const u8, value: []const u8, outcome: ?anyerror }{
        .{ .bind_artifacts = false, .key = key, .value = current, .outcome = error.OnlineMergeArtifactTailsUnsupported },
        .{ .key = key, .value = stale, .outcome = error.GraphGenerationMismatch },
        .{ .key = key, .value = current, .outcome = null },
        .{ .key = invalid, .value = current, .outcome = error.InvalidGraphTransfer },
    };
    for (cases) |case| {
        var directory = std.testing.tmpDir(.{});
        defer directory.cleanup();
        var store = try openTestStore(alloc, &directory);
        defer store.close();
        {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            const facts: table.Catalog = .{ .mode_initialized = true };
            try txn.put(table.key, &facts.encode());
            try txn.put(inventory.index_key, indexes);
            try txn.put(case.key, case.value);
            try doc_identity.writeNamespaceTxn(&txn, namespace);
            const catalog = try inventory.catalogs(&txn);
            const desired = try inventory.desiredCommand(alloc, &txn, scope.namespace(), catalog, try inventory.status(alloc, &txn, scope.namespace()), 16);
            try inventory.stageOrdered(alloc, &txn, desired, 10);
            try source.stage(&txn, .{ .admit = .{ .scope = scope, .limit = @import("retained_effects.zig").default_limit, .artifact_catalog = if (case.bind_artifacts) desired.binding else null } }, 11);
            try txn.commit();
        }
        var sink = std.Io.Writer.Discarding.init(&.{});
        const result = exportPortableToWriterWithOptions(alloc, &store, &sink.writer, options);
        if (case.outcome) |expected| {
            try std.testing.expectError(expected, result);
            try std.testing.expect(certificate == null);
        } else {
            try result;
            try std.testing.expect(certificate != null);
        }
    }
}

test "online merge certificate is independent of the replica enrichment execution overlay" {
    const a = std.testing.allocator;
    const retained = @import("retained_effects.zig");
    const pin = @import("source_pin_state.zig");
    const namespace: doc_identity.Namespace = .{ .table_id = 7, .shard_id = 8, .range_id = 9 };
    const scope: @import("db/online_source_contract.zig").Scope = .{
        .fence = .{ .role = .merge_source, .transition_id = 12, .attempt = 1, .admission_epoch = 1, .owner_group_id = 8, .peer_group_id = 10, .namespace = namespace, .catalog_digest = @splat(7) },
        .receiver_namespace = .{ .table_id = 7, .shard_id = 10, .range_id = 11 },
        .consumer_epoch = 1,
        .copy_attempt = .{ .donor_term = 2, .sequence = 1 },
    };
    try scope.validate();
    const row_key = try internal_keys.documentKeyAlloc(a, "row");
    defer a.free(row_key);
    var certificate: ?source_snapshot.Certificate = null;
    const options: ExportOptions = .{
        .source_copy = .{ .scope = scope, .applied_index = 11, .retained_start = 0 },
        .source_certificate = .{ .cut = .{ .namespace = namespace, .applied_index = 11, .retained_start = 0 }, .output = &certificate },
    };
    var expected: ?source_snapshot.Certificate = null;
    for ([_]bool{ false, true }) |has_overlay| {
        var directory = std.testing.tmpDir(.{});
        defer directory.cleanup();
        var store = try openTestStore(a, &directory);
        defer store.close();
        try store.put(row_key, "{}");
        if (has_overlay) try store.put(@import("db/catalog/enrichment_execution.zig").key, "{\"version\":1,\"rows\":[]}");
        {
            var txn = try store.beginWriteTxn();
            errdefer txn.abort();
            try doc_identity.writeNamespaceTxn(&txn, namespace);
            _ = try retained.admit(&txn, scope.namespace(), scope.consumer_epoch, scope.pin(), retained.default_limit);
            const prepared: pin.Prepared = .{ .namespace = scope.namespace(), .pin = scope.pin(), .applied_index = 11, .retained_start = 0, .scope_bytes = try scope.encode() };
            try txn.put(pin.key, &prepared.encode());
            try txn.commit();
        }
        var sink = std.Io.Writer.Discarding.init(&.{});
        try exportPortableToWriterWithOptions(a, &store, &sink.writer, options);
        if (expected) |first| try std.testing.expect(certificate.?.eql(first)) else expected = certificate.?;
    }
}

test "relational index system source snapshot certificate survives transfer restart and rejects late failure" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    const DB = @import("db/mod.zig").DB;
    const retained = @import("retained_effects.zig");
    const native = @import("db/native_backup.zig");
    const cut: source_snapshot.Cut = .{ .namespace = .{ .table_id = 7, .shard_id = 8, .range_id = 9 }, .applied_index = 11, .retained_start = 0 };
    const padding = try alloc.alloc(u8, 3 * 1024 * 1024);
    defer alloc.free(padding);
    var random = std.Random.DefaultPrng.init(914);
    for (padding) |*byte| byte.* = 'a' + random.random().uintLessThan(u8, 26);
    const document = try std.fmt.allocPrint(alloc, "{{\"n\":3,\"padding\":\"{s}\"}}", .{padding});
    defer alloc.free(document);
    inline for (.{ false, true }) |relational| {
        var directory = try @import("../common/test_directory.zig").TestDirectory.init("source-certificate");
        defer directory.cleanup();
        var db = try DB.open(alloc, directory.path(), .{ .identity_namespace = cut.namespace, .start_optional_runtimes = false });
        var db_open = true;
        defer if (db_open) db.close();
        if (relational) try db.setSchemaJson(alloc,
            \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"integer"},"padding":{"type":"string"}},"required":["n"],"additionalProperties":false}}}}
        );
        try @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .writes = &.{.{ .key = "a", .value = document }} }, .{ .term = 2, .index = cut.applied_index });
        {
            var txn = try db.core.store.beginWriteTxn();
            errdefer txn.abort();
            const namespace = try txn.get(&internal_keys.identity_namespace_key);
            _ = try retained.admit(&txn, namespace[0..24].*, 1, @splat(7), retained.default_limit);
            try txn.commit();
        }
        // No live read transaction or in-process certificate survives reopen.
        db.close();
        db_open = false;
        db = try DB.open(alloc, directory.path(), .{ .identity_namespace = cut.namespace, .start_optional_runtimes = false });
        db_open = true;
        var output = std.Io.Writer.Allocating.init(alloc);
        defer output.deinit();
        var certificate: ?source_snapshot.Certificate = null;
        var stats: ExportStats = .{};
        try exportPortableToWriterWithOptions(alloc, db.core.store, &output.writer, .{
            .source_certificate = .{ .cut = cut, .output = &certificate },
            .spool = .{ .io = io, .directory = directory.path() },
            .stats = &stats,
        });
        try std.testing.expectEqual(@as(u64, 1), stats.snapshot_passes);
        const expected = certificate.?;
        const durable_certificate = try expected.encode();
        // New files have unrelated inodes/paths. Verification uses only the
        // content certificate reopened from its durable wire representation.
        for ([_][]const u8{ ".export", ".relocated" }) |suffix| {
            const path = try std.fmt.allocPrint(alloc, "{s}{s}", .{ directory.path(), suffix });
            defer alloc.free(path);
            _ = try native.writeFileDurable(io, path, output.written());
            const file = try std.Io.Dir.cwd().openFile(io, path, .{});
            defer file.close(io);
            try verifySourceCertificateFile(alloc, io, file, output.written().len, try source_snapshot.Certificate.decode(&durable_certificate), .none);
            const verifier = @import("portable_source_verifier.zig");
            const verify_root = try std.fmt.allocPrint(alloc, "{s}.verify", .{path});
            defer alloc.free(verify_root);
            try @import("antfly_runtime_fs").fs_paths.createDirPathPortable(io, verify_root);
            var done = false;
            var total_read: u64 = 0;
            var initialize_count: usize = 0;
            var verification_calls: usize = 0;
            for (0..1000) |_| {
                var canceled_verification = std.atomic.Value(bool).init(true);
                try std.testing.expectError(error.Canceled, verifier.step(alloc, io, file, verify_root, @splat(4), expected, .fromAtomic(&canceled_verification), .{}));
                var empty_storage: [0]u8 = .{};
                var empty_allocator = std.heap.FixedBufferAllocator.init(&empty_storage);
                try std.testing.expectError(error.OutOfMemory, verifier.step(empty_allocator.allocator(), io, file, verify_root, @splat(4), expected, .none, .{}));
                // Post-initialization pages cannot allocate the 3MiB row (or a
                // manifest/footer corpus) even while resuming inside its blob.
                var page_storage: [512 * 1024]u8 = undefined;
                var page_allocator = std.heap.FixedBufferAllocator.init(&page_storage);
                const result = try verifier.step(if (verification_calls == 0) alloc else page_allocator.allocator(), io, file, verify_root, @splat(4), expected, .none, .{ .bytes = 64 * 1024, .units = 16, .duration_ns = std.time.ns_per_s });
                verification_calls += 1;
                total_read += result.bytes_read;
                initialize_count += @intFromBool(result.initialized);
                if (!result.initialized) {
                    try std.testing.expect(result.bytes_read <= 64 * 1024);
                    try std.testing.expect(result.units <= 16);
                } else try std.testing.expect(result.bytes_read <= verifier.max_initialization_bytes);
                if (result.complete) {
                    done = true;
                    break;
                }
            }
            try std.testing.expect(done);
            try std.testing.expectEqual(@as(usize, 1), initialize_count);
            try std.testing.expect(verification_calls > 16);
            try std.testing.expect(total_read <= output.written().len * 2);
            var indexed = try verifier.ObjectReader.open(alloc, io, file, verify_root, @splat(4), expected);
            defer indexed.deinit();
            try std.testing.expect(indexed.objectCount() != 0);
            var prefix: [5]u8 = undefined;
            try std.testing.expect(try indexed.readAt(0, 0, &prefix) != 0);
            try std.testing.expectError(error.SourceFileChanged, verifier.step(alloc, io, file, verify_root, @splat(5), expected, .none, .{}));
            var wrong = expected;
            wrong.ordered_content_digest[0] ^= 1;
            try std.testing.expectError(error.SourceSnapshotCorrupt, verifySourceCertificateFile(alloc, io, file, output.written().len, wrong, .none));
            var canceled = std.atomic.Value(bool).init(true);
            try std.testing.expectError(error.Canceled, verifySourceCertificateFile(alloc, io, file, output.written().len, expected, .fromAtomic(&canceled)));
            const index_path = try std.fmt.allocPrint(alloc, "{s}/source.verify.index", .{verify_root});
            defer alloc.free(index_path);
            const index_file = try std.Io.Dir.cwd().openFile(io, index_path, .{ .mode = .read_write });
            defer index_file.close(io);
            const first_object = try indexed.object(0);
            // The first byte of this fixed-record locator's digest is covered
            // by its independent record checksum.
            const corrupt_offset = @as(u64, first_object.blob_index) * 88;
            var original_byte: [1]u8 = undefined;
            try std.testing.expectEqual(@as(usize, 1), try index_file.readPositionalAll(io, &original_byte, corrupt_offset));
            try index_file.writePositionalAll(io, &.{original_byte[0] ^ 1}, corrupt_offset);
            // Corruption cannot turn a certified locator into an arbitrary
            // physical read even when the reader was already opened.
            if (indexed.object(0)) |_| return error.ExpectedSourceSnapshotCorruption else |err| try std.testing.expectEqual(error.SourceSnapshotCorrupt, err);
            try index_file.writePositionalAll(io, &original_byte, corrupt_offset);
            const cursor_path = try std.fmt.allocPrint(alloc, "{s}/source.verify", .{verify_root});
            defer alloc.free(cursor_path);
            const cursor_file = try std.Io.Dir.cwd().openFile(io, cursor_path, .{ .mode = .read_write });
            defer cursor_file.close(io);
            var cursor_byte: [1]u8 = undefined;
            try std.testing.expectEqual(@as(usize, 1), try cursor_file.readPositionalAll(io, &cursor_byte, 4));
            try cursor_file.writePositionalAll(io, &.{cursor_byte[0] ^ 1}, 4);
            try std.testing.expectError(error.SourceSnapshotCorrupt, verifier.step(alloc, io, file, verify_root, @splat(4), expected, .none, .{}));
        }
        const damaged = try alloc.dupe(u8, output.written());
        defer alloc.free(damaged);
        damaged[damaged.len - 1] ^= 1;
        const damaged_path = try std.fmt.allocPrint(alloc, "{s}.corrupt", .{directory.path()});
        defer alloc.free(damaged_path);
        _ = try native.writeFileDurable(io, damaged_path, damaged);
        const damaged_file = try std.Io.Dir.cwd().openFile(io, damaged_path, .{});
        defer damaged_file.close(io);
        if (verifySourceCertificateFile(alloc, io, damaged_file, damaged.len, expected, .none)) |_| {
            return error.ExpectedSourceSnapshotCorruption;
        } else |_| {}
        // Fail on the final output byte, after all inventory/schema hashing.
        const short_buffer = try alloc.alloc(u8, output.written().len - 1);
        defer alloc.free(short_buffer);
        var failed = std.Io.Writer.fixed(short_buffer);
        try std.testing.expectError(error.WriteFailed, exportPortableToWriterWithOptions(alloc, db.core.store, &failed, .{ .source_certificate = .{ .cut = cut, .output = &certificate } }));
        try std.testing.expect(certificate == null);
        var canceled = std.atomic.Value(bool).init(true);
        certificate = expected;
        try std.testing.expectError(error.Canceled, exportPortableToWriterWithOptions(alloc, db.core.store, &output.writer, .{ .source_certificate = .{ .cut = cut, .output = &certificate }, .cancellation = .fromAtomic(&canceled) }));
        try std.testing.expect(certificate == null);
        // A later owner generation cannot be mislabeled as the admitted cut.
        try @import("antfly_server_test_sources").local_test_sources.storage_server_db_adapter.applyOrdered(&db, .{ .writes = &.{.{ .key = "b", .value = "{\"n\":4}" }} }, .{ .term = 2, .index = 12 });
        try std.testing.expectError(error.SourceSnapshotCutMismatch, exportPortableToWriterWithOptions(alloc, db.core.store, &output.writer, .{ .source_certificate = .{ .cut = cut, .output = &certificate } }));
        try std.testing.expect(certificate == null);
        var wrong_retained_cut = cut;
        wrong_retained_cut.applied_index = 12;
        try std.testing.expectError(error.SourceSnapshotCutMismatch, exportPortableToWriterWithOptions(alloc, db.core.store, &output.writer, .{ .source_certificate = .{ .cut = wrong_retained_cut, .output = &certificate } }));
        try std.testing.expect(certificate == null);
    }
}

test "relational index system portable duplicate rows preserve partial membership across batches" {
    const alloc = std.testing.allocator;
    const DB = @import("db/mod.zig").DB;
    var directory = try @import("../common/test_directory.zig").TestDirectory.init("portable-duplicate-membership");
    defer directory.cleanup();
    var source = try DB.open(alloc, directory.path(), .{ .start_optional_runtimes = false });
    defer source.close();
    try source.setSchemaJson(alloc,
        \\{"version":1,"storage_mode":"relational","default_type":"row","relational_indexes":[{"name":"positive","keys":[{"column":"n"}],"include_columns":["label"],"where":[{"column":"n","op":"gt","value":7}]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"n":{"type":"integer"},"label":{"type":"string"}},"required":["n","label"],"additionalProperties":false}}}}
    );
    try source.batch(.{ .writes = &.{
        .{ .key = "member", .value = "{\"n\":10,\"label\":\"covered\"}" },
        .{ .key = "nonmember", .value = "{\"n\":5,\"label\":\"excluded\"}" },
    } });
    var portable: ArrayList(u8) = .empty;
    defer portable.deinit(alloc);
    try exportPortable(alloc, source.core.store, &portable);
    const member_key = try internal_keys.relationalRowKeyAlloc(alloc, "member");
    defer alloc.free(member_key);
    const member_value = try source.core.store.get(alloc, member_key);
    defer alloc.free(member_value);
    const nonmember_key = try internal_keys.relationalRowKeyAlloc(alloc, "nonmember");
    defer alloc.free(nonmember_key);
    const nonmember_value = try source.core.store.get(alloc, nonmember_key);
    defer alloc.free(nonmember_value);
    const member: backup_codec.DocumentEntry = .{ .key = "duplicate", .value = member_value, .value_flags = backup_codec.doc_value_flag_relational_row, .timestamp_ns = 0 };
    const nonmember: backup_codec.DocumentEntry = .{ .key = "duplicate", .value = nonmember_value, .value_flags = backup_codec.doc_value_flag_relational_row, .timestamp_ns = 0 };
    const Metadata = struct {
        fn apply(destination: *DocStore, rows: []const backup_codec.DocumentEntry, validation: *PortableArchiveValidation) !void {
            const a = std.testing.allocator;
            const payload = try backup_codec.encodeDocumentBatch(a, rows);
            defer a.free(payload);
            try validateAndImportDocumentBatchPayload(a, destination, payload, validation);
        }

        archive: *PortableArchiveValidation,
        fn visit(self: *@This(), kind: backup_codec.BlockType, bytes: []const u8) !void {
            if (kind == .metadata_batch) try validateMetadataBatchPayload(std.testing.allocator, bytes, self.archive);
        }
    };
    inline for (.{ false, true }) |separate_batches| {
        var destination_tmp = std.testing.tmpDir(.{});
        defer destination_tmp.cleanup();
        var destination = try openTestStore(alloc, &destination_tmp);
        defer destination.close();
        var archive: PortableArchiveValidation = .{ .format_version = 2 };
        defer archive.deinit(alloc);
        var metadata: Metadata = .{ .archive = &archive };
        try visitPortableBlocks(alloc, portable.items, &metadata, Metadata.visit);
        if (separate_batches) {
            try Metadata.apply(&destination, &.{member}, &archive);
            try Metadata.apply(&destination, &.{nonmember}, &archive);
        } else try Metadata.apply(&destination, &.{ member, nonmember }, &archive);
        const index = archive.relational_index_plan.?.boundIndexes()[0];
        const prefix = try relational_index_records.forwardPrefix(index.id());
        const forward = try destination.scanPrefixKeysPage(alloc, &prefix, null, 4);
        defer {
            for (forward) |key| alloc.free(key);
            alloc.free(forward);
        }
        try std.testing.expectEqual(@as(usize, 0), forward.len);
        var reverse = std.ArrayList(u8).empty;
        defer reverse.deinit(alloc);
        try relational_index_records.appendReverseKey(alloc, &reverse, index.id(), "duplicate");
        try std.testing.expectError(error.NotFound, destination.get(alloc, reverse.items));
        const primary = try internal_keys.relationalRowKeyAlloc(alloc, "duplicate");
        defer alloc.free(primary);
        const final_value = try destination.get(alloc, primary);
        defer alloc.free(final_value);
        try std.testing.expectEqualSlices(u8, nonmember_value, final_value);
        // This counter measures processed entries/progress, not unique keys.
        try std.testing.expectEqual(@as(u64, 2), archive.document_row_count);
        // Re-entry must rebuild exactly one pair, including its cover payload.
        try Metadata.apply(&destination, &.{ nonmember, member }, &archive);
        const reentered = try destination.scanPrefixKeysPage(alloc, &prefix, null, 4);
        defer {
            for (reentered) |key| alloc.free(key);
            alloc.free(reentered);
        }
        try std.testing.expectEqual(@as(usize, 1), reentered.len);
        const payload = try destination.get(alloc, reentered[0]);
        defer alloc.free(payload);
        try std.testing.expect(payload.len > 4);
        try std.testing.expectEqual(@as(u64, 4), archive.document_row_count);
    }
}

fn validatePortableDocumentEntryAgainstArchive(
    alloc: Allocator,
    entry: backup_codec.DocumentEntry,
    archive: *PortableArchiveValidation,
) !void {
    try validatePortableDocumentEntry(entry);
    if (entry.value_flags & backup_codec.doc_value_flag_relational_row == 0) {
        const validator = (try archive.validatorForVersion(null)) orelse {
            archive.unvalidated_document_rows = true;
            return;
        };
        const program = validator.execution.expressions orelse return;
        if (!program.table.requires_document_expressions) return;
        const bytes = if (entry.value_flags & backup_codec.doc_value_flag_compressed != 0)
            try backup_codec.decompressZstd(alloc, entry.value)
        else
            entry.value;
        defer if (entry.value_flags & backup_codec.doc_value_flag_compressed != 0) alloc.free(bytes);
        var parsed = std.json.parseFromSlice(std.json.Value, alloc, bytes, .{ .parse_numbers = false }) catch |err| return if (err == error.OutOfMemory) err else error.InvalidBackupRequest;
        defer parsed.deinit();
        program.verifyJson(alloc, parsed.value) catch |err| return if (err == error.OutOfMemory) err else error.InvalidBackupRequest;
        return;
    }
    const row_version = relational_store.rowSchemaVersion(entry.value) catch return error.InvalidBackupRequest;
    const layout = (try archive.layoutForVersion(row_version)) orelse return error.InvalidBackupRequest;
    if (try archive.validatorForVersion(row_version)) |validator| {
        if (!validator.restore.full_root) {
            // Canonical decoding discharges required/null/type constraints and
            // authenticates the logical hash. Archive finish verifies the
            // public/runtime schema binding before staging can be published.
            relational_store.validateCanonicalValueForSchemaAndLayout(alloc, entry.value, layout.schema.*, layout.physical) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidBackupRequest,
            };
            const row = try relational_row_codec.ordinalRowViewTrusted(entry.value, layout.schema.*, layout.physical);
            validator.validateRelationalRestoreFields(alloc, row) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidBackupRequest,
            };
            return;
        }
        var logical = relational_store.validateCanonicalAndMaterializeRootForSchemaAndLayoutAlloc(
            alloc,
            entry.value,
            layout.schema.*,
            layout.physical,
        ) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidBackupRequest,
        };
        defer logical.deinit(alloc);
        const typed_row = try relational_row_codec.ordinalRowViewTrusted(entry.value, layout.schema.*, layout.physical);
        validator.validateTypedStoredRoot(alloc, &logical.root, typed_row) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidBackupRequest,
        };
    } else if (layout.schema.requires_public_schema) {
        return error.InvalidBackupRequest;
    } else {
        relational_store.validateCanonicalValueForSchemaAndLayout(
            alloc,
            entry.value,
            layout.schema.*,
            layout.physical,
        ) catch |err| switch (err) {
            error.OutOfMemory => return err,
            else => return error.InvalidBackupRequest,
        };
    }
}

/// Context-free envelope validation used again at the mutation boundary after
/// the archive-wide, schema-aware preflight has succeeded.
fn validatePortableDocumentEntry(entry: backup_codec.DocumentEntry) !void {
    if (entry.value_flags & ~backup_codec.doc_value_known_flags != 0) return error.InvalidBackupRequest;
    if (entry.value_flags & backup_codec.doc_value_flag_ttl_source != 0 and entry.ttl_source_ns == null) return error.InvalidBackupRequest;
    if (entry.ttl_source_ns != null and entry.value_flags & backup_codec.doc_value_flag_relational_row != 0) return error.InvalidBackupRequest;
    if (entry.value_flags & backup_codec.doc_value_flag_relational_row == 0) return;
    if (entry.value_flags & backup_codec.doc_value_flag_compressed != 0) return error.InvalidBackupRequest;
    _ = relational_store.rowSchemaVersion(entry.value) catch return error.InvalidBackupRequest;
}

fn validateIdentityBatchPayload(payload: []const u8) !void {
    var reader = try backup_codec.KeyValueBatchReader.init(payload);
    while (try reader.next()) |entry| try validateIdentityKey(entry.key);
}

fn validateIdentityKey(key: []const u8) !void {
    if (key.len == 0 or key[0] != internal_keys.identity_namespace) return error.InvalidDocIdentityBatch;
}

fn validateMetadataBatchPayload(alloc: Allocator, payload: []const u8, archive: *PortableArchiveValidation) !void {
    var reader = try backup_codec.KeyValueBatchReader.init(payload);
    while (try reader.next()) |entry| try validateMetadataEntries(alloc, &.{entry}, archive);
}

/// A later feature can raise the archive minimum after policy export.
fn protectedCohortReader(minimum: u32) u32 {
    if (minimum >= backup_bundle.context_audience_restore_reader_version)
        return @max(minimum, backup_bundle.protected_artifact_reader_version);
    return minimum;
}

test "portable row policy metadata requires a protected ordered cohort" {
    const a = std.testing.allocator;
    const ns: doc_identity.Namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 3 };
    const proof: CohortProof = .{
        .namespace = ns,
        .seal = .{
            .digest = @splat(7),
            .fence = .{ .transition_id = 1, .attempt = 1, .peer_group_id = 2, .owner_group_id = 2, .role = .backup_snapshot, .namespace = ns, .catalog_digest = @splat(8) },
        },
    };
    try std.testing.expect(!isPortableMetadataKey(policy_bundle.key));
    try std.testing.expect(!isPortableStoreKey(policy_bundle.key));
    const entries = [_]backup_codec.KeyValueEntry{.{ .key = policy_bundle.key, .value = "{}" }};
    var archive: PortableArchiveValidation = .{ .format_version = 2, .min_afb_reader = backup_bundle.protected_cohort_reader_version };
    try std.testing.expectError(error.BackupIntegrityFailure, validateMetadataEntries(a, &entries, &archive));
    archive.cohort = proof;
    try std.testing.expectError(error.BackupIntegrityFailure, validateMetadataEntries(a, &entries, &archive));
    archive.saw_cohort = true;
    try std.testing.expectError(error.BackupIntegrityFailure, archive.finish(a));
    archive.min_afb_reader -= 1;
    try std.testing.expectError(error.BackupIntegrityFailure, validateMetadataEntries(a, &entries, &archive));
    archive.min_afb_reader = backup_bundle.producer_input_reader_version;
    try std.testing.expectError(error.BackupIntegrityFailure, validateMetadataEntries(a, &entries, &archive));
    for ([_]u32{
        backup_bundle.protected_producer_input_reader_version,
        backup_bundle.context_audience_restore_reader_version,
        backup_bundle.artifact_lineage_reader_version,
    }) |minimum| {
        var combined = archive;
        combined.min_afb_reader = protectedCohortReader(minimum);
        try std.testing.expect(combined.min_afb_reader >= minimum);
        try requireProducerInputFormat(&combined);
        try std.testing.expectError(error.BackupIntegrityFailure, combined.finish(a));
        try validateMetadataEntries(a, &entries, &combined);
        try std.testing.expectError(error.BackupIntegrityFailure, validateMetadataEntries(a, &entries, &combined));
        // A bundle without the active source catalog cannot finish the import.
        try std.testing.expectError(error.BackupIntegrityFailure, combined.finish(a));
    }
}

fn validateMetadataEntries(
    alloc: Allocator,
    entries: []const backup_codec.KeyValueEntry,
    archive: *PortableArchiveValidation,
) !void {
    for (entries) |entry| {
        if (std.mem.startsWith(u8, entry.key, &context_dependency.publication_audience_prefix)) {
            if (archive.source_copy) |proof| {
                if (!archive.saw_source_copy or proof.scope.fence.role != .merge_source or
                    archive.min_afb_reader < backup_bundle.context_audience_source_copy_reader_version)
                    return error.SourceCopyRestoreUnsupported;
            } else if (archive.min_afb_reader < backup_bundle.context_audience_restore_reader_version)
                return error.SourceCopyRestoreUnsupported;
            try context_dependency.validatePublicationAudienceEntry(entry.key, entry.value);
            continue;
        }
        // This record belongs only to a private cohort decoder. In
        // particular it must stay outside standalone rollback ownership.
        if (std.mem.eql(u8, entry.key, policy_bundle.key)) {
            if (archive.cohort == null or !archive.saw_cohort or archive.saw_policy_bundle or
                !backup_bundle.requiresPolicyBundle(archive.min_afb_reader) or
                entry.value.len == 0 or entry.value.len > policy_bundle.max_bytes) return error.BackupIntegrityFailure;
            // DB.open verifies the installed bundle against the source
            // namespace, schema and catalog before any import page is built.
            archive.saw_policy_bundle = true;
            continue;
        }
        if (!isPortableMetadataKey(entry.key)) return error.InvalidMetadataBatch;
        if (std.mem.eql(u8, entry.key, @import("ttl.zig").document_version_watermark_key)) {
            if (entry.value.len != 8 or std.mem.readInt(u64, entry.value[0..8], .little) == 0) return error.InvalidMetadataBatch;
        } else if (@import("db/group_source_index.zig").isRevisionClockKey(entry.key)) {
            @import("db/group_source_index.zig").validateRevisionClock(entry.key, entry.value) catch return error.InvalidMetadataBatch;
        } else if (entry.key.len == 20 and std.mem.startsWith(u8, entry.key, @import("db/group_source_state.zig").lease_clock_prefix)) {
            if (entry.value.len < 37 or entry.value.len > 64 or !std.mem.eql(u8, entry.value[0..4], "GSC1") or !std.mem.eql(u8, entry.value[entry.value.len - 32 ..], &@import("db/group_source_queue.zig").checksum(entry.key, entry.value[4 .. entry.value.len - 32]))) return error.InvalidMetadataBatch;
            _ = std.fmt.parseInt(u64, entry.value[4 .. entry.value.len - 32], 10) catch return error.InvalidMetadataBatch;
        } else if (std.mem.eql(u8, entry.key, @import("db/group_source_mutations.zig").table_identity_key)) {
            if (entry.value.len != 48 or std.mem.readInt(u128, entry.value[0..16], .big) == 0 or !std.mem.eql(u8, entry.value[16..], &@import("db/group_sources.zig").digest(entry.value[0..16]))) return error.InvalidMetadataBatch;
        } else if (std.mem.eql(u8, entry.key, source_copy_proof_key)) {
            const expected = archive.source_copy orelse return error.SourceCopyRestoreUnsupported;
            if (archive.saw_source_copy or !std.mem.eql(u8, entry.value, &try expected.encode())) return error.BackupIntegrityFailure;
            archive.saw_source_copy = true;
        } else if (std.mem.eql(u8, entry.key, source_integrity_key)) {
            const proof = archive.source_copy orelse return error.SourceCopyRestoreUnsupported;
            if (!archive.saw_source_copy or archive.source_integrity != null or entry.value.len != 64 or !std.mem.eql(u8, entry.value[0..32], &proof.scope.fence.catalog_digest)) return error.BackupIntegrityFailure;
            archive.source_integrity = .{ .catalog_digest = entry.value[0..32].*, .generation_set = entry.value[32..64].* };
        } else if (std.mem.eql(u8, entry.key, source_integrity_catalog_key)) {
            if (archive.source_copy == null) return error.SourceCopyRestoreUnsupported;
            const binding = archive.source_integrity orelse return error.BackupIntegrityFailure;
            if (archive.source_integrity_catalog != null or entry.value.len > 1024 * 1024 or !std.mem.eql(u8, &@import("db/relational/integrity/contract.zig").hash(entry.value), &binding.catalog_digest)) return error.BackupIntegrityFailure;
            var compiled = try @import("db/relational/integrity/catalog.zig").decode(alloc, entry.value);
            errdefer compiled.deinit();
            if (!std.mem.eql(u8, &@import("db/relational/integrity/activation.zig").generationSet(compiled), &binding.generation_set)) return error.BackupIntegrityFailure;
            archive.source_integrity_catalog = compiled;
        } else if (std.mem.eql(u8, entry.key, source_integrity_activation_key)) {
            if (archive.source_copy == null) return error.SourceCopyRestoreUnsupported;
            const binding = archive.source_integrity orelse return error.BackupIntegrityFailure;
            const compiled = archive.source_integrity_catalog orelse return error.BackupIntegrityFailure;
            if (archive.source_integrity_activation or entry.value.len > 4096) return error.BackupIntegrityFailure;
            const coverage = try @import("db/relational/integrity/activation.zig").Progress.decode(entry.value);
            if (coverage.state != .enforced or coverage.schema_version != compiled.schema_version or !std.mem.eql(u8, &coverage.generation_set, &binding.generation_set)) return error.BackupIntegrityFailure;
            archive.source_integrity_activation = true;
        } else if (std.mem.eql(u8, entry.key, cohort_proof_key)) {
            if (archive.cohort) |expected| {
                if (archive.saw_cohort or !std.mem.eql(u8, entry.value, &try expected.encode())) return error.BackupIntegrityFailure;
                archive.saw_cohort = true;
            } else {
                if (!archive.detach_uncoordinated_cohort) return error.CoordinatedConstraintPortableBackupUnsupported;
                if (archive.detached_cohort) return error.BackupIntegrityFailure;
                _ = try uncoordinatedCohortNamespace(entry.value);
                archive.detached_cohort = true;
                // Deliberately leave saw_cohort false. This proof cannot grant
                // authority to import UNIQUE/FK schemas or admission records.
            }
        } else if (std.mem.startsWith(u8, entry.key, source_generation_admission_prefix)) {
            if (archive.min_afb_reader < backup_bundle.source_generation_admission_reader_version or
                archive.cohort == null or !archive.saw_cohort or
                entry.key.len != source_generation_admission_prefix.len + 32)
                return error.CoordinatedConstraintPortableBackupUnsupported;
            const admission = @import("db/relational/integrity/generation_admission.zig");
            const scope = admission.Scope.decode(entry.value) catch return error.InvalidMetadataBatch;
            if (scope.phase != .active) return error.InvalidMetadataBatch;
            const canonical = scope.encode(alloc) catch return error.InvalidMetadataBatch;
            defer alloc.free(canonical);
            if (!std.mem.eql(u8, entry.value, canonical)) return error.InvalidMetadataBatch;
            const raw_key = try admission.scopeKey(scope.child_table_name, scope.constraint_name);
            if (!std.mem.eql(u8, entry.key[source_generation_admission_prefix.len..], raw_key[admission.prefix.len..]))
                return error.InvalidMetadataBatch;
            if (archive.source_generation_admissions.count() >= 1024 or
                (try archive.source_generation_admissions.getOrPut(alloc, raw_key[admission.prefix.len..].*)).found_existing)
                return error.InvalidMetadataBatch;
        } else if (std.mem.eql(u8, entry.key, relational_index_catalog.head_key)) {
            if (archive.format_version < 2) return error.InvalidMetadataBatch;
            if (archive.relational_index_head != null) return error.InvalidMetadataBatch;
            archive.relational_index_head = relational_index_catalog.Head.decode(entry.value) catch return error.InvalidMetadataBatch;
        } else if (std.mem.startsWith(u8, entry.key, relational_index_catalog.blob_prefix)) {
            const head = archive.relational_index_head orelse return error.InvalidMetadataBatch;
            if (archive.relational_index_definitions != null or
                !std.mem.eql(u8, entry.key, &relational_index_catalog.blobKey(head.blob_digest))) return error.InvalidMetadataBatch;
            const catalog = relational_index_catalog.decode(alloc, head, entry.value) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidMetadataBatch,
            };
            archive.relational_index_definitions = catalog;
        } else if (std.mem.eql(u8, entry.key, "\x00\x00__metadata__:schema")) {
            if (archive.runtime_schema != null) return error.InvalidMetadataBatch;
            const schema = storage_schema.deserializeSchema(alloc, entry.value) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidMetadataBatch,
            };
            var schema_owned = true;
            errdefer if (schema_owned) storage_schema.freeSchema(alloc, schema);
            archive.runtime_physical_layout = relational_row_codec.PhysicalLayout.init(alloc, schema) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidMetadataBatch,
            };
            var stored_digest: [32]u8 = undefined;
            std.crypto.hash.Blake3.hash(entry.value, &stored_digest, .{});
            archive.runtime_schema_digest = stored_digest;
            archive.runtime_schema = schema;
            schema_owned = false;
        } else if (std.mem.startsWith(u8, entry.key, schema_version_prefix)) {
            const schema = storage_schema.deserializeSchema(alloc, entry.value) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidMetadataBatch,
            };
            const suffix = entry.key[schema_version_prefix.len..];
            const key_version = std.fmt.parseInt(u32, suffix, 10) catch {
                storage_schema.freeSchema(alloc, schema);
                return error.InvalidMetadataBatch;
            };
            if (key_version != schema.version) {
                storage_schema.freeSchema(alloc, schema);
                return error.InvalidMetadataBatch;
            }
            defer storage_schema.freeSchema(alloc, schema);
            const expected_key = try storage_schema.schemaVersionKeyAlloc(alloc, schema.version);
            defer alloc.free(expected_key);
            if (!std.mem.eql(u8, entry.key, expected_key)) return error.InvalidMetadataBatch;
            // Validate even layouts with no rows, but do not retain their
            // decoded allocation graph for the lifetime of the archive.
            var physical = try relational_row_codec.PhysicalLayout.init(alloc, schema);
            defer physical.deinit();
            if (archive.layouts.contains(schema.version)) return error.InvalidMetadataBatch;
            const ref = try archive.retainSchema(alloc, entry.value);
            try archive.layouts.putNoClobber(alloc, schema.version, ref);
        } else if (std.mem.eql(u8, entry.key, "\x00\x00__metadata__:schema_json")) {
            if (archive.active_public_validator != null) return error.InvalidMetadataBatch;
            archive.active_public_validator = public_table_schema.CompiledTableValidator.init(alloc, entry.value) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidMetadataBatch,
            };
            if (archive.unvalidated_document_rows) if (archive.active_public_validator.?.execution.expressions) |program| {
                if (program.table.requires_document_expressions) return error.InvalidBackupRequest;
            };
            const schema = archive.active_public_validator.?.schema;
            try archive.checkPublicConstraints(schema.unique_constraints != null or schema.foreign_keys != null);
            var digest: [std.crypto.hash.Blake3.digest_length]u8 = undefined;
            std.crypto.hash.Blake3.hash(entry.value, &digest, .{});
            archive.active_public_digest = digest;
        } else if (std.mem.startsWith(u8, entry.key, public_table_schema.versioned_schema_key_prefix)) {
            const suffix = entry.key[public_table_schema.versioned_schema_key_prefix.len..];
            const key_version = std.fmt.parseInt(u32, suffix, 10) catch return error.InvalidMetadataBatch;
            const expected_key = try public_table_schema.versionedSchemaKeyAlloc(alloc, key_version);
            defer alloc.free(expected_key);
            if (!std.mem.eql(u8, entry.key, expected_key)) return error.InvalidMetadataBatch;
            var validator = public_table_schema.CompiledTableValidator.init(alloc, entry.value) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidMetadataBatch,
            };
            if (validator.schema.version != key_version) {
                validator.deinit(alloc);
                return error.InvalidMetadataBatch;
            }
            defer validator.deinit(alloc);
            try archive.checkPublicConstraints(validator.schema.unique_constraints != null or validator.schema.foreign_keys != null);
            if (archive.public_validators.contains(key_version)) return error.InvalidMetadataBatch;
            const ref = try archive.retainSchema(alloc, entry.value);
            try archive.public_validators.putNoClobber(alloc, key_version, ref);
            var digest: [std.crypto.hash.Blake3.digest_length]u8 = undefined;
            std.crypto.hash.Blake3.hash(entry.value, &digest, .{});
            try archive.public_digests.putNoClobber(alloc, key_version, digest);
        } else if (std.mem.eql(u8, entry.key, table_catalog.key)) {
            if (archive.table_catalog != null) return error.InvalidMetadataBatch;
            archive.table_catalog = table_catalog.Catalog.decode(entry.value) catch return error.InvalidMetadataBatch;
        } else if (std.mem.eql(u8, entry.key, "\x00\x00__metadata__:indexes")) {
            if (archive.saw_index_catalog) return error.InvalidMetadataBatch;
            index_manager.validateSerializedCatalog(alloc, entry.value) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidMetadataBatch,
            };
            archive.saw_index_catalog = true;
        } else if (std.mem.eql(u8, entry.key, "\x00\x00__metadata__:enrichments")) {
            if (archive.saw_enrichment_catalog) return error.InvalidMetadataBatch;
            const configs = enrichment_catalog.deserializeCatalog(alloc, entry.value) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidMetadataBatch,
            };
            for (configs) |*config| config.deinit(alloc);
            alloc.free(configs);
            archive.saw_enrichment_catalog = true;
        } else if (std.mem.eql(u8, entry.key, "\x00\x00__metadata__:resolvers")) {
            if (archive.saw_resolver_catalog) return error.InvalidMetadataBatch;
            const configs = resolver_catalog.deserializeCatalog(alloc, entry.value) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidMetadataBatch,
            };
            archive.resolver_configs = configs;
            archive.saw_resolver_catalog = true;
        } else if (std.mem.startsWith(u8, entry.key, @import("db/resolver_authority.zig").lite_prefix)) {
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            @import("db/resolver_authority.zig").validatePortableRow(arena.allocator(), entry.key, entry.value) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidMetadataBatch,
            };
            archive.saw_native_resolver_records = true;
            if (std.mem.startsWith(u8, entry.key, @import("db/resolver_authority.zig").lite_prefix ++ "head-route")) archive.saw_resolver_projection_deltas = true;
            if (std.mem.startsWith(u8, entry.key, @import("db/resolver_authority.zig").lite_prefix ++ "queue/queue-only/")) archive.saw_resolver_projection_format = true;
            if (std.mem.startsWith(u8, entry.key, @import("db/resolver_authority.zig").lite_prefix ++ "head/")) {
                const head = try std.json.parseFromSliceLeaky(std.json.Value, arena.allocator(), entry.value, .{});
                if (head.object.contains("fingerprint")) archive.saw_resolver_projection_format = true;
            }
            if (std.mem.eql(u8, entry.key, @import("db/resolver_authority.zig").lite_marker)) {
                if (archive.saw_native_resolver_marker) return error.InvalidMetadataBatch;
                archive.saw_native_resolver_marker = true;
            }
        } else if (std.mem.eql(u8, entry.key, @import("antfly_resolver").curation.proposal_store_key)) {
            if (archive.saw_curation_proposals) return error.InvalidMetadataBatch;
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            _ = @import("antfly_resolver").curation.parseProposalManifest(arena.allocator(), entry.value) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidMetadataBatch,
            };
            archive.saw_curation_proposals = true;
        } else if (std.mem.startsWith(u8, entry.key, @import("db/resolver_projection.zig").prefix)) {
            var arena = std.heap.ArenaAllocator.init(alloc);
            defer arena.deinit();
            _ = try @import("db/resolver_projection.zig").parse(arena.allocator(), entry.key, entry.value);
            if (archive.spool == null) archive.spool = .{ .alloc = alloc };
            const key_ref = try archive.spool.?.append(entry.key);
            const value_ref = try archive.spool.?.append(entry.value);
            try archive.resolver_projection_rows.append(alloc, .{ .key = key_ref, .value = value_ref });
            archive.saw_resolver_projection_deltas = true;
        } else if (std.mem.eql(u8, entry.key, @import("db/resolver_projection.zig").epoch_key)) {
            _ = std.fmt.parseInt(u64, entry.value, 10) catch return error.InvalidMetadataBatch;
            archive.saw_resolver_projection_deltas = true;
        } else if (std.mem.startsWith(u8, entry.key, @import("lite/resolver_consumers.zig").work_prefix)) {
            const jobs = @import("lite/resolver_consumers.zig");
            const suffix = entry.key[jobs.work_prefix.len..];
            if (suffix.len != 64) return error.InvalidMetadataBatch;
            for (suffix) |c| if (!std.ascii.isHex(c)) return error.InvalidMetadataBatch;
            const work = try record_reader.parseFromSlice(jobs.Work, alloc, entry.value, .{});
            defer work.deinit();
            var work_arena = std.heap.ArenaAllocator.init(alloc);
            defer work_arena.deinit();
            try jobs.validateWork(work_arena.allocator(), entry.key, work.value);
            archive.saw_resolver_projection_work = true;
        } else if (std.mem.eql(u8, entry.key, @import("lite/resolver_consumers.zig").cursor_key)) {
            const jobs = @import("lite/resolver_consumers.zig");
            if (!std.mem.startsWith(u8, entry.value, jobs.work_prefix) or entry.value.len != jobs.work_prefix.len + 64) return error.InvalidMetadataBatch;
            for (entry.value[jobs.work_prefix.len..]) |c| if (!std.ascii.isHex(c)) return error.InvalidMetadataBatch;
            archive.saw_resolver_projection_work = true;
        } else if (std.mem.eql(u8, entry.key, resolver_catalog.minimum_reader_key)) {
            if (archive.minimum_reader_version != null) return error.InvalidMetadataBatch;
            const version = std.fmt.parseInt(u32, entry.value, 10) catch return error.InvalidMetadataBatch;
            if (version == 0 or version > resolver_catalog.supported_reader_version) return error.InvalidMetadataBatch;
            archive.minimum_reader_version = version;
        } else if (std.mem.eql(u8, entry.key, resolver_catalog.merge_catalog_key)) {
            if (archive.saw_resolver_merges) return error.InvalidMetadataBatch;
            resolver_catalog.validateSerializedMergeState(alloc, entry.value) catch |err| switch (err) {
                error.OutOfMemory => return err,
                else => return error.InvalidMetadataBatch,
            };
            archive.resolver_merge_data = try alloc.dupe(u8, entry.value);
            archive.saw_resolver_merges = true;
        }
    }
}

fn audienceArchiveScope(manifest_payload: []const u8) [32]u8 {
    var digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(manifest_payload, &digest, .{});
    return digest;
}

fn restoreMetadataKey(alloc: Allocator, key: []const u8, archive: *const PortableArchiveValidation) ![]const u8 {
    if (std.mem.startsWith(u8, key, &context_dependency.publication_audience_prefix) and archive.source_copy == null)
        return try context_dependency.rebindPublicationAudienceToArchive(alloc, key, archive.audience_archive_scope orelse return error.SourceCopyRestoreUnsupported);
    return key;
}

fn validateAndImportMetadataBatchPayload(
    alloc: Allocator,
    store: *DocStore,
    payload: []const u8,
    archive: *PortableArchiveValidation,
) !void {
    const entries = try backup_codec.decodeKeyValueBatch(alloc, payload);
    defer freeKeyValueEntries(alloc, entries);
    try validateMetadataEntries(alloc, entries, archive);

    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const owned = arena.allocator();
    const writes = try owned.alloc(KVPair, entries.len);
    for (entries, 0..) |entry, i| writes[i] = .{ .key = try restoreMetadataKey(owned, entry.key, archive), .value = entry.value };
    if (writes.len > 0) try store.putBatch(writes, &.{});
}

fn reserveProducerRows(out: *PortableOutput, batch: *backup_codec.KeyValueBatchWriter, count: u32, bytes: usize) !void {
    const encoded = bytes +| 8 * count;
    if (encoded > backup_codec.max_block_payload_bytes - 4) return error.BackupBlockTooLarge;
    if (batch.count != 0 and (batch.count + count > producer_batch_max_entries or batch.bytes.items.len + encoded > batch_target_bytes)) {
        try out.writeBlock(.producer_input_batch, batch.bytes.items);
        batch.clearRetainingCapacity();
    }
    const required = if (backup_bundle.requiresPolicyBundle(out.min_reader_version))
        backup_bundle.protected_producer_input_reader_version
    else
        backup_bundle.producer_input_reader_version;
    out.min_reader_version = @max(out.min_reader_version, required);
}

fn assetInputStateKey(alloc: Allocator, marker_key: []const u8, encoded_name: []const u8) ![]u8 {
    const pos = (internal_keys.findComponentTerminator(marker_key, 1) orelse return error.InvalidBackupRequest) + 2;
    return std.mem.concat(alloc, u8, &.{ marker_key[0 .. pos + 1], encoded_name, "\x00\x00" });
}

/// Only the marker of an accepted asset triggers lookups. Read from the
/// cursor's pinned generation and release all buffers before the next row.
fn exportAssetInput(alloc: Allocator, scan: *DocStore.Txn, out: *PortableOutput, batch: *backup_codec.KeyValueBatchWriter, key: []const u8, marker: []const u8, name: []const u8) !void {
    const state_key = try assetInputStateKey(alloc, key, name);
    defer alloc.free(state_key);
    var scope = try scan.openReadScope(alloc);
    defer scope.close();
    const state = scope.get(state_key) catch |err| if (err == error.NotFound) return else return err;
    if (state.len != 32 or !seed_records.matchesAssetState(marker, state)) return;
    var bound: [64]u8 = undefined;
    // A later ordered acceptance can supersede a local receipt still present
    // from before the first ordered apply. Its bound marker takes precedence.
    const portable = if (marker.len == 64) marker else blk: {
        const pos = state_key.len - name.len - 3;
        const artifact = try std.mem.concat(alloc, u8, &.{ state_key[0..pos], &.{internal_keys.artifact_kind}, "asset\x00\x00", state_key[pos + 1 ..] });
        defer alloc.free(artifact);
        const local = @import("db/artifact_local_publication.zig");
        const receipt = try local.readReceipt(alloc, &scope, artifact) orelse break :blk marker;
        if (receipt.len != 96) return error.InvalidBackupRequest;
        bound = seed_records.boundAssetMarker(state, receipt[0..96]);
        break :blk &bound;
    };
    // Never export a local witness. Its digest is checked against a fresh
    // destination rendering and the actual restored bytes before reuse.
    try reserveProducerRows(out, batch, 2, key.len +| portable.len +| state_key.len +| state.len);
    try batch.append(alloc, key, portable);
    try batch.append(alloc, state_key, state);
}

/// Extraction fingerprints need their saved inventory for replay to reuse
/// the retained units without fetching the source again. Navigation blocks
/// are rebuilt by the destination. No other JSON sidecar crosses this path.
fn portableExtractionState(alloc: Allocator, key: []const u8, pos: usize, value: []const u8) !bool {
    if (key.len <= pos + 3 or key[pos + 1] == 0 or !internal_keys.isRestoreArtifactKey(key)) return false;
    if (value.len == 0 or value[0] != '{') return false;
    var fields: [6]?[]const u8 = undefined;
    @import("antfly-json").objectFields(alloc, value, &.{ "kind", "unit_keys", "unit_descriptors", "chunk_keys", "navigation_block_count", "publishing_chunks" }, &fields) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return false,
    };
    if (!std.mem.eql(u8, fields[0] orelse return false, "\"document_extraction_state_v1\"")) return false;
    const name = key[pos + 1 .. key.len - 2];
    const privacy = @import("../privacy/document.zig");
    if (privacy.isManagedArtifactName(name) or privacy.consumerPolicyVersion(name) != null) return false;
    if (fields[5]) |publishing| if (!std.mem.eql(u8, publishing, "false")) return false;
    validateExtractionInventory(alloc, key[0..pos], name, &fields) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return error.InvalidBackupRequest,
    };
    return true;
}

/// Validate descriptors in lockstep with their keys. Keep just one decoded
/// unit or chunk live even when a large inventory uses JSON byte arrays.
fn validateExtractionInventory(alloc: Allocator, prefix: []const u8, name: []const u8, fields: *const [6]?[]const u8) !void {
    const resources = @import("db/execution_resources.zig");
    const State = resources.DocumentExtractionPreviousState;
    const units = fields[1] orelse return error.InvalidBackupRequest;
    const descriptors = if (fields[2]) |raw| if (std.mem.eql(u8, raw, "null")) null else raw else null;
    const unit_prefix = try std.mem.concat(alloc, u8, &.{ prefix, &.{internal_keys.artifact_kind}, "asset\x00\x00", name, "\x00\x00" });
    defer alloc.free(unit_prefix);
    const chunk_prefix = try std.mem.concat(alloc, u8, &.{ prefix, &.{internal_keys.artifact_kind}, "chunk\x00\x00" });
    defer alloc.free(chunk_prefix);
    var keys = std.json.Scanner.initCompleteInput(alloc, units);
    defer keys.deinit();
    var details = std.json.Scanner.initCompleteInput(alloc, descriptors orelse "[]");
    defer details.deinit();
    if (try keys.next() != .array_begin or try details.next() != .array_begin) return error.InvalidBackupRequest;
    var scratch = std.heap.ArenaAllocator.init(alloc);
    defer scratch.deinit();
    const opts = std.json.ParseOptions{ .ignore_unknown_fields = true, .allocate = .alloc_if_needed, .max_value_len = backup_codec.max_block_payload_bytes };
    var count: u32 = 0;
    while (try keys.peekNextTokenType() != .array_end) : (count += 1) {
        defer _ = scratch.reset(.{ .retain_with_limit = 64 * 1024 });
        const key = try std.json.innerParse([]const u8, scratch.allocator(), &keys, opts);
        const expected = if (descriptors != null)
            (try record_reader.innerParse(resources.DocumentExtractionUnitDescriptor, scratch.allocator(), &details, opts)).key
        else
            key;
        try State.checkUnitKey(unit_prefix, key, expected);
    }
    if (try details.next() != .array_end) return error.InvalidBackupRequest;
    const blocks = try std.fmt.parseInt(u32, fields[4] orelse "0", 10);
    if (blocks != 0 and blocks != @import("hierarchy_navigation.zig").blockCount(count)) return error.InvalidBackupRequest;
    var chunks = std.json.Scanner.initCompleteInput(alloc, fields[3] orelse "[]");
    defer chunks.deinit();
    if (try chunks.next() != .array_begin) return error.InvalidBackupRequest;
    while (try chunks.peekNextTokenType() != .array_end) {
        defer _ = scratch.reset(.{ .retain_with_limit = 64 * 1024 });
        const key = try std.json.innerParse([]const u8, scratch.allocator(), &chunks, opts);
        _ = try State.ownedChunkName(chunk_prefix, key);
    }
}

/// A strict subset of logical restore keys. Document, graph, job, index and
/// publication state must never be writable through this block.
fn portableProducerState(alloc: Allocator, key: []const u8, value: []const u8) !bool {
    if (!internal_keys.isInternalUserKey(key)) return false;
    const pos = (internal_keys.findComponentTerminator(key, 1) orelse return false) + 2;
    if (pos >= key.len) return false;
    switch (key[pos]) {
        internal_keys.asset_state_kind => {
            if (seed_records.assetMarkerName(key)) |name| {
                const privacy = @import("../privacy/document.zig");
                if (name[0] == 0 or privacy.isManagedArtifactName(name) or privacy.consumerPolicyVersion(name) != null) return false;
                return value.len == 32 or value.len == 64;
            }
            if (seed_records.isProducerInputKey(key)) {
                try seed_records.validateProducerInput(alloc, key, value);
            } else {
                return portableExtractionState(alloc, key, pos, value);
            }
        },
        internal_keys.embedding_reprocess_intent_kind => {
            // Embedding source hashes include the configuration-independent
            // reprocess generation. No local job or publication receipt travels.
            if (!internal_keys.isRestoreArtifactKey(key) or key.len <= pos + 3) return false;
            _ = reprocess_intent.generation(value) catch return error.InvalidBackupRequest;
        },
        else => return false,
    }
    return true;
}

/// Caller has established that this is a derived embedding, never a direct
/// vector, asset or graph key. Validate the full parent grammar on admission.
fn portableBoundVector(key: []const u8, value: []const u8) !bool {
    const header = enrichment_artifact_codec.decodeHeader(value) catch return false;
    if (!header.flags.seeded and !(header.kind == .sparse_embedding and header.flags.has_source_hash)) return false;
    if (!internal_keys.isRestoreArtifactKey(key)) return false;
    @import("db/online_vector_artifacts.zig").validatePayload(value) catch return error.InvalidBackupRequest;
    return true;
}

fn requireProducerInputFormat(archive: *const PortableArchiveValidation) !void {
    if (archive.source_copy != null) return error.SourceCopyRestoreUnsupported;
    if (archive.format_version != backup_codec.format_version or archive.min_afb_reader < backup_bundle.producer_input_reader_version)
        return error.InvalidBackupManifest;
}

fn producerInputReader(alloc: Allocator, payload: []const u8) !backup_codec.KeyValueBatchReader {
    const reader = try backup_codec.KeyValueBatchReader.init(payload);
    if (reader.remaining == 0 or reader.remaining > producer_batch_max_entries) return error.InvalidBackupRequest;
    var validation = reader;
    while (try validation.next()) |entry| {
        if (internal_keys.isDerivedEmbeddingArtifactKey(entry.key)) {
            if (!try portableBoundVector(entry.key, entry.value)) return error.InvalidBackupRequest;
            continue;
        }
        if (!try portableProducerState(alloc, entry.key, entry.value)) return error.InvalidBackupRequest;
        if (seed_records.assetMarkerName(entry.key)) |name| {
            const state = (try validation.next()) orelse return error.InvalidBackupRequest;
            const expected = try assetInputStateKey(alloc, entry.key, name);
            defer alloc.free(expected);
            if (!std.mem.eql(u8, expected, state.key) or state.value.len != 32 or
                !seed_records.matchesAssetState(entry.value, state.value)) return error.InvalidBackupRequest;
        }
    }
    return reader;
}

fn importProducerInputs(alloc: Allocator, store: ?*DocStore, payload: []const u8) !void {
    var reader = try producerInputReader(alloc, payload);
    const target = store orelse return;
    const writes = try alloc.alloc(KVPair, reader.remaining);
    defer alloc.free(writes);
    for (writes) |*write| {
        const entry = (try reader.next()).?;
        write.* = .{ .key = entry.key, .value = entry.value };
    }
    try target.putBatch(writes, &.{});
}

fn validatePortableArtifactEntry(alloc: Allocator, ref: db_types.ArtifactRef, value: []const u8, allowed_kind: db_types.ArtifactKind) !void {
    if (ref.kind == allowed_kind) return;
    if (allowed_kind != .asset or ref.kind != .embedding or ref.source != null or ref.chunk_id != null or ref.unit_id != null) return error.InvalidBackupRequest;
    const key = try artifact_ids.internalKeyForArtifactRefAlloc(alloc, ref);
    defer alloc.free(key);
    @import("db/online_vector_artifacts.zig").validate(key, value) catch return error.InvalidBackupRequest;
}

fn validatePublicArtifactBatchPayload(alloc: Allocator, payload: []const u8, allowed_kind: db_types.ArtifactKind) !void {
    var reader = try backup_codec.KeyValueBatchReader.init(payload);
    while (try reader.next()) |entry| {
        var artifact_ref = (try artifact_ids.decodeArtifactPublicIdAlloc(alloc, entry.key)) orelse return error.InvalidBackupRequest;
        defer artifact_ref.deinit(alloc);
        try validatePortableArtifactEntry(alloc, artifact_ref, entry.value, allowed_kind);
    }
}

fn validateResolutionArtifactBatchPayload(alloc: Allocator, payload: []const u8) !void {
    var reader = try backup_codec.KeyValueBatchReader.init(payload);
    while (try reader.next()) |entry| {
        var artifact_ref = (try decodeResolutionPublicIdAlloc(alloc, entry.key)) orelse return error.InvalidBackupRequest;
        defer artifact_ref.deinit(alloc);
    }
}

fn validateImportedIdentityNamespace(store: *DocStore, opts: ImportOptions) !void {
    const expected = opts.identity_namespace orelse return;
    if (opts.prefer_existing_identity_namespace) return;
    const stored = (try doc_identity.loadNamespaceFromStore(store)) orelse return error.IdentityNamespaceMismatch;
    if (!stored.eql(expected)) return error.IdentityNamespaceMismatch;
}

fn importDocumentBatch(alloc: Allocator, store: *DocStore, payload: []const u8) !u64 {
    const reader = try backup_codec.DocumentBatchReader.init(payload);
    try importDocumentRows(alloc, store, reader, reader.remaining, null, &.{});
    return reader.remaining;
}

fn importDocumentRows(alloc: Allocator, store: *DocStore, start: backup_codec.DocumentBatchReader, count: usize, index_effects: ?relational_index_records.Staged.Effects, extra: []const KVPair) !void {
    var reader = start;
    // Build KV pairs with internal keys. Decoded entry values already remain
    // alive through putBatch, so only decompressed values need another buffer.
    var writes = std.ArrayListUnmanaged(KVPair).empty;
    defer writes.deinit(alloc);
    var owned_keys = std.ArrayListUnmanaged([]u8).empty;
    defer {
        for (owned_keys.items) |k| alloc.free(k);
        owned_keys.deinit(alloc);
    }

    try writes.ensureTotalCapacity(alloc, count);
    try owned_keys.ensureTotalCapacity(alloc, count);
    for (0..count) |_| {
        const e = (try reader.next()).?;
        try owned_keys.ensureUnusedCapacity(alloc, 1);
        try validatePortableDocumentEntry(e);
        const relational_row = e.value_flags & backup_codec.doc_value_flag_relational_row != 0;
        const store_key = if (relational_row)
            try internal_keys.relationalRowKeyAlloc(alloc, e.key)
        else
            try internal_keys.documentKeyAlloc(alloc, e.key);
        owned_keys.appendAssumeCapacity(store_key);
        const value = if (!relational_row and e.value_flags & backup_codec.doc_value_flag_compressed != 0) blk: {
            try owned_keys.ensureUnusedCapacity(alloc, 1);
            const decompressed = try backup_codec.decompressZstd(alloc, e.value);
            owned_keys.appendAssumeCapacity(decompressed);
            break :blk decompressed;
        } else e.value;
        try writes.append(alloc, .{ .key = store_key, .value = value });
        if (e.timestamp_ns != 0 or e.ttl_source_ns != null) {
            try owned_keys.ensureUnusedCapacity(alloc, 2);
            const timestamp_key = try internal_keys.ttlKeyAlloc(alloc, e.key);
            owned_keys.appendAssumeCapacity(timestamp_key);
            const timestamp_value = try @import("ttl.zig").encodeTimestampAlloc(alloc, e.timestamp_ns, e.ttl_source_ns orelse @as(i128, e.timestamp_ns));
            owned_keys.appendAssumeCapacity(timestamp_value);
            try writes.append(alloc, .{ .key = timestamp_key, .value = timestamp_value });
        }
    }

    if (index_effects) |effects| try writes.appendSlice(alloc, effects.writes);
    try writes.appendSlice(alloc, extra);
    if (writes.items.len > 0)
        try store.putBatch(writes.items, if (index_effects) |effects| effects.deletes else &.{});
}

fn importRawPortableBatch(alloc: Allocator, store: *DocStore, payload: []const u8, comptime kind: backup_codec.BlockType) !void {
    var reader = try backup_codec.KeyValueBatchReader.init(payload);
    const writes = try alloc.alloc(KVPair, reader.remaining);
    defer alloc.free(writes);

    for (writes) |*write| {
        const entry = (try reader.next()).?;
        switch (kind) {
            .doc_identity_batch => try validateIdentityKey(entry.key),
            .metadata_batch => if (!isPortableMetadataKey(entry.key)) return error.InvalidMetadataBatch,
            else => @compileError("expected identity or metadata block"),
        }
        write.* = .{ .key = entry.key, .value = entry.value };
    }

    if (writes.len != 0) try store.putBatch(writes, &.{});
}

fn importMappedArtifactBatch(alloc: Allocator, store: *DocStore, payload: []const u8, comptime kind: backup_codec.BlockType) !void {
    var reader = try backup_codec.KeyValueBatchReader.init(payload);
    const writes = try alloc.alloc(KVPair, reader.remaining);
    defer alloc.free(writes);

    var keys = std.heap.ArenaAllocator.init(alloc);
    defer keys.deinit();
    for (writes) |*write| {
        const entry = (try reader.next()).?;
        const key = switch (kind) {
            .chunk_batch, .artifact_batch => key: {
                var ref = (try artifact_ids.decodeArtifactPublicIdAlloc(alloc, entry.key)) orelse return error.InvalidBackupRequest;
                defer ref.deinit(alloc);
                try validatePortableArtifactEntry(alloc, ref, entry.value, if (kind == .chunk_batch) .chunk else .asset);
                break :key try artifact_ids.internalKeyForArtifactRefAlloc(keys.allocator(), ref);
            },
            .resolution_batch => key: {
                var ref = (try decodeResolutionPublicIdAlloc(alloc, entry.key)) orelse return error.InvalidBackupRequest;
                defer ref.deinit(alloc);
                break :key try internal_keys.resolutionArtifactKeyAlloc(keys.allocator(), ref.doc_key, ref.artifact_name);
            },
            else => @compileError("expected portable artifact block"),
        };
        // The authenticated block owns the value until this synchronous
        // batch finishes. Only the translated storage key needs allocation.
        write.* = .{ .key = key, .value = entry.value };
    }

    if (writes.len != 0) try store.putBatch(writes, &.{});
}

fn freeKeyValueEntries(alloc: Allocator, entries: []backup_codec.KeyValueEntry) void {
    for (entries) |entry| {
        alloc.free(entry.key);
        alloc.free(entry.value);
    }
    alloc.free(entries);
}

fn importVectorBatch(
    alloc: Allocator,
    kind: backup_codec.BlockType,
    store: *DocStore,
    payload: []const u8,
    source_fields: []const ImportOptions.EmbeddingSourceField,
) !void {
    var reader = try backup_codec.VectorBatchReader.init(kind, payload);
    const writes = try alloc.alloc(KVPair, reader.remaining);
    defer alloc.free(writes);
    var used: usize = 0;
    defer for (writes[0..used]) |write| {
        alloc.free(write.key);
        alloc.free(write.value);
    };
    const field_name = for (source_fields) |field| {
        if (std.mem.eql(u8, field.index_name, reader.index_name)) break field.field_name;
    } else null;
    while (try reader.next()) |row| {
        const key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, row.doc_key, reader.index_name);
        errdefer alloc.free(key);
        const hash = if (field_name) |field|
            try embeddingSourceHashForDocument(alloc, store, row.doc_key, field)
        else
            null;
        const value = try enrichment_artifact_codec.encodeImportedVectorAlloc(alloc, hash, row.indices, row.values);
        writes[used] = .{ .key = key, .value = value };
        used += 1;
    }
    if (used != 0) try store.putBatch(writes, &.{});
}

fn embeddingSourceHashForDocument(
    alloc: Allocator,
    store: *DocStore,
    doc_key: []const u8,
    field: []const u8,
) !?u64 {
    const store_key = try internal_keys.documentKeyAlloc(alloc, doc_key);
    defer alloc.free(store_key);
    const raw_doc = store.get(alloc, store_key) catch |err| switch (err) {
        error.KeyNotFound => return null,
        error.NotFound => return null,
        else => return err,
    };
    defer alloc.free(raw_doc);

    // The archive can contain arbitrary document bytes. Validate the
    // skipped fields too, without materializing a DOM for the entire row.
    var values: [1]?[]const u8 = undefined;
    @import("antfly-json").objectFields(alloc, raw_doc, &.{field}, &values) catch |err| switch (err) {
        error.OutOfMemory => return err,
        else => return null,
    };
    const source = values[0] orelse return null;
    if (source.len < 2 or source[0] != '"') return null;
    if (std.mem.indexOfScalar(u8, source, '\\') == null)
        return enrichment_artifact_codec.hashSource(source[1 .. source.len - 1]);
    var text = try std.json.parseFromSlice([]const u8, alloc, source, .{});
    defer text.deinit();
    return enrichment_artifact_codec.hashSource(text.value);
}

fn validateRelationshipBatchPayload(alloc: Allocator, payload: []const u8, include_relationships: bool) !void {
    var reader = try backup_codec.KeyValueBatchReader.init(payload);
    while (try reader.next()) |entry| {
        if (internal_keys.isGraphRetirementKey(entry.key)) {
            _ = @import("graph_cleanup_contract.zig").retirementGeneration(entry.value) catch return error.InvalidBackupRequest;
            continue;
        }
        if (!include_relationships) continue;
        const parsed = (try internal_keys.parseGraphEdgeArtifactKeyAlloc(alloc, entry.key)) orelse return error.InvalidBackupRequest;
        defer {
            alloc.free(parsed.doc_key);
            alloc.free(parsed.index_name);
            alloc.free(parsed.edge_type);
            alloc.free(parsed.target_doc_key);
            alloc.free(parsed.edge_id);
            alloc.free(parsed.logical_source);
        }
        if (parsed.edge_id.len == 0 or !enrichment_artifact_codec.isPortableUnboundGraphEdge(entry.value)) return error.InvalidBackupRequest;
        var decoded = try enrichment_artifact_codec.decodeGraphEdgeAlloc(alloc, entry.value);
        defer decoded.deinit(alloc);
    }
}

fn importRelationshipBatch(alloc: Allocator, store: *DocStore, payload: []const u8, include_relationships: bool) !void {
    // Staging imports also validate records before publishing any identity.
    try validateRelationshipBatchPayload(alloc, payload, include_relationships);
    var reader = try backup_codec.KeyValueBatchReader.init(payload);
    const writes = try alloc.alloc(KVPair, reader.remaining);
    defer alloc.free(writes);
    var count: usize = 0;
    while (try reader.next()) |entry| {
        if (!include_relationships and !internal_keys.isGraphRetirementKey(entry.key)) continue;
        writes[count] = .{ .key = entry.key, .value = entry.value };
        count += 1;
    }
    if (count > 0) try store.putBatch(writes[0..count], &.{});
}

fn importEdgeBatch(alloc: Allocator, store: *DocStore, payload: []const u8) !void {
    var reader = try backup_codec.EdgeBatchReader.init(payload);
    const writes = try alloc.alloc(KVPair, reader.remaining);
    defer alloc.free(writes);
    var used: usize = 0;
    defer for (writes[0..used]) |write| {
        alloc.free(write.key);
        alloc.free(write.value);
    };
    while (try reader.next()) |row| {
        const key = try internal_keys.graphEdgeArtifactKeyAlloc(alloc, row.source_key, reader.index_name, row.edge_type, row.target_key);
        errdefer alloc.free(key);
        const value = try graphArtifactValueFromPortableEdgeValueAlloc(alloc, row.value);
        writes[used] = .{ .key = key, .value = value };
        used += 1;
    }
    if (used != 0) try store.putBatch(writes, &.{});
}

fn graphArtifactValueFromPortableEdgeValueAlloc(alloc: Allocator, value: []const u8) ![]u8 {
    if (enrichment_artifact_codec.decodeHeader(value)) |header| {
        if (header.kind == .graph_edge) {
            var decoded = try enrichment_artifact_codec.decodeGraphEdgeAlloc(alloc, value);
            defer decoded.deinit(alloc);
            return try enrichment_artifact_codec.encodePortableUnboundGraphEdgeWithTtlAlloc(
                alloc,
                decoded.weight,
                decoded.created_at,
                decoded.updated_at,
                decoded.ttl_created_ns,
                decoded.metadata_json,
            );
        }
    } else |_| {}

    if (value.len >= 24) {
        const weight = @as(f64, @bitCast(std.mem.readInt(u64, value[0..][0..8], .little)));
        const created_at = std.mem.readInt(u64, value[8..][0..8], .little);
        const updated_at = std.mem.readInt(u64, value[16..][0..8], .little);
        return try enrichment_artifact_codec.encodePortableUnboundGraphEdgeAlloc(alloc, weight, created_at, updated_at, value[24..]);
    }

    return try enrichment_artifact_codec.encodePortableUnboundGraphEdgeAlloc(alloc, 1.0, 0, 0, value);
}

test "portable graph conversion accepts generation-less v1 edge artifacts" {
    const alloc = std.testing.allocator;
    const legacy =
        "AFENRCH\x00" ++
        "\x01\x00\x05\x00" ++
        "\x00\x00\x00\x00\x00\x00\x00\x00" ++
        "\x23\x00\x00\x00" ++
        "\x00\x00\x00\x00\x00\x00\xf8\x3f" ++
        "\x0a\x00\x00\x00\x00\x00\x00\x00" ++
        "\x14\x00\x00\x00\x00\x00\x00\x00" ++
        "\x07\x00\x00\x00{\"k\":1}";

    const portable = try graphArtifactValueFromPortableEdgeValueAlloc(alloc, legacy);
    defer alloc.free(portable);
    try std.testing.expect(enrichment_artifact_codec.isPortableUnboundGraphEdge(portable));
    var decoded = try enrichment_artifact_codec.decodeGraphEdgeAlloc(alloc, portable);
    defer decoded.deinit(alloc);
    try std.testing.expectEqual(@as(u64, 0), decoded.generation);
    try std.testing.expectEqual(@as(f64, 1.5), decoded.weight);
    try std.testing.expectEqualStrings("{\"k\":1}", decoded.metadata_json);
}

/// Decode an edge batch payload (mirrors backup_codec.encodeEdgeBatch).
// ============================================================================
// Tests
// ============================================================================

fn openTestStore(alloc: Allocator, tmp: *std.testing.TmpDir) !DocStore {
    var path_buf: [std.fs.max_path_bytes]u8 = undefined;
    const path_len = try tmp.dir.realPath(std.testing.io, &path_buf);
    const path = path_buf[0..path_len];
    const path_z = try alloc.dupeSentinel(u8, path, 0);
    defer alloc.free(path_z);
    return DocStore.open(alloc, path_z, .{});
}

fn freeAllocatedKVPairs(alloc: Allocator, pairs: *std.ArrayListUnmanaged(KVPair)) void {
    for (pairs.items) |pair| {
        alloc.free(pair.key);
        alloc.free(pair.value);
    }
    pairs.deinit(alloc);
}

test "portable export inventory seals physical blocks and bounds tag overhead" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const path = try std.fmt.allocPrint(a, ".zig-cache/tmp/{s}", .{tmp.sub_path});
    defer a.free(path);
    var spool = try ExportScratch.create(a, io, path);
    defer spool.deinit();
    var objects: std.ArrayList(PortableObject) = .empty;
    defer objects.deinit(a);
    var output: PortableOutput = .{ .alloc = a, .mode = .{ .inventory = &objects }, .scratch = &spool };
    const payload = try a.alloc(u8, 2 * 64 * 1024);
    defer a.free(payload);
    @memset(payload, 's');
    const wire_size = ExportScratch.diskLength(payload.len);
    output.max_bytes = wire_size - 1;
    try std.testing.expectError(error.BackupExpansionLimitExceeded, output.writeBlock(.metadata_batch, payload));
    try std.testing.expectEqual(0, spool.length);
    try std.testing.expectEqual(0, objects.items.len);
    output.max_bytes = wire_size;
    output.bytes_written = 0;
    try output.writeBlock(.metadata_batch, payload);
    const file = spool.fileForTest();
    try std.testing.expectEqual(wire_size, (try file.stat(io)).size);
    const bytes = try a.alloc(u8, wire_size);
    defer a.free(bytes);
    try std.testing.expectEqual(wire_size, try file.readPositionalAll(io, bytes, 0));
    try std.testing.expect(std.mem.indexOf(u8, bytes, payload[0..64]) == null);
    bytes[0] ^= 1;
    try file.writePositionalAll(io, bytes[0..1], 0);
    try std.testing.expectError(error.AuthenticationFailed, spool.read(0, bytes[0..payload.len]));
}

test "portable backup round trips relational rows and schema metadata" {
    const alloc = std.testing.allocator;

    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();

    const row_key = try internal_keys.relationalRowKeyAlloc(alloc, "row:a");
    defer alloc.free(row_key);
    const schema_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"},"count":{"type":"integer"}},"required":["id","count"],"additionalProperties":false}}}}
    ;
    var parsed_schema = try public_table_schema.parseValidatedTableSchema(alloc, schema_json);
    defer parsed_schema.deinit(alloc);
    const derived_schema = try public_table_schema.deriveRuntimeTableSchema(alloc, parsed_schema);
    defer storage_schema.freeSchema(alloc, derived_schema);
    const packed_row = try relational_store.encodeValueForSchemaAlloc(alloc, "{\"id\":\"a\",\"count\":9007199254740993}", derived_schema);
    defer alloc.free(packed_row);
    const encoded_schema = try storage_schema.serializeSchema(alloc, derived_schema);
    defer alloc.free(encoded_schema);
    const timestamp_key = try internal_keys.ttlKeyAlloc(alloc, "row:a");
    defer alloc.free(timestamp_key);
    var timestamp_value: [8]u8 = undefined;
    std.mem.writeInt(u64, &timestamp_value, 1234, .little);
    try src.putBatch(&.{
        .{ .key = row_key, .value = packed_row },
        .{ .key = timestamp_key, .value = &timestamp_value },
        .{ .key = "\x00\x00__metadata__:schema", .value = encoded_schema },
        .{ .key = "\x00\x00__metadata__:schema_v1", .value = encoded_schema },
        .{ .key = "\x00\x00__metadata__:schema_json", .value = schema_json },
    }, &.{});

    var portable: ArrayList(u8) = .empty;
    defer portable.deinit(alloc);
    try exportPortable(alloc, &src, &portable);
    try validatePortable(alloc, portable.items);

    // Materialized columns and replay are not portable data. Export work must
    // remain independent of their record count and output must not change.
    const excluded = try alloc.alloc(u8, 128 * 1024);
    defer alloc.free(excluded);
    @memset(excluded, 0x9a);
    for (0..64) |i| {
        const cache_key = try std.fmt.allocPrint(alloc, "{s}blocks:{d:0>4}", .{ internal_keys.relational_columnar_prefix, i });
        defer alloc.free(cache_key);
        const replay_key = try std.fmt.allocPrint(alloc, "{c}{d:0>4}", .{ internal_keys.replay_namespace, i });
        defer alloc.free(replay_key);
        try src.putBatch(&.{ .{ .key = cache_key, .value = excluded }, .{ .key = replay_key, .value = "ignored" } }, &.{});
    }
    var measured_writer = std.Io.Writer.Allocating.init(alloc);
    defer measured_writer.deinit();
    var measured_stats: ExportStats = .{};
    try exportPortableToWriterWithOptions(alloc, &src, &measured_writer.writer, .{ .stats = &measured_stats });
    try std.testing.expectEqualSlices(u8, portable.items, measured_writer.written());
    try std.testing.expectEqual(@as(u64, 2), measured_stats.snapshot_passes);
    try std.testing.expectEqual(@as(u64, 10), measured_stats.excluded_namespace_seeks);
    try std.testing.expect(measured_stats.data_cursor_entries <= 14);

    // The production file path stages encoded logical blocks on bounded disk,
    // avoiding a second store scan while preserving byte-for-byte output.
    const spool_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{tmp_src.sub_path});
    defer alloc.free(spool_path);
    var spool_io_impl = std.Io.Threaded.init(alloc, .{});
    defer spool_io_impl.deinit();
    const spool_io = spool_io_impl.io();
    var spooled: ArrayList(u8) = .empty;
    defer spooled.deinit(alloc);
    var spooled_writer = std.Io.Writer.Allocating.fromArrayList(alloc, &spooled);
    defer spooled = spooled_writer.toArrayList();
    var spooled_stats: ExportStats = .{};
    try exportPortableToWriterWithOptions(alloc, &src, &spooled_writer.writer, .{
        .spool = .{ .io = spool_io, .directory = spool_path },
        .stats = &spooled_stats,
    });
    try std.testing.expectEqualSlices(u8, portable.items, spooled_writer.written());
    try std.testing.expectEqual(@as(u64, 1), spooled_stats.snapshot_passes);
    try std.testing.expectEqual(@as(u64, 5), spooled_stats.excluded_namespace_seeks);
    try std.testing.expect(spooled_stats.data_cursor_entries <= 7);

    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(alloc, &tmp_dst);
    defer dst.close();
    const Progress = struct {
        last: ?ImportProgress = null,

        fn update(ctx: ?*anyopaque, progress: ImportProgress) void {
            const self: *@This() = @ptrCast(@alignCast(ctx.?));
            self.last = progress;
        }
    };
    var progress = Progress{};
    try importPortableWithOptions(alloc, &dst, portable.items, .{
        .unpublished_staging = true,
        .schema_cache_bytes = 1,
        .progress_context = &progress,
        .progress_fn = Progress.update,
    });
    try std.testing.expect(progress.last != null);
    try std.testing.expect(progress.last.?.blocks_processed > 0);
    try std.testing.expectEqual(@as(u64, 1), progress.last.?.rows_validated);
    try std.testing.expect(progress.last.?.payload_bytes_processed > 0);

    const restored_row = try dst.get(alloc, row_key);
    defer alloc.free(restored_row);
    try std.testing.expectEqualSlices(u8, packed_row, restored_row);
    try relational_store.validateValueForSchema(restored_row, derived_schema);
    const restored_json = try relational_store.decodeValueForSchemaAlloc(alloc, restored_row, derived_schema);
    defer alloc.free(restored_json);
    try std.testing.expectEqualStrings("{\"id\":\"a\",\"count\":9007199254740993}", restored_json);
    const legacy_key = try internal_keys.documentKeyAlloc(alloc, "row:a");
    defer alloc.free(legacy_key);
    try std.testing.expectError(error.NotFound, dst.get(alloc, legacy_key));

    var tmp_cancelled = std.testing.tmpDir(.{});
    defer tmp_cancelled.cleanup();
    var cancelled_dst = try openTestStore(alloc, &tmp_cancelled);
    defer cancelled_dst.close();
    var cancellation = std.atomic.Value(bool).init(true);
    try std.testing.expectError(error.Canceled, importPortableWithOptions(alloc, &cancelled_dst, portable.items, .{
        .unpublished_staging = true,
        .cancellation = .fromAtomic(&cancellation),
    }));
    try std.testing.expectError(error.NotFound, cancelled_dst.get(alloc, row_key));

    const restored_schema = try dst.get(alloc, "\x00\x00__metadata__:schema_json");
    defer alloc.free(restored_schema);
    try std.testing.expectEqualStrings(schema_json, restored_schema);
    const restored_timestamp = try dst.get(alloc, timestamp_key);
    defer alloc.free(restored_timestamp);
    try std.testing.expectEqual(@as(u64, 1234), std.mem.readInt(u64, restored_timestamp[0..8], .little));
}

test "portable relational index metadata validates ordered ownership checksums and schema binding" {
    const alloc = std.testing.allocator;
    const native = @import("relational_index.zig");
    const schema = storage_schema.TableSchema{
        .version = 1,
        .storage_mode = .relational,
        .relational_columns = &.{.{ .name = "id", .path = "id", .column_type = .integer }},
    };
    var registry = try @import("db/schema_registry.zig").Registry.initCloned(alloc, std.testing.io, schema);
    defer registry.deinit();
    var view = registry.acquire().?;
    defer view.release();
    var prepared = try relational_index_catalog.Prepared.init(alloc, view, null, &.{.{
        .name = "by_id",
        .owner_kind = .table,
        .owner_name = native.relational_table_index_owner_name,
        .access_method = .ordered_tuple,
        .keys = &.{.{ .column = "id" }},
    }});
    defer prepared.deinit();
    const encoded_schema = try storage_schema.serializeSchema(alloc, schema);
    defer alloc.free(encoded_schema);
    const head = prepared.head.encode();
    const blob_key = relational_index_catalog.blobKey(prepared.head.blob_digest);
    const entries = [_]backup_codec.KeyValueEntry{
        .{ .key = relational_index_catalog.head_key, .value = &head },
        .{ .key = &blob_key, .value = prepared.blob },
        .{ .key = storage_schema.schema_key, .value = encoded_schema },
    };
    {
        var archive = PortableArchiveValidation{ .format_version = backup_codec.format_version };
        defer archive.deinit(alloc);
        try validateMetadataEntries(alloc, &entries, &archive);
        try archive.finish(alloc);
        try std.testing.expectError(error.InvalidMetadataBatch, validateMetadataEntries(alloc, entries[0..1], &archive));
        try std.testing.expectError(error.InvalidMetadataBatch, validateMetadataEntries(alloc, entries[1..2], &archive));
    }
    {
        var archive = PortableArchiveValidation{ .format_version = backup_codec.format_version };
        defer archive.deinit(alloc);
        try std.testing.expectError(error.InvalidMetadataBatch, validateMetadataEntries(alloc, entries[1..2], &archive));
        try validateMetadataEntries(alloc, &.{ entries[0], entries[2] }, &archive);
        try std.testing.expectError(error.InvalidMetadataBatch, archive.finish(alloc));
        prepared.blob[prepared.blob.len - 1] ^= 1;
        try std.testing.expectError(error.InvalidMetadataBatch, validateMetadataEntries(alloc, entries[1..2], &archive));
        prepared.blob[prepared.blob.len - 1] ^= 1;
    }
    {
        var archive = PortableArchiveValidation{ .format_version = backup_codec.format_version };
        defer archive.deinit(alloc);
        try validateMetadataEntries(alloc, entries[0..2], &archive);
        try std.testing.expectError(error.InvalidMetadataBatch, archive.finish(alloc));
        var different = schema;
        different.version = 2;
        const encoded = try storage_schema.serializeSchema(alloc, different);
        defer alloc.free(encoded);
        try validateMetadataEntries(alloc, &.{.{ .key = storage_schema.schema_key, .value = encoded }}, &archive);
        try std.testing.expectError(error.InvalidMetadataBatch, archive.finish(alloc));
    }
    {
        // v0.3.9 wrote ASCH 25. The index definitions are unchanged, but
        // the digest in their AIDF header covers the original schema bytes.
        const released = try storage_schema.test_support.serializeSchemaAtVersion(alloc, schema, 25);
        defer alloc.free(released);
        const blob = try alloc.dupe(u8, prepared.blob);
        defer alloc.free(blob);
        std.crypto.hash.Blake3.hash(released, blob[12..44], .{});
        var old_head = prepared.head;
        std.crypto.hash.Blake3.hash(blob, &old_head.blob_digest, .{});
        const old_encoded = old_head.encode();
        const old_key = relational_index_catalog.blobKey(old_head.blob_digest);
        const old_entries = [_]backup_codec.KeyValueEntry{
            .{ .key = relational_index_catalog.head_key, .value = &old_encoded },
            .{ .key = &old_key, .value = blob },
            .{ .key = storage_schema.schema_key, .value = released },
        };
        for ([_]bool{ false, true }) |schema_first| {
            var archive = PortableArchiveValidation{ .format_version = backup_codec.format_version };
            defer archive.deinit(alloc);
            if (schema_first) try validateMetadataEntries(alloc, old_entries[2..], &archive);
            try validateMetadataEntries(alloc, old_entries[0..2], &archive);
            if (!schema_first) try validateMetadataEntries(alloc, old_entries[2..], &archive);
            try archive.finish(alloc);
        }
        // An equivalent schema re-encoded with today's writer still
        // cannot be substituted for the frame bound by the old catalog.
        var mismatched = PortableArchiveValidation{ .format_version = backup_codec.format_version };
        defer mismatched.deinit(alloc);
        try validateMetadataEntries(alloc, old_entries[0..2], &mismatched);
        try validateMetadataEntries(alloc, entries[2..], &mismatched);
        try std.testing.expectError(error.InvalidMetadataBatch, mismatched.finish(alloc));
    }
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var store = try openTestStore(alloc, &tmp);
    defer store.close();
    const prefix = try relational_index_records.forwardPrefix(.{ .generation = 1, .slot = 0 });
    try store.put(&prefix, "");
    var output = std.ArrayList(u8).empty;
    defer output.deinit(alloc);
    // Orphaned derived keys are not authoritative archive contents.
    try exportPortable(alloc, &store, &output);
}

test "portable restore validates historical rows with their public schema epoch" {
    const alloc = std.testing.allocator;
    const schema_v1_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"}},"required":["id"],"additionalProperties":false}}}}
    ;
    const schema_v2_json =
        \\{"version":2,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"},"note":{"type":"keyword"}},"required":["id","note"],"additionalProperties":false}}}}
    ;
    var parsed_v1 = try public_table_schema.parseValidatedTableSchema(alloc, schema_v1_json);
    defer parsed_v1.deinit(alloc);
    const runtime_v1 = try public_table_schema.deriveRuntimeTableSchema(alloc, parsed_v1);
    defer storage_schema.freeSchema(alloc, runtime_v1);
    var parsed_v2 = try public_table_schema.parseValidatedTableSchema(alloc, schema_v2_json);
    defer parsed_v2.deinit(alloc);
    const runtime_v2 = try public_table_schema.deriveRuntimeTableSchema(alloc, parsed_v2);
    var runtime_v2_owned = true;
    defer if (runtime_v2_owned) storage_schema.freeSchema(alloc, runtime_v2);

    const packed_v1 = try relational_store.encodeValueForSchemaAlloc(alloc, "{\"id\":\"old\"}", runtime_v1);
    defer alloc.free(packed_v1);
    var archive: PortableArchiveValidation = .{
        .format_version = 2,
        .runtime_schema = runtime_v2,
        .runtime_physical_layout = try relational_row_codec.PhysicalLayout.init(alloc, runtime_v2),
        .active_public_validator = try public_table_schema.CompiledTableValidator.init(alloc, schema_v2_json),
    };
    runtime_v2_owned = false;
    defer archive.deinit(alloc);
    const encoded_v1 = try storage_schema.serializeSchema(alloc, runtime_v1);
    defer alloc.free(encoded_v1);
    try archive.layouts.put(alloc, 1, try archive.retainSchema(alloc, encoded_v1));

    const entry = backup_codec.DocumentEntry{
        .key = "row:old",
        .value_flags = backup_codec.doc_value_flag_relational_row,
        .value = packed_v1,
        .timestamp_ns = 0,
    };
    try std.testing.expectError(error.InvalidBackupRequest, validatePortableDocumentEntryAgainstArchive(alloc, entry, &archive));
    try archive.public_validators.put(alloc, 1, try archive.retainSchema(alloc, schema_v1_json));
    try validatePortableDocumentEntryAgainstArchive(alloc, entry, &archive);
}

test "relational restore plans avoid scalar materialization and retain residual validation" {
    const alloc = std.testing.allocator;
    const schema_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","enforce_types":true,"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"},"count":{"type":"integer"},"active":{"type":"boolean"}},"required":["id"],"additionalProperties":false}}}}
    ;
    var validator = try public_table_schema.CompiledTableValidator.init(alloc, schema_json);
    defer validator.deinit(alloc);
    try std.testing.expect(!validator.restore.full_root);
    try std.testing.expectEqual(@as(usize, 0), validator.restore.properties.len);
    const runtime = try public_table_schema.deriveRuntimeTableSchema(alloc, validator.schema);
    defer storage_schema.freeSchema(alloc, runtime);
    var layout = try relational_row_codec.PhysicalLayout.init(alloc, runtime);
    defer layout.deinit();
    const bytes = try relational_store.encodeValueForSchemaAlloc(alloc, "{\"id\":\"large scalar strings need no owned copy\",\"count\":7,\"active\":true}", runtime);
    defer alloc.free(bytes);
    try relational_store.validateCanonicalValueForSchemaAndLayout(alloc, bytes, runtime, &layout);
    const row = try relational_row_codec.ordinalRowViewTrusted(bytes, runtime, &layout);
    var no_allocations = std.testing.FailingAllocator.init(alloc, .{ .fail_index = 0 });
    try validator.validateRelationalRestoreFields(no_allocations.allocator(), row);
    try std.testing.expectEqual(@as(usize, 0), no_allocations.alloc_index);

    const residual_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","enforce_types":true,"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"},"count":{"type":"integer","minimum":5},"active":{"type":"boolean"}},"required":["id"],"additionalProperties":false}}}}
    ;
    var residual = try public_table_schema.CompiledTableValidator.init(alloc, residual_json);
    defer residual.deinit(alloc);
    try std.testing.expect(!residual.restore.full_root);
    try std.testing.expectEqualSlices(usize, &.{1}, residual.restore.properties);
    try residual.validateRelationalRestoreFields(alloc, row);
    const invalid = try relational_store.encodeValueForSchemaAlloc(alloc, "{\"id\":\"a\",\"count\":4}", runtime);
    defer alloc.free(invalid);
    try relational_store.validateCanonicalValueForSchemaAndLayout(alloc, invalid, runtime, &layout);
    try std.testing.expectError(error.InvalidBatchRequest, residual.validateRelationalRestoreFields(alloc, try relational_row_codec.ordinalRowViewTrusted(invalid, runtime, &layout)));
}

test "relational restore plans retain root-sensitive validation" {
    const alloc = std.testing.allocator;
    const keywords = [_][]const u8{
        "\"minProperties\":1",
        "\"maxProperties\":1",
        "\"propertyNames\":{\"pattern\":\"^[ab]$\"}",
    };
    for (keywords) |keyword| {
        const json = try std.fmt.allocPrint(alloc,
            \\{{"version":1,"storage_mode":"relational","default_type":"row","enforce_types":true,"document_schemas":{{"row":{{"schema":{{"type":"object","properties":{{"a":{{"type":"string"}},"b":{{"type":"string"}}}},"additionalProperties":false,{s}}}}}}}}}
        , .{keyword});
        defer alloc.free(json);
        var validator = try public_table_schema.CompiledTableValidator.init(alloc, json);
        defer validator.deinit(alloc);
        try std.testing.expect(validator.restore.full_root);
    }
}

test "complete relational database image requires its public schema contract" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var store = try openTestStore(alloc, &tmp);
    defer store.close();

    const schema_json =
        \\{"version":1,"storage_mode":"relational","default_type":"row","document_schemas":{"row":{"schema":{"type":"object","properties":{"status":{"type":"keyword","enum":["active"]}},"required":["status"],"additionalProperties":false}}}}
    ;
    var parsed = try public_table_schema.parseValidatedTableSchema(alloc, schema_json);
    defer parsed.deinit(alloc);
    const runtime_schema = try public_table_schema.deriveRuntimeTableSchema(alloc, parsed);
    defer storage_schema.freeSchema(alloc, runtime_schema);
    const encoded = try storage_schema.serializeSchema(alloc, runtime_schema);
    defer alloc.free(encoded);
    try store.put("\x00\x00__metadata__:schema", encoded);

    try std.testing.expectError(error.InvalidBackupRequest, validateCompleteDatabaseImageAlloc(alloc, &store));
    try store.put("\x00\x00__metadata__:schema_json", schema_json);
    try validateCompleteDatabaseImageAlloc(alloc, &store);
}

test "portable complete image validation reports legacy canonical map gaps" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var store = try openTestStore(alloc, &tmp);
    defer store.close();

    const doc_id = "portable-document";
    const namespace: doc_identity.Namespace = .{ .table_id = 7, .shard_id = 9, .range_id = 11 };
    const key = try internal_keys.documentKeyAlloc(alloc, doc_id);
    defer alloc.free(key);
    try store.put(key, "{\"body\":\"portable\"}");
    var writes = std.ArrayListUnmanaged(KVPair).empty;
    defer freeAllocatedKVPairs(alloc, &writes);
    try doc_identity.appendBatchIdentityMetadataForNamespaceAlloc(alloc, &store, namespace, 1, &writes, &.{doc_id}, &.{}, null);
    try store.putBatch(writes.items, &.{});

    try std.testing.expect(try validateCompleteDatabaseImageCanonicalCoverage(alloc, &store, null));
    const canonical = internal_keys.identityCanonicalToOrdinalKey(doc_identity.canonicalDocIdForNamespace(namespace, doc_id));
    try store.delete(&canonical);
    try std.testing.expect(!try validateCompleteDatabaseImageCanonicalCoverage(alloc, &store, null));
    try store.delete(key);
    try std.testing.expectError(error.InvalidDocIdentity, validateCompleteDatabaseImageCanonicalCoverage(alloc, &store, null));
}

test "portable backup refuses retained retirement and topology authority without a catalog" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var store = try openTestStore(alloc, &tmp);
    defer store.close();
    var output: ArrayList(u8) = .empty;
    defer output.deinit(alloc);
    inline for (.{ @import("db/relational/integrity/retirement.zig").key, @import("db/relational/integrity/generation_retirement.zig").key, @import("db/relational/integrity/generation_retirement.zig").gc_progress_key, @import("db/relational/integrity/topology.zig").fence_key }) |key| {
        try store.put(key, "retained authority");
        try std.testing.expectError(error.CoordinatedConstraintPortableBackupUnsupported, exportPortable(alloc, &store, &output));
        try std.testing.expectEqual(@as(usize, 0), output.items.len);
        try store.delete(key);
    }
    const active_key = @import("db/relational/integrity/generation_retirement.zig").activeKey(@splat(7));
    try store.put(&active_key, "retained authority");
    try std.testing.expectError(error.CoordinatedConstraintPortableBackupUnsupported, exportPortable(alloc, &store, &output));
    try std.testing.expectEqual(@as(usize, 0), output.items.len);
    try store.delete(&active_key);
    const admission_key = try @import("db/relational/integrity/generation_admission.zig").scopeKey("children", "fk");
    try store.put(&admission_key, "retained authority");
    try std.testing.expectError(error.CoordinatedConstraintPortableBackupUnsupported, exportPortable(alloc, &store, &output));
    try std.testing.expectEqual(@as(usize, 0), output.items.len);
}

test "ordered artifact inventory pending DAG activation excludes every portable proof" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var store = try openTestStore(alloc, &tmp);
    defer store.close();
    const dag = @import("../graph/dag_authority.zig");
    const fence: dag.SourceFence = .{ .activation = @splat(1), .snapshot = @splat(2) };
    const job: dag.ActivationJobUpdate = .{ .next = .{ .fence = fence, .catalog_digest = @splat(3), .catalog_epoch = 1, .owner_epoch = 1 }, .plan_json = "{}" };
    {
        var write = try store.beginWriteTxn();
        errdefer write.abort();
        try job.stage(alloc, &write, fence);
        try write.commit();
    }
    var read = try store.beginReadTxn();
    defer read.abort();
    try std.testing.expect(try dag.SourceFence.read(&read) == null);
    try std.testing.expect(try dag.ActivationJobUpdate.hasPending(&read));
    var objects: std.ArrayListUnmanaged(PortableObject) = .empty;
    defer objects.deinit(alloc);
    var out: PortableOutput = .{ .alloc = alloc, .mode = .{ .inventory = &objects } };
    const ns: doc_identity.Namespace = .{ .table_id = 1, .shard_id = 2, .range_id = 2 };
    const cohort: CohortProof = .{ .namespace = ns, .seal = .{ .fence = .{ .role = .backup_snapshot, .transition_id = 1, .attempt = 1, .peer_group_id = 2, .owner_group_id = 2, .namespace = ns, .catalog_digest = @splat(7) }, .digest = @splat(4) } };
    const source: SourceCopyProof = .{ .scope = .{ .fence = .{ .role = .merge_source, .transition_id = 1, .attempt = 1, .peer_group_id = 4, .owner_group_id = 2, .namespace = ns, .catalog_digest = @splat(7) }, .receiver_namespace = .{ .table_id = 1, .shard_id = 4, .range_id = 5 }, .consumer_epoch = 1, .copy_attempt = .{ .donor_term = 1, .sequence = 1 } }, .applied_index = 1, .retained_start = 0 };
    _ = try cohort.encode();
    _ = try source.encode();
    try std.testing.expectError(error.CoordinatedConstraintPortableBackupUnsupported, exportPortableSnapshot(alloc, &read, &out, null, null));
    try std.testing.expectError(error.CoordinatedConstraintPortableBackupUnsupported, exportPortableSnapshot(alloc, &read, &out, cohort, null));
    try std.testing.expectError(error.CoordinatedConstraintPortableBackupUnsupported, exportPortableSnapshot(alloc, &read, &out, null, source));
    try std.testing.expectEqual(0, out.bytes_written);
}

test "portable standalone import detaches informational cohort without granting authority" {
    const alloc = std.testing.allocator;
    const namespace: doc_identity.Namespace = .{ .table_id = 10, .shard_id = 20, .range_id = 20 };
    const proof: CohortProof = .{
        .seal = .{ .fence = .{
            .transition_id = 7,
            .attempt = 1,
            .peer_group_id = 20,
            .owner_group_id = 20,
            .role = .backup_snapshot,
            .namespace = namespace,
            .catalog_digest = @splat(3),
        }, .digest = @splat(4) },
        .namespace = namespace,
    };
    const bytes = try proof.encode();
    const entry: backup_codec.KeyValueEntry = .{ .key = cohort_proof_key, .value = &bytes };
    // Exercise the first validation pass as well as the visitor decoder: both
    // must accept informational proofs without granting constraint authority.
    var archive_bytes: ArrayList(u8) = .empty;
    defer archive_bytes.deinit(alloc);
    try backup_codec.writeHeader(&archive_bytes, alloc, .{ .format_version = backup_codec.legacy_format_version, .flags = 0, .created_at_ns = 0, .backup_id = @splat(0), .table_count = 1, .shard_count = 1 });
    const payload = try backup_codec.encodeKeyValueBatch(alloc, &.{entry});
    defer alloc.free(payload);
    try backup_codec.writeBlock(&archive_bytes, alloc, .metadata_batch, payload);
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var file = try tmp.dir.createFile(std.testing.io, "cohort.afb", .{ .read = true });
    defer file.close(std.testing.io);
    try file.writePositionalAll(std.testing.io, archive_bytes.items, 0);
    try file.sync(std.testing.io);
    const Visitor = struct {
        seen: bool = false,
        fn visit(self: *@This(), _: backup_codec.BlockType, _: []const u8) !void {
            self.seen = true;
        }
    };
    var visitor: Visitor = .{};
    _ = try inspectPortableFileBlocks(alloc, std.testing.io, file, .{}, &visitor, Visitor.visit);
    try std.testing.expect(visitor.seen);
    var ordinary: PortableArchiveValidation = .{ .format_version = 2 };
    defer ordinary.deinit(alloc);
    try std.testing.expectError(error.CoordinatedConstraintPortableBackupUnsupported, validateMetadataEntries(alloc, &.{entry}, &ordinary));
    var standalone: PortableArchiveValidation = .{ .format_version = 2, .detach_uncoordinated_cohort = true };
    defer standalone.deinit(alloc);
    try validateMetadataEntries(alloc, &.{entry}, &standalone);
    try std.testing.expect(standalone.detached_cohort);
    try std.testing.expect(!standalone.saw_cohort);
    try std.testing.expectError(error.BackupIntegrityFailure, validateMetadataEntries(alloc, &.{entry}, &standalone));
    try std.testing.expectError(error.BackupIntegrityFailure, uncoordinatedCohortNamespace(bytes[0..167]));
    const schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","unique_constraints":[{"name":"unique_id","columns":["id"]}],"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"integer"}},"additionalProperties":false}}}}
    ;
    try std.testing.expectError(error.CoordinatedConstraintPortableBackupUnsupported, validateMetadataEntries(alloc, &.{.{ .key = "\x00\x00__metadata__:schema_json", .value = schema }}, &standalone));
}

test "portable accepted-generation proof requires a sealed v3 reader and canonical unique scope" {
    const alloc = std.testing.allocator;
    const admission = @import("db/relational/integrity/generation_admission.zig");
    const namespace: doc_identity.Namespace = .{ .table_id = 10, .shard_id = 20, .range_id = 20 };
    const proof: CohortProof = .{
        .seal = .{ .fence = .{
            .transition_id = 7,
            .attempt = 1,
            .peer_group_id = 20,
            .owner_group_id = 20,
            .role = .backup_snapshot,
            .namespace = namespace,
            .catalog_digest = @splat(3),
        }, .digest = @splat(4) },
        .namespace = namespace,
    };
    const scope: admission.Scope = .{
        .child_table_id = 11,
        .child_table_name = "children",
        .constraint_name = "parent_fk",
        .revision = 1,
        .phase = .active,
        .active_generation = @as([16]u8, @splat(5)),
        .plan_id = @splat(6),
        .decision_digest = @splat(7),
    };
    const value = try scope.encode(alloc);
    defer alloc.free(value);
    const raw_key = try admission.scopeKey(scope.child_table_name, scope.constraint_name);
    var proof_key: [source_generation_admission_prefix.len + 32]u8 = undefined;
    @memcpy(proof_key[0..source_generation_admission_prefix.len], source_generation_admission_prefix);
    @memcpy(proof_key[source_generation_admission_prefix.len..], raw_key[admission.prefix.len..]);
    const entry: backup_codec.KeyValueEntry = .{ .key = &proof_key, .value = value };

    var legacy: PortableArchiveValidation = .{
        .format_version = backup_codec.format_version,
        .min_afb_reader = backup_bundle.base_afb_reader_version,
        .cohort = proof,
        .saw_cohort = true,
    };
    defer legacy.deinit(alloc);
    try std.testing.expectError(error.CoordinatedConstraintPortableBackupUnsupported, validateMetadataEntries(alloc, &.{entry}, &legacy));

    var unsealed: PortableArchiveValidation = .{
        .format_version = backup_codec.format_version,
        .min_afb_reader = backup_bundle.source_generation_admission_reader_version,
    };
    defer unsealed.deinit(alloc);
    try std.testing.expectError(error.CoordinatedConstraintPortableBackupUnsupported, validateMetadataEntries(alloc, &.{entry}, &unsealed));

    var archive: PortableArchiveValidation = .{
        .format_version = backup_codec.format_version,
        .min_afb_reader = backup_bundle.source_generation_admission_reader_version,
        .cohort = proof,
        .saw_cohort = true,
    };
    defer archive.deinit(alloc);
    try validateMetadataEntries(alloc, &.{entry}, &archive);
    try std.testing.expectEqual(@as(usize, 1), archive.source_generation_admissions.count());
    try std.testing.expectError(error.InvalidMetadataBatch, validateMetadataEntries(alloc, &.{entry}, &archive));

    var tampered_key = proof_key;
    tampered_key[tampered_key.len - 1] ^= 1;
    try std.testing.expectError(error.InvalidMetadataBatch, validateMetadataEntries(alloc, &.{.{ .key = &tampered_key, .value = value }}, &archive));
    const tampered_value = try alloc.dupe(u8, value);
    defer alloc.free(tampered_value);
    tampered_value[tampered_value.len - 1] ^= 1;
    try std.testing.expectError(error.InvalidMetadataBatch, validateMetadataEntries(alloc, &.{.{ .key = &proof_key, .value = tampered_value }}, &archive));
}

test "portable accepted-generation proof page reads only canonical sealed decoder metadata" {
    const alloc = std.testing.allocator;
    const empty_summary_digest = try sourceGenerationAdmissionSummaryDigest(.{ .table_id = 10, .shard_id = 20, .range_id = 20 }, &.{});
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var store = try openTestStore(alloc, &tmp);
    defer store.close();
    const namespace: doc_identity.Namespace = .{ .table_id = 10, .shard_id = 20, .range_id = 20 };
    try doc_identity.writeNamespaceToStore(&store, namespace);
    const proof: CohortProof = .{
        .seal = .{ .fence = .{
            .transition_id = 7,
            .attempt = 1,
            .peer_group_id = 20,
            .owner_group_id = 20,
            .role = .backup_snapshot,
            .namespace = namespace,
            .catalog_digest = @splat(3),
        }, .digest = @splat(4) },
        .namespace = namespace,
    };
    const proof_bytes = try proof.encode();
    try store.put(cohort_proof_key, &proof_bytes);
    {
        var read = try store.beginReadTxn();
        defer read.abort();
        var empty = try sourceGenerationAdmissionProofPageAlloc(alloc, &read, namespace);
        defer empty.deinit();
        try std.testing.expectEqual(@as(usize, 0), empty.entries.len);
        try std.testing.expectEqual(@as(usize, 0), empty.artifacts.len);
    }

    const admission = @import("db/relational/integrity/generation_admission.zig");
    const scope: admission.Scope = .{
        .child_table_id = 11,
        .child_table_name = "children",
        .constraint_name = "parent_fk",
        .revision = 1,
        .phase = .active,
        .active_generation = @as([16]u8, @splat(5)),
        .plan_id = @splat(6),
        .decision_digest = @splat(7),
    };
    const value = try scope.encode(alloc);
    defer alloc.free(value);
    const raw_key = try admission.scopeKey(scope.child_table_name, scope.constraint_name);
    var proof_key: [source_generation_admission_prefix.len + 32]u8 = undefined;
    @memcpy(proof_key[0..source_generation_admission_prefix.len], source_generation_admission_prefix);
    @memcpy(proof_key[source_generation_admission_prefix.len..], raw_key[admission.prefix.len..]);
    try store.put(&proof_key, value);
    {
        var read = try store.beginReadTxn();
        defer read.abort();
        var page = try sourceGenerationAdmissionProofPageAlloc(alloc, &read, namespace);
        defer page.deinit();
        try std.testing.expectEqual(@as(usize, 1), page.entries.len);
        try std.testing.expectEqual(@as(usize, 1), page.artifacts.len);
        try std.testing.expectEqualStrings("children", page.entries[0].child_table_name);
        try std.testing.expectEqualSlices(u8, &proof_key, page.artifacts[0].key);
        try std.testing.expectEqualSlices(u8, value, page.artifacts[0].value);
        // An archive advertised with an authenticated empty range summary
        // cannot smuggle a valid but unexpected proof-only scope into cutover.
        try std.testing.expectError(error.RestoreSourceProofMissing, @import("db/restore_generation_admissions.zig").verifyImportedProofSummary(alloc, &read, namespace, empty_summary_digest));
        try std.testing.expectError(error.RestoreSourceProofMissing, sourceGenerationAdmissionProofPageAlloc(alloc, &read, .{ .table_id = 10, .shard_id = 21, .range_id = 21 }));
    }
    const corrupted = try alloc.dupe(u8, value);
    defer alloc.free(corrupted);
    corrupted[corrupted.len - 1] ^= 1;
    try store.put(&proof_key, corrupted);
    var read = try store.beginReadTxn();
    defer read.abort();
    try std.testing.expectError(error.RestoreSourceProofMissing, sourceGenerationAdmissionProofPageAlloc(alloc, &read, namespace));
}

test "complete embedded database image restores validated range count without dense targets" {
    const cardinality = @import("db/range_cardinality.zig");
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var store = try openTestStore(alloc, &tmp);
    defer store.close();

    const live = try internal_keys.documentKeyAlloc(alloc, "a");
    defer alloc.free(live);
    const stale = try internal_keys.documentKeyAlloc(alloc, "b");
    defer alloc.free(stale);
    const chunk = try internal_keys.chunkArtifactKeyAlloc(alloc, "a", "chunks", 1);
    defer alloc.free(chunk);
    try store.put(live, "{}");
    try store.put(stale, "{}");
    try store.put(chunk, "derived");

    var initial = std.ArrayListUnmanaged(KVPair).empty;
    defer freeAllocatedKVPairs(alloc, &initial);
    try doc_identity.appendBatchIdentityMetadataAlloc(alloc, &store, 7, 9, 10, &initial, &.{ "a", "b" }, &.{}, null);
    try store.putBatch(initial.items, &.{});
    var tombstone = std.ArrayListUnmanaged(KVPair).empty;
    defer freeAllocatedKVPairs(alloc, &tombstone);
    var deletes = std.ArrayListUnmanaged([]u8).empty;
    defer doc_identity.freeIdentityDeleteKeys(alloc, &deletes);
    try doc_identity.appendBatchIdentityMetadataAlloc(alloc, &store, 7, 9, 11, &tombstone, &.{}, &.{"b"}, &deletes);
    try store.putBatch(tombstone.items, deletes.items);

    // A tombstoned primary still present in the image must fail validation
    // before any range-local count is installed.
    try std.testing.expectError(error.InvalidDocIdentity, finishDatabaseImport(alloc, &store, .embedded));
    try std.testing.expectEqual(@as(?u64, null), try cardinality.load(alloc, &store));
    try store.delete(stale);
    try finishDatabaseImport(alloc, &store, .{ .portable = null });
    try std.testing.expectEqual(@as(?u64, null), try cardinality.load(alloc, &store));
    try finishDatabaseImport(alloc, &store, .embedded);
    try std.testing.expectEqual(@as(?u64, 1), try cardinality.load(alloc, &store));
    try std.testing.expect(!isPortableStoreKey(&internal_keys.range_document_count_key));
}

test "complete embedded database image restores an explicit zero range count" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var store = try openTestStore(alloc, &tmp);
    defer store.close();
    try finishDatabaseImport(alloc, &store, .embedded);
    try std.testing.expectEqual(@as(?u64, 0), try @import("db/range_cardinality.zig").load(alloc, &store));
}

test "complete database image rejects a public document schema without runtime schema" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var store = try openTestStore(alloc, &tmp);
    defer store.close();

    const schema_json =
        \\{"version":1,"storage_mode":"document","default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"text"}}}}}}
    ;
    try store.put("\x00\x00__metadata__:schema_json", schema_json);
    try std.testing.expectError(error.InvalidBackupRequest, validateCompleteDatabaseImageAlloc(alloc, &store));

    var parsed = try public_table_schema.parseValidatedTableSchema(alloc, schema_json);
    defer parsed.deinit(alloc);
    const runtime_schema = try public_table_schema.deriveRuntimeTableSchema(alloc, parsed);
    defer storage_schema.freeSchema(alloc, runtime_schema);
    const encoded = try storage_schema.serializeSchema(alloc, runtime_schema);
    defer alloc.free(encoded);
    try store.put("\x00\x00__metadata__:schema", encoded);
    try validateCompleteDatabaseImageAlloc(alloc, &store);
}

test "portable archive validation rejects any public schema without its runtime companion" {
    const alloc = std.testing.allocator;
    const schema_json =
        \\{"version":1,"storage_mode":"document","default_type":"doc","document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"text"}}}}}}
    ;
    const public_validator = try public_table_schema.CompiledTableValidator.init(alloc, schema_json);
    var validation: PortableArchiveValidation = .{
        .format_version = 2,
        .active_public_validator = public_validator,
    };
    defer validation.deinit(alloc);
    try std.testing.expectError(error.InvalidBackupRequest, validation.finish(alloc));
}

test "portable backup rejects ambiguous or corrupt relational document entries" {
    const alloc = std.testing.allocator;
    const columns = [_]storage_schema.RelationalColumn{
        .{ .name = "id", .path = "id", .column_type = .string, .required = true },
    };
    const table_schema: storage_schema.TableSchema = .{
        .version = 1,
        .storage_mode = .relational,
        .relational_columns = &columns,
    };
    const packed_row = try relational_store.encodeValueForSchemaAlloc(alloc, "{\"id\":\"a\"}", table_schema);
    defer alloc.free(packed_row);

    try std.testing.expectError(error.InvalidBackupRequest, validatePortableDocumentEntry(.{
        .key = "row:a",
        .value_flags = 0x80,
        .value = packed_row,
        .timestamp_ns = 0,
    }));
    try std.testing.expectError(error.InvalidBackupRequest, validatePortableDocumentEntry(.{
        .key = "row:a",
        .value_flags = backup_codec.doc_value_flag_compressed | backup_codec.doc_value_flag_relational_row,
        .value = packed_row,
        .timestamp_ns = 0,
    }));
    try std.testing.expectError(error.InvalidBackupRequest, validatePortableDocumentEntry(.{
        .key = "row:a",
        .value_flags = backup_codec.doc_value_flag_relational_row,
        .value = "AROW-corrupt",
        .timestamp_ns = 0,
    }));
}

test "portable backup binds relational rows to archived runtime and public schemas" {
    const alloc = std.testing.allocator;
    const public_schema =
        \\{"version":1,"storage_mode":"relational","default_type":"row","enforce_types":true,"document_schemas":{"row":{"schema":{"type":"object","properties":{"id":{"type":"keyword"},"status":{"type":"keyword","enum":["active"]}},"required":["id","status"],"additionalProperties":false}}}}
    ;
    var parsed_schema = try public_table_schema.parseValidatedTableSchema(alloc, public_schema);
    defer parsed_schema.deinit(alloc);
    const derived_schema = try public_table_schema.deriveRuntimeTableSchema(alloc, parsed_schema);
    defer storage_schema.freeSchema(alloc, derived_schema);
    const runtime_schema = try storage_schema.serializeSchema(alloc, derived_schema);
    defer alloc.free(runtime_schema);
    const invalid_row = try relational_store.encodeValueForSchemaAlloc(alloc, "{\"id\":\"a\",\"status\":\"inactive\"}", derived_schema);
    defer alloc.free(invalid_row);
    {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        var store = try openTestStore(alloc, &tmp);
        defer store.close();
        const row_key = try internal_keys.relationalRowKeyAlloc(alloc, "row:a");
        defer alloc.free(row_key);
        const runtime_version_key = try storage_schema.schemaVersionKeyAlloc(alloc, derived_schema.version);
        defer alloc.free(runtime_version_key);
        const public_version_key = try public_table_schema.versionedSchemaKeyAlloc(alloc, derived_schema.version);
        defer alloc.free(public_version_key);
        try store.putBatch(&.{
            .{ .key = row_key, .value = invalid_row },
            .{ .key = "\x00\x00__metadata__:schema", .value = runtime_schema },
            .{ .key = runtime_version_key, .value = runtime_schema },
            .{ .key = "\x00\x00__metadata__:schema_json", .value = public_schema },
            .{ .key = public_version_key, .value = public_schema },
        }, &.{});
        var archive: ArrayList(u8) = .empty;
        defer archive.deinit(alloc);
        try exportPortable(alloc, &store, &archive);
        try std.testing.expectError(error.InvalidBackupRequest, validatePortable(alloc, archive.items));
    }

    {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        var store = try openTestStore(alloc, &tmp);
        defer store.close();
        const document_key = try internal_keys.documentKeyAlloc(alloc, "row:a");
        defer alloc.free(document_key);
        try store.putBatch(&.{
            .{ .key = document_key, .value = "{\"id\":\"a\",\"status\":\"active\"}" },
            .{ .key = "\x00\x00__metadata__:schema", .value = runtime_schema },
            .{ .key = "\x00\x00__metadata__:schema_json", .value = public_schema },
        }, &.{});
        var archive: ArrayList(u8) = .empty;
        defer archive.deinit(alloc);
        try exportPortable(alloc, &store, &archive);
        try std.testing.expectError(error.InvalidBackupRequest, validatePortable(alloc, archive.items));
    }

    var mismatched_schema = derived_schema;
    mismatched_schema.version += 1;
    const mismatched_runtime = try storage_schema.serializeSchema(alloc, mismatched_schema);
    defer alloc.free(mismatched_runtime);
    {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        var store = try openTestStore(alloc, &tmp);
        defer store.close();
        try store.putBatch(&.{
            .{ .key = "\x00\x00__metadata__:schema", .value = mismatched_runtime },
            .{ .key = "\x00\x00__metadata__:schema_json", .value = public_schema },
        }, &.{});
        var archive: ArrayList(u8) = .empty;
        defer archive.deinit(alloc);
        try exportPortable(alloc, &store, &archive);
        try std.testing.expectError(error.InvalidBackupRequest, validatePortable(alloc, archive.items));
    }
}

const PortableBatchInspection = struct {
    alloc: Allocator,
    expected_type: backup_codec.BlockType,
    expected_prefix: []const u8,
    observed_count: usize = 0,

    fn visit(self: *@This(), block_type: backup_codec.BlockType, payload: []const u8) !void {
        if (block_type != self.expected_type) return;
        const entries = try backup_codec.decodeKeyValueBatch(self.alloc, payload);
        defer freeKeyValueEntries(self.alloc, entries);
        self.observed_count += entries.len;
        for (entries) |entry| {
            try std.testing.expect(std.mem.startsWith(u8, entry.key, self.expected_prefix));
        }
    }
};

const PortableTimestampInspection = struct {
    alloc: Allocator,
    expected_key: []const u8,
    expected_timestamp_ns: u64,
    found: bool = false,

    fn visit(self: *@This(), block_type: backup_codec.BlockType, payload: []const u8) !void {
        if (block_type != .document_batch) return;
        const entries = try backup_codec.decodeDocumentBatch(self.alloc, payload);
        defer {
            for (entries) |entry| {
                self.alloc.free(entry.key);
                self.alloc.free(entry.value);
            }
            self.alloc.free(entries);
        }
        for (entries) |entry| {
            if (!std.mem.eql(u8, entry.key, self.expected_key)) continue;
            try std.testing.expectEqual(self.expected_timestamp_ns, entry.timestamp_ns);
            self.found = true;
        }
    }
};

const TestPortableBaseContext = struct {
    data: []const u8,
};

fn readTestPortableBaseBlob(
    context_ptr: *anyopaque,
    alloc: Allocator,
    sha256: []const u8,
    logical_size_bytes: u64,
    limit: usize,
) ![]u8 {
    if (logical_size_bytes > limit) return error.BackupBlockTooLarge;
    const context: *TestPortableBaseContext = @ptrCast(@alignCast(context_ptr));
    var raw = backup_codec.SliceReader.init(context.data);
    var reader = try PortableArchiveReader(backup_codec.SliceReader).init(&raw);
    defer reader.deinit(alloc);
    _ = try reader.readHeader();
    while (reader.hasRemaining()) {
        const block = try reader.readBlock(alloc);
        if (block.block_type == .bundle_manifest) {
            alloc.free(block.payload);
            continue;
        }
        var digest: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
        std.crypto.hash.sha2.Sha256.hash(block.payload, &digest, .{});
        const digest_hex = std.fmt.bytesToHex(digest, .lower);
        if (std.mem.eql(u8, &digest_hex, sha256)) return @constCast(block.payload);
        alloc.free(block.payload);
    }
    return error.BackupBlobMissing;
}

test "exportPortable empty store" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var store = try openTestStore(alloc, &tmp);
    defer store.close();

    var out: ArrayList(u8) = .empty;
    defer out.deinit(alloc);

    try exportPortable(alloc, &store, &out);

    // Should produce a valid AFB file
    try std.testing.expect(backup_codec.isAfbFormat(out.items));
    try std.testing.expect(out.items.len > backup_codec.header_size);
}

test "direct portable restore fences context outputs with missing archived audiences" {
    const alloc = std.testing.allocator;
    const io = std.testing.io;
    var source_tmp = std.testing.tmpDir(.{});
    defer source_tmp.cleanup();
    var source = try openTestStore(alloc, &source_tmp);
    defer source.close();
    const doc_key = try internal_keys.documentKeyAlloc(alloc, "doc");
    defer alloc.free(doc_key);
    try source.put(doc_key, "{\"body\":\"old input\"}");

    const sources_json = "{\"organization\":{\"document\":{\"key_from\":\"/org\"},\"fields\":[\"voice\"]}}";
    var sources = try std.json.parseFromSlice(std.json.Value, alloc, sources_json, .{});
    defer sources.deinit();
    const context = try @import("db/enrichment/context_sources.zig").canonicalFromPublicAlloc(alloc, sources.value, null, null, null);
    defer alloc.free(context);
    const generator = "{\"type\":\"generator\",\"config\":{\"provider\":\"antfly\",\"model\":\"test-generator\"}}";
    const catalog = try enrichment_catalog.serializeCatalog(alloc, &.{
        .{ .name = "old", .kind = .asset, .source_field = "body", .producer_json = generator, .context_sources_json = context },
        .{ .name = "recorded", .kind = .asset, .source_field = "body", .producer_json = generator, .context_sources_json = context },
        .{ .name = "plain", .kind = .asset, .source_field = "body", .producer_json = generator },
    });
    defer alloc.free(catalog);
    try source.put(@import("db/artifact_inventory.zig").enrichment_key, catalog);
    try source.put(context_dependency.publication_audience_prefix ++ "recorded\x00\x00srv:7", "");

    const state = try context_dependency.encodeStateAlloc(alloc, .{ .published_generation = 1, .published_version = 1 });
    defer alloc.free(state);
    for ([_][]const u8{ "recorded", "retired" }) |name| {
        const key = try context_dependency.stateKeyAlloc(alloc, "doc", name);
        defer alloc.free(key);
        try source.put(key, state);
    }
    // The later publication only needed srv:7. Its recorded membership
    // cannot authorize the older inherited source or an absent reference.
    for ([_][]const u8{ "partial", "absent", "recorded" }) |name| {
        if (!std.mem.eql(u8, name, "recorded")) {
            const prefix = try context_dependency.publicationAudiencePrefixAlloc(alloc, name);
            defer alloc.free(prefix);
            const key = try std.mem.concat(alloc, u8, &.{ prefix, "srv:7" });
            defer alloc.free(key);
            try source.put(key, "");
        }
        for (1..3) |version| {
            const history = try context_dependency.historyKeyAlloc(alloc, "doc", name, version);
            defer alloc.free(history);
            const manifest = try context_dependency.encodeManifestAlloc(alloc, .{
                .version = version,
                .generation = 1,
                .input_fingerprint = @splat(1),
                .config_digest = @splat(2),
                .frontier = "{\"srv:7\":\"cut\"}",
                .inherited_source_table_ids = if (version == 1 and std.mem.eql(u8, name, "partial")) &.{"srv:70"} else &.{},
                .absent = if (version == 1 and std.mem.eql(u8, name, "absent")) &.{.{
                    .source = "related",
                    .table_id = "srv:8",
                    .key = "absent",
                    .revision = @splat(0),
                }} else &.{},
            });
            defer alloc.free(manifest);
            try source.put(history, manifest);
        }
    }
    const partial = context_dependency.publication_audience_prefix ++ "partial\x00\x00" ++ context_dependency.missing_restored_audience;
    const absent = context_dependency.publication_audience_prefix ++ "absent\x00\x00" ++ context_dependency.missing_restored_audience;
    const retired = context_dependency.publication_audience_prefix ++ "retired\x00\x00" ++ context_dependency.missing_restored_audience;
    var archive = std.Io.Writer.Allocating.init(alloc);
    defer archive.deinit();
    try exportPortableToWriter(alloc, &source, &archive.writer);
    try std.testing.expectError(error.NotFound, source.get(alloc, retired));
    const spool_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}", .{source_tmp.sub_path});
    defer alloc.free(spool_path);
    var spooled = std.Io.Writer.Allocating.init(alloc);
    defer spooled.deinit();
    var stats: ExportStats = .{};
    try exportPortableToWriterWithOptions(alloc, &source, &spooled.writer, .{
        .spool = .{ .io = io, .directory = spool_path },
        .stats = &stats,
    });
    try std.testing.expectEqual(@as(u64, 2), stats.snapshot_passes);
    try std.testing.expectEqualSlices(u8, archive.written(), spooled.written());
    const file = try source_tmp.dir.createFile(io, "legacy.afb", .{ .read = true });
    defer file.close(io);
    try file.writePositionalAll(io, archive.written(), 0);
    for ([_]bool{ false, true }) |from_file| {
        var destination_tmp = std.testing.tmpDir(.{});
        defer destination_tmp.cleanup();
        var destination = try openTestStore(alloc, &destination_tmp);
        defer destination.close();
        const options: ImportOptions = .{ .unpublished_staging = true, .context_producers = &.{"companion"} };
        if (from_file) {
            try importPortableFileWithOptions(alloc, &destination, io, file, archive.written().len, options);
        } else try importPortableWithOptions(alloc, &destination, archive.written(), options);

        const old = context_dependency.publication_audience_prefix ++ "old\x00\x00" ++ context_dependency.missing_restored_audience;
        const companion = context_dependency.publication_audience_prefix ++ "companion\x00\x00" ++ context_dependency.missing_restored_audience;
        for ([_][]const u8{ old, companion, retired, partial, absent }) |key| {
            const value = try destination.get(alloc, key);
            defer alloc.free(value);
            try std.testing.expectEqualStrings("", value);
        }
        try std.testing.expectError(error.NotFound, destination.get(alloc, context_dependency.publication_audience_prefix ++ "recorded\x00\x00" ++ context_dependency.missing_restored_audience));
        try std.testing.expectError(error.NotFound, destination.get(alloc, context_dependency.publication_audience_prefix ++ "plain\x00\x00" ++ context_dependency.missing_restored_audience));
        try destination.put(context_dependency.publication_audience_prefix ++ "old\x00\x00srv:7", "");
        {
            var snapshot = try destination.beginReadTxn();
            defer snapshot.abort();
            var reader: context_dependency.TxnReader(@TypeOf(snapshot)) = .{ .txn = &snapshot };
            try std.testing.expectError(error.Forbidden, context_dependency.requirePublicationAudience(alloc, reader.reader(), &.{"old"}, &.{"srv:7"}));
        }
        if (from_file) {
            const unbound = context_dependency.publication_audience_prefix ++ "native\x00\x00restore:unbound:srv:7";
            try destination.put(unbound, "");
            const recorded_names: []const []const u8 = &.{"recorded"};
            const earlier = earlier: {
                var snapshot = try destination.beginReadTxn();
                defer snapshot.abort();
                var reader: context_dependency.TxnReader(@TypeOf(snapshot)) = .{ .txn = &snapshot };
                break :earlier try context_dependency.publicationAudienceAlloc(alloc, reader.reader(), recorded_names);
            };
            defer {
                for (earlier) |id| alloc.free(id);
                alloc.free(earlier);
            }
            try std.testing.expectEqual(1, earlier.len);
            try std.testing.expect(context_dependency.isUnqualifiedRestoredAudience(earlier[0]));

            var successor_backup = std.Io.Writer.Allocating.init(alloc);
            defer successor_backup.deinit();
            try exportPortableToWriter(alloc, &destination, &successor_backup.writer);
            var successor_tmp = std.testing.tmpDir(.{});
            defer successor_tmp.cleanup();
            var successor = try openTestStore(alloc, &successor_tmp);
            defer successor.close();
            try importPortableWithOptions(alloc, &successor, successor_backup.written(), .{ .unpublished_staging = true });

            for ([_][]const u8{ old, companion, unbound }) |key| {
                const value = try successor.get(alloc, key);
                defer alloc.free(value);
                try std.testing.expectEqualStrings("", value);
            }
            var snapshot = try successor.beginReadTxn();
            defer snapshot.abort();
            var reader: context_dependency.TxnReader(@TypeOf(snapshot)) = .{ .txn = &snapshot };
            const recorded = try context_dependency.publicationAudienceAlloc(alloc, reader.reader(), recorded_names);
            defer {
                for (recorded) |id| alloc.free(id);
                alloc.free(recorded);
            }
            try std.testing.expectEqual(1, recorded.len);
            try std.testing.expectEqualStrings(earlier[0], recorded[0]);
            for ([_][]const u8{ "old", "companion", "recorded", "native" }) |name|
                try std.testing.expectError(error.Forbidden, context_dependency.requirePublicationAudience(alloc, reader.reader(), &.{name}, &.{"srv:7"}));
        }
    }
}

test "export and import documents round trip" {
    const alloc = std.testing.allocator;

    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();

    const doc_keys = [_][]const u8{ "doc1", "doc2", "doc3" };
    const doc_vals = [_][]const u8{
        "{\"id\":\"doc1\",\"title\":\"Hello\"}",
        "{\"id\":\"doc2\",\"title\":\"World\"}",
        "{\"id\":\"doc3\",\"title\":\"Test\"}",
    };

    // Write documents using internal key encoding
    for (doc_keys, doc_vals) |dk, dv| {
        const store_key = try internal_keys.documentKeyAlloc(alloc, dk);
        defer alloc.free(store_key);
        try src.putBatch(&.{.{ .key = store_key, .value = dv }}, &.{});
    }

    // Export
    var out: ArrayList(u8) = .empty;
    defer out.deinit(alloc);
    try exportPortable(alloc, &src, &out);

    // Import into fresh store
    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(alloc, &tmp_dst);
    defer dst.close();
    try importPortable(alloc, &dst, out.items);

    // Verify all documents
    for (doc_keys, doc_vals) |dk, expected| {
        const store_key = try internal_keys.documentKeyAlloc(alloc, dk);
        defer alloc.free(store_key);
        const val = try dst.get(alloc, store_key);
        defer alloc.free(val);
        try std.testing.expectEqualStrings(expected, val);
    }

    // The server restore path reads the same format positionally from disk and
    // must produce an identical store without allocating the whole archive.
    const archive_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/roundtrip.afb", .{tmp_src.sub_path});
    defer alloc.free(archive_path);
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var archive = try std.Io.Dir.cwd().createFile(io, archive_path, .{ .truncate = true });
    var writer_buffer: [4096]u8 = undefined;
    var archive_writer = archive.writer(io, &writer_buffer);
    try exportPortableToWriter(alloc, &src, &archive_writer.interface);
    try archive_writer.end();
    try archive.sync(io);
    const archive_size = (try archive.stat(io)).size;
    archive.close(io);
    archive = try std.Io.Dir.cwd().openFile(io, archive_path, .{});
    defer archive.close(io);

    var tmp_file_dst = std.testing.tmpDir(.{});
    defer tmp_file_dst.cleanup();
    var file_dst = try openTestStore(alloc, &tmp_file_dst);
    defer file_dst.close();
    try importPortableFile(alloc, &file_dst, io, archive, archive_size);
    for (doc_keys, doc_vals) |dk, expected| {
        const store_key = try internal_keys.documentKeyAlloc(alloc, dk);
        defer alloc.free(store_key);
        const val = try file_dst.get(alloc, store_key);
        defer alloc.free(val);
        try std.testing.expectEqualStrings(expected, val);
    }
}

test "portable AFB2 delta resolves exact base and deduplicates physical blobs" {
    const alloc = std.testing.allocator;
    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();

    const first_key = try internal_keys.documentKeyAlloc(alloc, "doc1");
    defer alloc.free(first_key);
    try src.putBatch(&.{.{ .key = first_key, .value = "{\"id\":\"doc1\"}" }}, &.{});
    var base_archive: ArrayList(u8) = .empty;
    defer base_archive.deinit(alloc);
    try exportPortable(alloc, &src, &base_archive);

    var base_raw = backup_codec.SliceReader.init(base_archive.items);
    _ = try base_raw.readHeader();
    const manifest_block = try base_raw.readBlock(alloc);
    defer alloc.free(manifest_block.payload);
    try std.testing.expectEqual(backup_codec.BlockType.bundle_manifest, manifest_block.block_type);
    var base_manifest = try backup_bundle.parseManifest(alloc, manifest_block.payload);
    defer base_manifest.deinit();
    // The logical cluster/table manifests both contain `{}`; they remain two
    // objects but share one physical digest-addressed record.
    try std.testing.expect(base_manifest.value.objects.len > base_manifest.value.blobs.len);
    var parent_digest_bytes: [std.crypto.hash.sha2.Sha256.digest_length]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(manifest_block.payload, &parent_digest_bytes, .{});
    const parent_digest = std.fmt.bytesToHex(parent_digest_bytes, .lower);
    const second_key = try internal_keys.documentKeyAlloc(alloc, "doc2");
    defer alloc.free(second_key);
    try src.putBatch(&.{.{ .key = second_key, .value = "{\"id\":\"doc2\"}" }}, &.{});
    var delta_archive: ArrayList(u8) = .empty;
    defer delta_archive.deinit(alloc);
    var delta_writer = std.Io.Writer.Allocating.fromArrayList(alloc, &delta_archive);
    try exportPortableToWriterWithOptions(alloc, &src, &delta_writer.writer, .{
        .capture = .{ .delta = .{
            .manifest_sha256 = &parent_digest,
            .manifest = base_manifest.value,
        } },
    });
    delta_archive = delta_writer.toArrayList();
    try std.testing.expectError(error.BackupBaseRequired, validatePortable(alloc, delta_archive.items));

    var base_context: TestPortableBaseContext = .{ .data = base_archive.items };
    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(alloc, &tmp_dst);
    defer dst.close();
    try importPortableWithOptions(alloc, &dst, delta_archive.items, .{
        .bundle_base = .{
            .manifest_sha256 = &parent_digest,
            .context = &base_context,
            .read_alloc = readTestPortableBaseBlob,
        },
    });
    for ([_][]const u8{ "doc1", "doc2" }) |doc_key| {
        const store_key = try internal_keys.documentKeyAlloc(alloc, doc_key);
        defer alloc.free(store_key);
        const value = try dst.get(alloc, store_key);
        defer alloc.free(value);
        try std.testing.expect(std.mem.indexOf(u8, value, doc_key) != null);
    }
}

test "file import restores Go cross-backend portable fixture" {
    const alloc = std.testing.allocator;
    const fixture = @embedFile("testdata/cross_backend_v1.afb");

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const archive_path = try std.fmt.allocPrint(
        alloc,
        ".zig-cache/tmp/{s}/go-cross-backend.afb",
        .{tmp.sub_path},
    );
    defer alloc.free(archive_path);

    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    try std.Io.Dir.cwd().writeFile(io, .{
        .sub_path = archive_path,
        .data = fixture,
    });
    var archive = try std.Io.Dir.cwd().openFile(io, archive_path, .{});
    defer archive.close(io);

    var store = try openTestStore(alloc, &tmp);
    defer store.close();
    try importPortableFileWithOptions(
        alloc,
        &store,
        io,
        archive,
        fixture.len,
        .{ .import_derived_indexes = true },
    );

    const expected_docs = [_]struct {
        key: []const u8,
        title: []const u8,
        born: []const u8,
    }{
        .{ .key = "albert-einstein", .title = "Albert Einstein", .born = "1879" },
        .{ .key = "alan-turing", .title = "Alan Turing", .born = "1912" },
        .{ .key = "ada-lovelace", .title = "Ada Lovelace", .born = "1815" },
        .{ .key = "marie-curie", .title = "Marie Curie", .born = "1867" },
        .{ .key = "nikola-tesla", .title = "Nikola Tesla", .born = "1856" },
    };
    for (expected_docs) |expected| {
        const store_key = try internal_keys.documentKeyAlloc(alloc, expected.key);
        defer alloc.free(store_key);
        const value = try store.get(alloc, store_key);
        defer alloc.free(value);
        try std.testing.expect(std.mem.indexOf(u8, value, expected.title) != null);
        try std.testing.expect(std.mem.indexOf(u8, value, expected.born) != null);
    }
}

test "file import restores production Go portable fixture" {
    const alloc = std.testing.allocator;
    // This golden is generated by DBImpl.exportPortableWithOptions in the Go
    // production package. Its document block is compressed, so this exercises
    // the real producer path and Zig's compressed streaming importer together.
    const fixture = @embedFile("testdata/production_portable_v1.afb");

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const archive_path = try std.fmt.allocPrint(
        alloc,
        ".zig-cache/tmp/{s}/go-production-portable.afb",
        .{tmp.sub_path},
    );
    defer alloc.free(archive_path);

    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    try std.Io.Dir.cwd().writeFile(io, .{
        .sub_path = archive_path,
        .data = fixture,
    });
    var archive = try std.Io.Dir.cwd().openFile(io, archive_path, .{});
    defer archive.close(io);

    var store = try openTestStore(alloc, &tmp);
    defer store.close();
    try importPortableFile(alloc, &store, io, archive, fixture.len);

    const expected_docs = [_]struct {
        key: []const u8,
        title: []const u8,
    }{
        .{ .key = "prod-alpha", .title = "Alpha" },
        .{ .key = "prod-beta", .title = "Beta" },
        .{ .key = "prod-gamma", .title = "Gamma" },
    };
    for (expected_docs) |expected| {
        const store_key = try internal_keys.documentKeyAlloc(alloc, expected.key);
        defer alloc.free(store_key);
        const value = try store.get(alloc, store_key);
        defer alloc.free(value);
        try std.testing.expect(std.mem.indexOf(u8, value, expected.title) != null);
    }
}

test "file import reports a busy source without waiting for its writer" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const archive_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/locked.afb", .{tmp.sub_path});
    defer alloc.free(archive_path);

    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var writer = try std.Io.Dir.cwd().createFile(io, archive_path, .{ .read = true, .truncate = true });
    defer writer.close(io);
    try writer.writePositionalAll(io, "not-yet-complete", 0);
    try writer.lock(io, .exclusive);
    defer writer.unlock(io);

    var reader = try std.Io.Dir.cwd().openFile(io, archive_path, .{});
    defer reader.close(io);
    var store = try openTestStore(alloc, &tmp);
    defer store.close();
    try std.testing.expectError(
        error.WriterLocked,
        importPortableFile(alloc, &store, io, reader, "not-yet-complete".len),
    );
}

test "file import rejects oversized portable blocks before allocation" {
    const alloc = std.testing.allocator;
    var encoded: ArrayList(u8) = .empty;
    defer encoded.deinit(alloc);
    try backup_codec.writeHeader(&encoded, alloc, .{
        .format_version = backup_codec.legacy_format_version,
        .flags = 0,
        .created_at_ns = 0,
        .backup_id = @splat(0),
        .table_count = 1,
        .shard_count = 1,
    });
    var env: [6]u8 = undefined;
    env[0] = @backingInt(backup_codec.BlockType.document_batch);
    env[1] = 0;
    std.mem.writeInt(u32, env[2..6], backup_codec.max_block_payload_bytes + 1, .little);
    try encoded.appendSlice(alloc, &env);

    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const archive_path = try std.fmt.allocPrint(alloc, ".zig-cache/tmp/{s}/oversized.afb", .{tmp.sub_path});
    defer alloc.free(archive_path);
    var io_impl = std.Io.Threaded.init(alloc, .{});
    defer io_impl.deinit();
    const io = io_impl.io();
    var archive = try std.Io.Dir.cwd().createFile(io, archive_path, .{ .truncate = true });
    try archive.writePositionalAll(io, encoded.items, 0);
    try archive.sync(io);
    archive.close(io);
    archive = try std.Io.Dir.cwd().openFile(io, archive_path, .{});
    defer archive.close(io);

    var store = try openTestStore(alloc, &tmp);
    defer store.close();
    try std.testing.expectError(
        error.BackupBlockTooLarge,
        importPortableFile(alloc, &store, io, archive, encoded.items.len),
    );
}

test "import preflights full portable envelope before mutating destination" {
    const alloc = std.testing.allocator;

    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();

    const store_key = try internal_keys.documentKeyAlloc(alloc, "doc:truncated-import");
    defer alloc.free(store_key);
    try src.putBatch(&.{.{ .key = store_key, .value = "{\"title\":\"must not import\"}" }}, &.{});

    var portable: ArrayList(u8) = .empty;
    defer portable.deinit(alloc);
    try exportPortable(alloc, &src, &portable);
    try std.testing.expect(portable.items.len > backup_codec.header_size);
    const truncated = portable.items[0 .. portable.items.len - 1];

    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(alloc, &tmp_dst);
    defer dst.close();

    try std.testing.expectError(error.InvalidBundleFooter, importPortable(alloc, &dst, truncated));
    try std.testing.expectError(error.NotFound, dst.get(alloc, store_key));
}

test "import preflights logical block payloads before mutating destination" {
    const alloc = std.testing.allocator;

    var portable: ArrayList(u8) = .empty;
    defer portable.deinit(alloc);
    try backup_codec.writeHeader(&portable, alloc, .{
        .format_version = backup_codec.legacy_format_version,
        .flags = 0,
        .created_at_ns = 0,
        .backup_id = @as([16]u8, @splat(0)),
        .table_count = 1,
        .shard_count = 1,
    });

    const good_doc = try backup_codec.encodeDocumentBatch(alloc, &.{
        .{
            .key = "doc:valid-before-malformed",
            .value_flags = 0,
            .value = "{\"title\":\"must not import\"}",
            .timestamp_ns = 0,
        },
    });
    defer alloc.free(good_doc);
    try backup_codec.writeBlock(&portable, alloc, .document_batch, good_doc);

    const malformed_doc_payload = [_]u8{ 1, 0, 0, 0 };
    try backup_codec.writeBlock(&portable, alloc, .document_batch, &malformed_doc_payload);

    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(alloc, &tmp_dst);
    defer dst.close();

    const store_key = try internal_keys.documentKeyAlloc(alloc, "doc:valid-before-malformed");
    defer alloc.free(store_key);
    try std.testing.expectError(error.Truncated, importPortable(alloc, &dst, portable.items));
    try std.testing.expectError(error.NotFound, dst.get(alloc, store_key));
}

test "import preflights durable catalogs before mutating destination" {
    const alloc = std.testing.allocator;
    const required_catalog = try resolver_catalog.serializeCatalog(alloc, &.{.{ .name = "r", .table = "default", .source_artifact = "kg", .resolution_artifact = "resolved", .key_template = "{{ uslug _entity.text }}", .merge_generation = 2, .merge_state_version = 1 }});
    defer alloc.free(required_catalog);
    const cases = [_]struct { key: []const u8, value: []const u8 }{
        .{ .key = "\x00\x00__metadata__:indexes", .value = "not-an-index-catalog" },
        .{ .key = "\x00\x00__metadata__:enrichments", .value = "not-json" },
        .{ .key = "\x00\x00__metadata__:resolvers", .value = "not-json" },
        .{ .key = resolver_catalog.merge_catalog_key, .value = "not-json" },
        .{ .key = resolver_catalog.merge_catalog_key, .value = "[{\"name\":\"orphan\",\"aliases\":[{\"key\":\"a\",\"target\":\"b\"}]}]" },
        .{ .key = "\x00\x00__metadata__:resolvers", .value = required_catalog },
    };
    for (cases) |case| {
        var tmp_src = std.testing.tmpDir(.{});
        defer tmp_src.cleanup();
        var src = try openTestStore(alloc, &tmp_src);
        defer src.close();
        const source_key = try internal_keys.documentKeyAlloc(alloc, "doc:must-not-publish");
        defer alloc.free(source_key);
        try src.putBatch(&.{
            .{ .key = source_key, .value = "{\"title\":\"staged only\"}" },
            .{ .key = case.key, .value = case.value },
        }, &.{});

        var portable: ArrayList(u8) = .empty;
        defer portable.deinit(alloc);
        try exportPortable(alloc, &src, &portable);

        var tmp_dst = std.testing.tmpDir(.{});
        defer tmp_dst.cleanup();
        var dst = try openTestStore(alloc, &tmp_dst);
        defer dst.close();
        const store_key = try internal_keys.documentKeyAlloc(alloc, "doc:must-not-publish");
        defer alloc.free(store_key);

        try std.testing.expectError(error.InvalidMetadataBatch, importPortable(alloc, &dst, portable.items));
        try std.testing.expectError(error.NotFound, dst.get(alloc, store_key));
    }
}

test "export and import documents preserve timestamps" {
    const alloc = std.testing.allocator;

    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();

    const doc_key = "doc:ttl";
    const timestamp_ns: u64 = 1_700_000_000_000_000_123;
    const store_key = try internal_keys.documentKeyAlloc(alloc, doc_key);
    defer alloc.free(store_key);
    const ttl_key = try internal_keys.ttlKeyAlloc(alloc, doc_key);
    defer alloc.free(ttl_key);
    const ttl_value = try timestampValueAlloc(alloc, timestamp_ns);
    defer alloc.free(ttl_value);
    try src.putBatch(&.{
        .{ .key = store_key, .value = "{\"id\":\"doc:ttl\"}" },
        .{ .key = ttl_key, .value = ttl_value },
    }, &.{});

    var out: ArrayList(u8) = .empty;
    defer out.deinit(alloc);
    try exportPortable(alloc, &src, &out);

    var timestamp_inspection = PortableTimestampInspection{
        .alloc = alloc,
        .expected_key = doc_key,
        .expected_timestamp_ns = timestamp_ns,
    };
    try visitPortableBlocks(alloc, out.items, &timestamp_inspection, PortableTimestampInspection.visit);
    try std.testing.expect(timestamp_inspection.found);

    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(alloc, &tmp_dst);
    defer dst.close();
    try importPortable(alloc, &dst, out.items);

    const restored_ttl = try dst.get(alloc, ttl_key);
    defer alloc.free(restored_ttl);
    try std.testing.expectEqual(@as(usize, 8), restored_ttl.len);
    try std.testing.expectEqual(timestamp_ns, std.mem.readInt(u64, restored_ttl[0..8], .little));
}

test "export and import preserves doc identity metadata" {
    const alloc = std.testing.allocator;

    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();

    for ([_][]const u8{ "doc:a", "doc:b" }) |doc_id| {
        const store_key = try internal_keys.documentKeyAlloc(alloc, doc_id);
        defer alloc.free(store_key);
        try src.putBatch(&.{.{ .key = store_key, .value = "{\"body\":\"identity\"}" }}, &.{});
    }

    var initial_identity = std.ArrayListUnmanaged(KVPair).empty;
    defer freeAllocatedKVPairs(alloc, &initial_identity);
    try doc_identity.appendBatchIdentityMetadataAlloc(
        alloc,
        &src,
        7,
        9,
        10,
        &initial_identity,
        &.{ "doc:a", "doc:b" },
        &.{},
        null,
    );
    try src.putBatch(initial_identity.items, &.{});

    var tombstone_identity = std.ArrayListUnmanaged(KVPair).empty;
    defer freeAllocatedKVPairs(alloc, &tombstone_identity);
    var live_deletes_tombstone_identity = std.ArrayListUnmanaged([]u8).empty;
    defer doc_identity.freeIdentityDeleteKeys(alloc, &live_deletes_tombstone_identity);
    try doc_identity.appendBatchIdentityMetadataAlloc(
        alloc,
        &src,
        7,
        9,
        11,
        &tombstone_identity,
        &.{},
        &.{"doc:b"},
        &live_deletes_tombstone_identity,
    );
    try src.putBatch(tombstone_identity.items, live_deletes_tombstone_identity.items);

    var out: ArrayList(u8) = .empty;
    defer out.deinit(alloc);
    try exportPortable(alloc, &src, &out);

    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(alloc, &tmp_dst);
    defer dst.close();
    try importPortable(alloc, &dst, out.items);

    var txn = try dst.beginProbeTxn();
    defer txn.abort();

    const namespace = (try doc_identity.loadNamespaceTxn(&txn)) orelse return error.TestExpectedEqual;
    try std.testing.expect(namespace.eql(.{ .table_id = 7, .shard_id = 9 }));
    try std.testing.expectEqual(@as(?doc_identity.DocOrdinal, 1), try doc_identity.lookupOrdinalTxn(alloc, &txn, "doc:a"));
    try std.testing.expectEqual(@as(?doc_identity.DocOrdinal, 2), try doc_identity.lookupOrdinalTxn(alloc, &txn, "doc:b"));

    const doc_b = (try doc_identity.lookupDocIdTxn(alloc, &txn, 2)) orelse return error.TestExpectedEqual;
    defer alloc.free(doc_b);
    try std.testing.expectEqualStrings("doc:b", doc_b);

    const state_b = (try doc_identity.lookupStateTxn(&txn, 2)) orelse return error.TestExpectedEqual;
    try std.testing.expectEqual(@as(u64, 10), state_b.created_generation);
    try std.testing.expectEqual(@as(u64, 11), state_b.deleted_generation.?);
    try std.testing.expectEqual(@as(?doc_identity.DocOrdinal, 2), try doc_identity.lookupCanonicalOrdinalTxn(&txn, state_b.canonical_doc_id));

    const stats = try doc_identity.fullStatsFromStore(&dst);
    try std.testing.expectEqual(@as(doc_identity.DocOrdinal, 3), stats.next_ordinal);
    try std.testing.expectEqual(@as(u64, 2), stats.allocated_ordinals);
    try std.testing.expectEqual(@as(u64, 1), stats.live_ordinals);
    try std.testing.expectEqual(@as(u64, 1), stats.tombstone_ordinals);
}

test "export and import preserves portable schema and catalog metadata" {
    const alloc = std.testing.allocator;

    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();

    const public_schema = "{\"version\":1}";
    var parsed_schema = try public_table_schema.parseValidatedTableSchema(alloc, public_schema);
    defer parsed_schema.deinit(alloc);
    const derived_schema = try public_table_schema.deriveRuntimeTableSchema(alloc, parsed_schema);
    defer storage_schema.freeSchema(alloc, derived_schema);
    const runtime_schema = try storage_schema.serializeSchema(alloc, derived_schema);
    defer alloc.free(runtime_schema);
    var empty_index_catalog: [12]u8 = undefined;
    @memcpy(empty_index_catalog[0..4], "AIDX");
    std.mem.writeInt(u32, empty_index_catalog[4..8], 2, .little);
    std.mem.writeInt(u32, empty_index_catalog[8..12], 0, .little);
    const portable_entries = [_]KVPair{
        .{ .key = "\x00\x00__metadata__:schema_json", .value = public_schema },
        .{ .key = "\x00\x00__metadata__:schema", .value = runtime_schema },
        .{ .key = "\x00\x00__metadata__:schema_v1", .value = runtime_schema },
        .{ .key = "\x00\x00__metadata__:indexes", .value = &empty_index_catalog },
        .{ .key = "\x00\x00__metadata__:enrichments", .value = "[]" },
        .{ .key = @import("db/catalog/enrichment_execution.zig").key, .value = "{\"version\":1,\"rows\":[]}" },
        .{ .key = "\x00\x00__metadata__:resolvers", .value = "[]" },
    };
    try src.putBatch(&portable_entries, &.{});
    try src.putBatch(&.{.{ .key = "\x00\x00__metadata__:text_field_analyzers:ft", .value = "{}" }}, &.{});

    var out: ArrayList(u8) = .empty;
    defer out.deinit(alloc);
    try exportPortable(alloc, &src, &out);

    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(alloc, &tmp_dst);
    defer dst.close();
    try importPortable(alloc, &dst, out.items);

    for (portable_entries) |entry| {
        const restored = try dst.get(alloc, entry.key);
        defer alloc.free(restored);
        try std.testing.expectEqualStrings(entry.value, restored);
    }
    try std.testing.expectError(error.NotFound, dst.get(alloc, "\x00\x00__metadata__:text_field_analyzers:ft"));
}

test "import rejects doc identity metadata with invalid canonical ids" {
    const alloc = std.testing.allocator;

    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();

    const doc_id = "doc:corrupt";
    const store_key = try internal_keys.documentKeyAlloc(alloc, doc_id);
    defer alloc.free(store_key);
    try src.putBatch(&.{.{ .key = store_key, .value = "{\"body\":\"identity\"}" }}, &.{});

    var identity_writes = std.ArrayListUnmanaged(KVPair).empty;
    defer freeAllocatedKVPairs(alloc, &identity_writes);
    try doc_identity.appendBatchIdentityMetadataAlloc(
        alloc,
        &src,
        7,
        9,
        10,
        &identity_writes,
        &.{doc_id},
        &.{},
        null,
    );
    try src.putBatch(identity_writes.items, &.{});

    const state_key = internal_keys.identityOrdinalStateKey(1);
    var corrupt_state: [25]u8 = undefined;
    std.mem.writeInt(u64, corrupt_state[0..8], 0xdead_beef, .big);
    std.mem.writeInt(u64, corrupt_state[8..16], 10, .big);
    corrupt_state[16] = 0;
    @memset(corrupt_state[17..25], 0);
    try src.putBatch(&.{.{ .key = state_key[0..], .value = corrupt_state[0..] }}, &.{});

    var out: ArrayList(u8) = .empty;
    defer out.deinit(alloc);
    try exportPortable(alloc, &src, &out);

    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(alloc, &tmp_dst);
    defer dst.close();
    try std.testing.expectError(error.InvalidDocIdentity, importPortable(alloc, &dst, out.items));
}

test "import rejects doc identity namespace mismatch unless preserving existing namespace" {
    const alloc = std.testing.allocator;

    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();

    const source_namespace = doc_identity.Namespace{ .table_id = 17, .shard_id = 1701, .range_id = 17001 };
    const target_namespace = doc_identity.Namespace{ .table_id = 17, .shard_id = 1702, .range_id = 17002 };
    const doc_id = "doc:portable-identity";
    const store_key = try internal_keys.documentKeyAlloc(alloc, doc_id);
    defer alloc.free(store_key);
    try src.putBatch(&.{.{ .key = store_key, .value = "{\"body\":\"identity\"}" }}, &.{});

    var identity_writes = std.ArrayListUnmanaged(KVPair).empty;
    defer freeAllocatedKVPairs(alloc, &identity_writes);
    try doc_identity.appendBatchIdentityMetadataForNamespaceAlloc(
        alloc,
        &src,
        source_namespace,
        10,
        &identity_writes,
        &.{doc_id},
        &.{},
        null,
    );
    try src.putBatch(identity_writes.items, &.{});

    var out: ArrayList(u8) = .empty;
    defer out.deinit(alloc);
    try exportPortable(alloc, &src, &out);

    {
        var tmp_dst = std.testing.tmpDir(.{});
        defer tmp_dst.cleanup();
        var dst = try openTestStore(alloc, &tmp_dst);
        defer dst.close();
        try std.testing.expectError(error.IdentityNamespaceMismatch, importPortableWithOptions(alloc, &dst, out.items, .{
            .identity_namespace = target_namespace,
        }));
    }

    {
        var tmp_dst = std.testing.tmpDir(.{});
        defer tmp_dst.cleanup();
        var dst = try openTestStore(alloc, &tmp_dst);
        defer dst.close();
        try importPortableWithOptions(alloc, &dst, out.items, .{
            .identity_namespace = target_namespace,
            .prefer_existing_identity_namespace = true,
        });
        const restored_namespace = (try doc_identity.loadNamespaceFromStore(&dst)) orelse return error.TestExpectedEqual;
        try std.testing.expect(restored_namespace.eql(source_namespace));
    }
}

test "online direct vector portable fallback preserves dense dimensions above u16 exactly" {
    const alloc = std.testing.allocator;
    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();
    const key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "row", "historical");
    defer alloc.free(key);
    const vectors = try alloc.alloc(f32, @as(usize, std.math.maxInt(u16)) + 1);
    defer alloc.free(vectors);
    @memset(vectors, 2);
    const value = try enrichment_artifact_codec.encodeDenseEmbeddingAlloc(alloc, 99, vectors);
    defer alloc.free(value);
    try src.put(key, value);
    var archive: ArrayList(u8) = .empty;
    defer archive.deinit(alloc);
    try exportPortable(alloc, &src, &archive);
    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(alloc, &tmp_dst);
    defer dst.close();
    try importPortable(alloc, &dst, archive.items);
    const restored = try dst.get(alloc, key);
    defer alloc.free(restored);
    try std.testing.expectEqualSlices(u8, value, restored);
}

test "ordered artifact inventory portable backup preserves authored dense and sparse origin and seeded vectors" {
    const alloc = std.testing.allocator;
    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();
    const dense_key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "row", "dense");
    defer alloc.free(dense_key);
    const sparse_key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "row", "sparse");
    defer alloc.free(sparse_key);
    const dense = try enrichment_artifact_codec.encodeAuthoredDenseEmbeddingAlloc(alloc, &.{ 1, 2 });
    defer alloc.free(dense);
    const sparse = try enrichment_artifact_codec.encodeAuthoredSparseEmbeddingAlloc(alloc, &.{ 3, 8 }, &.{ 1, 2 });
    defer alloc.free(sparse);
    const seeded_key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "row", "seeded");
    defer alloc.free(seeded_key);
    const seeded = try enrichment_artifact_codec.encodeSeededDenseEmbeddingAlloc(alloc, 42, &.{ 3, 4 });
    defer alloc.free(seeded);
    try src.putBatch(&.{
        .{ .key = dense_key, .value = dense },
        .{ .key = sparse_key, .value = sparse },
        .{ .key = seeded_key, .value = seeded },
    }, &.{});
    var archive: ArrayList(u8) = .empty;
    defer archive.deinit(alloc);
    try exportPortable(alloc, &src, &archive);
    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(alloc, &tmp_dst);
    defer dst.close();
    try importPortable(alloc, &dst, archive.items);
    for ([_][]const u8{ dense_key, sparse_key, seeded_key }, [_][]const u8{ dense, sparse, seeded }) |key, expected| {
        const restored = try dst.get(alloc, key);
        defer alloc.free(restored);
        try std.testing.expectEqualSlices(u8, expected, restored);
    }
}

test "portable backup export releases partial key and value copies" {
    const Case = struct {
        fn run(alloc: Allocator) !void {
            var batch: std.ArrayListUnmanaged(backup_codec.KeyValueEntry) = .empty;
            defer deinitKeyValueBatch(alloc, &batch);
            try appendKeyValueCopy(alloc, &batch, "first", "metadata");
            try appendKeyValueCopy(alloc, &batch, "second", "identity");
        }
    };
    try std.testing.checkAllAllocationFailures(std.testing.allocator, Case.run, .{});
}

test "portable backup staging binds compact dense and sparse vectors that precede documents" {
    const a = std.testing.allocator;
    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(a, &tmp_src);
    defer src.close();
    const doc = try internal_keys.documentKeyAlloc(a, "row");
    defer a.free(doc);
    const dense = try internal_keys.embeddingArtifactKeyForDocumentAlloc(a, "row", "dense");
    defer a.free(dense);
    const sparse = try internal_keys.embeddingArtifactKeyForDocumentAlloc(a, "row", "sparse");
    defer a.free(sparse);
    const vector = try enrichment_artifact_codec.encodeDenseEmbeddingAlloc(a, null, &.{ 2, 3 });
    defer a.free(vector);
    const terms = try enrichment_artifact_codec.encodeSparseEmbeddingAlloc(a, null, &.{3}, &.{1});
    defer a.free(terms);
    try src.putBatch(&.{
        .{ .key = doc, .value = "{\"title\":\"Example\"}" },
        .{ .key = dense, .value = vector },
        .{ .key = sparse, .value = terms },
    }, &.{});

    // Model the independent 4 MiB flushes without a multi-megabyte fixture.
    // Change only logical order, leaving each physical object and digest intact.
    var bytes: ArrayList(u8) = .empty;
    defer bytes.deinit(a);
    try exportPortable(a, &src, &bytes);
    var raw = backup_codec.SliceReader.init(bytes.items);
    _ = try raw.readHeader();
    const block = try raw.readBlock(a);
    defer a.free(block.payload);
    var manifest = try backup_bundle.parseManifest(a, block.payload);
    defer manifest.deinit();
    const objects = try a.dupe(backup_bundle.ObjectDescriptor, manifest.value.objects);
    defer a.free(objects);
    manifest.value.objects = objects;
    const row = for (objects, 0..) |object, i| {
        if (std.mem.eql(u8, object.role, "document_batch")) break i;
    } else return error.MissingDocumentBatch;
    for (row..row + 2) |i| {
        std.mem.swap(backup_bundle.ObjectDescriptor, &objects[i], &objects[i + 1]);
        std.mem.swap([]const u8, &objects[i].logical_path, &objects[i + 1].logical_path);
    }
    try std.testing.expectEqualStrings("embedding_batch", objects[row].role);
    try std.testing.expectEqualStrings("sparse_batch", objects[row + 1].role);
    const encoded = try backup_bundle.encodeManifestAlloc(a, manifest.value);
    defer a.free(encoded);
    var framing: ArrayList(u8) = .empty;
    defer framing.deinit(a);
    try backup_codec.writeBlock(&framing, a, .bundle_manifest, encoded);
    try std.testing.expectEqual(raw.pos - backup_codec.header_size, framing.items.len);
    @memcpy(bytes.items[backup_codec.header_size..raw.pos], framing.items);

    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(a, &tmp_dst);
    defer dst.close();
    try importPortableWithOptions(a, &dst, bytes.items, .{
        .unpublished_staging = true,
        .embedding_source_fields = &.{
            .{ .index_name = "dense", .field_name = "title" },
            .{ .index_name = "sparse", .field_name = "title" },
        },
    });
    for ([_][]const u8{ dense, sparse }) |key| {
        const restored = try dst.get(a, key);
        defer a.free(restored);
        try std.testing.expectEqual(enrichment_artifact_codec.hashSource("Example"), try enrichment_artifact_codec.sourceHash(restored));
    }
}

test "portable embedding imports release partially prepared writes" {
    const a = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var store = try openTestStore(a, &tmp);
    defer store.close();
    const dense = try backup_codec.encodeEmbeddingBatch(a, "dense", 2, &.{
        .{ .doc_key = "first", .hash_id = 1, .vector = &.{ 1, 2 } },
        .{ .doc_key = "last", .hash_id = 2, .vector = &.{ 3, 4 } },
    });
    defer a.free(dense);
    const sparse = try backup_codec.encodeSparseBatch(a, "sparse", &.{
        .{ .doc_key = "first", .hash_id = 1, .indices = &.{2}, .values = &.{1} },
        .{ .doc_key = "last", .hash_id = 2, .indices = &.{ 1, 4 }, .values = &.{ 2, 3 } },
    });
    defer a.free(sparse);
    const key = try internal_keys.documentKeyAlloc(a, "first");
    defer a.free(key);
    try store.put(key,
        \\{"unrelated":[{"text":"ignore"}],"ti\u0074le":"a\nb"}
    );
    const last = try internal_keys.documentKeyAlloc(a, "last");
    defer a.free(last);
    try store.put(last,
        \\{"title":"plain","unrelated":[1,2,3]}
    );
    const fields = [_]ImportOptions.EmbeddingSourceField{
        .{ .index_name = "dense", .field_name = "title" },
        .{ .index_name = "sparse", .field_name = "title" },
    };
    try std.testing.checkAllAllocationFailures(a, importVectorBatch, .{ .embedding_batch, &store, dense, &fields });
    try std.testing.checkAllAllocationFailures(a, importVectorBatch, .{ .sparse_batch, &store, sparse, &fields });
    for (fields) |field| {
        for ([_][]const u8{ "first", "last" }, [_][]const u8{ "a\nb", "plain" }) |doc, text| {
            const artifact = try internal_keys.embeddingArtifactKeyForDocumentAlloc(a, doc, field.index_name);
            defer a.free(artifact);
            const raw = try store.get(a, artifact);
            defer a.free(raw);
            try std.testing.expectEqual(@as(?u64, enrichment_artifact_codec.hashSource(text)), try enrichment_artifact_codec.sourceHash(raw));
        }
    }
}

test "export and import embeddings round trip" {
    const alloc = std.testing.allocator;

    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();

    // Write a document
    const doc_store_key = try internal_keys.documentKeyAlloc(alloc, "emb-doc");
    defer alloc.free(doc_store_key);
    try src.putBatch(&.{.{ .key = doc_store_key, .value = "{\"id\":\"emb-doc\"}" }}, &.{});

    // Write an embedding artifact (JSON value)
    const emb_key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "emb-doc", "my_index");
    defer alloc.free(emb_key);
    const emb_val = "{\"dims\":4,\"vector\":[0.1,0.2,0.3,0.4]}";
    try src.putBatch(&.{.{ .key = emb_key, .value = emb_val }}, &.{});

    // Export
    var out: ArrayList(u8) = .empty;
    defer out.deinit(alloc);
    try exportPortable(alloc, &src, &out);

    // Import into fresh store
    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(alloc, &tmp_dst);
    defer dst.close();
    try importPortable(alloc, &dst, out.items);

    // Verify document
    {
        const val = try dst.get(alloc, doc_store_key);
        defer alloc.free(val);
        try std.testing.expectEqualStrings("{\"id\":\"emb-doc\"}", val);
    }

    // Verify embedding
    {
        const restored_key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "emb-doc", "my_index");
        defer alloc.free(restored_key);
        const val = try dst.get(alloc, restored_key);
        defer alloc.free(val);

        const vector = try enrichment_artifact_codec.decodeDenseEmbeddingAlloc(alloc, val);
        defer alloc.free(vector);
        try std.testing.expectEqual(@as(usize, 4), vector.len);
        try std.testing.expectApproxEqAbs(@as(f32, 0.1), vector[0], 1e-6);
        try std.testing.expectApproxEqAbs(@as(f32, 0.4), vector[3], 1e-6);
    }
}

test "export and import sparse embeddings round trip" {
    const alloc = std.testing.allocator;

    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();

    const doc_store_key = try internal_keys.documentKeyAlloc(alloc, "sparse-doc");
    defer alloc.free(doc_store_key);
    try src.putBatch(&.{.{ .key = doc_store_key, .value = "{\"id\":\"sparse-doc\",\"body\":\"alpha beta\"}" }}, &.{});

    const sparse_key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(alloc, "sparse-doc", "sparse_idx");
    defer alloc.free(sparse_key);
    const sparse_val = try enrichment_artifact_codec.encodeSparseEmbeddingAlloc(
        alloc,
        null,
        &.{ 2, 9, 17 },
        &.{ 0.5, 1.25, 0.75 },
    );
    defer alloc.free(sparse_val);
    try src.putBatch(&.{.{ .key = sparse_key, .value = sparse_val }}, &.{});

    var out: ArrayList(u8) = .empty;
    defer out.deinit(alloc);
    try exportPortable(alloc, &src, &out);

    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(alloc, &tmp_dst);
    defer dst.close();
    try importPortable(alloc, &dst, out.items);

    const val = try dst.get(alloc, sparse_key);
    defer alloc.free(val);

    var decoded = try enrichment_artifact_codec.decodeSparseEmbeddingAlloc(alloc, val);
    defer decoded.deinit(alloc);
    try std.testing.expectEqualSlices(u32, &.{ 2, 9, 17 }, decoded.indices);
    try std.testing.expectEqual(@as(usize, 3), decoded.values.len);
    try std.testing.expectApproxEqAbs(@as(f32, 0.5), decoded.values[0], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 1.25), decoded.values[1], 1e-6);
    try std.testing.expectApproxEqAbs(@as(f32, 0.75), decoded.values[2], 1e-6);
}

test "export and import graph edge artifacts round trip with arbitrary ids" {
    const alloc = std.testing.allocator;

    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();

    // Write source and target documents
    const source_doc = "alice\x00:i:\xff";
    const target_doc = "\x00bob:out:\xff";
    for ([_][]const u8{ source_doc, target_doc }) |dk| {
        const store_key = try internal_keys.documentKeyAlloc(alloc, dk);
        defer alloc.free(store_key);
        try src.putBatch(&.{.{ .key = store_key, .value = "{}" }}, &.{});
    }

    const edge_key = try internal_keys.graphEdgeArtifactKeyAlloc(alloc, source_doc, "social\x00idx", "follows:fast", target_doc);
    defer alloc.free(edge_key);
    const edge_val = try enrichment_artifact_codec.encodeGraphEdgeAlloc(alloc, null, 1, 2.5, 11, 22, "{\"ok\":true}");
    defer alloc.free(edge_val);
    try src.putBatch(&.{.{ .key = edge_key, .value = edge_val }}, &.{});

    // Export
    var out: ArrayList(u8) = .empty;
    defer out.deinit(alloc);
    try exportPortable(alloc, &src, &out);
    {
        var reader = backup_codec.SliceReader.init(out.items);
        _ = try reader.readHeader();
        const block = try reader.readBlock(alloc);
        defer alloc.free(block.payload);
        var manifest = try backup_bundle.parseManifest(alloc, block.payload);
        defer manifest.deinit();
        try std.testing.expectEqual(@as(u32, 2), manifest.value.compatibility.min_afb_reader);
    }

    // Import into fresh store
    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(alloc, &tmp_dst);
    defer dst.close();
    try importPortable(alloc, &dst, out.items);

    // Verify edge restored under the structured graph artifact key, not a colon key.
    {
        const restored_edge_key = try internal_keys.graphEdgeArtifactKeyAlloc(alloc, source_doc, "social\x00idx", "follows:fast", target_doc);
        defer alloc.free(restored_edge_key);
        const val = try dst.get(alloc, restored_edge_key);
        defer alloc.free(val);
        var decoded = try enrichment_artifact_codec.decodeGraphEdgeAlloc(alloc, val);
        defer decoded.deinit(alloc);
        try std.testing.expect(enrichment_artifact_codec.isPortableUnboundGraphEdge(val));
        try std.testing.expectEqual(@as(u64, 0), decoded.generation);
        try std.testing.expectApproxEqAbs(@as(f64, 2.5), decoded.weight, 0.001);
        try std.testing.expectEqual(@as(u64, 11), decoded.created_at);
        try std.testing.expectEqual(@as(u64, 22), decoded.updated_at);
        try std.testing.expectEqualStrings("{\"ok\":true}", decoded.metadata_json);
    }
}

test "export and import chunk artifacts round trip with public artifact ids" {
    const alloc = std.testing.allocator;

    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();

    const doc_key = "doc:chunk-source";
    const chunk_key = try internal_keys.chunkArtifactKeyAlloc(alloc, doc_key, "body_chunks_v1", 7);
    defer alloc.free(chunk_key);
    const unit_chunk_key = try internal_keys.documentUnitChunkArtifactKeyAlloc(alloc, doc_key, "asset_chunks_v1", "unit:alpha", 3);
    defer alloc.free(unit_chunk_key);
    const chunk_value = "{\"body\":\"chunk seven\",\"_chunk_id\":7}";
    const unit_chunk_value = "{\"body\":\"unit chunk three\",\"_chunk_id\":3}";

    try src.putBatch(&.{
        .{ .key = chunk_key, .value = chunk_value },
        .{ .key = unit_chunk_key, .value = unit_chunk_value },
    }, &.{});

    var out: ArrayList(u8) = .empty;
    defer out.deinit(alloc);
    try exportPortable(alloc, &src, &out);

    var batch_inspection = PortableBatchInspection{
        .alloc = alloc,
        .expected_type = .chunk_batch,
        .expected_prefix = "af1:chunk:",
    };
    try visitPortableBlocks(alloc, out.items, &batch_inspection, PortableBatchInspection.visit);
    try std.testing.expectEqual(@as(usize, 2), batch_inspection.observed_count);

    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(alloc, &tmp_dst);
    defer dst.close();
    try importPortable(alloc, &dst, out.items);

    const restored_chunk = try dst.get(alloc, chunk_key);
    defer alloc.free(restored_chunk);
    try std.testing.expectEqualStrings(chunk_value, restored_chunk);

    const restored_unit_chunk = try dst.get(alloc, unit_chunk_key);
    defer alloc.free(restored_unit_chunk);
    try std.testing.expectEqualStrings(unit_chunk_value, restored_unit_chunk);
}

test "export and import asset artifacts round trip with public artifact ids" {
    const alloc = std.testing.allocator;

    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();

    const doc_key = "doc:asset-source";
    const asset_key = try internal_keys.artifactNamedPrefixAlloc(alloc, doc_key, "asset", "document_units_v1");
    defer alloc.free(asset_key);
    const unit_asset_key = try internal_keys.documentUnitArtifactKeyAlloc(alloc, doc_key, "document_units_v1", "page:000001");
    defer alloc.free(unit_asset_key);
    const asset_value = "{\"units\":[\"page:000001\"]}";
    const unit_asset_value = "{\"text\":\"page one text\",\"page\":1}";

    try src.putBatch(&.{
        .{ .key = asset_key, .value = asset_value },
        .{ .key = unit_asset_key, .value = unit_asset_value },
    }, &.{});

    var out: ArrayList(u8) = .empty;
    defer out.deinit(alloc);
    try exportPortable(alloc, &src, &out);

    var batch_inspection = PortableBatchInspection{
        .alloc = alloc,
        .expected_type = .artifact_batch,
        .expected_prefix = "af1:asset:",
    };
    try visitPortableBlocks(alloc, out.items, &batch_inspection, PortableBatchInspection.visit);
    try std.testing.expectEqual(@as(usize, 2), batch_inspection.observed_count);

    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(alloc, &tmp_dst);
    defer dst.close();
    try importPortable(alloc, &dst, out.items);

    const restored_asset = try dst.get(alloc, asset_key);
    defer alloc.free(restored_asset);
    try std.testing.expectEqualStrings(asset_value, restored_asset);

    const restored_unit_asset = try dst.get(alloc, unit_asset_key);
    defer alloc.free(restored_unit_asset);
    try std.testing.expectEqualStrings(unit_asset_value, restored_unit_asset);
}

test "portable artifact batch borrows large values and rejects an invalid final entry atomically" {
    const alloc = std.testing.allocator;
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var store = try openTestStore(alloc, &tmp);
    defer store.close();

    const key = try internal_keys.artifactNamedPrefixAlloc(alloc, "doc:source", "asset", "report");
    defer alloc.free(key);
    var ref = (try artifact_ids.decodeArtifactRefAlloc(alloc, key)).?;
    defer ref.deinit(alloc);
    const public_key = try artifact_ids.artifactPublicIdAlloc(alloc, ref);
    defer alloc.free(public_key);
    const value = try alloc.alloc(u8, 128 * 1024);
    defer alloc.free(value);
    @memset(value, 0xa5);
    const valid: backup_codec.KeyValueEntry = .{ .key = public_key, .value = value };
    const invalid = try backup_codec.encodeKeyValueBatch(alloc, &.{ valid, .{ .key = "invalid", .value = "" } });
    defer alloc.free(invalid);
    const payload = try backup_codec.encodeKeyValueBatch(alloc, &.{valid});
    defer alloc.free(payload);

    var bounded = @import("test_allocator.zig").BoundedAllocator.init(alloc, 8 * 1024);
    defer std.testing.expectEqual(@as(usize, 0), bounded.deinit()) catch unreachable;
    const work = bounded.allocator();
    try std.testing.expectError(error.InvalidBackupRequest, importMappedArtifactBatch(work, &store, invalid, .artifact_batch));
    try std.testing.expectError(error.NotFound, store.get(alloc, key));
    try importMappedArtifactBatch(work, &store, payload, .artifact_batch);
    const restored = try store.get(alloc, key);
    defer alloc.free(restored);
    try std.testing.expectEqualSlices(u8, value, restored);
}

test "export and import resolution artifacts round trip with public artifact ids" {
    const alloc = std.testing.allocator;

    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();

    const resolution_key = try internal_keys.resolutionArtifactKeyAlloc(alloc, "doc:mention-source", "people_resolver_v1");
    defer alloc.free(resolution_key);
    const resolution_value =
        \\{"mentions":[{"text":"Ada","entity_id":"entity:ada","confidence":0.98}]}
    ;

    try src.putBatch(&.{.{ .key = resolution_key, .value = resolution_value }}, &.{});

    var out: ArrayList(u8) = .empty;
    defer out.deinit(alloc);
    try exportPortable(alloc, &src, &out);

    var batch_inspection = PortableBatchInspection{
        .alloc = alloc,
        .expected_type = .resolution_batch,
        .expected_prefix = resolution_public_id_prefix,
    };
    try visitPortableBlocks(alloc, out.items, &batch_inspection, PortableBatchInspection.visit);
    try std.testing.expectEqual(@as(usize, 1), batch_inspection.observed_count);

    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(alloc, &tmp_dst);
    defer dst.close();
    try importPortable(alloc, &dst, out.items);

    const restored_resolution = try dst.get(alloc, resolution_key);
    defer alloc.free(restored_resolution);
    try std.testing.expectEqualStrings(resolution_value, restored_resolution);
}

test "export skips derived data" {
    const alloc = std.testing.allocator;

    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();

    // Write a document
    const doc_key = try internal_keys.documentKeyAlloc(alloc, "skip-doc");
    defer alloc.free(doc_key);
    try src.putBatch(&.{.{ .key = doc_key, .value = "{\"id\":\"skip-doc\"}" }}, &.{});

    // Write a summary artifact (should be skipped)
    const summary_key = try internal_keys.artifactNamedPrefixAlloc(alloc, "skip-doc", "summary", "my_summary");
    defer alloc.free(summary_key);
    try src.putBatch(&.{.{ .key = summary_key, .value = "some summary text" }}, &.{});

    // Write an incoming edge (should be skipped)
    var edge_buf: [256]u8 = undefined;
    const rev_key = KeyEncoder.makeReverseEdgeKey(&edge_buf, "skip-doc", "social", "follows", "other");
    try src.putBatch(&.{.{ .key = rev_key, .value = "{}" }}, &.{});

    // Export
    var out: ArrayList(u8) = .empty;
    defer out.deinit(alloc);
    try exportPortable(alloc, &src, &out);

    // Import into fresh store
    var tmp_dst = std.testing.tmpDir(.{});
    defer tmp_dst.cleanup();
    var dst = try openTestStore(alloc, &tmp_dst);
    defer dst.close();
    try importPortable(alloc, &dst, out.items);

    // Document should exist
    {
        const val = try dst.get(alloc, doc_key);
        defer alloc.free(val);
        try std.testing.expectEqualStrings("{\"id\":\"skip-doc\"}", val);
    }

    // Summary should NOT exist
    {
        const val = dst.get(alloc, summary_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        try std.testing.expectEqual(null, val);
    }

    // Incoming edge should NOT exist
    {
        const val = dst.get(alloc, rev_key) catch |err| switch (err) {
            error.NotFound => null,
            else => return err,
        };
        try std.testing.expectEqual(null, val);
    }
}

test "portable backup retains producer inputs and bound vectors without copying receipts" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const b = arena.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var src = try openTestStore(a, &tmp);
    defer src.close();
    const doc = "a\x00b";
    const parent = try internal_keys.documentUnitChunkArtifactKeyAlloc(b, doc, "chunks", "unit\x00id", 7);
    const window = try internal_keys.mediaWindowKeyAlloc(b, parent, 3);
    const scalar = try seed_records.encodeAlloc(b, @splat(3), &.{});
    const unit = try seed_records.encodeUnitRecordAlloc(b, .{ .chunker_json = "", .chunk_size = 8, .chunk_overlap = 0 }, &.{});
    const staged = try seed_records.encodeVectorsAlloc(b, seed_records.chunkRecordDigest(scalar), null, 2, &.{
        .{ .chunk_id = 1, .window_index = null, .vector = try b.dupe(f32, &.{ 1, 0 }) },
    });
    const dense = try enrichment_artifact_codec.encodeSeededDenseEmbeddingAlloc(b, 5, &.{ 1, 2 });
    const sparse = try enrichment_artifact_codec.encodeSparseEmbeddingAlloc(b, 8, &.{ 3, 1 }, &.{ 4, 5 });
    const epoch = reprocess_intent.encode("{}", 3);
    const writes = [_]KVPair{
        .{ .key = try seed_records.keyAlloc(b, doc, "chunks"), .value = scalar },
        .{ .key = try seed_records.unitKeyAlloc(b, doc, "units"), .value = unit },
        .{ .key = try seed_records.vectorsKeyAlloc(b, doc, "dense"), .value = staged },
        .{ .key = try seed_records.extractionKeyAlloc(b, doc, "pages"), .value = try seed_records.encodeExtractionBindingAlloc(b, "url", "{}", "seed-id") },
        .{ .key = try seed_records.partialExtractionKeyAlloc(b, doc, "pdf"), .value = try seed_records.encodePartialExtractionAlloc(b, "url", "{}", "{\"units\":[]}") },
        .{ .key = try reprocess_intent.embeddingKeyAlloc(b, doc, "dense"), .value = &epoch },
        .{ .key = try internal_keys.derivedEmbeddingArtifactKeyAlloc(b, window, "v\x00s"), .value = dense },
        .{ .key = try internal_keys.derivedEmbeddingArtifactKeyAlloc(b, parent, "sparse"), .value = sparse },
        .{ .key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(b, doc, "direct"), .value = sparse },
    };
    const receipt = try reprocess_intent.receiptKeyAlloc(b, doc, "pages");
    const generated = try internal_keys.derivedEmbeddingArtifactKeyAlloc(b, parent, "generated");
    try src.putBatch(&writes, &.{});
    try src.putBatch(&.{
        .{ .key = receipt, .value = &reprocess_intent.newReceipt(&epoch) },
        .{ .key = generated, .value = try enrichment_artifact_codec.encodeDenseEmbeddingAlloc(b, 3, &.{ 7, 2 }) },
    }, &.{});
    var out: ArrayList(u8) = .empty;
    defer out.deinit(a);
    try exportPortable(a, &src, &out);
    try validatePortable(a, out.items);
    var reader = backup_codec.SliceReader.init(out.items);
    _ = try reader.readHeader();
    const block = try reader.readBlock(a);
    defer a.free(block.payload);
    var manifest = try backup_bundle.parseManifest(a, block.payload);
    defer manifest.deinit();
    try std.testing.expectEqual(backup_bundle.producer_input_reader_version, manifest.value.compatibility.min_afb_reader);
    manifest.value.compatibility.min_afb_reader -= 1;
    try std.testing.expectError(error.InvalidBackupManifest, backup_bundle.validateManifest(manifest.value));

    for ([_]bool{ false, true }) |staging| {
        var target = std.testing.tmpDir(.{});
        defer target.cleanup();
        var dst = try openTestStore(a, &target);
        defer dst.close();
        try importPortableWithOptions(a, &dst, out.items, .{ .unpublished_staging = staging });
        for (writes) |row| try std.testing.expectEqualSlices(u8, row.value, try dst.get(b, row.key));
        try std.testing.expectError(error.NotFound, dst.get(b, receipt));
        try std.testing.expectError(error.NotFound, dst.get(b, generated));
    }
}

test "portable backup rejects unrelated producer keys and malformed inputs before writing" {
    const a = std.testing.allocator;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const b = arena.allocator();
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    var dst = try openTestStore(a, &tmp);
    defer dst.close();
    const seed: backup_codec.KeyValueEntry = .{
        .key = try seed_records.keyAlloc(b, "doc", "chunks"),
        .value = try seed_records.encodeAlloc(b, @splat(3), &.{}),
    };
    const derived = try internal_keys.derivedEmbeddingArtifactKeyAlloc(b, try internal_keys.chunkArtifactKeyAlloc(b, "doc", "chunks", 0), "dense");
    const dense = try enrichment_artifact_codec.encodeSeededDenseEmbeddingAlloc(b, 5, &.{ 1, 2 });
    const epoch = reprocess_intent.encode("{}", 2);
    const marker_key = try seed_records.assetKeyAlloc(b, "doc", "summary");
    const state_key = try assetInputStateKey(b, marker_key, seed_records.assetMarkerName(marker_key).?);
    const state: [32]u8 = @splat(7);
    const digest = seed_records.assetStateDigest(&state);
    const marker: backup_codec.KeyValueEntry = .{ .key = marker_key, .value = &digest };
    const state_entry: backup_codec.KeyValueEntry = .{ .key = state_key, .value = &state };
    for ([_]backup_codec.KeyValueEntry{
        .{ .key = try seed_records.assetKeyAlloc(b, "doc", "_privacy_document"), .value = &digest },
        .{ .key = try seed_records.assetKeyAlloc(b, "other", "summary"), .value = &digest },
        .{ .key = marker_key, .value = &state },
    }) |invalid| {
        const pair = try backup_codec.encodeKeyValueBatch(b, &.{ invalid, state_entry });
        try std.testing.expectError(error.InvalidBackupRequest, importProducerInputs(a, &dst, pair));
        try std.testing.expectError(error.NotFound, dst.get(b, state_key));
    }
    const foreign = try internal_keys.documentUnitArtifactKeyAlloc(b, "other", "summary", "page");
    const foreign_chunk = try internal_keys.documentUnitChunkArtifactKeyAlloc(b, "other", "pages", "page", 1);
    for ([_]backup_codec.KeyValueEntry{
        marker,
        state_entry,
        .{ .key = state_key, .value = try std.json.Stringify.valueAlloc(b, .{ .kind = "document_extraction_state_v1", .unit_keys = &[_][]const u8{foreign} }, .{}) },
        .{ .key = state_key, .value = try std.json.Stringify.valueAlloc(b, .{ .kind = "document_extraction_state_v1", .unit_keys = [_][]const u8{}, .chunk_keys = &[_][]const u8{foreign_chunk} }, .{}) },
        .{ .key = try internal_keys.documentKeyAlloc(b, "doc"), .value = "{}" },
        .{ .key = &internal_keys.identity_namespace_key, .value = "bad" },
        .{ .key = try reprocess_intent.receiptKeyAlloc(b, "doc", "pages"), .value = &reprocess_intent.newReceipt(&epoch) },
        .{ .key = try reprocess_intent.embeddingKeyAlloc(b, "doc", "dense"), .value = "bad" },
        .{ .key = try seed_records.vectorsKeyAlloc(b, "doc", "v"), .value = seed.value },
        .{ .key = try std.mem.concat(b, u8, &.{ seed.key, "tail" }), .value = seed.value },
        .{ .key = seed.key, .value = seed.value[0 .. seed.value.len - 1] },
        .{ .key = derived, .value = try enrichment_artifact_codec.encodeDenseEmbeddingAlloc(b, 2, &.{ 1, 2 }) },
        .{ .key = derived, .value = try enrichment_artifact_codec.encodeSeededDenseEmbeddingAlloc(b, 2, &.{std.math.inf(f32)}) },
        .{ .key = derived[0 .. derived.len - 1], .value = dense },
        .{ .key = try internal_keys.embeddingArtifactKeyForDocumentAlloc(b, "doc", "direct"), .value = dense },
    }) |bad| {
        const payload = try backup_codec.encodeKeyValueBatch(b, &.{ seed, bad });
        try std.testing.expectError(error.InvalidBackupRequest, importProducerInputs(a, &dst, payload));
        try std.testing.expectError(error.NotFound, dst.get(b, seed.key));
    }
    const payload = try backup_codec.encodeKeyValueBatch(b, &.{seed});
    var archive: PortableArchiveValidation = .{ .format_version = 1, .min_afb_reader = backup_bundle.producer_input_reader_version };
    try std.testing.expectError(error.InvalidBackupManifest, validatePortableImportBlockPayload(a, .producer_input_batch, payload, .{}, &archive));
    archive.format_version = 2;
    archive.min_afb_reader -= 1;
    try std.testing.expectError(error.InvalidBackupManifest, validatePortableImportBlockPayload(a, .producer_input_batch, payload, .{}, &archive));
    var entries = try CohortArtifacts.init(b, .producer_input_batch, payload);
    try std.testing.expectEqual(1, entries.remaining());
    try std.testing.expectEqualSlices(u8, seed.value, (try entries.next(b)).value);
}

test "portable backup relationships preserve parallel identities and arbitrary endpoints" {
    const alloc = std.testing.allocator;
    var tmp_src = std.testing.tmpDir(.{});
    defer tmp_src.cleanup();
    var src = try openTestStore(alloc, &tmp_src);
    defer src.close();
    const owners = [_][]const u8{ "a", "a", "fact:one", "fact:two" };
    const ids = [_][]const u8{ "inline-one", "inline-two", "fact-one\x00\xff", "fact-one\x00\xff" };
    var keys: [4][]u8 = undefined;
    var initialized: usize = 0;
    defer for (keys[0..initialized]) |key| alloc.free(key);
    const value = try enrichment_artifact_codec.encodeGraphEdgeAlloc(alloc, null, 7, 2.5, 11, 22, "{\"fact\":true}");
    defer alloc.free(value);
    for (owners, ids, 0..) |owner, id, i| {
        keys[i] = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, owner, "facts", "RELATES_TO", "b", "a", id);
        initialized += 1;
        try src.putBatch(&.{.{ .key = keys[i], .value = value }}, &.{});
    }
    var out: ArrayList(u8) = .empty;
    defer out.deinit(alloc);
    try exportPortable(alloc, &src, &out);
    {
        var reader = backup_codec.SliceReader.init(out.items);
        _ = try reader.readHeader();
        const block = try reader.readBlock(alloc);
        defer alloc.free(block.payload);
        var manifest = try backup_bundle.parseManifest(alloc, block.payload);
        defer manifest.deinit();
        try std.testing.expectEqual(backup_bundle.relationship_reader_version, manifest.value.compatibility.min_afb_reader);
    }
    try validatePortable(alloc, out.items);

    for ([_]bool{ false, true }) |staged| {
        var tmp_dst = std.testing.tmpDir(.{});
        defer tmp_dst.cleanup();
        var dst = try openTestStore(alloc, &tmp_dst);
        defer dst.close();
        try importPortableWithOptions(alloc, &dst, out.items, .{ .unpublished_staging = staged });
        for (keys) |key| {
            const restored = try dst.get(alloc, key);
            defer alloc.free(restored);
            try std.testing.expect(enrichment_artifact_codec.isPortableUnboundGraphEdge(restored));
            var decoded = try enrichment_artifact_codec.decodeGraphEdgeAlloc(alloc, restored);
            defer decoded.deinit(alloc);
            try std.testing.expectEqual(@as(f64, 2.5), decoded.weight);
            try std.testing.expectEqualStrings("{\"fact\":true}", decoded.metadata_json);
        }
    }
}

test "portable backup graph retirements are primary and require reader version four" {
    const alloc = std.testing.allocator;
    const stamped = @import("graph_cleanup_contract.zig").retirementValue(42);
    for ([_][]const u8{ "1", &stamped }) |retirement| {
        var tmp_src = std.testing.tmpDir(.{});
        defer tmp_src.cleanup();
        var src = try openTestStore(alloc, &tmp_src);
        defer src.close();
        const edge = try internal_keys.graphEdgeArtifactKeyAlloc(alloc, "source", "facts", "R", "target");
        defer alloc.free(edge);
        const retired = try internal_keys.graphRetirementKeyAlloc(alloc, edge);
        defer alloc.free(retired);
        const fact = try internal_keys.graphRelationshipArtifactKeyAlloc(alloc, "fact", "facts", "R", "target", "source", "fact");
        defer alloc.free(fact);
        const value = try enrichment_artifact_codec.encodeGraphEdgeAlloc(alloc, null, 7, 2.5, 0, 0, "{}");
        defer alloc.free(value);
        try src.put(edge, value);
        try src.put(retired, retirement);
        try src.put(fact, value);
        var out: ArrayList(u8) = .empty;
        defer out.deinit(alloc);
        try exportPortable(alloc, &src, &out);
        {
            var reader = backup_codec.SliceReader.init(out.items);
            _ = try reader.readHeader();
            const block = try reader.readBlock(alloc);
            defer alloc.free(block.payload);
            var manifest = try backup_bundle.parseManifest(alloc, block.payload);
            defer manifest.deinit();
            try std.testing.expectEqual(backup_bundle.retirement_reader_version, manifest.value.compatibility.min_afb_reader);
        }
        try validatePortable(alloc, out.items);
        for ([_]bool{ false, true }) |staged| {
            for ([_]bool{ false, true }) |derived| {
                var tmp_dst = std.testing.tmpDir(.{});
                defer tmp_dst.cleanup();
                var dst = try openTestStore(alloc, &tmp_dst);
                defer dst.close();
                try importPortableWithOptions(alloc, &dst, out.items, .{ .unpublished_staging = staged, .import_derived_indexes = derived });
                const marker = try dst.get(alloc, retired);
                defer alloc.free(marker);
                try std.testing.expectEqualStrings(retirement, marker);
                if (retirement.len != 1) {
                    const generation = try dst.get(alloc, internal_keys.graph_endpoint_cleanup_generation_key);
                    defer alloc.free(generation);
                    try std.testing.expect(std.mem.readInt(u64, generation[0..8], .little) >= 42);
                }
                try std.testing.expect(try dst.hasGraphRetirements());
                try dst.put(edge, value);
                try std.testing.expectError(error.NotFound, dst.get(alloc, edge));
                if (derived) {
                    const restored_fact = try dst.get(alloc, fact);
                    defer alloc.free(restored_fact);
                } else try std.testing.expectError(error.NotFound, dst.get(alloc, fact));
            }
        }
    }
}

test "portable backup v02 released AFB2 validates imports and binds public schemas" {
    const alloc = std.testing.allocator;
    const bytes = @embedFile("testdata/v02-server/portable.afb");
    try validatePortable(alloc, bytes);
    for ([_]bool{ false, true }) |staged| {
        var tmp = std.testing.tmpDir(.{});
        defer tmp.cleanup();
        var store = try openTestStore(alloc, &tmp);
        defer store.close();
        try importPortableWithOptions(alloc, &store, bytes, .{ .unpublished_staging = staged });
        try validateCompleteDatabaseImageAlloc(alloc, &store);
        var identity = try store.beginProbeTxn();
        defer identity.abort();
        try doc_identity.requireLiveDirectoryTxn(&identity);
        try std.testing.expect(try doc_identity.lookupOrdinalTxn(alloc, &identity, "a") != null);
        const runtime = (try storage_schema.loadSchema(&store, alloc)).?;
        defer storage_schema.freeSchema(alloc, runtime);
        try std.testing.expectEqual(@as(u32, 12), runtime.decoded_format_version);
        try std.testing.expectEqual(storage_schema.StorageMode.document, runtime.storage_mode);
        const key = try internal_keys.documentKeyAlloc(alloc, "a");
        defer alloc.free(key);
        const row = try store.get(alloc, key);
        defer alloc.free(row);
        try std.testing.expect(std.mem.indexOf(u8, row, "zebrafish") != null);
        try store.put("\x00\x00__metadata__:schema_json", "{\"version\":0,\"default_type\":\"conflicting\"}");
        try std.testing.expectError(error.InvalidSchemaUpdateRequest, validateCompleteDatabaseImageAlloc(alloc, &store));
    }
}

test "resolver import cross checks merge catalog before publication" {
    const alloc = std.testing.allocator;
    const cfg: resolver_catalog.ResolverConfig = .{ .name = "r", .table = "default", .source_artifact = "kg", .resolution_artifact = "resolved", .key_template = "{{ uslug _entity.text }}", .merge_generation = 2, .merge_state_version = 1 };
    const catalog = try resolver_catalog.serializeCatalog(alloc, &.{cfg});
    defer alloc.free(catalog);
    const cases = [_]?[]const u8{
        null,
        "[]",
        "[{\"name\":\"unrelated\",\"aliases\":[{\"key\":\"a\",\"target\":\"b\"}]}]",
        "[{\"name\":\"r\",\"aliases\":[{\"key\":\"a\",\"target\":\"b\"}]}]",
    };
    for (cases, 0..) |merges, i| {
        var archive: PortableArchiveValidation = .{ .format_version = backup_codec.format_version };
        defer archive.deinit(alloc);
        try validateMetadataEntries(alloc, &.{.{ .key = "\x00\x00__metadata__:resolvers", .value = catalog }}, &archive);
        if (merges) |data| try validateMetadataEntries(alloc, &.{.{ .key = resolver_catalog.merge_catalog_key, .value = data }}, &archive);
        if (i == 3) try archive.finish(alloc) else try std.testing.expectError(error.InvalidMetadataBatch, archive.finish(alloc));
    }
    // A valid sidecar cannot introduce a resolver absent from the catalog.
    var orphan: PortableArchiveValidation = .{ .format_version = backup_codec.format_version };
    defer orphan.deinit(alloc);
    try validateMetadataEntries(alloc, &.{.{ .key = resolver_catalog.merge_catalog_key, .value = cases[3].? }}, &orphan);
    try std.testing.expectError(error.InvalidMetadataBatch, orphan.finish(alloc));
}

test "portable backup curation proposal metadata validates identity and reader floor" {
    const alloc = std.testing.allocator;
    const pure = @import("antfly_resolver").curation;
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    const plan = try pure.propose(a, .{ .receipt_scope = @splat('a') }, &.{}, .{ .action = .suppress, .key = "concept/noise", .actor = "screen" }, .{ .actor = "screen", .created_at_ms = 1 });
    const bytes = try std.json.Stringify.valueAlloc(a, pure.ProposalManifest{ .queue = plan.state }, .{});
    try std.testing.expect(isPortableMetadataKey(pure.proposal_store_key));
    var archive: PortableArchiveValidation = .{ .format_version = backup_codec.format_version };
    defer archive.deinit(alloc);
    try validateMetadataEntries(alloc, &.{.{ .key = pure.proposal_store_key, .value = bytes }}, &archive);
    try std.testing.expect(archive.saw_curation_proposals);
    try std.testing.expectError(error.InvalidMetadataBatch, archive.finish(alloc));
    try validateMetadataEntries(alloc, &.{.{ .key = resolver_catalog.minimum_reader_key, .value = "10" }}, &archive);
    try std.testing.expectError(error.InvalidMetadataBatch, archive.finish(alloc));
    archive.minimum_reader_version = resolver_catalog.scoped_curation_reader_version;
    try archive.finish(alloc);
    try std.testing.expectError(error.InvalidMetadataBatch, validateMetadataEntries(alloc, &.{.{ .key = pure.proposal_store_key, .value = bytes }}, &archive));
    var invalid: PortableArchiveValidation = .{ .format_version = backup_codec.format_version };
    defer invalid.deinit(alloc);
    try std.testing.expectError(error.InvalidMetadataBatch, validateMetadataEntries(alloc, &.{.{ .key = pure.proposal_store_key, .value = "{\"pending_id\":\"orphan\"}" }}, &invalid));
    const restored = try pure.parseProposalManifest(a, bytes);
    try std.testing.expect(pure.sameReceiptScope(plan.state.receipt_scope, restored.queue.receipt_scope));
    var unscoped = plan.state;
    unscoped.receipt_scope = null;
    const unscoped_bytes = try std.json.Stringify.valueAlloc(a, pure.ProposalManifest{ .queue = unscoped }, .{});
    try std.testing.expectError(error.InvalidResolverCurationRequest, pure.parseProposalManifest(a, unscoped_bytes));
}

test "portable backup resolver projections validate every spooled row against the late catalog" {
    const alloc = std.testing.allocator;
    const durable = @import("db/resolver_projection.zig");
    var archive: PortableArchiveValidation = .{ .format_version = 2 };
    defer archive.deinit(alloc);
    for ([_][]const u8{ "first", "second" }) |table| {
        // The decoded block is gone before the catalog arrives.
        var arena = std.heap.ArenaAllocator.init(alloc);
        defer arena.deinit();
        const a = arena.allocator();
        const record: durable.Record = .{
            .table = table,
            .table_id = 7,
            .namespace = .{ .record_store = true, .key_template = "concept/{{_key}}", .revision = 1 },
            .bindings = if (std.mem.eql(u8, table, "first")) &.{.{
                .name = "concepts",
                .retired = false,
                .resolution_generation = 2,
                .merge_generation = 2,
                .merge_state_version = 1,
            }} else &.{},
        };
        try validateMetadataEntries(alloc, &.{.{
            .key = try durable.key(a, table, record.namespace.key_template),
            .value = try std.json.Stringify.valueAlloc(a, record, .{}),
        }}, &archive);
    }
    const catalog = try resolver_catalog.serializeCatalog(alloc, &.{.{ .name = "concepts", .table = "first", .source_artifact = "kg", .resolution_artifact = "resolved", .key_template = "concept/{{_key}}", .promote = false }});
    defer alloc.free(catalog);
    try validateMetadataEntries(alloc, &.{ .{ .key = "\x00\x00__metadata__:resolvers", .value = catalog }, .{
        .key = resolver_catalog.minimum_reader_key,
        .value = try resolver_catalog.readerVersionBytes(resolver_catalog.resolver_projection_delta_reader_version),
    } }, &archive);
    try std.testing.expectEqual(@as(usize, 2), archive.resolver_projection_rows.items.len);
    try archive.finish(alloc);
    // Even a valid, authenticated value cannot be substituted for another key.
    const tail = archive.resolver_projection_rows.items[1].value;
    archive.resolver_projection_rows.items[1].value = archive.resolver_projection_rows.items[0].value;
    try std.testing.expectError(error.InvalidMetadataBatch, archive.finish(alloc));
    archive.resolver_projection_rows.items[1].value = tail;

    if (comptime @import("builtin").os.tag != .freestanding) {
        const backing = &archive.spool.?;
        const file = backing.records.?.fileForTest();
        const io = backing.io_impl.?.io();
        const bytes = try alloc.alloc(u8, tail.len);
        defer alloc.free(bytes);
        try std.testing.expectEqual(tail.len, try file.readPositionalAll(io, bytes, tail.offset));
        try std.testing.expect(std.mem.indexOf(u8, bytes, "concept/{{_key}}") == null);
        bytes[0] ^= 1;
        try file.writePositionalAll(io, bytes[0..1], tail.offset);
        try std.testing.expectError(error.InvalidMetadataBatch, archive.finish(alloc));
    }
}

test "portable backup native resolver authority retains heads policy and queue indexes" {
    const alloc = std.testing.allocator;
    const native = @import("db/resolver_authority.zig");
    const pure = @import("antfly_resolver").curation;
    const jobs = @import("lite/resolver_consumers.zig");
    const durable = @import("db/resolver_projection.zig");
    var arena = std.heap.ArenaAllocator.init(alloc);
    defer arena.deinit();
    const a = arena.allocator();
    var source_tmp = std.testing.tmpDir(.{});
    defer source_tmp.cleanup();
    var source = try openTestStore(alloc, &source_tmp);
    defer source.close();
    const proposal = (try pure.propose(a, .{}, &.{}, .{ .action = .suppress, .key = "concept/noise" }, .{})).state.proposals[0];
    var terminal = (try pure.propose(a, .{}, &.{}, .{ .action = .merge, .key = "concept/plain", .into = "concept/other" }, .{})).state.proposals[0];
    terminal.state = .rejected;
    terminal.decided = .{ .origin = .review };
    var job_digest: [32]u8 = undefined;
    std.crypto.hash.sha2.Sha256.hash(try std.json.Stringify.valueAlloc(a, .{ "default", "concept/{{_key}}" }, .{}), &job_digest, .{});
    const job_key = try std.mem.concat(a, u8, &.{ jobs.work_prefix, &std.fmt.bytesToHex(job_digest, .lower) });
    const job = try std.json.Stringify.valueAlloc(a, jobs.Work{ .table = "default", .key_template = "concept/{{_key}}" }, .{});
    const catalog_key = "\x00\x00__metadata__:resolvers";
    const catalog_bytes = try resolver_catalog.serializeCatalog(a, &.{.{ .name = "concepts", .table = "default", .source_artifact = "kg", .resolution_artifact = "resolved", .key_template = "concept/{{_key}}", .promote = false }});
    var projection: durable.Record = .{
        .table = "default",
        .table_id = 7,
        .namespace = .{ .record_store = true, .key_template = "concept/{{_key}}", .revision = 1, .merges = &.{.{ .key = "concept/a", .target = "concept/b" }} },
        .bindings = &.{.{ .name = "concepts", .retired = false, .resolution_generation = 2, .merge_generation = 2, .merge_state_version = 1 }},
    };
    const projection_key = try durable.key(a, projection.table, projection.namespace.key_template);
    const projection_bytes = try std.json.Stringify.valueAlloc(a, projection, .{});
    const Bridge = native.Transaction(DocStore.Txn);
    {
        var txn = try source.beginWriteTxn();
        var committed = false;
        defer if (!committed) txn.abort();
        var bridge: Bridge = .{ .txn = &txn };
        const authority = bridge.store(a, native.lite_prefix);
        try authority.adoptNamespace(.{ .key_template = "concept/{{_key}}", .revision = 1, .merges = &.{.{ .key = "concept/a", .target = "concept/b" }} });
        try authority.applyQueue(.{ .expected_revision = 0, .revision = 1, .receipt_scope = @splat('a'), .proposals = &.{proposal} });
        try authority.applyQueue(.{ .expected_revision = 1, .revision = 2, .receipt_scope = @splat('a'), .proposals = &.{terminal} });
        try authority.markQueueOnly(terminal.id);
        try bridge.backendPut(a, native.lite_marker, "1");
        try bridge.backendPut(a, catalog_key, catalog_bytes);
        try bridge.backendPut(a, projection_key, projection_bytes);
        try bridge.backendPut(a, durable.epoch_key, "1");
        try bridge.backendPut(a, job_key, job);
        try bridge.backendPut(a, jobs.cursor_key, job_key);
        try bridge.backendPut(a, resolver_catalog.minimum_reader_key, try resolver_catalog.readerVersionBytes(resolver_catalog.resolver_projection_delta_reader_version));
        try bridge.flush(a);
        try txn.commit();
        committed = true;
    }
    var bytes: ArrayList(u8) = .empty;
    defer bytes.deinit(alloc);
    try exportPortable(alloc, &source, &bytes);
    var target_tmp = std.testing.tmpDir(.{});
    defer target_tmp.cleanup();
    var target = try openTestStore(alloc, &target_tmp);
    defer target.close();
    try importPortable(alloc, &target, bytes.items);
    var read = try target.beginReadTxn();
    defer read.abort();
    var bridge: Bridge = .{ .txn = &read };
    const restored = bridge.store(a, native.lite_prefix);
    const component = (try restored.component("concept/{{_key}}", &.{"concept/a"})).?;
    try std.testing.expectEqual(@as(u64, 1), component.head.revision);
    try std.testing.expectEqualStrings("concept/b", component.namespace.merges[0].target);
    const page = try restored.proposalPage(.open, .suppress, null, 1);
    try std.testing.expectEqual(@as(usize, 1), page.proposals.len);
    try std.testing.expectEqualStrings(proposal.id, page.proposals[0].id);
    try std.testing.expect(try restored.queueOnly(terminal.id));
    try std.testing.expect(pure.sameReceiptScope(@splat('a'), (try restored.queueHead()).receipt_scope));
    try std.testing.expectEqualStrings("1", try target.get(a, native.lite_marker));
    try std.testing.expectEqualStrings(try resolver_catalog.readerVersionBytes(resolver_catalog.resolver_projection_delta_reader_version), try target.get(a, resolver_catalog.minimum_reader_key));
    try std.testing.expectEqualStrings(job, try target.get(a, job_key));
    try std.testing.expectEqualStrings(job_key, try target.get(a, jobs.cursor_key));
    try std.testing.expectEqualStrings(projection_bytes, try target.get(a, projection_key));
    try std.testing.expectEqualStrings("1", try target.get(a, durable.epoch_key));
    // An otherwise well-formed delta cannot bind an absent static definition.
    projection.bindings = &.{.{ .name = "missing", .retired = false, .resolution_generation = 2, .merge_generation = 2, .merge_state_version = 1 }};
    var orphan: PortableArchiveValidation = .{ .format_version = backup_codec.format_version };
    defer orphan.deinit(alloc);
    try validateMetadataEntries(alloc, &.{
        .{ .key = catalog_key, .value = catalog_bytes },
        .{ .key = resolver_catalog.minimum_reader_key, .value = "15" },
        .{ .key = projection_key, .value = try std.json.Stringify.valueAlloc(a, projection, .{}) },
    }, &orphan);
    try std.testing.expectError(error.InvalidMetadataBatch, orphan.finish(alloc));
    var incomplete: PortableArchiveValidation = .{ .format_version = backup_codec.format_version };
    defer incomplete.deinit(alloc);
    try validateMetadataEntries(alloc, &.{.{ .key = native.lite_marker, .value = "1" }}, &incomplete);
    try std.testing.expectError(error.InvalidMetadataBatch, incomplete.finish(alloc));
}

test "document generated portable restore requires manifest first and rejects forged stored results" {
    const a = std.testing.allocator;
    const definition =
        \\{"version":1,"enforce_types":true,"default_type":"doc","generated_columns":[{"column":"g","expression":{"op":"lower_ascii","args":[{"op":"column","column":"title"}]}}],"document_schemas":{"doc":{"schema":{"type":"object","properties":{"title":{"type":"text"},"g":{"type":"keyword"}},"additionalProperties":true}}}}
    ;
    var archive: PortableArchiveValidation = .{ .format_version = 2, .active_public_validator = try public_table_schema.CompiledTableValidator.init(a, definition) };
    defer archive.deinit(a);
    const good: backup_codec.DocumentEntry = .{ .key = "row", .value = "{\"title\":\"LAUNCH\",\"g\":\"launch\",\"unknown\":[1,null]}", .value_flags = 0, .timestamp_ns = 0 };
    try validatePortableDocumentEntryAgainstArchive(a, good, &archive);
    var forged = good;
    forged.value = "{\"title\":\"LAUNCH\",\"g\":\"forged\"}";
    try std.testing.expectError(error.InvalidBackupRequest, validatePortableDocumentEntryAgainstArchive(a, forged, &archive));
    forged.value = "{\"title\":\"LAUNCH\"}";
    try std.testing.expectError(error.InvalidBackupRequest, validatePortableDocumentEntryAgainstArchive(a, forged, &archive));
    const absent: backup_codec.DocumentEntry = .{ .key = "missing", .value = "{\"unknown\":true}", .value_flags = 0, .timestamp_ns = 0 };
    try validatePortableDocumentEntryAgainstArchive(a, absent, &archive);
    forged.value = "{\"g\":null}";
    try std.testing.expectError(error.InvalidBackupRequest, validatePortableDocumentEntryAgainstArchive(a, forged, &archive));
    // Immutable zstd witnesses produced from the exact logical rows above.
    var compressed_good = good;
    compressed_good.value = "\x28\xb5\x2f\xfd\x04\x58\xf9\x00\x00\x7b\x22\x74\x69\x74\x6c\x65\x22\x3a\x22\x4c\x41\x55\x4e\x43\x48\x22\x2c\x22\x67\x22\x3a\x22\x6c\x61\x75\x6e\x63\x68\x22\x7d\x12\x11\x5f\x1b";
    compressed_good.value_flags = backup_codec.doc_value_flag_compressed;
    try validatePortableDocumentEntryAgainstArchive(a, compressed_good, &archive);
    var compressed_forged = good;
    compressed_forged.value = "\x28\xb5\x2f\xfd\x04\x58\xf9\x00\x00\x7b\x22\x74\x69\x74\x6c\x65\x22\x3a\x22\x4c\x41\x55\x4e\x43\x48\x22\x2c\x22\x67\x22\x3a\x22\x66\x6f\x72\x67\x65\x64\x22\x7d\x06\x3a\xb8\x32";
    compressed_forged.value_flags = backup_codec.doc_value_flag_compressed;
    try std.testing.expectError(error.InvalidBackupRequest, validatePortableDocumentEntryAgainstArchive(a, compressed_forged, &archive));
    var updated = try std.json.parseFromSlice(std.json.Value, a, definition, .{});
    defer updated.deinit();
    const region = updated.arena.allocator();
    try updated.value.object.getPtr("document_schemas").?.object.getPtr("doc").?.object.getPtr("schema").?.object.getPtr("properties").?.object.getPtr("title").?.object.put(region, "maxLength", .{ .integer = 2 });
    const tightened = try std.json.Stringify.valueAlloc(region, updated.value, .{});
    try @import("../schema/relational_expression.zig").validateSchemaUpdate(a, definition, tightened);
    var historical: PortableArchiveValidation = .{ .format_version = 2, .active_public_validator = try public_table_schema.CompiledTableValidator.init(a, tightened) };
    defer historical.deinit(a);
    // The current schema restricts future writes, not a previously certified
    // document's unrelated historical values. Producer results remain strict.
    try validatePortableDocumentEntryAgainstArchive(a, good, &historical);
    try std.testing.expectError(error.InvalidBackupRequest, validatePortableDocumentEntryAgainstArchive(a, compressed_forged, &historical));
    var late: PortableArchiveValidation = .{ .format_version = 2 };
    defer late.deinit(a);
    try validatePortableDocumentEntryAgainstArchive(a, good, &late);
    try std.testing.expectError(error.InvalidBackupRequest, validateMetadataEntries(a, &.{.{ .key = "\x00\x00__metadata__:schema_json", .value = definition }}, &late));
}

test "time series portable restore retains signed TTL source independently of version" {
    const a = std.testing.allocator;
    var directory = std.testing.tmpDir(.{});
    defer directory.cleanup();
    var store = try openTestStore(a, &directory);
    defer store.close();
    const ttl = @import("ttl.zig");
    const cases = [_]struct { key: []const u8, version: u64, source: i128 }{
        .{ .key = "historical", .version = 12345, .source = -1_000_000_000 },
        .{ .key = "epoch", .version = 23456, .source = 0 },
        .{ .key = "legacy_epoch", .version = 0, .source = 0 },
        .{ .key = "legacy_positive", .version = 12345, .source = 12345 },
    };
    for (cases) |case| {
        const metadata = try ttl.encodeTimestampAlloc(a, case.version, case.source);
        defer a.free(metadata);
        const archive_source = archiveTtlSource(metadata);
        if (case.source == 0) try std.testing.expectEqual(@as(?i128, 0), archive_source);
        if (std.mem.eql(u8, case.key, "legacy_positive")) try std.testing.expect(archive_source == null);
        const encoded = try backup_codec.encodeDocumentBatch(a, &.{.{ .key = case.key, .value_flags = 0, .value = "{}", .timestamp_ns = case.version, .ttl_source_ns = archive_source }});
        defer a.free(encoded);
        _ = try importDocumentBatch(a, &store, encoded);
        try std.testing.expectEqual(@as(?u64, case.version), try ttl.readTimestamp(&store, a, case.key));
        try std.testing.expectEqual(@as(?i128, case.source), try ttl.readSourceTimestamp(&store, a, case.key));
        try std.testing.expect(try ttl.isDocExpired(&store, a, case.key, .{ .duration_ns = 1_000_000_000 }, 2_000_000_000));
    }
}

test "public catalog translation preserves runtime config and incarnation" {
    const publicTableIndexesJsonAlloc = @import("lite/portable_metadata.zig").publicTableIndexesJsonAlloc;
    const a = std.testing.allocator;
    const translated = try publicTableIndexesJsonAlloc(a,
        \\{"text":{"name":"text","kind":"full_text","config_json":"{\"field\":\"body\"}","coverage_generation":42},"enrichments":[]}
    , .table_restore);
    defer a.free(translated);
    var parsed = try std.json.parseFromSlice(std.json.Value, a, translated, .{});
    defer parsed.deinit();
    const index = parsed.value.object.get("text").?.object;
    try std.testing.expectEqualStrings("full_text", index.get("type").?.string);
    try std.testing.expectEqualStrings("body", index.get("field").?.string);
    try std.testing.expectEqual(@as(i64, 42), index.get("_index_incarnation").?.integer);
    try std.testing.expect(index.get("kind") == null);
    try std.testing.expect(index.get("config_json") == null);
    const again = try publicTableIndexesJsonAlloc(a, translated, .table_restore);
    defer a.free(again);
    try std.testing.expectEqualStrings(translated, again);
    const vectors = try publicTableIndexesJsonAlloc(a,
        \\{"dense":{"kind":"dense_vector","config_json":"{\"dims\":2,\"metric\":\"l2_squared\",\"external\":true,\"embedding_name\":\"dense\",\"field\":\"embedding\"}"},"sparse":{"kind":"sparse_vector","config_json":"{\"field\":\"embedding\",\"external\":true}"},"links":{"kind":"graph","config_json":"{}"}}
    , .table_restore);
    defer a.free(vectors);
    var public = try std.json.parseFromSlice(std.json.Value, a, vectors, .{});
    defer public.deinit();
    const dense = public.value.object.get("dense").?.object;
    try std.testing.expectEqualStrings("embeddings", dense.get("type").?.string);
    try std.testing.expectEqual(@as(i64, 2), dense.get("dimension").?.integer);
    try std.testing.expectEqualStrings("l2_squared", dense.get("distance_metric").?.string);
    try std.testing.expect(dense.get("field") == null);
    try std.testing.expect(dense.get("embedding_name") == null);
    const backed = try publicTableIndexesJsonAlloc(a,
        \\{"backed":{"kind":"dense_vector","config_json":"{\"dims\":2,\"embedding_name\":\"producer\"}"}}
    , .table_restore);
    defer a.free(backed);
    var backed_public = try std.json.parseFromSlice(std.json.Value, a, backed, .{});
    defer backed_public.deinit();
    try std.testing.expectEqualStrings("producer", backed_public.value.object.get("backed").?.object.get("embedding_name").?.string);
    try std.testing.expect(public.value.object.get("sparse").?.object.get("sparse").?.bool);
    try std.testing.expect(public.value.object.get("sparse").?.object.get("external").?.bool);
    try std.testing.expectError(error.UnsupportedEmbeddedLiteIndex, publicTableIndexesJsonAlloc(a,
        \\{"dense":{"kind":"dense_vector","config_json":"{\"field\":\"embedding\",\"dims\":2}"}}
    , .table_restore));
    try std.testing.expectError(error.UnsupportedEmbeddedLiteIndex, publicTableIndexesJsonAlloc(a,
        \\{"sparse":{"kind":"sparse_vector","config_json":"{\"field\":\"body\"}"}}
    , .table_restore));
    try std.testing.expectError(error.UnsupportedEmbeddedLiteIndex, publicTableIndexesJsonAlloc(a,
        \\{"sparse":{"kind":"sparse_vector","config_json":"{\"field\":\"embedding\"}"}}
    , .table_restore));
    try std.testing.expectEqualStrings("graph", public.value.object.get("links").?.object.get("type").?.string);
    try std.testing.expectError(error.UnsupportedEmbeddedLiteIndex, publicTableIndexesJsonAlloc(a,
        \\{"vectors":{"kind":"dense_vector","config_json":"{\"external\":true,\"dims\":2}"}}
    , .embedded_adoption));
    try std.testing.expectError(error.UnsupportedEmbeddedLiteIndex, publicTableIndexesJsonAlloc(a, vectors, .embedded_adoption));
    try std.testing.expectError(error.InvalidEmbeddedLiteIndex, publicTableIndexesJsonAlloc(a,
        \\{"text":3}
    , .table_restore));
}

test "native backup receipt envelope accounts for only bounded auxiliary bytes" {
    const a = std.testing.allocator;
    const seal = @import("db/native_backup_seal.zig");
    var handle: seal.Handle = .{ .fence = .{ .transition_id = 1, .attempt = 1, .peer_group_id = 9, .owner_group_id = 9, .role = .backup_snapshot, .namespace = .{ .table_id = 7, .shard_id = 9, .range_id = 9 }, .catalog_digest = @splat(3) }, .digest = @splat(4) };
    const raw = try std.json.Stringify.valueAlloc(a, .{ .handle = handle, .bytes = @as(u64, 1024) }, .{});
    defer a.free(raw);
    try seal.validateExportEnvelope(a, raw, 1024, 1024 + raw.len);
    try std.testing.expectError(error.BackupArtifactIntegrityMismatch, seal.validateExportEnvelope(a, raw, 1024, 1025 + raw.len));
    try std.testing.expectError(error.BackupArtifactIntegrityMismatch, seal.validateExportEnvelope(a, raw, 1023, 1023 + raw.len));
    try std.testing.expectError(error.BackupArtifactIntegrityMismatch, seal.validateExportEnvelope(a, "{}", 1024, 1026));
    handle.digest = @splat(0);
    const zero = try std.json.Stringify.valueAlloc(a, .{ .handle = handle, .bytes = @as(u64, 1024) }, .{});
    defer a.free(zero);
    try std.testing.expectError(error.BackupArtifactIntegrityMismatch, seal.validateExportEnvelope(a, zero, 1024, 1024 + zero.len));
    const oversized: [4097]u8 = @splat(0);
    try std.testing.expectError(error.BackupArtifactIntegrityMismatch, seal.validateExportEnvelope(a, &oversized, 1024, 1024 + oversized.len));
}

test "encrypted portable AFB2 chunks share one logical object allocation" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const codec = @import("encrypted_backup.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "key", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "key", a);
    defer a.free(path);
    var ring: @import("../common/secret_keyring.zig").Keyring = .{ .alloc = a, .io = io, .path = path };

    const tail = 17;
    const payload = try a.alloc(u8, backup_bundle.native_chunk_target_bytes + tail);
    defer a.free(payload);
    @memset(payload, 'a');
    @memset(payload[payload.len - tail ..], 'z');

    // Neither writer nor reader has room for a second copy of a chunk.
    var metadata: [4096]u8 = undefined;
    var scratch = std.heap.FixedBufferAllocator.init(&metadata);
    var objects = std.ArrayListUnmanaged(PortableObject).empty;
    var inventory: PortableOutput = .{ .alloc = scratch.allocator(), .mode = .{ .inventory = &objects } };
    try inventory.writeBlock(.document_batch, payload);
    const digest = objects.items[0].sha256;
    const storage = try a.alloc(u8, payload.len + 4096);
    defer a.free(storage);
    var wire: std.Io.Writer = .fixed(storage);
    var next: usize = 0;
    var emitted = [_]bool{false};
    var footer = std.ArrayListUnmanaged(backup_bundle.FooterIndexEntry).empty;
    var output: PortableOutput = .{
        .alloc = scratch.allocator(),
        .writer = &wire,
        .mode = .{ .bundle = .{
            .expected = objects.items,
            .next_ordinal = &next,
            .blobs = &.{.{ .size_bytes = payload.len, .sha256 = digest }},
            .included = &.{true},
            .emitted = &emitted,
            .footer = &footer,
            .trust_inventory_digest = false,
        } },
    };
    try output.writeBlock(.document_batch, payload);
    const bytes = storage[0..wire.buffered().len];
    try std.testing.expectEqual(@as(u64, bytes.len), output.bundle_offset);

    const file = try tmp.dir.createFile(io, "object.afe", .{ .read = true });
    defer file.close(io);
    var buf: [8192]u8 = undefined;
    var writer = file.writer(io, &buf);
    var input: std.Io.Reader = .fixed(bytes);
    var issued = try codec.seal(a, io, ring.provider(), "", &input, &writer.interface);
    defer issued.deinit();
    try writer.end();
    var opened = try codec.IndexedFile.init(a, io, file, ring.provider(), (try file.stat(io)).size, bytes.len);
    defer opened.deinit();
    var raw = backup_codec.FileReader.initEncrypted(&opened);
    const hex = std.fmt.bytesToHex(digest, .lower);
    const blob: backup_bundle.BlobDescriptor = .{
        .sha256 = &hex,
        .logical_size_bytes = payload.len,
        .stored_size_bytes = payload.len,
    };
    const backing = try a.alloc(u8, payload.len + 4096);
    defer a.free(backing);
    var bounded = std.heap.FixedBufferAllocator.init(backing);
    const restored = try PortableArchiveReader(backup_codec.FileReader).readBlobPayload(&raw, bounded.allocator(), blob, 0, 0, bytes.len);
    try std.testing.expectEqualSlices(u8, payload, restored);
    try opened.checkUnchanged();

    // Exercise the inner frame independently of the authenticated file.
    const end = bytes.len - @sizeOf(u32);
    const last = end - tail - backup_bundle.blob_chunk_prefix_bytes - 6;
    const Crc32 = @import("antfly_hash").Crc32;
    var slice = backup_codec.SliceReader.init(bytes);
    const Archive = PortableArchiveReader(backup_codec.SliceReader);
    bytes[last + 6 + 4] ^= 1; // Move the second chunk off its declared offset.
    try std.testing.expectError(error.BlockCrcMismatch, Archive.readBlobPayload(&slice, a, blob, 0, 0, bytes.len));
    std.mem.writeInt(u32, bytes[end..][0..4], Crc32.hash(bytes[last..end]), .little);
    try std.testing.expectError(error.InvalidNativeFileChunk, Archive.readBlobPayload(&slice, a, blob, 0, 0, bytes.len));
    bytes[last + 6 + 4] ^= 1;
    bytes[end - 1] ^= 1;
    std.mem.writeInt(u32, bytes[end..][0..4], Crc32.hash(bytes[last..end]), .little);
    try std.testing.expectError(error.BackupArtifactIntegrityMismatch, Archive.readBlobPayload(&slice, a, blob, 0, 0, bytes.len));
}

test "encrypted positional portable restore reads released AFB1 and AFB2 generations" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const codec = @import("encrypted_backup.zig");
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "key", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const path = try tmp.dir.realPathFileAlloc(io, "key", a);
    defer a.free(path);
    var ring: @import("../common/secret_keyring.zig").Keyring = .{ .alloc = a, .io = io, .path = path };
    for ([_]struct { afb: []const u8, key: []const u8, value: []const u8 }{
        .{ .afb = @embedFile("testdata/cross_backend_v1.afb"), .key = "alan-turing", .value = "Alan Turing" },
        .{ .afb = @embedFile("testdata/v02-server/portable.afb"), .key = "a", .value = "zebrafish" },
    }) |fixture| {
        const file = try tmp.dir.createFile(io, "source.afe", .{ .read = true });
        defer file.close(io);
        var buf: [8192]u8 = undefined;
        var writer = file.writer(io, &buf);
        var input: std.Io.Reader = .fixed(fixture.afb);
        var issued = try codec.seal(a, io, ring.provider(), "", &input, &writer.interface);
        defer issued.deinit();
        try writer.end();

        var dst = std.testing.tmpDir(.{});
        defer dst.cleanup();
        var store = try openTestStore(a, &dst);
        defer store.close();
        var opened = try codec.IndexedFile.init(a, io, file, ring.provider(), 64 * 1024, fixture.afb.len);
        defer opened.deinit();
        try std.testing.expect(issued.value.eql(opened.dependency()));
        const Visitor = struct {
            fn visit(count: *usize, kind: backup_codec.BlockType, _: []const u8) !void {
                if (kind == .document_batch) count.* += 1;
            }
        };
        var count: usize = 0;
        const report = try inspectEncryptedPortableBlocks(a, &opened, .{ .metadata_first = true }, &count, Visitor.visit);
        try std.testing.expectEqual(fixture.afb.len, report.size_bytes);
        try std.testing.expectEqual(std.mem.readInt(u32, fixture.afb[8..12], .little), report.format_version);
        try std.testing.expect(count > 0);
        var raw = backup_codec.FileReader.initEncrypted(&opened);
        try importUnpublishedPortableReader(a, &store, &raw, .{ .unpublished_staging = true });
        try opened.checkUnchanged();
        const key = try internal_keys.documentKeyAlloc(a, fixture.key);
        defer a.free(key);
        const value = try store.get(a, key);
        defer a.free(value);
        try std.testing.expect(std.mem.indexOf(u8, value, fixture.value) != null);
        if (report.format_version == backup_codec.format_version) {
            var replay_raw = backup_codec.FileReader.initEncrypted(&opened);
            var replay = try PortableArchiveReader(backup_codec.FileReader).init(&replay_raw);
            defer replay.deinit(a);
            while (replay.hasRemaining()) a.free((try replay.readBlock(a)).payload);
            const fingerprint = try replay.verifiedFingerprint();
            const objects = replay.manifest.?.value.objects.ptr;
            const offsets = replay.blob_offsets.ptr;
            try replay.reset(a);
            try std.testing.expect(replay.indexed);
            try std.testing.expect(replay.manifest.?.value.objects.ptr == objects);
            try std.testing.expect(replay.blob_offsets.ptr == offsets);
            while (replay.hasRemaining()) a.free((try replay.readBlock(a)).payload);
            try replay.verifyFingerprint(fingerprint);
            try file.setLength(io, (try file.stat(io)).size + 1);
            try std.testing.expectError(error.SourceFileChanged, replay.reset(a));
        }
    }
}

test "metadata-first inspection skips a full pass within its replay budget" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    const Source = struct {
        bytes: []const u8,
        starts: usize = 0,
        fn read(ctx: *anyopaque, out: []u8, offset: u64) !usize {
            const self: *@This() = @ptrCast(@alignCast(ctx));
            if (offset == 0) self.starts += 1;
            const n = @min(out.len, self.bytes.len -| offset);
            if (n > 0) @memcpy(out[0..n], self.bytes[@intCast(offset)..][0..n]);
            return n;
        }
    };
    const Visitor = struct {
        count: usize = 0,
        fn visit(self: *@This(), block_type: backup_codec.BlockType, _: []const u8) !void {
            const expected = [_]backup_codec.BlockType{ .metadata_batch, .document_batch };
            try std.testing.expect(self.count < expected.len);
            try std.testing.expectEqual(expected[self.count], block_type);
            self.count += 1;
        }
    };
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    const file = try tmp.dir.createFile(io, "archive", .{ .read = true });
    defer file.close(io);
    const doc = try backup_codec.encodeDocumentBatch(a, &.{.{ .key = "a", .value_flags = 0, .value = "{}", .timestamp_ns = 0 }});
    defer a.free(doc);
    for ([_]usize{ 64, 320 * 1024 }, [_]usize{ 2, 3 }) |size, expected_passes| {
        const json = try a.alloc(u8, size);
        defer a.free(json);
        @memset(json, ' ');
        json[0] = '[';
        json[size - 1] = ']';
        const meta = try backup_codec.encodeKeyValueBatch(a, &.{.{ .key = "\x00\x00__metadata__:enrichments", .value = json }});
        defer a.free(meta);
        var bytes: ArrayList(u8) = .empty;
        defer bytes.deinit(a);
        try backup_codec.writeHeader(&bytes, a, .{ .format_version = backup_codec.legacy_format_version, .flags = 0, .created_at_ns = 0, .backup_id = @splat(0), .table_count = 1, .shard_count = 1 });
        try backup_codec.writeBlock(&bytes, a, .document_batch, doc);
        try backup_codec.writeBlock(&bytes, a, .metadata_batch, meta);
        var source: Source = .{ .bytes = bytes.items };
        var reader = backup_codec.FileReader.init(io, file, bytes.items.len);
        reader.view = .{ .context = &source, .read = Source.read };
        var visitor: Visitor = .{};
        _ = try inspectPortableReader(a, &reader, .{ .metadata_first = true }, &visitor, Visitor.visit);
        try std.testing.expectEqual(@as(usize, 2), visitor.count);
        try std.testing.expectEqual(expected_passes, source.starts);
    }
}

test "portable document cursor bounds inspection and import across many AFB2 objects" {
    const a = std.testing.allocator;
    const io = std.testing.io;
    var arena = std.heap.ArenaAllocator.init(a);
    defer arena.deinit();
    const fixture = arena.allocator();

    // One tiny document per physical blob stresses the inventory without
    // requiring hundreds of MiB to trigger the exporter's normal flushes.
    const Part = struct {
        payload: []const u8,
        digest: [32]u8,

        fn lessThan(_: void, left: @This(), right: @This()) bool {
            return std.mem.order(u8, &left.digest, &right.digest) == .lt;
        }
    };
    const parts = try fixture.alloc(Part, 192);
    for (parts, 0..) |*part, i| {
        const key = try std.fmt.allocPrint(fixture, "doc-{d}", .{i});
        part.payload = try backup_codec.encodeDocumentBatch(fixture, &.{.{ .key = key, .value = "{}", .value_flags = 0, .timestamp_ns = 0 }});
        std.crypto.hash.sha2.Sha256.hash(part.payload, &part.digest, .{});
    }
    std.mem.sort(Part, parts, {}, Part.lessThan);
    const objects = try fixture.alloc(backup_bundle.ObjectDescriptor, parts.len);
    const blobs = try fixture.alloc(backup_bundle.BlobDescriptor, parts.len);
    for (parts, 0..) |part, i| {
        const hex = try fixture.dupe(u8, &std.fmt.bytesToHex(part.digest, .lower));
        objects[i] = .{
            .logical_path = try std.fmt.allocPrint(fixture, "portable/{d:0>8}.block", .{i}),
            .role = "document_batch",
            .size_bytes = part.payload.len,
            .sha256 = hex,
        };
        blobs[i] = .{ .sha256 = hex, .logical_size_bytes = part.payload.len, .stored_size_bytes = part.payload.len };
    }
    // The base reader level also requires the released metadata rewind.
    const manifest = try backup_bundle.encodeManifestAlloc(fixture, .{ .representation = .portable, .objects = objects, .blobs = blobs });
    var bytes: ArrayList(u8) = .empty;
    try backup_codec.writeHeader(&bytes, fixture, .{ .format_version = backup_codec.format_version, .flags = 0, .created_at_ns = 0, .backup_id = @splat(0), .table_count = 1, .shard_count = 1 });
    try backup_codec.writeBlock(&bytes, fixture, .bundle_manifest, manifest);
    const offsets = try fixture.alloc(backup_bundle.FooterIndexEntry, parts.len);
    for (parts, 0..) |part, i| {
        offsets[i] = .{ .sha256 = part.digest, .header_offset = bytes.items.len, .stored_size_bytes = part.payload.len };
        try backup_codec.writeBlock(&bytes, fixture, .blob_header, try backup_bundle.encodeBlobHeaderAlloc(fixture, .{
            .ordinal = @intCast(i),
            .logical_path = try std.fmt.allocPrint(fixture, "blobs/{s}", .{blobs[i].sha256}),
            .role = "portable_blob",
            .logical_size_bytes = part.payload.len,
            .stored_size_bytes = part.payload.len,
            .sha256 = part.digest,
        }));
        try backup_codec.writeBlock(&bytes, fixture, .blob_chunk, try backup_bundle.encodeBlobChunkAlloc(fixture, .{ .ordinal = @intCast(i), .offset = 0, .bytes = part.payload }));
    }
    const footer = try backup_bundle.encodeFooterIndexAlloc(fixture, offsets);
    const trailer = backup_bundle.encodeTrailer(.{ .footer_offset = bytes.items.len, .footer_payload_size = footer.len });
    try backup_codec.writeBlock(&bytes, fixture, .footer_index, footer);
    try bytes.appendSlice(fixture, &trailer);

    // Calibrate against one parsed inventory and one wire block on this
    // platform. No extra decoded copy fits during probing or later passes.
    var budget = @import("test_allocator.zig").BoundedAllocator.init(a, std.math.maxInt(usize));
    defer std.debug.assert(budget.deinit() == 0);
    const work = budget.allocator();
    {
        var parsed = try backup_bundle.parseManifest(work, manifest);
        defer parsed.deinit();
        try std.testing.expect(budget.live > 16 * 1024);
        budget.limit = budget.live + manifest.len + 16 * 1024;
    }
    var tmp = std.testing.tmpDir(.{});
    defer tmp.cleanup();
    try tmp.dir.writeFile(io, .{ .sub_path = "objects.afb", .data = bytes.items });
    const file = try tmp.dir.openFile(io, "objects.afb", .{});
    defer file.close(io);
    try validatePortableFileWithLimits(work, io, file, .{});
    try std.testing.expectEqual(@as(usize, 0), budget.live);
    const codec = @import("encrypted_backup.zig");
    try tmp.dir.writeFile(io, .{ .sub_path = "key", .data =
        \\{"active":"a","keys":[{"id":"a","key":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]}
    });
    const key_path = try tmp.dir.realPathFileAlloc(io, "key", fixture);
    var ring: @import("../common/secret_keyring.zig").Keyring = .{ .alloc = a, .io = io, .path = key_path };
    const encrypted = try tmp.dir.createFile(io, "objects.afe", .{ .read = true });
    defer encrypted.close(io);
    var buffer: [8192]u8 = undefined;
    var sink = encrypted.writer(io, &buffer);
    var input: std.Io.Reader = .fixed(bytes.items);
    var issued = try codec.seal(a, io, ring.provider(), "", &input, &sink.interface);
    defer issued.deinit();
    try sink.end();

    const Mode = enum { memory, file, encrypted_staging };
    for (std.enums.values(Mode)) |mode| {
        var dst = std.testing.tmpDir(.{});
        defer dst.cleanup();
        var store = try openTestStore(a, &dst);
        defer store.close();
        switch (mode) {
            .memory => try importPortable(work, &store, bytes.items),
            .file => try importPortableFile(work, &store, io, file, bytes.items.len),
            .encrypted_staging => {
                // Key, authenticated frame cache and sparse index are scoped
                // to the open source. Both replay passes share that source.
                var opened = try codec.IndexedFile.init(a, io, encrypted, ring.provider(), (try encrypted.stat(io)).size, bytes.items.len);
                defer opened.deinit();
                try validateEncryptedPortableWithLimits(work, &opened, .{});
                var raw = backup_codec.FileReader.initEncrypted(&opened);
                try importUnpublishedPortableReader(work, &store, &raw, .{ .unpublished_staging = true });
                try opened.checkUnchanged();
            },
        }
        try std.testing.expectEqual(@as(usize, 0), budget.live);
        for (0..parts.len) |i| {
            const key = try internal_keys.documentKeyAlloc(fixture, try std.fmt.allocPrint(fixture, "doc-{d}", .{i}));
            try std.testing.expectEqualStrings("{}", try store.get(fixture, key));
        }
    }
}

test "portable document cursor bounds inspection and preserves staged wire pages" {
    const a = std.testing.allocator;
    const doc: backup_codec.DocumentEntry = .{ .key = "k", .value = "{}", .value_flags = 0, .timestamp_ns = 42 };
    var entries: [257]backup_codec.DocumentEntry = @splat(doc);
    entries[127].ttl_source_ns = -123;
    entries[128].ttl_source_ns = 456;
    entries[256].ttl_source_ns = -789;
    const payload = try backup_codec.encodeDocumentBatch(a, &entries);
    defer a.free(payload);
    var logical: u64 = 0;
    try chargeInspectionBlock(std.testing.failing_allocator, .{}, &logical, .document_batch, payload, false);
    try std.testing.expectEqual(payload.len, logical);
    try std.testing.expectError(error.BackupExpansionLimitExceeded, chargeInspectionBlock(std.testing.failing_allocator, .{ .max_document_bytes = 1 }, &logical, .document_batch, payload, false));
    var reader = try backup_codec.DocumentBatchReader.init(payload);
    for (0..3) |index| {
        const start = index * 128;
        const expected = try backup_codec.encodeDocumentBatch(a, entries[start..@min(start + 128, entries.len)]);
        defer a.free(expected);
        const page = try reader.takePage(a, 128);
        defer a.free(page);
        try std.testing.expectEqualSlices(u8, expected, page);
        var single = try backup_codec.DocumentBatchReader.init(page);
        try std.testing.expect((try single.takePage(std.testing.failing_allocator, 128)).ptr == page.ptr);
    }
    try std.testing.expectEqual(@as(u32, 0), reader.remaining);
    try std.testing.expectError(error.Truncated, backup_codec.DocumentBatchReader.init(payload[0 .. payload.len - 1]));
    try std.testing.expectError(error.TrailingData, backup_codec.DocumentBatchReader.init(&.{ 0, 0, 0, 0, 1 }));
    var empty = try backup_codec.DocumentBatchReader.init(&.{ 0, 0, 0, 0 });
    try std.testing.expectEqual(@as(usize, 4), (try empty.takePage(std.testing.failing_allocator, 128)).len);
}

test "portable document cursor bounds inspection of cached continuations" {
    const a = std.testing.allocator;
    const row = backup_codec.KeyValueEntry{ .key = "k", .value = "v" };
    const raw = try backup_codec.encodeKeyValueBatch(a, &.{ row, row, row });
    defer a.free(raw);
    const cached = CohortCachedBlock{ .ordinal = 1, .rows = 131 };
    var reader = try backup_codec.KeyValueBatchReader.init(raw);
    try std.testing.expectError(error.InvalidRestoreSourceCheckpoint, cached.select(&reader, 0, 1));
    try std.testing.expectError(error.InvalidRestoreSourceCheckpoint, cached.select(&reader, 131, 1));
    try std.testing.expectError(error.InvalidRestoreSourceCheckpoint, cached.select(&reader, 132, 1));
    try std.testing.expectEqual(@as(usize, 1), try cached.select(&reader, 129, 1));
    try std.testing.expectEqual(@as(u32, 2), reader.remaining);
    reader = try backup_codec.KeyValueBatchReader.init(raw);
    try std.testing.expectEqual(@as(usize, 3), try cached.select(&reader, 128, 128));
}

test "portable document cursor bounds inspection of 65536 tiny rows" {
    const a = std.testing.allocator;
    const one = try backup_codec.encodeDocumentBatch(a, &.{.{ .key = "item", .value = "{}", .value_flags = 0, .timestamp_ns = 23 }});
    defer a.free(one);
    const count = 65536;
    const stride = one.len - 4;
    const payload = try a.alloc(u8, 4 + count * stride);
    defer a.free(payload);
    std.mem.writeInt(u32, payload[0..4], count, .little);
    for (0..count) |i| @memcpy(payload[4 + i * stride ..][0..stride], one[4..]);
    var logical: u64 = 0;
    try chargeInspectionBlock(std.testing.failing_allocator, .{}, &logical, .document_batch, payload, false);
    try std.testing.expectEqual(payload.len, logical);

    var reader = try backup_codec.DocumentBatchReader.init(payload);
    var buffer: [4096]u8 = undefined;
    var pages: usize = 0;
    while (reader.remaining > 0) {
        var page_memory = std.heap.FixedBufferAllocator.init(&buffer);
        const page = try reader.takePage(page_memory.allocator(), 128);
        try std.testing.expectEqual(@as(u32, 128), try backup_codec.documentBatchEntryCount(page));
        pages += 1;
    }
    try std.testing.expectEqual(@as(usize, 512), pages);
}

test "portable vector cursor checks wire boundaries and preserves artifact bytes" {
    const a = std.testing.allocator;
    const indices = [_]u32{ 17, 0xfedcba98 };
    const values = [_]f32{ -1.25, 9.5 };
    inline for (.{ backup_codec.BlockType.embedding_batch, backup_codec.BlockType.sparse_batch }) |kind| {
        const sparse = kind == .sparse_batch;
        inline for (.{ true, false }) |empty| {
            const v = values[0..if (empty) 0 else values.len];
            const idx = indices[0..v.len];
            const payload = if (sparse)
                try backup_codec.encodeSparseBatch(a, "idx", &.{.{ .doc_key = "item", .hash_id = 123, .indices = idx, .values = v }})
            else
                try backup_codec.encodeEmbeddingBatch(a, "idx", @intCast(v.len), &.{.{ .doc_key = "item", .hash_id = 123, .vector = v }});
            defer a.free(payload);
            for (0..payload.len) |n| {
                const result = backup_codec.VectorBatchReader.init(kind, payload[0..n]);
                if (n < 4) try std.testing.expectError(error.BatchTooShort, result) else try std.testing.expectError(error.Truncated, result);
            }
            var reader = try backup_codec.VectorBatchReader.init(kind, payload);
            const row = (try reader.next()).?;
            try std.testing.expectEqualStrings("item", row.doc_key);
            try std.testing.expectEqual(@as(u64, 123), row.hash_id);
            try std.testing.expect((try reader.next()) == null);
            for ([_]?u64{ null, 987 }) |hash| {
                const actual = try enrichment_artifact_codec.encodeImportedVectorAlloc(a, hash, row.indices, row.values);
                defer a.free(actual);
                const expected = if (sparse) try enrichment_artifact_codec.encodeSparseEmbeddingAlloc(a, hash, idx, v) else try enrichment_artifact_codec.encodeDenseEmbeddingAlloc(a, hash, v);
                defer a.free(expected);
                try std.testing.expectEqualSlices(u8, expected, actual);
            }
            if (sparse) {
                @memset(payload[27..31], 0xff);
                try std.testing.expectError(error.Truncated, backup_codec.VectorBatchReader.init(kind, payload));
            }
            const count_offset = if (sparse) 7 else 9;
            @memset(payload[count_offset..][0..4], 0);
            try std.testing.expectError(error.TrailingData, backup_codec.VectorBatchReader.init(kind, payload));
            @memset(payload[count_offset..][0..4], 0xff);
            try std.testing.expectError(error.Truncated, backup_codec.VectorBatchReader.init(kind, payload));
        }
    }
}

test "portable vector cursor bounds page scratch across large batches" {
    const a = std.testing.allocator;
    const one = try backup_codec.encodeEmbeddingBatch(a, "idx", 2, &.{.{ .doc_key = "item", .hash_id = 7, .vector = &.{ -1, 1 } }});
    defer a.free(one);
    const count = 65537;
    const payload = try a.alloc(u8, 13 + (one.len - 13) * count);
    defer a.free(payload);
    @memcpy(payload[0..13], one[0..13]);
    std.mem.writeInt(u32, payload[9..13], count, .little);
    for (0..count) |i| @memcpy(payload[13 + i * (one.len - 13) ..][0 .. one.len - 13], one[13..]);
    var reader = try CohortArtifacts.init(a, .embedding_batch, payload);
    var buffer: [65536]u8 = undefined;
    var seen: usize = 0;
    while (reader.remaining() != 0) {
        var scratch = std.heap.FixedBufferAllocator.init(&buffer);
        const page = try reader.encodePage(scratch.allocator(), a);
        defer a.free(page);
        const batch = try backup_codec.KeyValueBatchReader.init(page);
        try std.testing.expectEqual(@min(count - seen, 128), batch.remaining);
        seen += batch.remaining;
    }
    try std.testing.expectEqual(count, seen);
}

test "portable vector cursor and graph pages reject invalid tails before staging" {
    const a = std.testing.allocator;
    const edge = backup_codec.EdgeEntry{ .source_key = "a", .target_key = "b", .edge_type = "link", .value = "{}" };
    const payload = try backup_codec.encodeEdgeBatch(a, "idx", &.{ edge, edge });
    defer a.free(payload);
    for (4..payload.len) |n| try std.testing.expectError(error.Truncated, CohortArtifacts.init(a, .edge_batch, payload[0..n]));
    var reader = try CohortArtifacts.init(a, .edge_batch, payload);
    const page = try reader.encodePage(a, a);
    defer a.free(page);
    const batch = try backup_codec.KeyValueBatchReader.init(page);
    try std.testing.expectEqual(2, batch.remaining);
    try std.testing.expectEqual(0, reader.remaining());
    payload[7] = 1;
    try std.testing.expectError(error.TrailingData, CohortArtifacts.init(a, .edge_batch, payload));
}
